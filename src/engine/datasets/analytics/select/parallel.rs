//! Merge integer partials only after all workers successfully finish. Each
//! worker owns its decoder, bounded scratch and at most one queued frame. If the
//! scratch budget is exceeded, restart on the ordinary serial path.
use super::*;
use std::thread;

pub(super) const SERIAL: &str = "internal: retry integer scan serially";

// I/O and decoding stay on the same thread for unfiltered reductions.
// Each worker owns a file cursor, one frame and bounded partial state.
fn striped<T: Send>(
    index: &Index,
    root: &Path,
    table: &str,
    a: i64,
    b: i64,
    lanes: usize,
    init: impl Fn() -> T,
    consume: impl Fn(
        &mut T,
        &mut project::Decoder,
        container::Location,
        &mut std::fs::File,
        (i64, i64),
    ) -> Result<()>
    + Sync,
    finish: impl Fn(&mut T, &mut project::Decoder) -> Result<()> + Sync,
) -> Result<Option<(usize, Vec<T>)>> {
    let scan = |lane: usize, mut state: T| -> Result<_> {
        let mut decoder = project::Decoder::streaming().map_err(storage)?;
        let mut count = 0;
        index.walk_lane(
            root,
            table,
            0,
            a,
            Some(b),
            container::FrameOrder::Storage,
            lane,
            lanes,
            |loc, f, bounds, _, _| {
                if loc.len > 2 << 20 {
                    return Err(SERIAL.into());
                }
                if count % 64 == 0 {
                    memory::admit("/query")?;
                }
                consume(&mut state, &mut decoder, loc, f, bounds)?;
                count += 1;
                Ok(None)
            },
        )?;
        finish(&mut state, &mut decoder)?;
        Ok((count, state))
    };
    let result = thread::scope(|scope| {
        if lanes == 1 {
            let (count, part) = scan(0, init())?;
            return Ok((count, vec![part]));
        }
        let mut workers = Vec::new();
        for lane in 0..lanes {
            let state = init();
            let scan = &scan;
            workers.push(scope.spawn(move || scan(lane, state)));
        }
        let mut count = 0;
        let mut parts = Vec::new();
        for w in workers {
            let (n, part) = w
                .join()
                .map_err(|_| storage("integer scan worker failed"))??;
            count += n;
            parts.push(part);
        }
        Ok((count, parts))
    });
    match result {
        Err(e) if e == SERIAL => Ok(None),
        other => other.map(Some),
    }
}

pub(super) type Leaf = (container::Location, (i64, i64));

/// Collect descriptors only. Each stripe owns its file cursor and decodes
/// at most one frame at a time, even on a miss. A run never crosses a file.
pub(super) fn spans<T: Send>(
    index: &Index,
    root: &Path,
    table: &str,
    a: i64,
    b: i64,
    allow_single: bool,
    init: impl Fn() -> T,
    consume: impl Fn(&mut T, &mut project::Decoder, &mut std::fs::File, &mut Vec<Leaf>) -> Result<()>
    + Sync,
) -> Result<Option<(usize, Vec<T>)>> {
    let one = index.scan_lanes(table, a, b) < 2;
    if one && !allow_single {
        return Ok(None);
    }
    let grant = memory::query::workers(if one { 1 } else { 8 }, 32);
    if grant.width < 2 && !allow_single {
        return Ok(None);
    }
    const SPAN: usize = 128;
    let Some((count, parts)) = striped(
        index,
        root,
        table,
        a,
        b,
        grant.width,
        || {
            (
                init(),
                Vec::<Leaf>::with_capacity(SPAN),
                None::<std::fs::File>,
            )
        },
        |(state, leaves, file), decoder, loc, f, bounds| {
            // Handle a clipped leaf on its own. Its two neighbors remain
            // eligible for whole-span statistics, whichever order arrives.
            let clipped = bounds.0 < a || bounds.1 >= b;
            if leaves
                .first()
                .is_some_and(|(first, _)| clipped || !loc.same_file(first))
            {
                consume(state, decoder, file.as_mut().unwrap(), leaves)?;
                leaves.clear();
                *file = None;
            }
            if clipped {
                leaves.push((loc, bounds));
                consume(state, decoder, f, leaves)?;
                leaves.clear();
                return Ok(());
            }
            if file.is_none() {
                *file = Some(f.try_clone().map_err(storage)?);
            }
            leaves.push((loc, bounds));
            if leaves.len() == SPAN {
                consume(state, decoder, f, leaves)?;
                leaves.clear();
                *file = None;
            }
            Ok(())
        },
        |(state, leaves, file), decoder| {
            if !leaves.is_empty() {
                consume(state, decoder, file.as_mut().unwrap(), leaves)?;
            }
            Ok(())
        },
    )?
    else {
        return Ok(None);
    };
    Ok(Some((
        count,
        parts.into_iter().map(|(state, _, _)| state).collect(),
    )))
}

pub(super) fn scan<T: Send>(
    index: &Index,
    root: &Path,
    table: &str,
    a: i64,
    b: i64,
    pruner: Option<&mut text_skip::Pruner<'_>>,
    init: impl Fn() -> T,
    consume: impl Fn(&mut T, &mut project::Decoder, project::Block<'_>, &container::Frame) -> Result<()>
    + Sync,
) -> Result<Option<(usize, Vec<T>)>> {
    if !index.parallel_candidate(table, a, b) {
        return Ok(None);
    }
    // Two compressed frames per worker plus a decoder and partial states.
    let grant = memory::query::workers(8, 32);
    if grant.width < 2 {
        return Ok(None);
    }
    let cached = pruner.as_deref().and_then(text_skip::Pruner::deferred);
    if (pruner.is_none() || cached.is_some()) && index.scan_lanes(table, a, b) > 1 {
        let Some((mut count, parts)) = striped(
            index,
            root,
            table,
            a,
            b,
            grant.width,
            || (init(), 0usize, 0usize),
            |(state, skipped, numeric), decoder, loc, f, bounds| {
                let mut all = true;
                if let Some(expr) = cached {
                    let (verdict, number) = expr.cached(&loc.digest)?;
                    if verdict == text_skip::Match::None {
                        if number {
                            *numeric += 1;
                        } else {
                            *skipped += 1;
                        }
                        return Ok(());
                    }
                    all = verdict == text_skip::Match::All;
                }
                let mut frame = loc.read_from(f)?;
                frame.time_bounds = Some(bounds);
                frame.match_bounds = all.then_some(bounds);
                consume(state, decoder, frame.projected()?, &frame)
            },
            |_, _| Ok(()),
        )?
        else {
            return Ok(None);
        };
        if let Some(filter) = pruner {
            for (_, skipped, numeric) in &parts {
                filter.skipped += skipped;
                filter.numeric_skipped += numeric;
                count -= skipped + numeric;
            }
        }
        return Ok(Some((
            count,
            parts.into_iter().map(|(state, _, _)| state).collect(),
        )));
    }
    let result = thread::scope(|scope| {
        let mut workers = vec![];
        let mut queues = vec![];
        for _ in 0..grant.width {
            let (tx, rx) = mpsc::sync_channel::<container::Frame>(1);
            queues.push(tx);
            let mut state = init();
            let consume = &consume;
            workers.push(scope.spawn(move || -> Result<T> {
                let mut decoder = project::Decoder::streaming().map_err(storage)?;
                for data in rx {
                    memory::admit("/query")?;
                    consume(&mut state, &mut decoder, data.projected()?, &data)?;
                }
                Ok(state)
            }));
        }
        let mut blocks = 0;
        let sent = index.filtered_frames(root, table, 0, a, Some(b), pruner, |data| {
            if data.len() > 2 << 20 {
                return Err(SERIAL.into());
            }
            queues[blocks % queues.len()]
                .send(data)
                .map_err(|_| SERIAL.to_owned())?;
            blocks += 1;
            Ok(())
        });
        drop(queues);
        let mut results = vec![];
        for worker in workers {
            results.push(
                worker
                    .join()
                    .map_err(|_| storage("integer scan worker failed"))??,
            );
        }
        sent?;
        Ok((blocks, results))
    });
    match result {
        Err(e) if e == SERIAL => Ok(None),
        other => other.map(Some),
    }
}

impl<'a> Query<'a> {
    pub(super) fn mergeable(&self) -> bool {
        self.metrics.iter().all(|m| !m.float && !m.op.raw())
    }
    pub(super) fn partial(&self, a: i64, b: i64) -> Self {
        Self {
            plan: self.plan,
            start: a,
            end: b,
            interval: self.interval,
            origin: self.origin,
            projection: self.projection,
            use_block_stats: self.use_block_stats,
            columns: vec![],
            columnar: false,
            fields: self.fields.clone(),
            metrics: self
                .metrics
                .iter()
                .map(|m| Metric {
                    op: m.op,
                    selector_time: m.selector_time,
                    shared: m.shared,
                    float: m.float,
                    states: vec![],
                    spread: m.spread,
                    scale: m.scale,
                })
                .collect(),
            buckets: BTreeMap::new(),
            spans: vec![],
            floats: vec![],
            integers: vec![],
            budget: Budget::default(),
        }
    }
    pub(super) fn check_scratch(&self) -> Result<()> {
        if self.metrics[0].states.len() * self.metrics.len() > 32768 || self.budget.bytes > 1 << 20
        {
            return Err(SERIAL.into());
        }
        Ok(())
    }
    pub(super) fn combine_integer(&mut self, slot: usize, src: &[Metric], from: usize) {
        for (m, other) in self.metrics.iter_mut().zip(src) {
            let part = &other.states[from];
            if part.count == 0 {
                continue;
            }
            let state = &mut m.states[slot];
            State::number(m.op, state.count, &mut state.integer, part.integer);
            state.count += part.count;
        }
    }
}

impl Query<'_> {
    // A trend can use the same exact totals as a one-bucket query. Only
    // blocks crossing a bucket edge or missing a requested sum need a scan.
    pub(super) fn reduce_totals(
        &mut self,
        index: &Index,
        root: &Path,
        table: &str,
        report: &mut Report,
    ) -> Result<bool> {
        if !self.use_block_stats
            || !self.fields[0]
                .iter()
                .all(|&id| self.metrics[id].op == Count)
            || !self.metrics.iter().all(|m| {
                m.op == Count || (matches!(m.op, Sum | Avg) && !m.float && m.scale.is_none())
            })
        {
            return Ok(false);
        }
        let (a, b) = (self.start, self.end);
        let mask = self.projection.all().mask();
        let wanted = index.scan_lanes(table, a, b);
        if wanted > 1 {
            let grant = memory::query::workers(wanted, 32);
            if grant.width > 1 {
                let Some((blocks, parts)) = striped(
                    index,
                    root,
                    table,
                    a,
                    b,
                    grant.width,
                    || (self.partial(a, b), 0usize),
                    |(q, stats), decoder, loc, file, (lo, hi)| {
                        let full = a <= lo && hi < b && q.lower(lo)? == q.lower(hi)?;
                        if full
                            && let Some(totals) = loc
                                .totals
                                .as_deref()
                                .and_then(|s| container::totals::Totals::read(s, mask))
                        {
                            q.add_totals(lo, totals.rows, &totals.sums)?;
                            *stats += 1;
                        } else if !full
                            && a <= lo
                            && hi < b
                            && (mask & !1).count_ones() <= 4
                            && lo.abs_diff(hi) / (q.interval as u64) < 8
                        {
                            memory::admit("/query")?;
                            if q.boundary_block(decoder, file, (loc, (lo, hi)), mask & !1)? {
                                *stats += 1;
                            }
                        } else {
                            memory::admit("/query")?;
                            let frame = loc.read_from(file)?;
                            let block = frame.projected()?;
                            if full {
                                q.spans.clear();
                                q.span(lo, 0, block.row_count()?)?;
                                q.time_metrics(&[])?;
                                q.scan_block(decoder, block, q.projection.remaining())?;
                            } else {
                                q.block(decoder, block)?;
                            }
                        }
                        q.check_scratch()
                    },
                    |_, _| Ok(()),
                )?
                else {
                    return Ok(false);
                };
                let mut raw = blocks;
                for (part, stats) in parts {
                    raw -= stats;
                    report.stats_blocks += stats;
                    for (time, from) in part.buckets {
                        let (_, slot) = self.slot(time)?;
                        self.combine_integer(slot, &part.metrics, from);
                    }
                }
                report.raw_blocks += raw;
                return Ok(true);
            }
        }
        if self.lower(a)? != self.lower(b - 1)? {
            return Ok(false);
        }
        let mut blocks = 0;
        let mut rows = 0;
        let mut sums = [0i128; 64];

        let scanned = index.walk_leaves(
            root,
            table,
            0,
            self.start,
            Some(self.end),
            container::FrameOrder::Storage,
            |location, _, (lo, hi), _, _| {
                if lo < self.start || hi >= self.end {
                    return Err(SERIAL.into());
                }
                let totals = location
                    .totals
                    .as_deref()
                    .and_then(|s| container::totals::Totals::read(s, mask))
                    .ok_or(SERIAL)?;
                if blocks % 256 == 0 {
                    memory::admit("/query")?;
                }
                blocks += 1;
                rows += totals.rows;
                for (dst, src) in sums.iter_mut().zip(totals.sums) {
                    *dst += src;
                }
                Ok(None)
            },
        );
        if matches!(&scanned,Err(e) if e==SERIAL) {
            return Ok(false);
        }
        scanned?;
        if rows > 0 {
            self.add_totals(a, rows, &sums)?;
        }
        report.stats_blocks += blocks;
        Ok(true)
    }

    fn add_totals(&mut self, time: i64, rows: u64, sums: &[i128; 64]) -> Result<()> {
        let (_, slot) = self.slot(time)?;
        for (ids, &sum) in self.fields.iter().zip(sums) {
            for &id in ids {
                let m = &mut self.metrics[id];
                m.states[slot].count += rows;
                if m.op != Count {
                    m.states[slot].integer += sum;
                }
            }
        }
        Ok(())
    }
}
