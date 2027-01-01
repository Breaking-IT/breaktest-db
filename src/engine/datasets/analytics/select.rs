//! Select one compatible stream over a snapshot. Fully covered buckets can
//! use summaries. Raw reads cover the edges and any order-sensitive retries.
use super::super::rollup::{Levels, Partial, Stats};
use super::*;
mod boundaries;
mod grouped;
#[cfg(feature = "sql")]
pub(super) use grouped::validate_groups;
mod parallel;

#[derive(Clone, Copy)]
enum Source {
    Wide,
    Dimension(usize),
}

struct Choice {
    source: Source,
    width: i64,
    lo: i64,
    hi: i64,
}

#[derive(Default, Serialize)]
pub(super) struct Report {
    interval: Option<i64>,
    summary_blocks: usize,
    raw_blocks: usize,
    stats_blocks: usize,
    #[serde(skip_serializing_if = "is_zero")]
    text_skipped_blocks: usize,
    #[serde(skip_serializing_if = "is_zero")]
    numeric_skipped_blocks: usize,
    replayed_buckets: usize,
    full_raw_fallback: bool,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

impl Report {
    // Replay complete output buckets in raw order, including any overlapping
    // partial edges exactly once. Bound seeks for fragmented late writes.
    fn raw_ranges(
        &mut self,
        q: &Query<'_>,
        lo: i64,
        hi: i64,
        replay: &BTreeSet<i64>,
    ) -> Vec<(i64, i64)> {
        self.replayed_buckets = replay.len();
        let mut ranges: Vec<(i64, i64)> = Vec::new();
        let mut add = |a: i64, b: i64| {
            if a >= b {
                return;
            }
            if let Some((_, last)) = ranges.last_mut()
                && a <= *last
            {
                *last = b.max(*last);
            } else {
                ranges.push((a, b));
            }
        };
        add(q.start, lo);
        for &time in replay {
            add(
                time.max(q.start),
                time.saturating_add(q.interval).min(q.end),
            );
        }
        add(hi, q.end);
        if ranges.len() > 64 || ranges.as_slice() == [(q.start, q.end)] {
            self.full_raw_fallback = true;
            self.interval = None;
            return vec![(q.start, q.end)];
        }
        ranges
    }
}

impl Query<'_> {
    fn choose(&self, dimensions: Option<&[usize]>) -> Option<Choice> {
        if self.projection.raw {
            return None;
        }
        // Combining floating partial sums changes rounding. Only an exact
        // bucket can be reused with a verified continuation of its sum.
        let exact = self
            .metrics
            .iter()
            .any(|m| m.float && matches!(m.op, Sum | Avg));
        let mut best: Option<Choice> = None;
        let mut consider = |source, origin: i64, widths: &[i64]| {
            for &width in widths.iter().rev() {
                if best.as_ref().is_some_and(|b| b.width >= width) {
                    break;
                }
                let phase = origin.rem_euclid(width);
                if (exact && width != self.interval)
                    || self.interval % width != 0
                    || self.origin.rem_euclid(width) != phase
                {
                    continue;
                }
                let Some(lo) = self
                    .start
                    .checked_add((phase - self.start % width).rem_euclid(width))
                else {
                    continue;
                };
                let hi = self.end - (self.end - phase).rem_euclid(width);
                if lo < hi {
                    best = Some(Choice {
                        source,
                        width,
                        lo,
                        hi,
                    });
                    break;
                }
            }
        };
        if let Some(dims) = dimensions {
            let grouped = self.plan.grouped.as_ref()?;
            let levels = &grouped.measures;
            if dims.iter().all(|c| grouped.dimensions.contains(c))
                && self
                    .fields
                    .iter()
                    .enumerate()
                    .skip(1)
                    .all(|(c, ids)| ids.is_empty() || levels.fields.iter().any(|&(i, _)| i == c))
            {
                consider(Source::Wide, levels.origin, &levels.widths);
            }
            return best;
        }
        if let Some(levels) = &self.plan.summaries
            && self
                .fields
                .iter()
                .enumerate()
                .skip(1)
                .all(|(c, ids)| ids.is_empty() || levels.fields.iter().any(|&(i, _)| i == c))
        {
            consider(Source::Wide, levels.origin, &levels.widths);
        }
        // Historical dimension summaries contain a non-null count and f64
        // statistics. A nullable count cannot stand in for total row count.
        if let Some((_, col, widths)) = &self.plan.rollup
            && (self.fields[0].is_empty() || self.plan.required[*col])
            && self
                .fields
                .iter()
                .enumerate()
                .skip(1)
                .all(|(c, ids)| c == *col || ids.is_empty())
        {
            let kind = self.plan.columns[*col].1.as_str();
            let counts = self.metrics.iter().all(|m| m.op == Count);
            if counts
                || matches!(
                    kind,
                    "smallint" | "integer" | "uint32" | "real" | "double precision"
                )
            {
                consider(Source::Dimension(*col), 0, widths);
            }
        }
        best
    }

    fn row_count(&mut self, slot: usize, count: u64) {
        for &idx in &self.fields[0] {
            self.metrics[idx].states[slot].count += count;
        }
    }

    fn combine(
        &mut self,
        col: usize,
        (time, slot): (i64, usize),
        partial: &Partial,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) {
        for &idx in &self.fields[col] {
            let m = &mut self.metrics[idx];
            let state = &mut m.states[slot];
            match partial {
                Partial::Float(s) if s.count > 0 => {
                    if matches!(m.op, Sum | Avg) {
                        // Each continuation covers a subset of earlier samples
                        // in this exact bucket. Equal counts prove full coverage.
                        if state.count != s.prior {
                            replay.insert(time);
                        }
                        state.float = s.sum;
                        state.count += s.count;
                    } else {
                        // Different signed zeros compare equal. Reordering
                        // equal extrema can change the emitted JSON number.
                        let v = match m.op {
                            Min => s.min,
                            Max => s.max,
                            _ => 1.,
                        };
                        // Each partial keeps its first tied extremum. Only
                        // opposite zero signs can make their merge ambiguous.
                        // Raw edges and legacy dimensions lack that evidence.
                        let conflicting_zero = state.count != 0
                            && state.float == 0.
                            && state.float.is_sign_negative() != v.is_sign_negative();
                        if v == 0.
                            && (conflicting_zero
                                || matches!(choice.source, Source::Dimension(_))
                                || time < choice.lo
                                || time.saturating_add(self.interval) > choice.hi)
                        {
                            replay.insert(time);
                        }
                        merge(m.op, &mut state.count, &mut state.float, s);
                    }
                }
                Partial::Integer(s) if s.count > 0 => {
                    merge(m.op, &mut state.count, &mut state.integer, s)
                }
                _ => {}
            }
        }
    }

    fn wide(
        &mut self,
        decoder: &mut project::Decoder,
        bytes: &[u8],
        levels: &Levels,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        memory::admit("/query")?;
        let mut mask = if self.fields[0].is_empty() { 1 } else { 3 };
        for (i, &(col, _)) in levels.fields.iter().enumerate() {
            if !self.fields[col].is_empty() {
                mask |= 1 << (i + 2);
            }
        }
        let mut slots = vec![];
        decoder.scan(
            project::Block::VerifiedContainer(bytes),
            levels.fields.len() + 2,
            mask,
            |column, n, data| {
                if column == 0 {
                    for tick in project::times(data, n) {
                        slots.push(if (choice.lo..choice.hi).contains(&tick) {
                            Some(self.slot(tick)?)
                        } else {
                            None
                        });
                    }
                    return Ok(());
                }
                project::cells(data, n, |i, cell| {
                    let Some(pair) = slots[i] else {
                        return Ok(());
                    };
                    let bytes = cell.ok_or("503 missing rollup state")?;
                    if column == 1 {
                        let count = crate::i64v(&bytes);
                        if count <= 0 {
                            return Err(storage("invalid rollup count"));
                        }
                        self.row_count(pair.1, count as u64);
                    } else {
                        let (col, kind) = levels.fields[column - 2];
                        let partial = kind.decode(&bytes)?;
                        self.combine(col, pair, &partial, choice, replay);
                    }
                    Ok(())
                })
            },
        )
    }

    // Existing dimension summaries contain [time, key, sum, count, min,
    // max]. An ungrouped request can skip the text dimension entirely.
    fn dimension(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        col: usize,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        memory::admit("/query")?;
        let counts = self.fields[col]
            .iter()
            .all(|&id| self.metrics[id].op == Count);
        let mut times = vec![];
        let mut stats = Vec::<Stats<f64>>::new();
        decoder.scan(
            block,
            6,
            if counts { 0b001001 } else { 0b111101 },
            |i, n, data| {
                match i {
                    0 => {
                        times = project::times(data, n);
                        stats.resize_with(n, Stats::default);
                    }
                    3 => project::cells(data, n, |j, cell| {
                        let bytes = cell.ok_or("503 missing rollup count")?;
                        stats[j].count = u64::try_from(crate::i64v(&bytes)).map_err(storage)?;
                        Ok(())
                    })?,
                    _ => {
                        project::floats(data, n, &mut self.floats);
                        for (s, &x) in stats.iter_mut().zip(&self.floats) {
                            match i {
                                2 => s.sum = x,
                                4 => s.min = x,
                                5 => s.max = x,
                                _ => unreachable!(),
                            }
                        }
                    }
                }
                Ok(())
            },
        )?;
        let float = matches!(
            self.plan.columns[col].1.as_str(),
            "real" | "double precision"
        );
        for (tick, s) in times.into_iter().zip(stats) {
            if !(choice.lo..choice.hi).contains(&tick) {
                continue;
            }
            let pair = self.slot(tick)?;
            self.row_count(pair.1, s.count);
            if s.count == 0 {
                continue;
            }
            if counts {
                for &id in &self.fields[col] {
                    self.metrics[id].states[pair.1].count += s.count;
                }
                continue;
            }
            if !s.min.is_finite() || !s.max.is_finite() {
                return Err(storage("invalid rollup extrema"));
            }
            let value = if float {
                Partial::Float(s)
            } else {
                // All intermediate additions must fit in the 53-bit mantissa.
                let bound = s.min.abs().max(s.max.abs());
                if !s.sum.is_finite()
                    || bound > u32::MAX as f64
                    || u128::from(s.count) * (bound as u128) > 1u128 << 53
                {
                    replay.insert(pair.0);
                    continue;
                }
                Partial::Integer(Stats { endpoints: Default::default(),
                    count: s.count,
                    prior: 0,
                    sum: s.sum as i128,
                    min: s.min as i128,
                    max: s.max as i128,
                })
            };
            self.combine(col, pair, &value, choice, replay);
        }
        Ok(())
    }

    pub(super) fn persisted(
        &mut self,
        dataset: &Dataset,
        table: &str,
        snapshot: &Snapshot,
        use_rollups: bool,
    ) -> Result<Report> {
        let mut report = Report::default();
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let start = self.start;
        let end = self.end;
        let mut paths = Vec::new();
        for path in &snapshot.paths {
            if let Some(raw) = raw_segment(path, table)? {
                paths.push((path, raw));
            }
        }
        let mut replay = BTreeSet::new();
        let mut ranges = vec![];
        if let Some(choice) = self.choose(None).filter(|_| use_rollups) {
            let Choice {
                source,
                width,
                lo,
                hi,
            } = choice;
            report.interval = Some(width);
            match source {
                Source::Wide => {
                    let index = snapshot
                        .index
                        .as_ref()
                        .ok_or("503 missing rollup catalog")?;
                    let levels = self.plan.summaries.as_ref().unwrap();
                    index.analytic_blocks(&dataset.root, &format!("@{table}"), width, lo, hi, |data| {
                        report.summary_blocks += 1;
                        self.wide(&mut decoder, data, levels, &choice, &mut replay)
                    })?;
                }
                Source::Dimension(col) => {
                    let columns = container::summary_columns();
                    for (path, _) in &paths {
                        let dir = path.join(format!("agg-{table}-{width}"));
                        segments::blocks(&dir, Some(lo), Some(hi - 1), |schema, source| {
                            if *schema != columns {
                                return Err(storage("unexpected summary schema"));
                            }
                            let data = read_segment(source)?;
                            report.summary_blocks += 1;
                            self.dimension(
                                &mut decoder,
                                project::Block::Segment(&data),
                                col,
                                &choice,
                                &mut replay,
                            )
                        })?;
                    }
                    if let Some(index) = &snapshot.index {
                        index.analytic_blocks(&dataset.root, table, width, lo, hi, |data| {
                            report.summary_blocks += 1;
                            self.dimension(
                                &mut decoder,
                                project::Block::VerifiedContainer(data),
                                col,
                                &choice,
                                &mut replay,
                            )
                        })?;
                    }
                }
            }
            ranges = report.raw_ranges(self, lo, hi, &replay);
            if report.full_raw_fallback {
                self.buckets.clear();
                for m in &mut self.metrics {
                    m.states.clear();
                }
            } else {
                for time in replay {
                    let slot = self.buckets[&time];
                    for m in &mut self.metrics {
                        m.states[slot] = State::default();
                    }
                }
            }
        } else {
            ranges.push((start, end));
        }
        // Moments and median require raw values, but whole-bucket reads
        // need individual timestamps only for selectors.
        let rank_time = self.fields[0].iter().any(|&i| matches!(self.metrics[i].op, Percentile { .. }));
        let ordered = self.metrics.iter().any(|m| matches!(m.op, First | Last | MinTime | MaxTime));
        let mut stream = project::Decoder::streaming().map_err(storage)?;
        for (a, b) in ranges {
            if a >= b {
                continue;
            }
            (self.start, self.end) = (a, b);
            for (_, raw) in &paths {
                segments::blocks(raw, Some(a), Some(b - 1), |schema, source| {
                    if schema != &self.plan.columns {
                        return Err(storage("unexpected dataset schema"));
                    }
                    report.raw_blocks += 1;
                    let data = read_segment(source)?;
                    self.block(&mut decoder, project::Block::Segment(&data))
                })?;
            }
            if let Some(index) = &snapshot.index {
                if self.reduce_totals(index, &dataset.root, table, &mut report)? {
                    continue;
                }
                if self.mergeable()
                    && let Some((count, parts)) = parallel::scan(
                        index,
                        &dataset.root,
                        table,
                        a,
                        b,
                        None,
                        || self.partial(a, b),
                        |q, decoder, block, frame| {
                            let bounds = frame.time_bounds.filter(|&(lo, hi)| a <= lo && hi < b);
                            if let Some((lo, hi)) = bounds
                                && q.lower(lo)? == q.lower(hi)?
                            {
                                q.spans.clear();
                                q.span(lo, 0, block.row_count()?)?;
                                q.time_metrics(&[])?;
                                q.scan_block(decoder, block, q.projection.remaining())?;
                            } else {
                                q.block(decoder, block)?;
                            }
                            q.check_scratch()
                        },
                    )?
                {
                    report.raw_blocks += count;
                    for part in parts {
                        for (time, from) in part.buckets {
                            let (_, slot) = self.slot(time)?;
                            self.combine_integer(slot, &part.metrics, from);
                        }
                    }
                    continue;
                }
                index.frames(&dataset.root, table, 0, a, b, |frame| {
                    report.raw_blocks += 1;
                    // Same header and selected-column verification as the
                    // parallel reader. Older leaves still check the full frame.
                    let block = frame.projected()?;
                    // A leaf records the actual first and last timestamp
                    // extrema. This is safe only for time itself, never a
                    // nullable measurement or an incomplete bucket fragment.
                    if rank_time {
                        memory::admit("/query")?;
                        return self.block(&mut decoder, block);
                    }
                    if ordered && self.projection.remaining() == 0
                        && let Some((lo, hi)) = frame.match_bounds
                        && a <= lo && hi < b && self.lower(lo)? == self.lower(hi)?
                    {
                        memory::admit("/query")?;
                        let n = block.row_count()?;
                        stream.scan(block, self.fields.len(), 0, |_, _, _| Ok(()))?;
                        let (_, slot) = self.slot(lo)?;
                        for &id in &self.fields[0] {
                            let m = &mut self.metrics[id];
                            let state = &mut m.states[slot];
                            if m.op == Count {
                                state.count += n as u64;
                            } else {
                                let t = if m.op == First { lo } else { hi };
                                state.add(m.op, false, t, &json!(t), &mut self.budget)?;
                            }
                        }
                        return Ok(());
                    }
                    if !ordered && let Some((lo,hi)) = frame.match_bounds && a <= lo && hi < b {
                        memory::admit("/query")?;
                        self.spans.clear();
                        if self.lower(lo)? == self.lower(hi)? {
                            self.span(lo,0,block.row_count()?)?;
                        } else {
                            let runs = bucket_runs::read(&frame, block, self.fields.len(), &mut stream,
                                self.interval, self.origin)?;
                            let mut start = 0;
                            for &(time,end) in runs.iter() {
                                self.span(time,start,end)?;
                                start = end;
                            }
                        }
                        self.time_metrics(&[])?;
                        self.scan_block(&mut stream, block, self.projection.remaining())
                    } else {
                        self.block(&mut stream, block)
                    }
                })?;
            }
        }
        (self.start, self.end) = (start, end);
        Ok(report)
    }
}

pub(super) fn merge<T: Copy + PartialOrd + std::ops::AddAssign>(
    op: Op,
    count: &mut u64,
    value: &mut T,
    s: &Stats<T>,
) {
    let v = match op {
        Min => s.min,
        Max => s.max,
        _ => s.sum,
    };
    State::number(op, *count, value, v);
    *count += s.count;
}
