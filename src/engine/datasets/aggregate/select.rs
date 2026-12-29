//! Select one compatible stream over a snapshot. Fully covered buckets can
//! use summaries. Raw reads cover the edges and any order-sensitive retries.
use super::super::rollup::{Levels, Partial, Stats, endpoints};
use super::*;
mod grouped;
pub(super) mod parallel;

#[derive(Clone, Copy)]
enum Source {
    Wide,
    Dimension(usize),
}

enum Order {
    Global,
    FullKey,
    Projected,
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
    scan_workers: usize,
    pruned_blocks: usize,
    replayed_buckets: usize,
    full_raw_fallback: bool,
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
        sparse_scan: bool,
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
            add(time.max(q.start), q.upper(time).min(q.end));
        }
        add(hi, q.end);
        if (!sparse_scan && ranges.len() > 64) || ranges.as_slice() == [(q.start, q.end)] {
            self.full_raw_fallback = true;
            self.interval = None;
            return vec![(q.start, q.end)];
        }
        ranges
    }
}

impl Query<'_> {
    fn needs_endpoints(&self) -> bool {
        self.metrics.iter().any(|m| matches!(m.op, First | Last))
    }

    pub(super) fn resolve(
        &mut self,
        q: &Value,
        table: &str,
        snapshot: &Snapshot,
    ) -> Result<Option<Value>> {
        if q["prefer_rollups"] != true {
            return Ok(None);
        }
        let initial = self.interval;
        let budget = q["max_points"].as_i64().ok_or("400 max_points")?;
        let (width, source, reason) = self.resolution(q, table, snapshot, budget)?;
        self.interval = width;
        Ok(Some(
            json!({"max_points":budget,"initial_interval":initial,"bucket_interval":width,
            "rollup_interval":source,"reason":reason}),
        ))
    }

    fn resolution(
        &mut self,
        q: &Value,
        table: &str,
        snapshot: &Snapshot,
        budget: i64,
    ) -> Result<(i64, Option<i64>, &'static str)> {
        let initial = self.interval;
        let fallback = |reason| Ok((initial, None, reason));
        if q["use_rollups"] == false {
            return fallback("rollups_disabled");
        }
        if self.metrics.iter().any(|m| m.op == Sample) {
            return fallback("raw_samples_required");
        }
        let Some(index) = &snapshot.index else {
            return fallback("no_calendar_index");
        };
        if !index.clean(table, self.start, self.end) {
            return fallback("modified_range");
        }
        let grouped = q.get("group_by").is_some() || q.get("filters").is_some();
        let mut dims = vec![];
        let mut widths = vec![];
        if grouped {
            if let Some(keys) = q.get("group_by") {
                let names: Vec<String> =
                    serde_json::from_value(keys.clone()).map_err(|_| "400 group_by")?;
                dims = rollup::dimensions(&names, &self.plan.columns)?;
            }
            filters::filters(self.plan, q.get("filters"), &mut dims, false)?;
            if let Some(g) = &self.plan.grouped {
                widths.extend_from_slice(&g.measures.widths);
            }
        } else {
            if let Some(levels) = &self.plan.summaries {
                widths.extend_from_slice(&levels.widths);
            }
            if let Some((_, _, levels)) = &self.plan.rollup {
                widths.extend_from_slice(levels);
            }
        }
        let retained = index.retained(table, self.start, self.end);
        let mut candidates = BTreeSet::from([initial]);
        let span = self.end - self.start;
        for level in widths {
            // At most eight widths per stream. Include the level itself for
            // order-sensitive float sums, and multiples for mergeable states.
            candidates.insert(level);
            for target in [1 + (span - 1) / budget, initial] {
                let n = 1 + (target - 1) / level;
                for k in [n, n.saturating_add(1)] {
                    if let Some(w) = k.checked_mul(level) {
                        candidates.insert(w);
                    }
                }
            }
        }
        for width in candidates {
            if !retained && width > initial.saturating_mul(4) {
                break;
            }
            self.interval = width;
            if (i128::from(self.lower(self.end - 1)?) - i128::from(self.lower(self.start)?))
                / i128::from(width)
                >= i128::from(budget)
            {
                continue;
            }
            let Some(mut choice) = self.choose(grouped.then_some(&dims)) else {
                continue;
            };
            if grouped
                && let Some(d) = &index.deferred
                && d.table == table
                && d.lo < choice.hi
                && d.hi >= choice.lo
            {
                let phase = self.origin.rem_euclid(choice.width);
                choice.hi = (d.lo - (d.lo - phase).rem_euclid(choice.width)).max(choice.lo);
            }
            if choice.lo >= choice.hi
                || index.retained(table, self.start, choice.lo) && self.start < choice.lo
                || index.retained(table, choice.hi, self.end) && choice.hi < self.end
            {
                continue;
            }
            let prefix = match choice.source {
                Source::Wide if grouped => "#",
                Source::Wide => "@",
                Source::Dimension(_) => "",
            };
            if index.overlaps_stream(
                &format!("{prefix}{table}/{}", choice.width),
                choice.lo,
                choice.hi,
            ) {
                return Ok((
                    width,
                    Some(choice.width),
                    if width == initial {
                        "automatic_compatible"
                    } else if retained {
                        "retained_history"
                    } else {
                        "compatible_rollup"
                    },
                ));
            }
        }
        fallback("no_compatible_coverage")
    }

    pub(super) fn preview(
        &self,
        dims: Option<&[usize]>,
        enabled: bool,
        resolution: Option<Value>,
    ) -> Value {
        let candidate = if enabled { self.choose(dims) } else { None };
        let mask = dims
            .unwrap_or_default()
            .iter()
            .fold(self.mask, |m, &col| m | (1 << col));
        let projected: Vec<_> = self
            .plan
            .columns
            .iter()
            .enumerate()
            .filter(|(col, _)| mask & (1 << col) != 0)
            .map(|(_, (name, _))| name)
            .collect();
        let reason = if self.metrics.iter().any(|m| m.op == Sample) {
            Some("raw_samples_required")
        } else if !enabled {
            Some("disabled_or_modified_range")
        } else if candidate.is_none() {
            Some("no_compatible_complete_bucket")
        } else {
            None
        };
        let mut result = json!({"executed":false,"bucket_interval":self.interval,"projected_columns":projected,
            "candidate_interval":candidate.map(|c|c.width),"raw_reason":reason,
            "retained_ranges":self.retained.len()});
        self.describe(&mut result);
        if let Some(r) = resolution {
            result["resolution"] = r;
        }
        result
    }

    fn choose(&self, dimensions: Option<&[usize]>) -> Option<Choice> {
        if self.fields[0]
            .iter()
            .any(|&id| self.metrics[id].op != Count)
        {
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
                // Every local midnight must coincide with a stored boundary.
                // Float continuations are only valid for a single fixed bucket.
                if self.days.as_ref().is_some_and(|edges| {
                    exact || edges.iter().any(|t| t.rem_euclid(width) != phase)
                }) || (exact && width != self.interval)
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
        if self.needs_endpoints() {
            return best;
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
        order: Order,
        samples: Option<&[u8]>,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        let upper = self.upper(time);
        for &idx in &self.fields[col] {
            let m = &mut self.metrics[idx];
            let state = &mut m.states[slot];
            if matches!(m.op, First | Last) {
                let count = match partial {
                    Partial::Float(s) => s.count,
                    Partial::Integer(s) => s.count,
                };
                if count == 0 {
                    continue;
                }
                let Some(samples) = samples else {
                    // A legacy fragment may contain either winning sample.
                    replay.insert(time);
                    continue;
                };
                let at = if m.op == First { 0 } else { 16 };
                let t = crate::i64v(&samples[at..at + 8]);
                // Sorting distinct dimension tuples loses ingestion order
                // for ties when the query projects away part of the key.
                if matches!(order, Order::Projected) && state.count != 0 && state.time == t {
                    replay.insert(time);
                    continue;
                }
                let kind = self.plan.columns[col].1.as_str();
                let width = match kind {
                    "smallint" => 2,
                    "integer" | "uint32" | "real" => 4,
                    _ => 8,
                };
                let value = segments::value(Some(samples[at + 8..at + 8 + width].to_vec()), kind);
                state.add(m.op, m.float, t, &value, &mut self.bytes)?;
                continue;
            }
            match partial {
                Partial::Float(s) if s.count > 0 => {
                    if matches!(m.op, Sum | Avg) {
                        // Each continuation covers a subset of earlier samples
                        // in this exact bucket. Equal counts prove full coverage.
                        let retained = self.retained.iter().any(|&(a, b)| time <= b && upper > a);
                        if retained {
                            // A zero prior begins a new independent chain. A continuation
                            // replaces that chain's sum without losing earlier chains.
                            if s.prior == 0 {
                                state.prefix = state.float;
                            }
                            state.float = state.prefix + s.sum;
                        } else if matches!(order, Order::FullKey)
                            && state.count != s.prior
                            && s.count <= 256
                            && s.min == s.max
                        {
                            // A constant fragment exposes every non-null input.
                            // Continue the exact sequence of additions, never
                            // add a rounded subtotal. Bound work per fragment.
                            for _ in 0..s.count {
                                state.float += s.min;
                            }
                        } else {
                            if state.count != s.prior {
                                replay.insert(time);
                            }
                            state.float = s.sum;
                        }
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
                                || upper > choice.hi)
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
        Ok(())
    }

    fn wide(
        &mut self,
        decoder: &mut project::Decoder,
        bytes: &[u8],
        deleted: container::Deleted,
        edges: &[u8],
        levels: &Levels,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        self.admit()?;
        let samples = endpoints::Samples::read(edges, bytes, levels.fields.len())?;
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
                    for (i, tick) in project::times(data, n).into_iter().enumerate() {
                        slots.push(
                            if !deleted.has(i) && (choice.lo..choice.hi).contains(&tick) {
                                Some(self.slot(tick)?)
                            } else {
                                None
                            },
                        );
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
                        self.combine(
                            col,
                            pair,
                            &partial,
                            Order::Global,
                            samples.get(i, column - 2),
                            choice,
                            replay,
                        )?;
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
        deleted: container::Deleted,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        self.admit()?;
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
                        deleted.hide(&mut times);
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
                Partial::Integer(Stats {
                    endpoints: Default::default(),
                    count: s.count,
                    prior: 0,
                    sum: s.sum as i128,
                    min: s.min as i128,
                    max: s.max as i128,
                })
            };
            self.combine(col, pair, &value, Order::Global, None, choice, replay)?;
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
                    index.summary_blocks(
                        &dataset.root,
                        &format!("@{table}"),
                        width,
                        lo,
                        hi,
                        self.needs_endpoints(),
                        |data, deleted, edges| {
                            report.summary_blocks += 1;
                            self.wide(
                                &mut decoder,
                                data,
                                deleted,
                                edges,
                                levels,
                                &choice,
                                &mut replay,
                            )
                        },
                    )?;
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
                                Default::default(),
                                &choice,
                                &mut replay,
                            )
                        })?;
                    }
                    if let Some(index) = &snapshot.index {
                        index.blocks(&dataset.root, table, width, lo, hi, |data, deleted, _| {
                            report.summary_blocks += 1;
                            self.dimension(
                                &mut decoder,
                                project::Block::VerifiedContainer(data),
                                col,
                                deleted,
                                &choice,
                                &mut replay,
                            )
                        })?;
                    }
                }
            }
            ranges = report.raw_ranges(self, lo, hi, &replay, false);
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
        if !self.retained.is_empty()
            && snapshot
                .index
                .as_ref()
                .is_some_and(|index| ranges.iter().any(|&(a, b)| index.retained(table, a, b)))
        {
            return Err("409 requested aggregate requires expired raw data".into());
        }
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
                    self.block(
                        &mut decoder,
                        project::Block::Segment(&data),
                        Default::default(),
                        None,
                    )
                })?;
            }
            if let Some(index) = &snapshot.index {
                if paths.is_empty()
                    && report.interval.is_none()
                    && self.reduce_total(index, &dataset.root, table, &mut report)?
                {
                    continue;
                }
                if paths.is_empty()
                    && let Some(parts) = self.partitions(
                        index,
                        table,
                        a,
                        b,
                        |mut q, stats| {
                            let mut decoder = project::Decoder::new().map_err(storage)?;
                            q.scan_raw(index, &dataset.root, table, &mut decoder, 0..1, 1, stats)?;
                            Ok(q)
                        },
                        &mut report,
                    )?
                {
                    for mut part in parts {
                        let offset = self.buckets.len();
                        self.buckets.extend(
                            std::mem::take(&mut part.buckets)
                                .into_iter()
                                .map(|(t, slot)| (t, slot + offset)),
                        );
                        self.append_states(part);
                    }
                    continue;
                }
                report.scan_workers = report.scan_workers.max(1);
                self.scan_raw(
                    index,
                    &dataset.root,
                    table,
                    &mut decoder,
                    0..1,
                    1,
                    &mut report,
                )?;
            }
        }
        (self.start, self.end) = (start, end);
        Ok(report)
    }
}

fn merge<T: Copy + PartialOrd + std::ops::AddAssign>(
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

pub(in crate::engine::datasets) fn read_segment(
    mut source: std::io::Take<File>,
) -> Result<Vec<u8>> {
    if source.limit() > 128 << 20 {
        return Err(storage("oversized dataset segment block"));
    }
    let mut data = Vec::new();
    source.read_to_end(&mut data).map_err(storage)?;
    if source.limit() != 0 {
        return Err(storage("truncated dataset segment block"));
    }
    Ok(data)
}
