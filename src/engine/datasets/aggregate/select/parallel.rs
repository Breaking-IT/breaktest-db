//! Divide ordered scans only at complete output bucket boundaries. Each worker
//! reads its buckets in storage order, preserving even floating point sums.
//! Use the same process-wide worker permits as other multi-block readers.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
pub(in crate::engine::datasets::aggregate) struct Budget {
    groups: AtomicUsize,
    bytes: AtomicUsize,
}

impl Budget {
    pub(in crate::engine::datasets::aggregate) fn reserve(
        &self,
        bytes: usize,
        width: usize,
    ) -> Result<()> {
        let n = self.groups.fetch_add(1, Ordering::Relaxed) + 1;
        if n > 100_000
            || n * width > MAX_CELLS
            || self.bytes.fetch_add(bytes, Ordering::Relaxed) + bytes > MAX_PAYLOAD
        {
            return Err(LIMIT.into());
        }
        Ok(())
    }
}

impl<'a> Query<'a> {
    pub(super) fn partial(&self, start: i64, end: i64, budget: Arc<Budget>) -> Self {
        Self {
            // Workers assign the same buckets as the merged query. A civil
            // day usually spans two UTC days.
            days: self.days.clone(),
            zone: None,
            retained: vec![],
            conditions: vec![],
            matched: 0,
            plan: self.plan,
            start,
            end,
            interval: self.interval,
            origin: self.origin,
            mask: self.mask,
            use_block_stats: self.use_block_stats,
            columns: vec![],
            columnar: false,
            fields: self.fields.clone(),
            metrics: self
                .metrics
                .iter()
                .map(|m| Metric {
                    samples: None,
                    op: m.op,
                    float: m.float,
                    states: vec![],
                    spread: m.spread,
                })
                .collect(),
            buckets: BTreeMap::new(),
            spans: vec![],
            floats: vec![],
            integers: vec![],
            bytes: 0,
            deadline: self.deadline,
            budget: Some(budget),
        }
    }

    pub(super) fn scan_raw(
        &mut self,
        index: &container::Index,
        root: &Path,
        table: &str,
        decoder: &mut project::Decoder,
        lanes: std::ops::Range<usize>,
        parts: usize,
        report: &mut Report,
    ) -> Result<()> {
        let eligible = self.use_block_stats
            && self
                .metrics
                .iter()
                .all(|m| m.op == Count || (matches!(m.op, Sum | Avg) && !m.float))
            && self.fields[0]
                .iter()
                .all(|&id| self.metrics[id].op == Count)
            && self.lower(self.start)? == self.lower(self.end - 1)?;
        let mask = self.mask;
        let deadline = self.deadline;
        let mut rows = 0;
        let mut sums = [0i128; 64];
        let mut consume = |encoded: &str| {
            let Some(stats) = container::totals::Totals::read(encoded, mask) else {
                return Ok(false);
            };
            admit_block(deadline)?;
            report.stats_blocks += 1;
            rows += stats.rows;
            for (dst, src) in sums.iter_mut().zip(stats.sums) {
                *dst += src;
            }
            Ok(true)
        };
        index.aggregate_blocks(
            root,
            table,
            self.start..self.end,
            lanes,
            parts,
            if eligible { Some(&mut consume) } else { None },
            |block, deleted, lo, hi| {
                report.raw_blocks += 1;
                self.block(decoder, block, deleted, Some((lo, hi)))
            },
        )?;
        if rows > 0 {
            let (_, slot) = self.slot(self.start)?;
            for (ids, sum) in self.fields.iter().zip(sums) {
                for &id in ids {
                    let metric = &mut self.metrics[id];
                    metric.states[slot].count += rows;
                    if matches!(metric.op, Sum | Avg) {
                        metric.states[slot].integer += sum;
                    }
                }
            }
        }
        Ok(())
    }

    /// Integer totals can be reduced exactly across disjoint sets of leaves.
    /// Keep a single snapshot and merge widened states before pending rows.
    pub(super) fn reduce_total(
        &mut self,
        index: &container::Index,
        root: &Path,
        table: &str,
        report: &mut Report,
    ) -> Result<bool> {
        if self
            .metrics
            .iter()
            .any(|m| !(m.op == Count || (matches!(m.op, Sum | Avg) && !m.float)))
            || self.lower(self.start)? != self.lower(self.end - 1)?
        {
            return Ok(false);
        }
        let (_, _, blocks) = index.scan_size(table, self.start, self.end);
        let parts = (blocks / 32).min(8);
        if parts < 2 {
            return Ok(false);
        }
        let budget = Arc::new(Budget::default());
        let results = crate::engine::codec::parallel_stripes(parts, |lane, workers| {
            let mut q = self.partial(self.start, self.end, budget.clone());
            let mut stats = Report::default();
            let mut decoder = project::Decoder::new().map_err(storage)?;
            q.scan_raw(
                index,
                root,
                table,
                &mut decoder,
                lane..lane + 1,
                workers,
                &mut stats,
            )?;
            Ok::<_, String>((q, stats))
        });
        let mut workers = 0;
        for result in results {
            let (part, stats) = result?;
            workers += 1;
            report.raw_blocks += stats.raw_blocks;
            report.stats_blocks += stats.stats_blocks;
            if part.buckets.is_empty() {
                continue;
            }
            let (_, slot) = self.slot(self.start)?;
            for (dst, src) in self.metrics.iter_mut().zip(part.metrics) {
                dst.states[slot].count += src.states[0].count;
                dst.states[slot].integer += src.states[0].integer;
            }
        }
        report.scan_workers = report.scan_workers.max(workers);
        Ok(true)
    }

    /// The caller merges partitions in order before applying pending data.
    /// No sampled, first or last measures may allocate unbudgeted payloads.
    pub(super) fn partitions<T: Send>(
        &self,
        index: &container::Index,
        table: &str,
        a: i64,
        b: i64,
        scan: impl Fn(Query<'a>, &mut Report) -> Result<T> + Sync,
        report: &mut Report,
    ) -> Result<Option<Vec<T>>> {
        if self.days.is_some()
            || report.interval.is_some()
            || self
                .metrics
                .iter()
                .any(|m| matches!(m.op, First | Last | Sample))
        {
            return Ok(None);
        }
        let (lo, hi, blocks) = index.scan_size(table, a, b);
        if hi <= lo || blocks < 64 {
            return Ok(None);
        }
        let first = self.lower(lo)? as i128;
        let step = self.interval as i128;
        let buckets = (self.lower(hi - 1)? as i128 - first) / step + 1;
        let parts = (blocks / 32).min(8).min(buckets as usize);
        if parts < 2 {
            return Ok(None);
        }
        let boundary = |i: usize| (first + buckets * i as i128 / parts as i128 * step) as i64;
        let budget = Arc::new(Budget::default());
        let results = crate::engine::codec::parallel_chunks(parts, 1, |begin, end| {
            if begin == end {
                return Ok::<_, String>(None);
            }
            let start = if begin == 0 { a } else { boundary(begin) };
            let stop = if end == parts { b } else { boundary(end) };
            let mut stats = Report::default();
            let state = scan(self.partial(start, stop, budget.clone()), &mut stats)?;
            Ok(Some((state, stats)))
        });
        let mut out = Vec::new();
        for result in results {
            if let Some((state, stats)) = result? {
                report.raw_blocks += stats.raw_blocks;
                report.stats_blocks += stats.stats_blocks;
                report.pruned_blocks += stats.pruned_blocks;
                out.push(state);
            }
        }
        report.scan_workers = report.scan_workers.max(out.len());
        Ok(Some(out))
    }

    pub(super) fn append_states(&mut self, other: Self) {
        self.bytes += other.bytes;
        for (m, mut src) in self.metrics.iter_mut().zip(other.metrics) {
            if m.states.is_empty() {
                m.states = src.states;
            } else {
                m.states.append(&mut src.states);
            }
        }
    }
}
