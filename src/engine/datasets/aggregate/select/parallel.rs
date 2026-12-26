//! Divide raw scans only at complete output bucket boundaries. Each worker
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
    fn partial(&self, start: i64, end: i64, budget: Arc<Budget>) -> Self {
        Self {
            retained: vec![],
            plan: self.plan,
            start,
            end,
            interval: self.interval,
            origin: self.origin,
            mask: self.mask,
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
            budget: Some(budget),
        }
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
        if report.interval.is_some()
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
