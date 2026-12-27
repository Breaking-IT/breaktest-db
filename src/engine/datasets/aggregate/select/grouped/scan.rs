//! Apply filters before decoding measure columns. Cache one bucket lookup
//! per dictionary code, scoped to a single frame and its deletion mask.
use super::*;

/// A short dictionary is local to one block. Accumulate by code before
/// touching the (potentially large) per-query state arrays.
#[derive(Default)]
struct Codes {
    ids: Vec<u8>,
    groups: Vec<(usize, usize, u64)>,
}

impl Codes {
    fn accumulate(&self, q: &mut Query<'_>, col: usize, n: usize, data: &[u8]) -> bool {
        if self.ids.is_empty()
            || !q.plan.required[col]
            || !q.fields[col]
                .iter()
                .all(|&id| matches!(q.metrics[id].op, Count | Sum | Avg))
            || !project::dense_i32(data, n, &q.plan.columns[col].1, &mut q.integers)
        {
            return false;
        }
        // At most 8192 signed i32 values contribute to any subtotal.
        let mut sums = [0i64; 128];
        for (&code, &x) in self.ids.iter().zip(&q.integers) {
            sums[code as usize] += i64::from(x);
        }
        for &idx in &q.fields[col] {
            let m = &mut q.metrics[idx];
            for &(code, slot, count) in &self.groups {
                let state = &mut m.states[slot];
                state.count += count;
                if m.op != Count {
                    state.integer += i128::from(sums[code]);
                }
            }
        }
        true
    }

    fn expand(&self, slots: &mut Vec<usize>) {
        if !slots.is_empty() || self.ids.is_empty() {
            return;
        }
        let mut by_code = [usize::MAX; 128];
        for &(code, slot, _) in &self.groups {
            by_code[code] = slot;
        }
        slots.extend(self.ids.iter().map(|&id| by_code[id as usize]));
    }
}

impl Grouped<'_> {
    pub(super) fn numeric_scan(&self) -> bool {
        let q = &self.query;
        self.dims.len() <= 1
            && q.fields.iter().enumerate().all(|(c, ids)| {
                ids.is_empty()
                    || if c == 0 {
                        ids.iter().all(|&id| q.metrics[id].op == Count)
                    } else {
                        q.integer_measures(c)
                            || (q.plan.columns[c].1 == "double precision"
                                && ids
                                    .iter()
                                    .all(|&id| !matches!(q.metrics[id].op, First | Last | Sample)))
                    }
            })
    }

    pub(super) fn scan_range(
        &mut self,
        index: &container::Index,
        root: &Path,
        table: &str,
        a: i64,
        b: i64,
        parallel: bool,
        report: &mut Report,
    ) -> Result<()> {
        if parallel
            && let Some(parts) = self.query.partitions(
                index,
                table,
                a,
                b,
                |query, stats| {
                    let (start, end) = (query.start, query.end);
                    let mut part = Grouped {
                        query,
                        dims: self.dims.clone(),
                        project: self.project.clone(),
                        filters: self.filters.clone(),
                        profile: None,
                        ordered: vec![],
                        slots: BTreeMap::new(),
                    };
                    part.partition(index, root, table, start, end, stats)?;
                    Ok(part)
                },
                report,
            )?
        {
            debug_assert!(self.ordered.is_empty() && self.slots.is_empty());
            for part in parts {
                let offset = self.ordered.len();
                self.ordered.extend(
                    part.ordered
                        .into_iter()
                        .chain(part.slots)
                        .map(|(key, slot)| (key, slot + offset)),
                );
                self.query.append_states(part.query);
            }
            return Ok(());
        }
        self.partition(index, root, table, a, b, report)
    }

    fn partition(
        &mut self,
        index: &container::Index,
        root: &Path,
        table: &str,
        a: i64,
        b: i64,
        report: &mut Report,
    ) -> Result<()> {
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let width = self.query.fields.len();
        let mask = self
            .filters
            .iter()
            .fold(0, |m, (p, _)| m | (1 << self.project[*p]));
        let mut keep = Vec::new();
        let mut slots = Vec::new();
        let mut selected = Vec::new();
        let mut cache = Vec::new();
        let mut codes = Codes::default();
        index.aggregate_blocks(root, table, a..b, 0..1, 1, |bytes, deleted, lo, hi| {
            memory::admit("/query")?;
            report.raw_blocks += 1;
            let block = || project::Block::VerifiedContainer(bytes);
            keep.clear();
            if mask != 0 {
                decoder.scan(block(), width, mask, |c, n, data| {
                    keep.resize(n, true);
                    if !keep.contains(&true) {
                        return Ok(());
                    }
                    project::filter_bytes(data, &mut keep, |cell| {
                        self.filters
                            .iter()
                            .all(|(p, test)| self.project[*p] != c || test.matches(cell))
                    })
                })?;
                if !keep.contains(&true) {
                    report.pruned_blocks += 1;
                    return Ok(());
                }
            }
            let mut times = vec![];
            slots.clear();
            cache.clear();
            codes.ids.clear();
            codes.groups.clear();
            let covered = !self.dims.is_empty()
                && deleted.is_empty()
                && lo >= a
                && hi < b
                && self.query.lower(lo)? == self.query.lower(hi)?;
            let keys = self
                .dims
                .first()
                .map_or(1, |&c| u64::from(!covered) | (1 << c));
            decoder.scan(block(), width, keys, |c, n, data| {
                if c == 0 {
                    times = project::times(data, n);
                    deleted.hide(&mut times);
                    slots.resize(n, usize::MAX);
                    keep.resize(n, true);
                    for (ok, t) in keep.iter_mut().zip(&times) {
                        *ok &= (a..b).contains(t);
                    }
                    if self.dims.is_empty() {
                        for (i, &t) in times.iter().enumerate() {
                            if keep[i] {
                                slots[i] = self.slot(t, vec![])?.1;
                            }
                        }
                    }
                    return Ok(());
                }
                if covered {
                    if mask == 0
                        && let Some(ids) =
                            project::short_dictionary(data, n, |code, key, count| {
                                let (_, slot) = self.slot(lo, vec![key.map(<[u8]>::to_vec)])?;
                                codes.groups.push((code, slot, count));
                                Ok(())
                            })?
                    {
                        codes.ids.extend_from_slice(ids);
                        return Ok(());
                    }
                    slots.resize(n, usize::MAX);
                    keep.resize(n, true);
                }
                cache.resize(n + 1, (0i64, usize::MAX));
                project::visit_keys(data, n, |i, code, key| {
                    if keep[i] {
                        let t = if covered { lo } else { times[i] };
                        let (lower, slot) = cache[code];
                        if slot == usize::MAX
                            || t < lower
                            || t.abs_diff(lower) >= self.query.interval as u64
                        {
                            cache[code] = self.slot(t, vec![key.map(<[u8]>::to_vec)])?;
                        }
                        slots[i] = cache[code].1;
                    }
                    Ok(())
                })
            })?;
            if codes.ids.is_empty() && !keep.contains(&true) {
                report.pruned_blocks += 1;
                return Ok(());
            }
            let q = &mut self.query;
            if !q.fields[0].is_empty() {
                for &(_, slot, count) in &codes.groups {
                    q.row_count(slot, count);
                }
                for &slot in &slots {
                    if slot != usize::MAX {
                        q.row_count(slot, 1);
                    }
                }
            }
            if q.mask == 1 {
                return Ok(());
            }
            // Filtered extrema often select only a few lanes of each frame.
            // Compact them once for all measures, then reduce consecutive
            // bucket runs with a vectorizable max on contiguous i32 slices.
            selected.clear();
            if self.dims.is_empty() && mask != 0 {
                selected.extend(
                    slots
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &s)| (s != usize::MAX).then_some(i)),
                );
            }
            decoder.scan(block(), width, q.mask & !1, |c, n, data| {
                if codes.accumulate(q, c, n, data) {
                    return Ok(());
                }
                codes.expand(&mut slots);
                let kind = &q.plan.columns[c].1;
                if kind != "double precision" {
                    if !selected.is_empty()
                        && q.fields[c].iter().all(|&idx| q.metrics[idx].op == Max)
                        && project::gather_i32(data, n, kind, &selected, &mut q.integers)
                    {
                        let mut first = 0;
                        while first < selected.len() {
                            let slot = slots[selected[first]];
                            let mut end = first + 1;
                            while end < selected.len() && slots[selected[end]] == slot {
                                end += 1;
                            }
                            let x = *q.integers[first..end].iter().max().unwrap();
                            for &id in &q.fields[c] {
                                let state = &mut q.metrics[id].states[slot];
                                State::number(Max, state.count, &mut state.integer, i128::from(x));
                                state.count += (end - first) as u64;
                            }
                            first = end;
                        }
                        return Ok(());
                    }
                    if q.batch_sum(c, n, data, Some(&slots)) {
                        return Ok(());
                    }
                    return project::visit_integers(data, n, kind, |i, x| {
                        if slots[i] != usize::MAX
                            && let Some(x) = x
                        {
                            q.integer(c, slots[i], x);
                        }
                    });
                }
                project::floats(data, n, &mut q.floats);
                for &idx in &q.fields[c] {
                    let m = &mut q.metrics[idx];
                    for (&slot, &x) in slots.iter().zip(&q.floats) {
                        if slot != usize::MAX && !x.is_nan() {
                            let s = &mut m.states[slot];
                            State::number(m.op, s.count, &mut s.float, x);
                            s.count += 1;
                        }
                    }
                }
                Ok(())
            })
        })
    }
}
