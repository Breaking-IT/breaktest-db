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
        if self.ids.is_empty() || !q.plan.required[col] {
            return false;
        }
        // Every code reported in groups appears at least once. Reduce
        // locally before updating a (possibly already populated) bucket.
        if let [id] = q.fields[col][..]
            && matches!(q.metrics[id].op, Min | Max)
            && project::dense_i32(data, n, &q.plan.columns[col].1, &mut q.integers)
        {
            let m = &mut q.metrics[id];
            let mut extrema = [if m.op == Min { i32::MAX } else { i32::MIN }; 128];
            for (&code, &x) in self.ids.iter().zip(&q.integers) {
                let v = &mut extrema[code as usize];
                *v = if m.op == Min { x.min(*v) } else { x.max(*v) };
            }
            for &(code, slot, count) in &self.groups {
                let state = &mut m.states[slot];
                State::number(
                    m.op,
                    state.count,
                    &mut state.integer,
                    i128::from(extrema[code]),
                );
                state.count += count;
            }
            return true;
        }
        if !q.fields[col]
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
        q.fields.iter().enumerate().all(|(c, ids)| {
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
        spans: &[(i64, i64)],
        parallel: bool,
        report: &mut Report,
    ) -> Result<()> {
        let a = spans[0].0;
        let b = spans.last().unwrap().1;
        report.scan_workers = report.scan_workers.max(1);
        // Only replace complete buckets. Partial edges sharing summary
        // states must accumulate directly into the original slots.
        let replay = report.interval.is_some();
        let whole = !replay
            || spans.iter().all(|&(lo, hi)| {
                (lo == self.query.start || self.query.lower(lo) == Ok(lo))
                    && (hi == self.query.end || self.query.lower(hi) == Ok(hi))
            });
        if parallel
            && !replay
            && spans.len() == 1
            && self.query.lower(a)? == self.query.lower(b - 1)?
            && self
                .query
                .metrics
                .iter()
                .all(|m| m.op == Count || (!m.float && matches!(m.op, Sum | Avg | Min | Max)))
            && self.reduce_groups(index, root, table, a, b, report)?
        {
            return Ok(());
        }
        let mut stats = Report::default();
        if parallel
            && whole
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
                    part.partition(index, root, table, start, end, spans, None, stats)?;
                    Ok(part)
                },
                &mut stats,
            )?
        {
            report.scan_workers = report.scan_workers.max(stats.scan_workers);
            report.raw_blocks += stats.raw_blocks;
            report.pruned_blocks += stats.pruned_blocks;
            for mut part in parts {
                if replay {
                    for ((time, key), src) in part.ordered.into_iter().chain(part.slots) {
                        let dst = self.slot(time.max(self.query.start), key)?.1;
                        for (m, other) in self.query.metrics.iter_mut().zip(&mut part.query.metrics)
                        {
                            m.states[dst] = std::mem::take(&mut other.states[src]);
                        }
                    }
                    continue;
                }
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
        self.partition(index, root, table, a, b, spans, None, report)
    }

    // One output bucket cannot be split by time. Integer states can be
    // merged exactly by key after scanning disjoint pages of the same snapshot.
    fn reduce_groups(
        &mut self,
        index: &container::Index,
        root: &Path,
        table: &str,
        a: i64,
        b: i64,
        report: &mut Report,
    ) -> Result<bool> {
        let (_, _, blocks) = index.scan_size(table, a, b);
        let parts = (blocks / 32).min(8);
        if parts < 2 {
            return Ok(false);
        }
        let budget = Arc::new(parallel::Budget::default());
        let results = crate::engine::codec::parallel_stripes(parts, |lane, workers| {
            let mut stats = Report::default();
            let mut part = Grouped {
                query: self.query.partial(a, b, budget.clone()),
                dims: self.dims.clone(),
                project: self.project.clone(),
                filters: self.filters.clone(),
                profile: None,
                ordered: vec![],
                slots: BTreeMap::new(),
            };
            part.partition(
                index,
                root,
                table,
                a,
                b,
                &[(a, b)],
                Some((lane, workers)),
                &mut stats,
            )?;
            Ok::<_, String>((part, stats))
        });
        // Duplicate keys across workers can exhaust the shared budget even
        // when the final answer fits. Retry serially before publishing any state.
        let mut retry = false;
        for result in &results {
            if let Err(error) = result {
                if error != LIMIT {
                    return Err(error.clone());
                }
                retry = true;
            }
        }
        if retry {
            return Ok(false);
        }
        report.scan_workers = report.scan_workers.max(results.len());
        for result in results {
            let (part, stats) = result?;
            report.raw_blocks += stats.raw_blocks;
            report.pruned_blocks += stats.pruned_blocks;
            for ((_, key), src) in part.ordered.into_iter().chain(part.slots) {
                let dst = self.slot(a, key)?.1;
                for (metric, other) in self.query.metrics.iter_mut().zip(&part.query.metrics) {
                    let state = &mut metric.states[dst];
                    let partial = &other.states[src];
                    if partial.count != 0 {
                        State::number(metric.op, state.count, &mut state.integer, partial.integer);
                        state.count += partial.count;
                    }
                }
            }
        }
        Ok(true)
    }

    fn partition(
        &mut self,
        index: &container::Index,
        root: &Path,
        table: &str,
        a: i64,
        b: i64,
        spans: &[(i64, i64)],
        stripe: Option<(usize, usize)>,
        report: &mut Report,
    ) -> Result<()> {
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let width = self.query.fields.len();
        let mask = self
            .filters
            .iter()
            .fold(0, |m, (p, _)| m | (1 << self.project[*p]));
        let mut keep = Vec::new();
        let mut series = filters::SeriesIndex::default();
        let mut slots = Vec::new();
        let mut selected = Vec::new();
        let mut cache = Vec::new();
        let mut codes = Codes::default();
        let template = self.key_template();
        let dynamic: Vec<_> = self
            .dims
            .iter()
            .enumerate()
            .filter_map(|(pos, &col)| template[pos].is_none().then_some((pos, col)))
            .collect();
        let mut tuples = Vec::new();
        let mut first_ids = Vec::new();
        let mut first_keys = crate::Row::new();
        let mut pair_slots = Vec::new();
        // One fully covered bucket per worker. Slot ids are local to this
        // reduction and remain stable as new grouping keys are inserted.
        let mut bucket = None;
        let mut layouts = std::collections::HashMap::<([u8; 32], usize), Box<[u32]>>::new();
        let sparse_integer = dynamic.is_empty()
            && self.filters.len() == 1
            && self
                .query
                .fields
                .iter()
                .enumerate()
                .skip(1)
                .all(|(c, ids)| ids.is_empty() || self.query.integer_measures(c));
        let visit = |block: project::Block<'_>,
                     deleted: container::Deleted<'_>,
                     lo: i64,
                     hi: i64| {
            self.query.admit()?;
            report.raw_blocks += 1;
            keep.clear();
            selected.clear();
            if mask != 0 {
                decoder.scan_frames(block, width, mask, |c, n, data, digest, _| {
                    keep.resize(n, true);
                    if !keep.contains(&true) {
                        return Ok(());
                    }
                    if let [(_, test)] = self.filters.as_ref()
                        && self.query.plan.columns[c].1 == "text"
                    {
                        series.filter(c, data, digest, &mut keep, test)?;
                        if sparse_integer && let Some(rows) = series.positions(c, n, digest) {
                            selected.extend(rows.iter().map(|&i| i as usize));
                        }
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
            let covered = (!dynamic.is_empty() || mask != 0)
                && deleted.is_empty()
                && lo >= a
                && hi < b
                && spans
                    .get(spans.partition_point(|&(_, end)| end <= lo))
                    .is_some_and(|&(start, end)| start <= lo && hi < end)
                && self.query.lower(lo)? == self.query.lower(hi)?;
            let keys = dynamic
                .iter()
                .fold(u64::from(!covered), |m, &(_, c)| m | (1 << c));
            let last = dynamic.iter().map(|&(_, c)| c).max();
            // With fixed grouping keys and a nonempty filter result, a
            // verified, fully covered block has one known output slot.
            if covered && dynamic.is_empty() {
                let (_, slot) = self.slot(lo, template.clone())?;
                // A fixed bucket and sparse series postings need no
                // per-row slot array. Still validate nullable or wide
                // encodings through the normal integer visitor.
                if !selected.is_empty() {
                    let q = &mut self.query;
                    if !q.fields[0].is_empty() {
                        q.row_count(slot, selected.len() as u64);
                    }
                    return decoder.scan(block, width, q.mask & !1, |c, n, data| {
                        let kind = &q.plan.columns[c].1;
                        if project::gather_i32(data, n, kind, &selected, &mut q.integers) {
                            for j in 0..selected.len() {
                                q.integer(c, slot, i128::from(q.integers[j]));
                            }
                            return Ok(());
                        }
                        project::visit_integers(data, n, kind, |i, x| {
                            if keep[i]
                                && let Some(v) = x
                            {
                                q.integer(c, slot, v);
                            }
                        })
                    });
                }
                slots.extend(keep.iter().map(|&hit| if hit { slot } else { usize::MAX }));
            }
            tuples.clear();
            first_ids.clear();
            decoder.scan_frames(block, width, keys, |c, n, data, digest, _| {
                if c == 0 {
                    times = project::times(data, n);
                    deleted.hide(&mut times);
                    slots.resize(n, usize::MAX);
                    keep.resize(n, true);
                    let mut span = 0;
                    for (ok, &t) in keep.iter_mut().zip(&times) {
                        if !*ok || !(a..b).contains(&t) {
                            *ok = false;
                            continue;
                        }
                        if !(spans[span].0..spans[span].1).contains(&t) {
                            span = spans.partition_point(|&(_, end)| end <= t);
                            *ok = spans[span].0 <= t;
                        }
                    }
                    if dynamic.is_empty() {
                        let mut cached = None;
                        for (i, &t) in times.iter().enumerate() {
                            if keep[i] {
                                let (lower, slot) = match cached {
                                    Some((lower, slot))
                                        if t >= lower && t < self.query.upper(lower) =>
                                    {
                                        (lower, slot)
                                    }
                                    _ => self.slot(t, template.clone())?,
                                };
                                cached = Some((lower, slot));
                                slots[i] = slot;
                            }
                        }
                    }
                    return Ok(());
                }
                let reuse = covered
                    && self.dims.len() == 1
                    && mask == 0
                    && n >= 256
                    && self.query.plan.columns[c].1 == "text";
                if reuse {
                    let time = self.query.lower(lo)?;
                    if bucket != Some(time) {
                        layouts.clear();
                        bucket = Some(time);
                    }
                    if let Some(ids) = layouts.get(&(digest.try_into().unwrap(), n)) {
                        slots.extend(ids.iter().map(|&id| id as usize));
                        keep.resize(n, true);
                        return Ok(());
                    }
                }
                if covered {
                    if self.dims.len() == 1
                        && mask == 0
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
                let pos = dynamic.iter().find(|&&(_, col)| col == c).unwrap().0;
                // Two short dictionaries in one bucket need at most 128²
                // slots. Copy keys only once per observed combination, in
                // query order even when the file stores the columns reversed.
                if covered && mask == 0 && self.dims.len() == 2 {
                    if Some(c) != last {
                        if let Some((dict, ids)) = project::byte_dictionary(data, n) {
                            first_ids.extend_from_slice(ids);
                            first_keys.clear();
                            first_keys.extend(dict.into_iter().map(|k| k.map(<[u8]>::to_vec)));
                            return Ok(());
                        }
                    } else if !first_ids.is_empty() {
                        if let Some((dict, ids)) = project::byte_dictionary(data, n) {
                            let width = dict.len();
                            let pairs = first_keys.len() * width;
                            let mut resolve = |key: usize| -> Result<usize> {
                                let mut tuple = template.clone();
                                tuple[1 - pos] = first_keys[key / width].clone();
                                tuple[pos] = dict[key % width].map(<[u8]>::to_vec);
                                Ok(self.slot(lo, tuple)?.1)
                            };
                            let keys = first_ids
                                .iter()
                                .zip(ids)
                                .map(|(&a, &b)| a as usize * width + b as usize);
                            if pairs <= 128 {
                                // Reuse the local integer reducers for a composite
                                // code. Unsupported measures expand it on demand.
                                slots.clear();
                                let mut counts = [0u64; 128];
                                codes.ids.extend(keys.map(|key| {
                                    counts[key] += 1;
                                    key as u8
                                }));
                                for (key, &n) in counts[..pairs].iter().enumerate() {
                                    if n != 0 {
                                        codes.groups.push((key, resolve(key)?, n));
                                    }
                                }
                            } else {
                                pair_slots.clear();
                                pair_slots.resize(pairs, usize::MAX);
                                for (key, dst) in keys.zip(&mut slots) {
                                    let slot = &mut pair_slots[key];
                                    if *slot == usize::MAX {
                                        *slot = resolve(key)?;
                                    }
                                    *dst = *slot;
                                }
                            }
                            return Ok(());
                        }
                        // The second column used a different codec.
                        tuples.extend(first_ids.iter().map(|&code| {
                            let mut tuple = template.clone();
                            tuple[1 - pos] = first_keys[code as usize].clone();
                            tuple
                        }));
                    }
                }
                if dynamic.len() > 1 {
                    if tuples.is_empty() {
                        tuples
                            .extend(keep.iter().filter(|&&hit| hit).map(|_| template.clone()));
                    }
                    let mut rows = tuples.iter_mut();
                    project::visit_bytes(data, n, |i, key| {
                        if keep[i] {
                            rows.next().unwrap()[pos] = key.map(<[u8]>::to_vec);
                        }
                        Ok(())
                    })?;
                    if Some(c) == last {
                        let mut rows = tuples.drain(..);
                        for (i, &hit) in keep.iter().enumerate() {
                            if hit {
                                let t = if covered { lo } else { times[i] };
                                slots[i] = self.slot(t, rows.next().unwrap())?.1;
                            }
                        }
                    }
                    return Ok(());
                }
                cache.resize(n + 1, (0i64, usize::MAX));
                project::visit_keys(data, n, |i, code, key| {
                    if keep[i] {
                        let t = if covered { lo } else { times[i] };
                        let (lower, slot) = cache[code];
                        if slot == usize::MAX || t < lower || t >= self.query.upper(lower) {
                            let mut tuple = template.clone();
                            tuple[pos] = key.map(<[u8]>::to_vec);
                            cache[code] = self.slot(t, tuple)?;
                        }
                        slots[i] = cache[code].1;
                    }
                    Ok(())
                })?;
                // At most eight 8K-row layouts (256 KiB). Never cache
                // filtered rows, partial buckets or deletion masks.
                if reuse && layouts.len() < 8 {
                    layouts.insert(
                        (digest.try_into().unwrap(), n),
                        slots.iter().map(|&s| s as u32).collect(),
                    );
                }
                Ok(())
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
            if dynamic.is_empty() && mask != 0 {
                selected.extend(
                    slots
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &s)| (s != usize::MAX).then_some(i)),
                );
            }
            decoder.scan(block, width, q.mask & !1, |c, n, data| {
                if codes.accumulate(q, c, n, data) {
                    return Ok(());
                }
                codes.expand(&mut slots);
                let kind = &q.plan.columns[c].1;
                if kind != "double precision" {
                    if !selected.is_empty()
                        && q.fields[c]
                            .iter()
                            .all(|&idx| matches!(q.metrics[idx].op, Min | Max))
                        && project::gather_i32(data, n, kind, &selected, &mut q.integers)
                    {
                        let mut first = 0;
                        while first < selected.len() {
                            let slot = slots[selected[first]];
                            let mut end = first + 1;
                            while end < selected.len() && slots[selected[end]] == slot {
                                end += 1;
                            }
                            let xs = &q.integers[first..end];
                            for &id in &q.fields[c] {
                                let m = &mut q.metrics[id];
                                let x = if m.op == Min {
                                    xs.iter().min()
                                } else {
                                    xs.iter().max()
                                }
                                .unwrap();
                                let state = &mut m.states[slot];
                                State::number(
                                    m.op,
                                    state.count,
                                    &mut state.integer,
                                    i128::from(*x),
                                );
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
        };
        if let Some((lane, workers)) = stripe {
            index.aggregate_blocks(root, table, a..b, lane..lane + 1, workers, None, visit)
        } else {
            index.replay_blocks(root, table, a..b, spans, visit)
        }
    }
}
