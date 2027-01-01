//! Resolve groups within one block, then stream numeric measures to the
//! resolved slots. Codes never cross blocks, buckets or dictionary versions.
use super::*;
use projected::Numbers;
use std::collections::HashMap;

const SKIP: usize = usize::MAX;

impl Grouped<'_> {
    pub(super) fn numeric_measures(&self) -> bool {
        self.query.fields[0]
            .iter()
            .all(|&id| self.query.metrics[id].op == Count)
            && self
                .query
                .fields
                .iter()
                .enumerate()
                .skip(1)
                .all(|(col, ids)| {
                    ids.is_empty() || Numbers::supports(&self.query.plan.columns[col].1)
                })
    }

    // Mixed selector queries can reuse the same block-local group dictionary
    // and slot vector as numeric reads. Keep other text aggregates on the
    // general path, and never enable numeric-only frame shortcuts for text.
    pub(super) fn mixed_selectors(&self) -> bool {
        self.query.fields[0].is_empty()
            && self
                .query
                .metrics
                .iter()
                .all(|m| matches!(m.op, First | Last))
            && self
                .query
                .fields
                .iter()
                .enumerate()
                .skip(1)
                .all(|(col, ids)| {
                    let kind = self.query.plan.columns[col].1.as_str();
                    ids.is_empty() || kind == "text" || Numbers::supports(kind)
                })
    }

    #[inline]
    fn resolve(
        &mut self,
        t: i64,
        entry: &mut (i64, usize),
        key: impl FnOnce() -> crate::Row,
    ) -> Result<()> {
        if entry.1 == SKIP || t < entry.0 || t.abs_diff(entry.0) >= self.query.interval as u64 {
            *entry = self.slot(t, key())?;
        }
        self.query.row_count(entry.1, 1);
        Ok(())
    }

    pub(super) fn covered(&self, groups: &latest_skip::Groups, lo: i64, hi: i64) -> Result<bool> {
        let bucket = self.query.lower(lo)?;
        Ok(groups.iter().all(|(key, present)| {
            let slot = if self.slots.is_empty() {
                self.ordered
                    .binary_search_by(|((t, k), _)| (*t, k).cmp(&(bucket, key)))
                    .ok()
                    .map(|i| self.ordered[i].1)
            } else {
                self.slots.get(&(bucket, key.clone())).copied()
            };
            let Some(slot) = slot else {
                return false;
            };
            let mut fields = *present;
            while fields != 0 {
                let col = fields.trailing_zeros() as usize;
                fields &= fields - 1;
                let state = &self.query.metrics[self.query.fields[col][0]].states[slot];
                if state.count == 0 || state.time <= hi {
                    return false;
                }
            }
            true
        }))
    }

    pub(super) fn numeric_block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        range: std::ops::Range<i64>,
        selected: &[bool],
        whole: Option<i64>,
        decoded: Option<&(usize, Numbers)>,
        latest: Option<(u128, Option<[u8; 32]>)>,
    ) -> Result<()> {
        let plan = self.query.plan;
        let width = plan.columns.len();
        let mut times = Vec::new();
        let mut slots = Vec::new();
        let dims = self.dims.len();
        let mut codes = Vec::new();
        let mut dictionaries = Vec::new();
        let mut local = None;
        let direct = self.project.len() == 1 && plan.columns[self.project[0]].1 == "text";
        let projection = self.query.projection;
        let keys = if whole.is_some() && dims == 0 {
            crate::engine::scan::Columns::timed()
        } else {
            projection.keys
        };
        decoder.scan(block, width, keys.mask(), |col, n, data| {
            if col == 0 {
                if let Some(t) = whole {
                    if dims == 0 {
                        let (_, slot) = self.slot(t, vec![])?;
                        self.query.row_count(slot, n as u64);
                        slots.resize(n, slot);
                        return Ok(());
                    }
                    // Every timestamp maps to the same bucket and no
                    // measure is order sensitive. Only the keys can vary.
                    times.resize(n, t);
                } else {
                    times = project::times(data, n);
                }
                slots.resize(n, SKIP);
                if direct {
                    return Ok(());
                }
                if self.project.is_empty() {
                    let mut entry = (0, SKIP);
                    for (i, &t) in times.iter().enumerate() {
                        if range.contains(&t) && (selected.is_empty() || selected[i]) {
                            self.resolve(t, &mut entry, Vec::new)?;
                            slots[i] = entry.1;
                        }
                    }
                    return Ok(());
                }
                codes.resize(n * dims, 0u16);
                dictionaries.resize_with(dims, crate::Row::new);
                for (i, &t) in times.iter().enumerate() {
                    if range.contains(&t) && (selected.is_empty() || selected[i]) {
                        slots[i] = 0;
                    }
                }
                return Ok(());
            }
            if direct {
                if let Some(t) = whole
                    && let [key] = project::small_value_set(data, n).as_slice()
                {
                    let (_, slot) = self.slot(t, vec![key.map(<[u8]>::to_vec)])?;
                    self.query.row_count(slot, n as u64);
                    slots.fill(slot);
                    return Ok(());
                }
                // A single text key already has dense codes in the block.
                let mut cache = vec![(0, SKIP); if dims == 0 { 1 } else { n + 1 }];
                return project::visit_keys(data, n, |i, code, key| {
                    let t = times[i];
                    if range.contains(&t)
                        && (selected.is_empty() || selected[i])
                        && self.filters.iter().all(|(_, test)| test.matches(key))
                    {
                        let entry = &mut cache[if dims == 0 { 0 } else { code }];
                        self.resolve(t, entry, || {
                            if dims == 0 {
                                vec![]
                            } else {
                                vec![key.map(<[u8]>::to_vec)]
                            }
                        })?;
                        slots[i] = entry.1;
                    }
                    Ok(())
                });
            }
            let pos = self.project.iter().position(|&i| i == col).unwrap();
            let kind = plan.columns[col].1.as_str();
            let keep = |v: Option<&[u8]>| {
                self.filters.iter().all(|(j, test)| {
                    *j != pos || (pos >= dims && matches!(test, Test::Range(_))) || test.matches(v)
                })
            };
            // Filter-only numeric columns may also be measures. Retain the
            // decoded values so a mixed block needs only one projection.
            if pos >= dims && Numbers::supports(kind) {
                let values = Numbers::decode(kind, data, n)?;
                for (j, test) in &self.filters {
                    if *j == pos
                        && let Test::Range(filter) = test
                    {
                        for (slot, hit) in slots.iter_mut().zip(filter.mask(&values)) {
                            if !hit {
                                *slot = SKIP;
                            }
                        }
                    }
                }
                let width = integer_width(kind);
                let membership = self
                    .filters
                    .iter()
                    .any(|(j, t)| *j == pos && matches!(t, Test::IntegerIn(..)));
                let valid = keep(Some(&[]));
                let null = keep(None);
                for (i, slot) in slots.iter_mut().enumerate() {
                    let matched = match &values {
                        Numbers::Float(xs) if xs[i].is_nan() => null,
                        Numbers::Int(xs) if xs[i] == i128::MIN => null,
                        Numbers::Int(xs) if membership => {
                            keep(Some(&xs[i].to_be_bytes()[16 - width..]))
                        }
                        _ => valid,
                    };
                    if !matched {
                        *slot = SKIP;
                    }
                }
                if !self.query.fields[col].is_empty() {
                    local = Some((col, values));
                }
                return Ok(());
            }
            read_key(
                data,
                kind,
                pos,
                &mut slots,
                &mut codes,
                &mut dictionaries,
                keep,
            )
        })?;
        if !direct && !self.project.is_empty() && (whole.is_none() || dims != 0) {
            let mut lookup = HashMap::<&[u16], (i64, usize)>::new();
            let mut previous = &[][..];
            let mut entry = (0i64, SKIP);
            for (i, &t) in times.iter().enumerate() {
                if slots[i] == SKIP {
                    continue;
                }
                let key = &codes[i * dims..(i + 1) * dims];
                if previous != key {
                    if entry.1 != SKIP {
                        lookup.insert(previous, entry);
                    }
                    previous = key;
                    entry = lookup.get(key).copied().unwrap_or((0, SKIP));
                }
                self.resolve(t, &mut entry, || {
                    key.iter()
                        .zip(&dictionaries)
                        .map(|(&code, dict)| dict[usize::from(code)].clone())
                        .collect()
                })?;
                slots[i] = entry.1;
            }
        }
        // Key and filter columns are complete. No output column needs
        // decoding when every candidate was rejected.
        if slots.iter().all(|&slot| slot == SKIP) {
            return Ok(());
        }
        if let Some((rank, learn)) = latest {
            return self.latest_measures(decoder, block, &times, &slots, rank, learn);
        }
        let mut measures = projection.output.mask() & !1;
        if let Some((col, values)) = decoded.or(local.as_ref())
            && measures & (1 << col) != 0
        {
            self.query.grouped_values(*col, values, &times, &slots)?;
            measures &= !(1 << col);
        }
        if measures == 0 {
            return Ok(());
        }
        decoder.scan(block, width, measures, |col, n, data| {
            if plan.columns[col].1 == "text" {
                return project::visit_bytes(data, n, |i, value| {
                    let slot = slots[i];
                    if slot == SKIP {
                        return Ok(());
                    }
                    let Some(bytes) = value else {
                        return Ok(());
                    };
                    for &id in &self.query.fields[col] {
                        let metric = &mut self.query.metrics[id];
                        let state = &mut metric.states[slot];
                        let t = times[i];
                        if !state.selects(metric.op, t) {
                            continue;
                        }
                        // A repeated tag or address often wins many times in
                        // succession. Only its timestamp needs replacing.
                        if let Payload::Selected(Value::String(old)) = &state.payload
                            && old.as_bytes() == bytes
                        {
                            state.time = t;
                            state.count += 1;
                        } else {
                            let v = segments::value(Some(bytes.to_vec()), "text");
                            state.add(metric.op, false, t, &v, &mut self.query.budget)?;
                        }
                    }
                    Ok(())
                });
            }
            if self.query.batch_sum(col, n, data, Some(&slots)) {
                return Ok(());
            }
            let values = Numbers::decode(&plan.columns[col].1, data, n)?;
            self.query.grouped_values(col, &values, &times, &slots)
        })
    }
    // Resolve every key, but decode only measures that could still improve
    // a group. A missing value does not settle another field in the group.
    fn latest_measures(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        times: &[i64],
        slots: &[usize],
        rank: u128,
        learn: Option<[u8; 32]>,
    ) -> Result<()> {
        let q = &mut self.query;
        let mut mask = q.projection.output.mask() & !1;
        let mut cols = mask;
        while cols != 0 {
            let col = cols.trailing_zeros() as usize;
            cols &= cols - 1;
            let states = &q.metrics[q.fields[col][0]].states;
            if !slots
                .iter()
                .zip(times)
                .any(|(&slot, &t)| slot != SKIP && states[slot].latest_candidate(t, rank))
            {
                mask &= !(1 << col);
            }
        }
        // A column skipped because a newer observation already won is
        // conservatively marked present. Only decoded nulls prove absence.
        let width = self.ordered.len() + self.slots.len();
        let learn = learn.filter(|_| width <= 128 && !slots.contains(&SKIP));
        let mut present = [0u64; 128];
        let mut seen = [false; 128];
        if learn.is_some() {
            for &slot in slots {
                seen[slot] = true;
                present[slot] = (q.projection.output.mask() & !1) & !mask;
            }
        }
        if mask != 0 {
            decoder.scan(block, q.fields.len(), mask, |col, n, data| {
                let states = &mut q.metrics[q.fields[col][0]].states;
                project::visit_cells(data, n, |i, bytes| {
                    let slot = slots[i];
                    if slot == SKIP || bytes.is_none() {
                        return Ok(());
                    }
                    if learn.is_some() {
                        present[slot] |= 1 << col;
                    }
                    let state = &mut states[slot];
                    if state.latest_candidate(times[i], rank) {
                        let v = segments::value(bytes.map(<[u8]>::to_vec), &q.plan.columns[col].1);
                        state.add(Last, false, times[i], &v, &mut q.budget)?;
                        state.integer = rank as i128;
                    }
                    Ok(())
                })
            })?;
        }
        if let Some(hash) = learn {
            let keys = self
                .ordered
                .iter()
                .map(|(k, s)| (k, s))
                .chain(&self.slots)
                .filter_map(|((_, key), &slot)| seen[slot].then_some((key, present[slot])));
            latest_skip::remember(hash, &self.dims, q.projection.output.mask() & !1, keys);
        }
        Ok(())
    }
}

impl State {
    // LAST stores its value in payload, leaving the integer accumulator
    // available for the physical tie breaker. Later rows in a leaf win.
    fn latest_candidate(&self, t: i64, rank: u128) -> bool {
        self.count == 0 || t > self.time || (t == self.time && rank >= self.integer as u128)
    }
}

fn integer_width(kind: &str) -> usize {
    match kind {
        "smallint" => 2,
        "integer" | "uint32" => 4,
        "bigint" | "uint64" => 8,
        _ => 0,
    }
}

fn read_key(
    data: &[u8],
    kind: &str,
    pos: usize,
    slots: &mut [usize],
    codes: &mut [u16],
    dictionaries: &mut [crate::Row],
    keep: impl Fn(Option<&[u8]>) -> bool,
) -> Result<()> {
    let n = slots.len();
    let dims = dictionaries.len();
    // The decoder caps blocks at 8192 rows. Use a u16 per row
    // and key column, in GROUP BY order even for reversed projections.
    if pos >= dims {
        return project::visit_bytes(data, n, |i, key| {
            if !keep(key) {
                slots[i] = SKIP;
            }
            Ok(())
        });
    }
    let dict = &mut dictionaries[pos];
    let size = integer_width(kind);
    if size > 0 {
        // Share a key across integer encodings and keep NULL distinct
        // from every representable signed/unsigned value.
        let mut ids = HashMap::new();
        let mut previous = (i128::MIN, 0u16);
        dict.push(None);
        project::visit_integers(data, n, kind, |i, x| {
            if slots[i] == SKIP {
                return;
            }
            let bytes = x.map(i128::to_be_bytes);
            if !keep(bytes.as_ref().map(|b| &b[16 - size..])) {
                slots[i] = SKIP;
                return;
            }
            if let Some(x) = x {
                if x != previous.0 {
                    let id = *ids.entry(x).or_insert_with(|| {
                        dict.push(Some(x.to_be_bytes()[16 - size..].to_vec()));
                        (dict.len() - 1) as u16
                    });
                    previous = (x, id);
                }
                codes[i * dims + pos] = previous.1;
            }
        })
    } else {
        // Retain a single copy per referenced dictionary entry or run.
        project::visit_keys(data, n, |i, code, key| {
            if slots[i] == SKIP {
                return Ok(());
            }
            if !keep(key) {
                slots[i] = SKIP;
                return Ok(());
            }
            if dict.len() <= code {
                dict.resize(code + 1, None);
            }
            if dict[code].is_none() {
                dict[code] = key.map(<[u8]>::to_vec);
            }
            codes[i * dims + pos] = code as u16;
            Ok(())
        })
    }
}

impl Query<'_> {
    fn grouped_values(
        &mut self,
        col: usize,
        values: &Numbers,
        times: &[i64],
        slots: &[usize],
    ) -> Result<()> {
        // Fused aggregates share one traversal even when group IDs
        // alternate. The slot already includes the bucket and all keys.
        if let Numbers::Float(xs) = values
            && let Some(sum) = self.summary_fields(col)
        {
            use crate::engine::aggregate::{GroupBuffer, Summary};
            let mut groups = GroupBuffer::<usize, Summary<f64>, 128>::new();
            for (&slot, &x) in slots.iter().zip(xs) {
                if slot == SKIP || x.is_nan() {
                    continue;
                }
                let state = groups.get(slot, slot, |old| {
                    if let Some((id, part)) = old {
                        Self::merge_float(&mut self.metrics, &self.fields[col], id, part);
                    }
                    Summary {
                        sum: self.metrics[sum].states[slot].float,
                        ..Default::default()
                    }
                });
                state.push(x);
            }
            groups.finish(|slot, part| {
                Self::merge_float(&mut self.metrics, &self.fields[col], slot, part)
            });
            return Ok(());
        }
        for &id in &self.fields[col] {
            let metric = &mut self.metrics[id];
            if let Some(scale) = metric.scale {
                // Multiply before adding, preserving per-row rounding and order.
                for (i, &slot) in slots.iter().enumerate() {
                    if slot == SKIP {
                        continue;
                    }
                    let x = match values {
                        Numbers::Float(xs) if !xs[i].is_nan() => xs[i],
                        Numbers::Int(xs) if xs[i] != i128::MIN => xs[i] as f64,
                        _ => continue,
                    };
                    let state = &mut metric.states[slot];
                    state.float += x * scale;
                    state.count += 1;
                }
                continue;
            }
            if matches!(metric.op, First | Last) {
                // Buffer only the winning ordinal per hot group. Flush on
                // collisions, preserving input order for equal timestamps.
                match values {
                    Numbers::Int(xs) => grouped_selector(
                        metric,
                        times,
                        slots,
                        xs,
                        |x| x != i128::MIN,
                        |x| {
                            if x < 0 {
                                Value::from(x as i64)
                            } else {
                                Value::from(x as u64)
                            }
                        },
                    ),
                    Numbers::Float(xs) => {
                        grouped_selector(metric, times, slots, xs, |x| !x.is_nan(), Value::from)
                    }
                }
                continue;
            }
            match values {
                Numbers::Float(xs) => {
                    for (i, (&slot, &x)) in slots.iter().zip(xs).enumerate() {
                        if slot == SKIP || x.is_nan() {
                            continue;
                        }
                        let state = &mut metric.states[slot];
                        if metric.op.raw() {
                            state.observe_float(metric.op, times[i], x, &mut self.budget)?;
                        } else {
                            State::number(metric.op, state.count, &mut state.float, x);
                            state.count += 1;
                        }
                    }
                }
                Numbers::Int(xs) => {
                    for (i, (&slot, &x)) in slots.iter().zip(xs).enumerate() {
                        if slot == SKIP || x == i128::MIN {
                            continue;
                        }
                        let state = &mut metric.states[slot];
                        if metric.op.raw() {
                            state.observe_int(metric.op, times[i], x, &mut self.budget)?;
                        } else {
                            State::number(metric.op, state.count, &mut state.integer, x);
                            state.count += 1;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn grouped_selector<T: Copy>(
    metric: &mut Metric,
    times: &[i64],
    slots: &[usize],
    xs: &[T],
    present: impl Fn(T) -> bool,
    materialize: impl Fn(T) -> Value,
) {
    use crate::engine::aggregate::GroupBuffer;
    let mut winners = GroupBuffer::<usize, usize, 128>::new();
    let mut commit = |slot: usize, i: usize| {
        let state = &mut metric.states[slot];
        if state.selects(metric.op, times[i]) {
            state.time = times[i];
            state.payload = Payload::Selected(materialize(xs[i]));
            // Selectors only distinguish empty from nonempty groups.
            state.count = 1;
        }
    };
    for (i, &slot) in slots.iter().enumerate() {
        if slot == SKIP || !present(xs[i]) {
            continue;
        }
        let best = winners.get(slot, slot, |old| {
            if let Some((prev, index)) = old {
                commit(prev, index);
            }
            i
        });
        if (times[i] < times[*best]) == (metric.op == First) {
            *best = i;
        }
    }
    winners.finish(commit);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_collisions_preserve_order_across_blocks() {
        for (op, expected) in [(First, 10), (Last, 40)] {
            let mut metric = Metric {
                selector_time: false,
                op,
                float: false,
                states: (0..129).map(|_| State::default()).collect(),
                shared: None,
                spread: None,
                scale: None,
            };
            for xs in [[10, 20, 30], [40, 50, -1]] {
                grouped_selector(
                    &mut metric,
                    &[5, 6, 5],
                    &[0, 128, 0],
                    &xs,
                    |x| x >= 0,
                    Value::from,
                );
            }
            assert_eq!(metric.states[0].result(op, false).unwrap(), json!(expected));
            assert_eq!(metric.states[128].time, 6);
            assert_eq!(metric.states[1].count, 0);
        }
    }
}
