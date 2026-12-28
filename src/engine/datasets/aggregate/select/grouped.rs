//! Dimension-aware aggregates. Raw blocks, summary fragments and pending
//! batches share the same slots. Keys preserve field boundaries and nulls.
use super::*;
mod histogram;
mod scan;

use crate::engine::datasets::filters::{Test, filters};
struct Grouped<'a> {
    query: Query<'a>,
    dims: Vec<usize>,
    project: Vec<usize>,
    filters: Arc<[(usize, Test)]>,
    profile: Option<Timings>,
    ordered: Vec<((i64, crate::Row), usize)>,
    slots: BTreeMap<(i64, crate::Row), usize>,
}

impl Query<'_> {
    pub(in crate::engine::datasets::aggregate) fn grouped(
        mut self,
        dataset: &Dataset,
        table: &str,
        snapshot: &Snapshot,
        names: Vec<String>,
        conditions: Option<&Value>,
        use_rollups: bool,
        plan_only: bool,
        resolution: Option<Value>,
        explain: bool,
        profile: Option<Timings>,
        mut wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let dims = if names.is_empty() {
            vec![]
        } else {
            rollup::dimensions(&names, &self.plan.columns)?
        };
        let mut project = dims.clone();
        let filters = filters(self.plan, conditions, &mut project, false)?;
        for (col, _) in &self.conditions {
            self.mask |= 1 << col;
        }
        if names.iter().any(|n| self.columns.contains(n)) {
            return Err("400 ambiguous group label".into());
        }
        self.columns.splice(1..1, names);
        if plan_only {
            return finish_response(
                json!({"columns":self.columns,"plan":self.preview(Some(&project),use_rollups,resolution)}),
                None,
                None,
                wire,
            );
        }
        let mut grouped = Grouped {
            query: self,
            dims,
            project,
            filters: filters.into(),
            profile,
            ordered: Vec::new(),
            slots: BTreeMap::new(),
        };
        let mut report = Report::default();
        let reading = grouped.profile.as_ref().map(|_| Instant::now());
        grouped.read(dataset, table, snapshot, use_rollups, &mut report)?;
        let mut profile = grouped.profile.take();
        let finishing = reading.map(|t| {
            profile.as_mut().unwrap().read_us = t.elapsed().as_micros();
            Instant::now()
        });
        let mut result = json!({"columns":grouped.query.columns});
        if explain {
            result["plan"] = json!(report);
            result["plan"]["bucket_interval"] = json!(grouped.query.interval);
            grouped.query.describe(&mut result["plan"]);
            if let Some(r) = resolution {
                result["plan"]["resolution"] = r;
            }
            if !grouped.query.conditions.is_empty() {
                result["plan"]["conditional_predicates"] = json!(grouped.query.conditions.len());
                result["plan"]["conditional_distributions"] = json!(
                    grouped
                        .query
                        .metrics
                        .iter()
                        .filter(|m| matches!(
                            m.samples.as_deref(),
                            Some(samples::Samples::Conditional {
                                percentile: Some(_),
                                ..
                            })
                        ))
                        .count()
                );
            }
        }
        grouped.finish(&mut result, wire.as_deref_mut())?;
        finish_response(result, profile, finishing, wire)
    }
}

impl Grouped<'_> {
    fn slot(&mut self, t: i64, key: crate::Row) -> Result<(i64, usize)> {
        let bucket = self.query.lower(t)?;
        let next = self.ordered.len() + self.slots.len();
        let pair = (bucket, key);
        // A flush emits sorted (time, dimensions) runs. Adjacent runs can
        // overlap in their final bucket. Bound the cost of inserting missing
        // keys there and switch once to the tree on deeper disorder.
        let mut position = next;
        if self.slots.is_empty()
            && let Some((last, slot)) = self.ordered.last()
        {
            if last == &pair {
                return Ok((bucket, *slot));
            }
            if last > &pair {
                match self.ordered.binary_search_by(|(key, _)| key.cmp(&pair)) {
                    Ok(i) => return Ok((bucket, self.ordered[i].1)),
                    Err(i) if next - i <= 64 => position = i,
                    Err(_) => self.slots = std::mem::take(&mut self.ordered).into_iter().collect(),
                }
            }
        }
        let key_bytes = |key: &crate::Row| key.iter().flatten().map(Vec::len).sum::<usize>();
        let bytes = if self.slots.is_empty() {
            let bytes = key_bytes(&pair.1);
            self.ordered.insert(position, (pair, next));
            bytes
        } else {
            match self.slots.entry(pair) {
                std::collections::btree_map::Entry::Occupied(e) => return Ok((bucket, *e.get())),
                std::collections::btree_map::Entry::Vacant(e) => {
                    let bytes = key_bytes(&e.key().1);
                    e.insert(next);
                    bytes
                }
            }
        };
        if let Some(budget) = &self.query.budget {
            budget.reserve(bytes, self.query.metrics.len() + self.dims.len())?;
        }
        self.query.bytes += bytes;
        if next >= 100_000
            || (next + 1) * (self.query.metrics.len() + self.dims.len()) > MAX_CELLS
            || self.query.bytes > MAX_PAYLOAD
        {
            return Err(LIMIT.into());
        }
        for m in &mut self.query.metrics {
            m.states.push(State::default());
        }
        Ok((bucket, next))
    }

    fn raw(&mut self, row: &Row) -> Result<()> {
        let t = row[0].as_i64().ok_or("503 invalid time")?;
        if !(self.query.start..self.query.end).contains(&t) {
            return Ok(());
        }
        for (pos, test) in self.filters.iter() {
            let col = self.project[*pos];
            let value = segments::cell(&row[col], &self.query.plan.columns[col].1)?;
            if !test.matches(value.as_deref()) {
                return Ok(());
            }
        }
        let key = self
            .dims
            .iter()
            .map(|&i| segments::cell(&row[i], &self.query.plan.columns[i].1))
            .collect::<Result<_>>()?;
        let (_, slot) = self.slot(t, key)?;
        self.query.matched = 0;
        for (bit, (col, test)) in self.query.conditions.iter().enumerate() {
            let v = segments::cell(&row[*col], &self.query.plan.columns[*col].1)?;
            if test.matches(v.as_deref()) {
                self.query.matched |= 1u64 << bit;
            }
        }
        for (i, v) in row.iter().enumerate() {
            self.query.value(i, slot, t, v)?;
        }
        Ok(())
    }

    // Equality predicates have already checked these bytes on every selected
    // row. Keep the output positions, but omit the fixed columns from key reads.
    fn key_template(&self) -> crate::Row {
        let mut key = vec![None; self.dims.len()];
        for (pos, test) in self.filters.iter() {
            if *pos < key.len() {
                match test {
                    Test::Eq(text) => key[*pos] = Some(text.as_bytes().to_vec()),
                    Test::List(set, true) if set.len() == 1 => {
                        key[*pos] = set.iter().next().cloned()
                    }
                    _ => {}
                }
            }
        }
        key
    }

    fn summary(
        &mut self,
        decoder: &mut project::Decoder,
        bytes: &[u8],
        edges: &[u8],
        deleted: container::Deleted,
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        self.query.admit()?;
        let grouped = self.query.plan.grouped.as_ref().unwrap();
        let offset = 2 + grouped.dimensions.len();
        let mut mask = 3u64;
        let mut mapping = vec![None; offset];
        for (pos, c) in self.project.iter().enumerate() {
            let col = 2 + grouped.dimensions.iter().position(|v| v == c).unwrap();
            mapping[col] = Some(pos);
            mask |= 1 << col;
        }
        for (i, &(c, _)) in grouped.measures.fields.iter().enumerate() {
            if !self.query.fields[c].is_empty() {
                mask |= 1 << (offset + i);
            }
        }
        let block = project::Block::VerifiedContainer(bytes);
        let width = offset + grouped.measures.fields.len();
        // Different tuples in one summary frame are sorted, not in raw
        // order. Only continue sums when each output key fixes a full tuple.
        let ordered_group = grouped.dimensions.iter().all(|col| {
            self.dims.contains(col)
                || self
                    .filters
                    .iter()
                    .any(|(pos, test)| self.project[*pos] == *col && matches!(test, Test::Eq(_)))
        });
        let mut merge = Duration::ZERO;
        let scan = self.profile.as_ref().map(|_| Instant::now());
        // Probe predicate columns first. Empty blocks need no timestamps,
        // counts, grouping keys or measure frames. Hidden predicates need
        // no second projection.
        let mut keep = Vec::new();
        let template = self.key_template();
        if !self.filters.is_empty() {
            let mut predicates = 0;
            for (col, &pos) in mapping.iter().enumerate() {
                if let Some(pos) = pos {
                    if self.filters.iter().any(|(i, _)| *i == pos) {
                        predicates |= 1u64 << col;
                    }
                    if pos >= self.dims.len() || template[pos].is_some() {
                        mask &= !(1u64 << col);
                    }
                }
            }
            decoder.scan(block, width, predicates, |col, n, data| {
                let processing = scan.map(|_| Instant::now());
                keep.resize(n, true);
                let pos = mapping[col].unwrap();
                for (_, test) in self.filters.iter().filter(|(i, _)| *i == pos) {
                    project::filter_bytes(data, &mut keep, |v| test.matches(v))?;
                }
                if let Some(t) = processing {
                    merge += t.elapsed();
                }
                Ok(())
            })?;
        }
        let mut ticks = vec![];
        let mut counts = vec![];
        let mut keys = vec![];
        let mut slots = vec![];
        if keep.is_empty() || keep.contains(&true) {
            let samples = endpoints::Samples::read(edges, bytes, grouped.measures.fields.len())?;
            let last_key = (2..offset)
                .rfind(|col| mask & (1u64 << col) != 0)
                .unwrap_or(1);
            decoder.scan(block, width, mask, |col, n, data| {
                let processing = scan.map(|_| Instant::now());
                let result = (|| {
                    if col == 0 {
                        ticks = project::times(data, n);
                        deleted.hide(&mut ticks);
                        keep.resize(n, true);
                        slots.resize(n, None);
                        for (hit, &t) in keep.iter_mut().zip(&ticks) {
                            *hit &= (choice.lo..choice.hi).contains(&t);
                            if *hit {
                                keys.push(template.clone());
                            }
                        }
                        return Ok(());
                    }
                    if col == 1 {
                        counts.reserve(keys.len());
                        project::visit_bytes(data, n, |i, cell| {
                            let count = crate::i64v(cell.ok_or("503 missing grouped count")?);
                            if count <= 0 {
                                return Err(storage("invalid grouped count"));
                            }
                            if keep[i] {
                                counts.push(count as u64);
                            }
                            Ok(())
                        })?;
                    } else if col < offset {
                        let pos = mapping[col].unwrap();
                        let mut selected = keys.iter_mut();
                        project::visit_bytes(data, n, |i, v| {
                            if keep[i] {
                                selected.next().unwrap()[pos] = v.map(<[u8]>::to_vec);
                            }
                            Ok(())
                        })?;
                    }
                    if col < offset {
                        if col == last_key {
                            let mut rows = keys.drain(..).zip(counts.drain(..));
                            for (i, &t) in ticks.iter().enumerate() {
                                if keep[i] {
                                    let (key, count) = rows.next().unwrap();
                                    let pair = self.slot(t, key)?;
                                    self.query.row_count(pair.1, count);
                                    slots[i] = Some(pair);
                                }
                            }
                        }
                        return Ok(());
                    }
                    let (c, kind) = grouped.measures.fields[col - offset];
                    project::visit_bytes(data, n, |i, v| {
                        if let Some(pair) = slots[i] {
                            let partial = kind.decode(v.ok_or("503 missing grouped state")?)?;
                            self.query.combine(
                                c,
                                pair,
                                &partial,
                                if ordered_group {
                                    Order::FullKey
                                } else {
                                    Order::Projected
                                },
                                samples.get(i, col - offset),
                                choice,
                                replay,
                            )?;
                        }
                        Ok(())
                    })
                })();
                if let Some(t) = processing {
                    merge += t.elapsed();
                }
                result
            })?;
        }
        if let Some(t) = scan {
            let elapsed = t.elapsed();
            let p = self.profile.as_mut().unwrap();
            p.summary_merge_us += merge.as_micros();
            p.summary_decode_us += (elapsed - merge).as_micros();
        }
        Ok(())
    }

    fn read(
        &mut self,
        dataset: &Dataset,
        table: &str,
        snapshot: &Snapshot,
        use_rollups: bool,
        report: &mut Report,
    ) -> Result<()> {
        let q = &self.query;
        let (start, end, plan) = (q.start, q.end, q.plan);
        let mut ranges = vec![(start, end)];
        let sparse = snapshot.paths.is_empty() && self.numeric_scan();
        let mut decoder = project::Decoder::new().map_err(storage)?;
        if use_rollups && let Some(mut choice) = q.choose(Some(&self.project)) {
            let index = snapshot
                .index
                .as_ref()
                .ok_or("503 missing grouped catalog")?;

            // The deferred suffix is durable raw data. Preserve completed
            // buckets before it, then scan from the first affected bucket in
            // raw order. A late write can move that boundary arbitrarily far
            // back. The snapshot pins both the roots and this watermark.
            if let Some(d) = &index.deferred
                && d.table == table
                && d.lo < choice.hi
                && d.hi >= choice.lo
            {
                let phase = q.origin.rem_euclid(choice.width);
                choice.hi = (d.lo - (d.lo - phase).rem_euclid(choice.width)).max(choice.lo);
            }
            let mut replay = BTreeSet::new();
            let scanning = self.profile.as_ref().map(|_| Instant::now());
            index.summary_blocks(
                &dataset.root,
                &format!("#{table}"),
                choice.width,
                choice.lo,
                choice.hi,
                self.query.needs_endpoints(),
                |block, deleted, edges| {
                    report.summary_blocks += 1;
                    self.summary(&mut decoder, block, edges, deleted, &choice, &mut replay)
                },
            )?;
            if let Some(t) = scanning {
                self.profile.as_mut().unwrap().summary_scan_us = t.elapsed().as_micros();
            }
            report.interval = Some(choice.width);
            ranges = report.raw_ranges(&self.query, choice.lo, choice.hi, &replay, sparse);
            if report.full_raw_fallback {
                self.slots.clear();
                self.ordered.clear();
                self.query.bytes = 0;
                for m in &mut self.query.metrics {
                    m.states.clear();
                }
            } else {
                // Keep the key and its budget. Every affected tuple will be
                // repopulated from the same raw snapshot before pending rows.
                for time in replay {
                    let begin = self.ordered.partition_point(|((t, _), _)| *t < time);
                    let ordered = self.ordered[begin..].iter().map(|(key, slot)| (key, slot));
                    for ((bucket, _), &slot) in
                        ordered.chain(self.slots.range((time, Vec::new())..))
                    {
                        if *bucket != time {
                            break;
                        }
                        for m in &mut self.query.metrics {
                            m.states[slot] = State::default();
                        }
                    }
                }
            }
        }
        if !self.query.retained.is_empty()
            && snapshot
                .index
                .as_ref()
                .is_some_and(|index| ranges.iter().any(|&(a, b)| index.retained(table, a, b)))
        {
            return Err("409 requested aggregate requires expired raw data".into());
        }
        if sparse && ranges.len() > 1 {
            let index = snapshot
                .index
                .as_ref()
                .ok_or("503 missing grouped catalog")?;
            self.scan_range(index, &dataset.root, table, &ranges, true, report)?;
            ranges.clear();
        }
        for (a, b) in ranges {
            if a >= b {
                continue;
            }
            for path in &snapshot.paths {
                if let Some(raw) = raw_segment(path, table)? {
                    segments::blocks(&raw, Some(a), Some(b - 1), |schema, source| {
                        if schema != &plan.columns {
                            return Err(storage("invalid group schema"));
                        }
                        report.raw_blocks += 1;
                        self.raw_block(
                            &mut decoder,
                            project::Block::Segment(&read_segment(source)?),
                            a,
                            b,
                            Default::default(),
                        )
                    })?;
                }
            }
            if let Some(index) = &snapshot.index {
                report.scan_workers = report.scan_workers.max(1);
                if self.histogram(index, &dataset.root, table, a, b, report)? {
                    continue;
                }
                // Keep the existing raw plan on shared builds. Sparse replay and
                // partial rollup edges still use the projected scanner.
                let projected = self.dims.len() <= 1
                    || report.interval.is_some()
                    || cfg!(feature = "multi-key-scan")
                    || cfg!(all(feature = "generic", not(feature = "breaktest")));
                if projected && self.numeric_scan() {
                    self.scan_range(
                        index,
                        &dataset.root,
                        table,
                        &[(a, b)],
                        snapshot.paths.is_empty(),
                        report,
                    )?;
                    continue;
                }
                index.blocks(&dataset.root, table, 0, a, b, |block, deleted, _| {
                    report.raw_blocks += 1;
                    self.raw_block(
                        &mut decoder,
                        project::Block::VerifiedContainer(block),
                        a,
                        b,
                        deleted,
                    )
                })?;
            }
        }
        for chunk in snapshot
            .frozen
            .iter()
            .filter_map(|f| f.chunks.get(table))
            .flatten()
            .chain(&snapshot.chunks)
        {
            self.query.admit()?;
            chunk.visit(plan, start, end, |r| self.raw(r))?;
        }
        for rows in snapshot
            .frozen
            .iter()
            .filter_map(|f| f.rows.get(table))
            .chain([&snapshot.active])
        {
            for r in rows {
                self.raw(r)?;
            }
        }
        Ok(())
    }

    // Read only the requested keys and measures. Group keys may follow the
    // measurements on disk, so retain one projected block in column order.
    fn raw_block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        lo: i64,
        hi: i64,
        deleted: container::Deleted,
    ) -> Result<()> {
        self.query.admit()?;
        let width = self.query.plan.columns.len();
        let mask = self
            .project
            .iter()
            .fold(self.query.mask, |m, &i| m | (1 << i));
        let mut times = vec![];
        let mut columns = vec![crate::Row::new(); width];
        let measures: Vec<_> = (1..width)
            .filter(|&c| !self.query.fields[c].is_empty())
            .collect();
        let mut floats = vec![Vec::new(); width];
        let mut values = vec![Vec::new(); width];
        // At most 64 public measures. Use their conditional ordinal, not the
        // internal metric id (delta and rate have an extra hidden state).
        let mut matches: Vec<u64> = vec![];
        decoder.scan(block, width, mask, |col, n, data| {
            if col == 0 {
                times = project::times(data, n);
                deleted.hide(&mut times);
                return Ok(());
            }
            let predicates: Vec<_> = self
                .query
                .conditions
                .iter()
                .enumerate()
                .filter_map(|(bit, (c, test))| (*c == col).then_some((1u64 << bit, test)))
                .collect();
            if !predicates.is_empty() {
                matches.resize(n, 0);
                let kind = &self.query.plan.columns[col].1;
                let measured = !self.query.fields[col].is_empty();
                let projected = self.project.contains(&col);
                if projected {
                    columns[col].resize(n, None);
                } else if measured {
                    values[col].reserve(n);
                }
                return project::visit_bytes(data, n, |i, v| {
                    if !(lo..hi).contains(&times[i]) {
                        if measured && !projected {
                            values[col].push(Value::Null);
                        }
                        return Ok(());
                    }
                    for &(bit, test) in &predicates {
                        if test.matches(v) {
                            matches[i] |= bit;
                        }
                    }
                    if projected {
                        columns[col][i] = v.map(<[u8]>::to_vec);
                    } else if measured {
                        values[col].push(raw::projected_value(v, kind)?);
                    }
                    Ok(())
                });
            }
            // A replay often needs only a few rows of the two neighboring
            // blocks. Decode doubles in bulk and own only selected keys.
            if self.query.plan.columns[col].1 == "double precision" {
                project::floats(data, n, &mut floats[col]);
                return Ok(());
            }
            if self.query.fields[col].is_empty() {
                columns[col].resize(n, None);
                return project::visit_bytes(data, n, |i, v| {
                    if (lo..hi).contains(&times[i]) {
                        columns[col][i] = v.map(<[u8]>::to_vec);
                    }
                    Ok(())
                });
            }
            let kind = &self.query.plan.columns[col].1;
            if matches!(
                kind.as_str(),
                "smallint" | "integer" | "bigint" | "uint32" | "uint64"
            ) && !self.project.contains(&col)
            {
                values[col].reserve(n);
                return project::visit_bytes(data, n, |_, v| {
                    values[col].push(raw::projected_value(v, kind)?);
                    Ok(())
                });
            }
            columns[col].reserve(n);
            project::cells(data, n, |_, cell| {
                columns[col].push(cell);
                Ok(())
            })
        })?;
        let mut previous = None;
        for (i, t) in times.into_iter().enumerate() {
            if !(lo..hi).contains(&t) {
                continue;
            }
            if !self.filters.iter().all(|(pos, test)| {
                let col = self.project[*pos];
                if floats[col].is_empty() {
                    test.matches(columns[col][i].as_deref())
                } else {
                    test.matches(
                        (!floats[col][i].is_nan()).then_some(&floats[col][i].to_be_bytes()),
                    )
                }
            }) {
                continue;
            }
            self.query.matched = matches.get(i).copied().unwrap_or_default();
            let key = self
                .dims
                .iter()
                .map(|&col| {
                    if self.query.fields[col].is_empty() {
                        columns[col][i].take()
                    } else {
                        columns[col][i].clone()
                    }
                })
                .collect();
            // Ungrouped sample queries often have thousands of consecutive
            // rows in one bucket. Reuse its slot even for disordered input.
            let slot = if let Some((lo, hi, slot)) = previous
                && t >= lo
                && t < hi
            {
                slot
            } else {
                let (lower, slot) = self.slot(t, key)?;
                if self.dims.is_empty() {
                    previous = Some((lower, self.query.upper(lower), slot));
                }
                slot
            };
            if !self.query.fields[0].is_empty() {
                self.query.value(0, slot, t, &Value::from(t))?;
            }
            for &col in &measures {
                let v = if !values[col].is_empty() {
                    values[col][i].take()
                } else if floats[col].is_empty() {
                    segments::value(columns[col][i].take(), &self.query.plan.columns[col].1)
                } else {
                    Value::from(floats[col][i])
                };
                self.query.value(col, slot, t, &v)?;
            }
        }
        Ok(())
    }

    fn finish(mut self, result: &mut Value, mut wire: Option<&mut Vec<u8>>) -> Result<()> {
        for id in 0..self.query.metrics.len() {
            if let Some(samples) = self.query.metrics[id].samples.take() {
                let slots = self.ordered.iter().map(|(k, s)| (k, s)).chain(&self.slots);
                let days = &self.query.days;
                let width = self.query.interval;
                let ticks = self.query.plan.time.0 as f64;
                samples.finish(
                    id,
                    slots,
                    &mut self.query.metrics,
                    |time| {
                        days.as_ref()
                            .map_or(width, |d| d[d.partition_point(|&t| t <= time)] - time)
                            as f64
                            / ticks
                    },
                    self.query.plan.time.0 as f64,
                )?;
            }
        }
        if self.query.columnar {
            return self.query.columnar_result(
                result,
                &self.dims,
                self.ordered
                    .iter()
                    .map(|(k, s)| (k, s))
                    .chain(&self.slots)
                    .map(|((t, key), slot)| (*t, key.as_slice(), *slot)),
            );
        }
        let count = self.slots.len() + self.ordered.len();
        let width = self.query.columns.len();
        let mut rows = Vec::new();
        if let Some(out) = wire.as_deref_mut() {
            out.reserve((count * width * 12).min(8 << 20));
            serde_json::to_writer(&mut *out, &result).map_err(storage)?;
            out.pop();
            out.extend_from_slice(br#","rows":["#);
        } else {
            rows.reserve(count);
        }
        let mut row = Vec::with_capacity(width);
        for (i, ((time, keys), slot)) in self.ordered.into_iter().chain(self.slots).enumerate() {
            row.push(Value::from(time));
            for (v, &col) in keys.into_iter().zip(&self.dims) {
                row.push(segments::value(v, &self.query.plan.columns[col].1));
            }
            self.query.results(time, slot, &mut row)?;
            if let Some(out) = wire.as_deref_mut() {
                if i != 0 {
                    out.push(b',');
                }
                serde_json::to_writer(out, &row).map_err(storage)?;
                row.clear();
            } else {
                rows.push(Value::Array(std::mem::replace(
                    &mut row,
                    Vec::with_capacity(width),
                )));
            }
        }
        if let Some(out) = wire {
            out.extend_from_slice(b"]}");
        } else {
            result["rows"] = Value::Array(rows);
        }
        Ok(())
    }
}
