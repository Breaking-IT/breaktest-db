//! Dimension-aware aggregates. Raw blocks, summary fragments and pending
//! batches share the same slots. Keys preserve field boundaries and nulls.
use super::*;
mod codes;
mod histogram;
mod filtered;
mod typed;
mod spans;
mod ranges;
#[cfg(feature = "sql")]
mod sql_scan;

use predicate::Test;

// project starts with the requested dimensions, then hidden filter columns.
// Only the requested prefix contributes to the output grouping key.
fn filters(
    plan: &Plan,
    input: Option<&Value>,
    project: &mut Vec<usize>,
) -> Result<Vec<(usize, Test)>> {
    let Some(input) = input else {
        return Ok(vec![]);
    };
    let specs = input
        .as_array()
        .filter(|v| (1..=32).contains(&v.len()))
        .ok_or("400 expected 1 to 32 filters")?;
    let mut out = vec![];
    for spec in specs {
        let parts = spec
            .as_array()
            .filter(|v| matches!(v.len(), 2 | 3))
            .ok_or("400 invalid filter")?;
        let col = plan
            .columns
            .iter()
            .position(|(name, _)| Some(name.as_str()) == parts[0].as_str())
            .filter(|&i| i != 0)
            .ok_or("400 unknown filter column")?;
        let op = parts[1].as_str().ok_or("400 invalid filter operator")?;
        let test = match (op, parts.len()) {
            ("is_null" | "is_not_null", 2) => Test::Null(op == "is_null"),
            (_, 3) if plan.columns[col].1 == "text" => Test::text(op, &parts[2])?,
            ("in" | "not_in", 3) => Test::integer_set(&plan.columns[col].1, op, &parts[2])?,
            (_, 3) => Test::Range(numeric::Filter::new(&plan.columns[col].1, op, &parts[2])?),
            _ => return Err("400 invalid filter for column".into()),
        };
        let pos = project.iter().position(|&i| i == col).unwrap_or_else(|| {
            project.push(col);
            project.len() - 1
        });
        out.push((pos, test));
    }
    Ok(out)
}

struct Grouped<'a> {
    query: Query<'a>,
    dims: Vec<usize>,
    project: Vec<usize>,
    filters: Vec<(usize, Test)>,
    profile: Option<Timings>,
    ordered: Vec<((i64, crate::Row), usize)>,
    slots: BTreeMap<(i64, crate::Row), usize>,
}

#[cfg(feature = "sql")]
pub(in crate::engine::datasets::analytics) fn validate_groups(
    query: &Query<'_>, names: &[String], conditions: Option<&Value>,
) -> Result<()> {
    group_fields(query, names, conditions).map(|_| ())
}

fn group_fields(query: &Query<'_>, names: &[String], conditions: Option<&Value>)
    -> Result<(Vec<usize>, Vec<usize>, Vec<(usize, Test)>)> {
    let dims = if names.is_empty() {
        vec![]
    } else {
        rollup::dimensions(names, &query.plan.columns)?
    };
    let mut project = dims.clone();
    let filters = filters(query.plan, conditions, &mut project)?;
    if names.iter().any(|n| query.columns.contains(n)) {
        return Err("400 ambiguous group label".into());
    }
    Ok((dims, project, filters))
}

impl Query<'_> {
    pub(in crate::engine::datasets::analytics) fn latest_window(&self) -> bool {
        self.start < self.end
            && self.fields[0].is_empty()
            && self.metrics.iter().all(|m| m.op == Last)
            && self.lower(self.start) == self.lower(self.end - 1)
            && self.fields.iter().enumerate().skip(1).all(|(col, ids)| {
                let kind = self.plan.columns[col].1.as_str();
                ids.is_empty() || kind == "text" || projected::Numbers::supports(kind)
            })
    }


    pub(in crate::engine::datasets::analytics) fn grouped(
        mut self,
        dataset: &Dataset,
        table: &str,
        snapshot: &Snapshot,
        names: Vec<String>,
        conditions: Option<&Value>,
        use_rollups: bool,
        explain: bool,
        profile: Option<Timings>,
        mut wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let (dims, project, filters) = group_fields(&self, &names, conditions)?;
        self.projection.keys.include(&project);
        self.columns.splice(1..1, names);
        let mut grouped = Grouped {
            query: self,
            dims,
            project,
            filters,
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
        self.query.budget.bytes += bytes;
        if next >= 100_000
            || (next + 1) * (self.query.metrics.len() + self.dims.len()) > MAX_CELLS
            || self.query.budget.bytes > MAX_PAYLOAD
        {
            return Err(LIMIT.into());
        }
        for m in &mut self.query.metrics {
            if m.shared.is_none() { m.states.push(State::default()); }
        }
        Ok((bucket, next))
    }

    fn raw(&mut self, row: &Row) -> Result<()> {
        let t = row[0].as_i64().ok_or("503 invalid time")?;
        if !(self.query.start..self.query.end).contains(&t) {
            return Ok(());
        }
        for (pos, test) in &self.filters {
            let col = self.project[*pos];
            let value = &row[col];
            let matched = match test {
                Test::Null(want) => value.is_null() == *want,
                Test::Range(filter) => filter.matches(value),
                Test::IntegerIn(..) => {
                    let bytes = segments::cell(value, &self.query.plan.columns[col].1)?;
                    test.matches(bytes.as_deref())
                }
                _ => test.matches(value.as_str().map(str::as_bytes)),
            };
            if !matched {
                return Ok(());
            }
        }
        let key = self
            .dims
            .iter()
            .map(|&i| segments::cell(&row[i], &self.query.plan.columns[i].1))
            .collect::<Result<_>>()?;
        let (_, slot) = self.slot(t, key)?;
        for (i, v) in row.iter().enumerate() {
            self.query.value(i, slot, t, v)?;
        }
        Ok(())
    }

    fn summary(
        &mut self,
        decoder: &mut project::Decoder,
        bytes: &[u8],
        choice: &Choice,
        replay: &mut BTreeSet<i64>,
    ) -> Result<()> {
        memory::admit("/query")?;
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
        let mut ticks = vec![];
        let mut counts = vec![];
        let mut keys = vec![];
        let mut slots = vec![];
        let mut merge = Duration::ZERO;
        let scan = self.profile.as_ref().map(|_| Instant::now());
        decoder.scan(
            project::Block::VerifiedContainer(bytes),
            offset + grouped.measures.fields.len(),
            mask,
            |col, n, data| {
                let processing = scan.map(|_| Instant::now());
                let result = (|| {
                    if col == 0 {
                        counts.reserve(n);
                        slots.reserve(n);
                        ticks = project::times(data, n);
                        keys = vec![vec![None; self.project.len()]; n];
                        return Ok(());
                    }
                    if col == 1 {
                        return project::visit_bytes(data, n, |_, cell| {
                            let count = crate::i64v(cell.ok_or("503 missing grouped count")?);
                            if count <= 0 {
                                return Err(storage("invalid grouped count"));
                            }
                            counts.push(count as u64);
                            Ok(())
                        });
                    }
                    if col < offset {
                        let pos = mapping[col].unwrap();
                        project::cells(data, n, |i, v| {
                            keys[i][pos] = v;
                            Ok(())
                        })?;
                        if mapping[col + 1..].iter().all(Option::is_none) {
                            for ((&t, mut key), &count) in
                                ticks.iter().zip(keys.drain(..)).zip(&counts)
                            {
                                if (choice.lo..choice.hi).contains(&t)
                                    && self
                                        .filters
                                        .iter()
                                        .all(|(pos, test)| test.matches(key[*pos].as_deref()))
                                {
                                    key.truncate(self.dims.len());
                                    let pair = self.slot(t, key)?;
                                    self.query.row_count(pair.1, count);
                                    slots.push(Some(pair));
                                } else {
                                    slots.push(None);
                                }
                            }
                        }
                        return Ok(());
                    }
                    let (c, kind) = grouped.measures.fields[col - offset];
                    project::visit_bytes(data, n, |i, v| {
                        if let Some(pair) = slots[i] {
                            let partial = kind.decode(v.ok_or("503 missing grouped state")?)?;
                            self.query.combine(c, pair, &partial, choice, replay);
                        }
                        Ok(())
                    })
                })();
                if let Some(t) = processing {
                    merge += t.elapsed();
                }
                result
            },
        )?;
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
        let mut decoder = project::Decoder::new().map_err(storage)?;
        if use_rollups && let Some(choice) = q.choose(Some(&self.project)) {
            let index = snapshot
                .index
                .as_ref()
                .ok_or("503 missing grouped catalog")?;

            let mut replay = BTreeSet::new();
            let scanning = self.profile.as_ref().map(|_| Instant::now());
            index.analytic_blocks(
                &dataset.root,
                &format!("#{table}"),
                choice.width,
                choice.lo,
                choice.hi,
                |block| {
                    report.summary_blocks += 1;
                    self.summary(&mut decoder, block, &choice, &mut replay)
                },
            )?;
            if let Some(t) = scanning {
                self.profile.as_mut().unwrap().summary_scan_us = t.elapsed().as_micros();
            }
            report.interval = Some(choice.width);
            ranges = report.raw_ranges(&self.query, choice.lo, choice.hi, &replay);
            if report.full_raw_fallback {
                self.slots.clear();
                self.ordered.clear();
                self.query.budget.bytes = 0;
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
        let numeric_range = self.filters.iter().any(|(_, t)| matches!(t, Test::Range(_)));
        let terms: Vec<_> = self
            .filters
            .iter()
            .filter_map(|(pos, test)| {
                let col = self.project[*pos];
                if let Test::Range(filter) = test {
                    return Some(filter.clone().into_pruner(col, &plan.columns[col].1));
                }
                if plan.columns[col].1 != "text" {
                    return None;
                }
                let test = test.clone();
                Some(text_skip::Expr::Test(
                    col,
                    Box::new(move |v| test.matches(v.as_str().map(str::as_bytes))),
                ))
            })
            .collect();
        let covers_filters = !numeric_range && terms.len() == self.filters.len() && !terms.is_empty();
        let mut pruner = text_skip::Pruner::new(plan.columns.len(), terms)?;
        // Stream broad numeric scans without promoting every measure to
        // the shared decompression cache. Keep compact text summaries.
        let typed = self.numeric_measures();
        let endpoints = self.query.projection.raw;
        let can_use_bounds = typed && !endpoints
            && (self.filters.is_empty() || (covers_filters && self.dims.is_empty()));
        if pruner.is_some() || typed {
            decoder = project::Decoder::streaming().map_err(storage)?;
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
                        )
                    })?;
                }
            }
            if let Some(index) = &snapshot.index {
                if self.query.latest_window() {
                    let scalar = self.dims.is_empty();
                    // Only whole, unfiltered leaves can teach us exact group
                    // coverage. A digest hit can then avoid even the payload read.
                    if (1..=4).contains(&self.dims.len()) && self.filters.is_empty() {
                        let mask = self.query.projection.output.mask() & !1;
                        index.walk_leaves(
                            &dataset.root, table, 0, a, Some(b), container::FrameOrder::Descending,
                            |location, file, (lo, hi), _, _| {
                                let mut learn = None;
                                if a <= lo && hi < b {
                                    let mut hash = [0; 32];
                                    hex::decode_to_slice(&location.digest, &mut hash).map_err(storage)?;
                                    if let Some(groups) = latest_skip::find(hash, &self.dims, mask) {
                                        if self.covered(&groups, lo, hi)? {
                                            return Ok(None);
                                        }
                                    } else {
                                        learn = Some(hash);
                                    }
                                }
                                memory::admit("/query")?;
                                report.raw_blocks += 1;
                                let frame = location.read_from(file)?;
                                self.numeric_block(
                                    &mut decoder, project::Block::VerifiedContainer(frame.verified()?),
                                    a..b, &[], None, None,
                                    Some((frame.location.storage_rank(), learn)),
                                )?;
                                Ok(None)
                            },
                        )?;
                        continue;
                    }
                    index.walk_frames(
                        &dataset.root, table, 0, a, Some(b), container::FrameOrder::Descending,
                        pruner.as_mut(), |frame, lo, hi| {
                            memory::admit("/query")?;
                            report.raw_blocks += 1;
                            self.numeric_block(
                                &mut decoder, project::Block::VerifiedContainer(frame.verified()?),
                                lo..hi.unwrap_or(b), &[], None, None,
                                Some((frame.location.storage_rank(), None)),
                            )?;
                            // An older leaf may contain a previously unseen group.
                            // Only a scalar has a known, complete group universe.
                            if !scalar { return Ok(None); }
                            let mut cutoff = i64::MAX;
                            for m in self.query.metrics.iter().filter(|m| m.shared.is_none()) {
                                let Some(state) = m.states.first().filter(|s| s.count != 0)
                                    else { return Ok(None) };
                                cutoff = cutoff.min(state.time);
                            }
                            // The scan's cutoff is exclusive. Keep equal times.
                            Ok(cutoff.checked_sub(1))
                        },
                    )?;
                    continue;
                }
                if self.histogram(index, &dataset.root, table, a, b, report)? {
                    continue;
                }
                if let Some(filter) = pruner.as_mut() {
                    filter.defer_text = typed && self.query.mergeable()
                        && self.total_columns().is_some()
                        && index.parallel_candidate(table, a, b)
                        && self.query.lower(a)? == self.query.lower(b - 1)?;
                }
                if self.query.mergeable()
                    && (self.filters.is_empty() || typed)
                    && let Some((count, parts)) = parallel::scan(
                        index,
                        &dataset.root,
                        table,
                        a,
                        b,
                        pruner.as_mut(),
                        || Grouped {
                            query: self.query.partial(a, b),
                            dims: self.dims.clone(),
                            project: self.project.clone(),
                            filters: self.filters.clone(),
                            profile: None,
                            ordered: vec![],
                            slots: BTreeMap::new(),
                        },
                        |g, decoder, block, frame| {
                            if g.dictionary_groups(frame, block, decoder, a, b)?
                                || g.filtered_total(frame, block, decoder, a, b)?
                            {
                                return g.query.check_scratch();
                            }
                            let bounds = frame.match_bounds.filter(|&(lo, hi)| a <= lo && hi < b);
                            if numeric_range
                                && let Some((lo, hi)) = frame.time_bounds
                                && a <= lo
                                && hi < b
                                && g.range_block(frame, block, decoder, lo, hi)?
                            {
                                return g.query.check_scratch();
                            }
                            if let Some((lo, hi)) = bounds
                                && can_use_bounds
                                && g.query.lower(lo)? == g.query.lower(hi)?
                            {
                                g.numeric_block(decoder, block, a..b, &[], Some(lo), None, None)?;
                            } else {
                                g.raw_block(decoder, block, a, b)?;
                            }
                            g.query.check_scratch()
                        },
                    )?
                {
                    report.raw_blocks += count;
                    // Worker slots bound the number of new groups. Reserve the
                    // merge once, before growing several large state vectors in
                    // lockstep. Only do this for a fresh result and cap the
                    // estimate at the existing output limits.
                    if self.ordered.is_empty() && self.slots.is_empty() {
                        let groups = parts.iter()
                            .map(|p| p.ordered.len() + p.slots.len())
                            .sum::<usize>()
                            .min(100_000)
                            .min(MAX_CELLS / (self.query.metrics.len() + self.dims.len()));
                        for m in &mut self.query.metrics {
                            if m.shared.is_none() {
                                m.states.reserve_exact(groups);
                            }
                        }
                    }
                    for part in parts {
                        for ((time, key), from) in part.ordered.into_iter().chain(part.slots) {
                            let (_, slot) = self.slot(time, key)?;
                            self.query.combine_integer(slot, &part.query.metrics, from);
                        }
                    }
                    continue;
                }
                index.filtered_frames(
                    &dataset.root,
                    table,
                    0,
                    a,
                    Some(b),
                    pruner.as_mut(),
                    |frame| {
                        let block = frame.verified()?;
                        report.raw_blocks += 1;
                        let block = project::Block::VerifiedContainer(block);
                        if typed
                            && self.query.mergeable()
                            && (self.dictionary_groups(&frame, block, &mut decoder, a, b)?
                                || self.filtered_total(&frame, block, &mut decoder, a, b)?)
                        {
                            return Ok(());
                        }
                        if numeric_range
                            && typed
                            && !endpoints
                            && let Some((lo, hi)) = frame.time_bounds
                            && a <= lo && hi < b
                            && self.range_block(&frame, block, &mut decoder, lo, hi)? {
                            return Ok(());
                        }
                        if typed && let Some((lo, hi)) = frame.match_bounds {
                            memory::admit("/query")?;
                            let full = a <= lo && hi < b;
                            let whole = full && self.query.lower(lo)? == self.query.lower(hi)?;
                            if full && (whole || can_use_bounds)
                                && self.constant_runs(&frame, block, &mut decoder,
                                    whole.then_some(lo), covers_filters, endpoints)? {
                                return Ok(());
                            }
                            if can_use_bounds {
                                return self.numeric_block(
                                    &mut decoder, block, a..b, &[], whole.then_some(lo), None, None,
                                );
                            }
                        }
                        self.raw_block(&mut decoder, block, a, b)
                    },
                )?;
            }
        }
        if let Some(p) = pruner {
            report.text_skipped_blocks = p.skipped;
            report.numeric_skipped_blocks = p.numeric_skipped;
        }
        for chunk in snapshot
            .frozen
            .iter()
            .filter_map(|f| f.chunks.get(table))
            .flatten()
            .chain(&snapshot.chunks)
        {
            memory::admit("/query")?;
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

    fn raw_block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        lo: i64,
        hi: i64,
    ) -> Result<()> {
        self.selected_block(decoder, block, lo, hi, &[], None)
    }

    // Read only the requested keys and measures. Group keys may follow the
    // measurements on disk, so retain one projected block in column order.
    fn selected_block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        lo: i64,
        hi: i64,
        selected: &[bool],
        decoded: Option<&(usize, projected::Numbers)>,
    ) -> Result<()> {
        memory::admit("/query")?;
        if self.numeric_measures() || self.mixed_selectors() {
            return self.numeric_block(decoder, block, lo..hi, selected, None, decoded, None);
        }
        let width = self.query.plan.columns.len();
        let mask = self.query.projection.all().mask();
        let mut times = vec![];
        let mut columns = vec![crate::Row::new(); width];
        let measures: Vec<_> = (1..width)
            .filter(|&c| !self.query.fields[c].is_empty())
            .collect();
        let mut floats = vec![Vec::new(); width];
        decoder.scan(block, width, mask, |col, n, data| {
            if col == 0 {
                times = project::times(data, n);
                return Ok(());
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
            columns[col].reserve(n);
            project::cells(data, n, |_, cell| {
                columns[col].push(cell);
                Ok(())
            })
        })?;
        for (i, t) in times.into_iter().enumerate() {
            if !(lo..hi).contains(&t) || !selected.is_empty() && !selected[i] {
                continue;
            }
            if !self.filters.iter().all(|(pos, test)| {
                let col = self.project[*pos];
                if floats[col].is_empty() {
                    test.matches(columns[col][i].as_deref())
                } else {
                    match test {
                        Test::Range(filter) => filter.matches(&Value::from(floats[col][i])),
                        _ => test.matches((!floats[col][i].is_nan()).then_some(&[])),
                    }
                }
            }) {
                continue;
            }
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
            let (_, slot) = self.slot(t, key)?;
            self.query.value(0, slot, t, &Value::from(t))?;
            for &col in &measures {
                let v = if floats[col].is_empty() {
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
            self.query.results(slot, &mut row)?;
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
