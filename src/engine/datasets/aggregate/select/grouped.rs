//! Dimension-aware aggregates. Raw blocks, summary fragments and pending
//! batches share the same slots. Keys preserve field boundaries and nulls.
use super::*;

struct Grouped<'a> {
    query: Query<'a>,
    dims: Vec<usize>,
    slots: BTreeMap<(i64, crate::Row), usize>,
}

impl Query<'_> {
    pub(in crate::engine::datasets::aggregate) fn grouped(
        mut self,
        dataset: &Dataset,
        table: &str,
        snapshot: &Snapshot,
        names: Vec<String>,
        use_rollups: bool,
        explain: bool,
    ) -> Result<Value> {
        let dims = rollup::dimensions(&names, &self.plan.columns)?;
        if names.iter().any(|n| self.columns.contains(n)) {
            return Err("400 ambiguous group label".into());
        }
        self.columns.splice(1..1, names);
        let mut grouped = Grouped {
            query: self,
            dims,
            slots: BTreeMap::new(),
        };
        let mut report = Report::default();
        grouped.read(dataset, table, snapshot, use_rollups, &mut report)?;
        let mut result = grouped.finish()?;
        if explain {
            result["plan"] = json!(report);
        }
        Ok(result)
    }
}

impl Grouped<'_> {
    fn slot(&mut self, t: i64, key: crate::Row) -> Result<(i64, usize)> {
        let bucket = self.query.lower(t)?;
        let next = self.slots.len();
        let entry = self.slots.entry((bucket, key));
        let slot = match entry {
            std::collections::btree_map::Entry::Occupied(e) => *e.get(),
            std::collections::btree_map::Entry::Vacant(e) => {
                self.query.bytes += e.key().1.iter().flatten().map(Vec::len).sum::<usize>();
                if next >= 100_000
                    || (next + 1) * (self.query.metrics.len() + self.dims.len()) > MAX_CELLS
                    || self.query.bytes > MAX_PAYLOAD
                {
                    return Err(LIMIT.into());
                }
                for m in &mut self.query.metrics {
                    m.states.push(State::default());
                }
                *e.insert(next)
            }
        };
        Ok((bucket, slot))
    }

    fn raw(&mut self, row: &Row) -> Result<()> {
        let t = row[0].as_i64().ok_or("503 invalid time")?;
        if !(self.query.start..self.query.end).contains(&t) {
            return Ok(());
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
        for (pos, c) in self.dims.iter().enumerate() {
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
        decoder.scan(
            project::Block::VerifiedContainer(bytes),
            offset + grouped.measures.fields.len(),
            mask,
            |col, n, data| {
                if col == 0 {
                    ticks = project::times(data, n);
                    keys = vec![vec![None; self.dims.len()]; n];
                    return Ok(());
                }
                if col == 1 {
                    return project::cells(data, n, |_, cell| {
                        let count = crate::i64v(&cell.ok_or("503 missing grouped count")?);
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
                        for ((&t, key), &count) in ticks.iter().zip(keys.drain(..)).zip(&counts) {
                            if (choice.lo..choice.hi).contains(&t) {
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
                project::cells(data, n, |i, v| {
                    if let Some(pair) = slots[i] {
                        let partial = kind.decode(&v.ok_or("503 missing grouped state")?)?;
                        // Merging distinct tuples can reorder equal signed zeros.
                        if let Partial::Float(s) = &partial
                            && s.count != 0
                            && self.query.fields[c].iter().any(|&id| {
                                match self.query.metrics[id].op {
                                    Min => s.min == 0.,
                                    Max => s.max == 0.,
                                    _ => false,
                                }
                            })
                        {
                            replay.insert(pair.0);
                        }
                        self.query.combine(c, pair, &partial, choice, replay);
                    }
                    Ok(())
                })
            },
        )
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
        if use_rollups && let Some(choice) = q.choose(Some(&self.dims)) {
            let index = snapshot
                .index
                .as_ref()
                .ok_or("503 missing grouped catalog")?;

            let mut replay = BTreeSet::new();
            index.blocks(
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
            if replay.is_empty() {
                report.interval = Some(choice.width);
                ranges = vec![(start, choice.lo), (choice.hi, end)];
            } else {
                // Independent fragments cannot in general reproduce the exact
                // addition order for floating-point sums.
                report.full_raw_fallback = true;
                report.replayed_buckets = replay.len();
                self.slots.clear();
                self.query.bytes = 0;
                for m in &mut self.query.metrics {
                    m.states.clear();
                }
            }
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
                index.blocks(&dataset.root, table, 0, a, b, |block| {
                    report.raw_blocks += 1;
                    self.raw_block(&mut decoder, project::Block::VerifiedContainer(block), a, b)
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

    // Read only the requested keys and measures. Group keys may follow the
    // measurements on disk, so retain one projected block in column order.
    fn raw_block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        lo: i64,
        hi: i64,
    ) -> Result<()> {
        memory::admit("/query")?;
        let width = self.query.plan.columns.len();
        let mask = self.dims.iter().fold(self.query.mask, |m, &i| m | (1 << i));
        let mut times = vec![];
        let mut columns = vec![crate::Row::new(); width];
        decoder.scan(block, width, mask, |col, n, data| {
            if col == 0 {
                times = project::times(data, n);
                return Ok(());
            }
            columns[col].reserve(n);
            project::cells(data, n, |_, cell| {
                columns[col].push(cell);
                Ok(())
            })
        })?;
        for (i, t) in times.into_iter().enumerate() {
            if !(lo..hi).contains(&t) {
                continue;
            }
            let key = self
                .dims
                .iter()
                .map(|&col| columns[col][i].clone())
                .collect();
            let (_, slot) = self.slot(t, key)?;
            self.query.value(0, slot, t, &Value::from(t))?;
            for (col, values) in columns.iter_mut().enumerate().skip(1) {
                if !self.query.fields[col].is_empty() {
                    let v = segments::value(values[i].take(), &self.query.plan.columns[col].1);
                    self.query.value(col, slot, t, &v)?;
                }
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Value> {
        let mut rows = Vec::with_capacity(self.slots.len());
        for ((time, keys), slot) in self.slots {
            let mut row = vec![json!(time)];
            for (v, &col) in keys.into_iter().zip(&self.dims) {
                row.push(segments::value(v, &self.query.plan.columns[col].1));
            }
            for m in &mut self.query.metrics {
                row.push(m.states[slot].result(m.op, m.float)?);
            }
            rows.push(Value::Array(row));
        }
        let mut out = json!({"columns":self.query.columns});
        out["rows"] = Value::Array(rows);
        Ok(out)
    }
}
