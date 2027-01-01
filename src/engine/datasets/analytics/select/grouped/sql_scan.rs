//! Residual SQL predicates need raw observations. Share the
//! native grouping keys, overflow checks and accumulators in a single pass.
use super::*;

impl Dataset {
    pub(in crate::engine::datasets) fn sql_scan(
        &self,
        table: &str,
        q: &Value,
        names: &[String],
        predicates: &[sql::Filter],
        scales: &[(usize, f64)],
    ) -> Result<Value> {
        let plan = &self.plans[table];
        let mut query = Query::compile(plan, q)?;
        for &(col, factor) in scales {
            for &id in &query.fields[col] {
                let metric = &mut query.metrics[id];
                if metric.op == Sum {
                    metric.scale = Some(factor);
                    metric.float = true;
                }
            }
        }
        let (dims, project, filters) = group_fields(&query, names, None)?;
        query.projection.keys.include(&project);
        query.columns.splice(1..1, names.iter().cloned());
        let mut grouped = Grouped {
            query,
            dims,
            project,
            filters,
            profile: None,
            ordered: vec![],
            slots: BTreeMap::new(),
        };
        let mut seen = 0usize;
        let (start, end) = (grouped.query.start, grouped.query.end);
        let mut snapshot = self.snapshot(table);
        // Keep the original merge order for stores with legacy generations.
        let index = if snapshot.paths.is_empty() {
            snapshot.index.take()
        } else {
            None
        };
        let mut reader = projected::Reader::new()?;
        let mut pruner = sql::Filter::pruner(predicates, plan)?;
        if let Some(index) = &index {
            index.filtered_frames(
                &self.root,
                table,
                0,
                start,
                Some(end),
                pruner.as_mut(),
                |frame| {
                    let bytes = reader.begin(&frame)?;
                    memory::admit("/query")?;
                    let hits = sql::Filter::select(predicates, &mut reader, plan, bytes)?;
                    if !hits.is_empty() && !hits.contains(&true) {
                        return Ok(());
                    }
                    grouped.selected_block(
                        &mut reader.decoder,
                        project::Block::VerifiedContainer(bytes),
                        start,
                        end,
                        &hits,
                        reader.decoded.as_ref(),
                    )?;
                    let count = grouped.ordered.len() + grouped.slots.len();
                    if count * grouped.query.columns.len() > MAX_CELLS {
                        return Err(LIMIT.into());
                    }
                    Ok(())
                },
            )?;
        }
        let mut accept = |row: &Row| {
            seen += 1usize;
            if seen % 4096 == 0 {
                memory::admit("/query")?;
            }
            let t = row[0].as_i64().ok_or("503 invalid timestamp")?;
            if !(start..end).contains(&t) || !predicates.iter().all(|f| f.matches(row)) {
                return Ok(());
            }
            let key = grouped
                .dims
                .iter()
                .map(|&i| segments::cell(&row[i], &plan.columns[i].1))
                .collect::<Result<_>>()?;
            let (_, slot) = grouped.slot(t, key)?;
            if (slot + 1) * grouped.query.columns.len() > MAX_CELLS {
                return Err(LIMIT.into());
            }
            for (i, v) in row.iter().enumerate() {
                grouped.query.value(i, slot, t, v)?;
            }
            Ok(())
        };
        self.scan_rows(snapshot, table, plan, start, Some(end), None, |r, _| {
            accept(r)
        })?;
        let mut rows = Vec::with_capacity(grouped.ordered.len() + grouped.slots.len());
        for ((time, keys), slot) in grouped.ordered.into_iter().chain(grouped.slots) {
            let mut row = vec![json!(time)];
            for (v, &col) in keys.into_iter().zip(&grouped.dims) {
                row.push(segments::value(v, &plan.columns[col].1));
            }
            grouped.query.results(slot, &mut row)?;
            rows.push(row);
        }
        Ok(query_result(json!(grouped.query.columns), rows, false))
    }
}
