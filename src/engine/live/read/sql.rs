//! Bridge a sealed SQL scan to the same physical projections and series
//! dictionary used by the native run reader. Only one scratch row is live.
use super::*;
use crate::engine::datasets::RunInput;

impl State {
    pub(in crate::engine::live) fn scan_run_sql(
        &self,
        q: &Value,
        visit: &mut dyn FnMut(RunInput<'_>) -> Result<bool>,
    ) -> Result<()> {
        let engine = self.engine.as_ref().ok_or("409 shared engine required")?;
        let table = q["table"].as_str().unwrap();
        let start = q["start_us"].as_i64().unwrap();
        let end = q["end_us"].as_i64().unwrap();
        let p = projection(q, table)?;
        let mut row = vec![Value::Null; p.c.len()];
        let mut status = Ok(true);
        if table == "requests_raw" {
            // Text suggestions need only one sample per observed series.
            // Cap the bitmap even for unusually large dictionaries.
            let mut seen = if q["distinct"] == true {
                vec![false; engine.series.rows.len().min(65536)]
            } else {
                Vec::new()
            };
            let mut control = q.clone();
            control["limit"] = json!(1);
            scan_requests(engine, &control, start, end, &p, |values, columns| {
                let id = values[1].unwrap() as usize;
                if let Some(hit) = seen.get_mut(id) {
                    if *hit {
                        return false;
                    }
                    *hit = true;
                }
                let series = &engine.series.rows[id];
                for (i, field) in columns {
                    row[*i] = match *field {
                        Field::Series(j) => cell(&series[j], &p.c[*i].1),
                        Field::Number(j) => Value::from(values[j]),
                    };
                }
                status = visit(RunInput::Row(&mut row));
                // scan_requests counts accepted rows towards the native
                // limit. A limit of one lets the consumer stop the scan.
                !matches!(status, Ok(true))
            });
        } else {
            engine.scan_projected(table, start, end, &p.physical, |r| {
                if !matches!(status, Ok(true)) {
                    return;
                }
                for &i in &p.selected {
                    row[i] = cell(&r[i], &p.c[i].1);
                }
                status = visit(RunInput::Row(&mut row));
            });
        }
        status.map(|_| ())
    }
}

type Visitor<'a> = dyn FnMut(RunInput<'_>) -> Result<bool> + 'a;

impl State {
    // Clearing requests_raw preserves the charts. Never resurrect cleared
    // rows. Legacy runs without a request label dictionary can mix request
    // and transaction groups in memory, so keep their original scanner.
    pub(in crate::engine::live) fn has_request_aggregates(&self) -> bool {
        self.engine.as_ref().is_some_and(|e| {
            !e.labels.is_empty() && (e.raw_buffered() || e.raw_inventory().0.is_some())
        })
    }

    pub(in crate::engine::live) fn response_snapshot(
        &self,
        q: &Value,
    ) -> Result<impl FnOnce(&mut Visitor<'_>) -> Result<()> + use<>> {
        let engine = self.engine.as_ref().ok_or("409 shared engine required")?;
        let start = q["start_us"].as_i64().unwrap();
        let end = q["end_us"].as_i64().unwrap();
        let partials = q["allow_partials"] == true;
        let narrow = "413 narrow the live SQL time range or wait for a checkpoint";
        let mut budget = 8usize << 20;
        let mut pending = Vec::new();
        let mut labels = Vec::new();
        let plan = if partials {
            let dimension = q["dimension"].as_str();
            let filters = q["filters"].as_object().unwrap();
            if dimension.is_some() || !filters.is_empty() {
                budget = budget
                    .checked_sub(engine.labels.len() * size_of::<Option<Value>>())
                    .ok_or(narrow)?;
                labels.reserve_exact(engine.labels.len());
                for (&id, pair) in &engine.labels {
                    if id as usize != labels.len() || pair.len() != 2 {
                        return Err("409 invalid request labels".into());
                    }
                    let index = |k: &str| usize::from(k == "transaction_name");
                    let accepted = filters.iter().all(|(name, wanted)| {
                        label_matches(
                            pair[index(name)]
                                .as_deref()
                                .map(|b| std::str::from_utf8(b).unwrap()),
                            wanted,
                        )
                    });
                    labels.push(if !accepted {
                        None
                    } else if let Some(name) = dimension {
                        let value = &pair[index(name)];
                        budget = budget
                            .checked_sub(value.as_ref().map_or(0, Vec::len))
                            .ok_or(narrow)?;
                        Some(cell(value, "text"))
                    } else {
                        Some(Value::Null)
                    });
                }
            }
            let first = start / 1_000_000;
            let seconds = first..(end + 999_999) / 1_000_000;
            let cached = !self.sealed
                && (first >= self.frontier
                    || self
                        .chart_cache
                        .first_key_value()
                        .is_some_and(|(&t, _)| first >= t));
            let mut add = |sec: i64, id: u32, s: ChartStats| -> Result<()> {
                budget = budget
                    .checked_sub(2 * size_of::<(i64, u32, ChartStats)>())
                    .ok_or(narrow)?;
                pending.push((sec * 1_000_000, id, s));
                Ok(())
            };
            if cached {
                for (&sec, groups) in self.chart_cache.range(seconds.clone()) {
                    for (&id, &s) in groups {
                        add(sec, id, s)?;
                    }
                }
            }
            for (&sec, groups) in self.open_groups.range(seconds) {
                for (&id, s) in groups {
                    add(sec, id, ChartStats::from(s))?;
                }
            }
            if cached {
                None
            } else {
                Some(
                    engine
                        .snapshot_projected::<true>(
                            "aggregate_state",
                            start,
                            end,
                            &[0, 1, 2, 5, 6, 15, 16],
                            None,
                            budget,
                        )
                        .ok_or(narrow)?,
                )
            }
        } else {
            Some(
                engine
                    .snapshot_projected::<true>("requests_raw", start, end, &[0, 6], None, budget)
                    .ok_or(narrow)?,
            )
        };
        Ok(move |visit: &mut Visitor<'_>| {
            let mut emit = |time, id: u32, rows, n, sum, min, max| {
                let key = if labels.is_empty() {
                    &Value::Null
                } else {
                    let Some(key) = labels.get(id as usize).ok_or("409 missing request label")?
                    else {
                        return Ok(true);
                    };
                    key
                };
                visit(RunInput::Partial {
                    key,
                    time,
                    rows,
                    n,
                    sum,
                    min,
                    max,
                })
            };
            if let Some(plan) = plan {
                let mut status = Ok(true);
                if partials {
                    plan.scan_numeric_while(|r| {
                        status = emit(
                            r[0].unwrap(),
                            r[1].unwrap() as u32,
                            r[2].unwrap() as u64,
                            r[4].unwrap() as u64,
                            r[3].unwrap(),
                            r[5],
                            r[6],
                        );
                        matches!(status, Ok(true))
                    });
                } else {
                    plan.scan_numeric_while(|r| {
                        status = visit(RunInput::Response(r[0].unwrap(), r[1]));
                        matches!(status, Ok(true))
                    });
                    return status.map(|_| ());
                }
                if !status? {
                    return Ok(());
                }
            }
            for (time, id, s) in pending {
                if !emit(
                    time,
                    id,
                    s.count as u64,
                    s.n[0] as u64,
                    s.sum[0],
                    s.min.map(i64::from),
                    s.max.map(i64::from),
                )? {
                    break;
                }
            }
            Ok(())
        })
    }

    // The returned closure owns all mutable-tail data. No state guard survives
    // into disk I/O, predicate evaluation, sorting or percentile computation.
    pub(in crate::engine::live) fn live_sql_snapshot(
        &self,
        q: &Value,
    ) -> Result<impl FnOnce(&mut Visitor<'_>) -> Result<()> + use<>> {
        let engine = self.engine.as_ref().ok_or("409 shared engine required")?;
        let table = q["table"].as_str().unwrap();
        let start = q["start_us"].as_i64().unwrap();
        let end = q["end_us"].as_i64().unwrap();
        let p = projection(q, table)?;
        let requests = table == "requests_raw";
        let mut numeric = vec![];
        let mut labels = vec![];
        let mut dictionary = vec![];
        let mut budget = 8usize << 20;
        let narrow = "413 narrow the live SQL time range or wait for a checkpoint";
        if requests {
            for &i in &p.selected {
                match request_field(i) {
                    Field::Series(j) => labels.push((i, j)),
                    Field::Number(j) => numeric.push((i, p.physical.binary_search(&j).unwrap())),
                }
            }
            let filters = q["filters"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, wanted)| {
                    let i = p.c.iter().position(|(n, _)| n == name).unwrap();
                    let Field::Series(j) = request_field(i) else {
                        unreachable!()
                    };
                    (j, wanted)
                })
                .collect::<Vec<_>>();
            if !filters.is_empty() || !labels.is_empty() {
                for series in &engine.series.rows {
                    budget = budget.checked_sub(64).ok_or(narrow)?;
                    if !filters.iter().all(|&(i, wanted)| {
                        label_matches(
                            series[i]
                                .as_deref()
                                .map(|b| std::str::from_utf8(b).unwrap()),
                            wanted,
                        )
                    }) {
                        dictionary.push(None);
                        continue;
                    }
                    let mut values = Vec::with_capacity(labels.len());
                    for &(i, j) in &labels {
                        budget = budget
                            .checked_sub(64 + series[j].as_ref().map_or(0, Vec::len))
                            .ok_or(narrow)?;
                        values.push(cell(&series[j], &p.c[i].1));
                    }
                    dictionary.push(Some(values));
                }
            }
        }
        let accept = |id: usize| dictionary.get(id).is_some_and(Option::is_some);
        let filter = (!dictionary.is_empty()).then_some(&accept as &dyn Fn(usize) -> bool);
        let plan = engine
            .snapshot_projected::<true>(table, start, end, &p.physical, filter, budget)
            .ok_or(narrow)?;
        Ok(move |visit: &mut Visitor<'_>| {
            let mut row = vec![Value::Null; p.c.len()];
            let mut status = Ok(true);
            if requests {
                plan.scan_numeric_while(|values| {
                    if !dictionary.is_empty() {
                        let Some(series) = &dictionary[values[1].unwrap() as usize] else {
                            return true;
                        };
                        for (&(i, _), value) in labels.iter().zip(series) {
                            row[i].clone_from(value);
                        }
                    }
                    for &(i, j) in &numeric {
                        row[i] = Value::from(values[j]);
                    }
                    status = visit(RunInput::Row(&mut row));
                    matches!(status, Ok(true))
                });
            } else {
                plan.scan(start, end, |r| {
                    if !matches!(status, Ok(true)) {
                        return;
                    }
                    for &i in &p.selected {
                        row[i] = cell(&r[i], &p.c[i].1);
                    }
                    status = visit(RunInput::Row(&mut row));
                });
            }
            status.map(|_| ())
        })
    }
}
