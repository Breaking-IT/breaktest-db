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
        let p = projection_for(
            q,
            table,
            sql_views::schema(table)
                .ok_or("400 unknown SQL table")?
                .layout(),
        )?;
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
                for (&id, pair) in engine.labels.iter() {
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
                    plan.scan_numeric_while(false, |r| {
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
                    plan.scan_numeric_while(false, |r| {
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
        let p = projection_for(
            q,
            table,
            sql_views::schema(table)
                .ok_or("400 unknown SQL table")?
                .layout(),
        )?;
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
                for series in engine.series.rows.iter() {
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
                plan.scan_numeric_while(false, |values| {
                    if !dictionary.is_empty() {
                        let Some(series) = &dictionary[values[1].unwrap() as usize] else {
                            return true;
                        };
                        for (&(i, _), value) in labels.iter().zip(series) {
                            // The row is scratch space. Reuse label capacity across
                            // samples instead of allocating every dictionary value.
                            match (&mut row[i], value) {
                                (Value::String(dst), Value::String(src)) => dst.clone_from(src),
                                (dst, src) => dst.clone_from(src),
                            }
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

use crate::engine::selection::label_matches;
#[path = "../request_filter.rs"]
mod request_filter;
enum Field {
    Series(usize),
    Number(usize),
}

fn request_field(i: usize) -> Field {
    match i {
        1..=5 => Field::Series([6, 4, 1, 0, 2][i - 1]),
        8 => Field::Series(3),
        0 => Field::Number(0),
        6 | 7 => Field::Number(i - 4),
        9..=11 => Field::Number(i - 5),
        _ => unreachable!(),
    }
}

/// Keep filtering and the scan-order limit identical for the embedded and
/// HTTP paths. A series predicate has the same answer for every sample.
fn scan_requests(
    engine: &storage::live::LiveFiles,
    v: &Value,
    start: i64,
    end: i64,
    p: &Projection,
    mut take: impl FnMut(&[Option<i64>], &[(usize, Field)]) -> bool,
) {
    let field = |i| match request_field(i) {
        Field::Number(col) => Field::Number(p.physical.binary_search(&col).unwrap()),
        series => series,
    };
    let mut series_filters = Vec::new();
    let mut sample_filters = Vec::new();
    for (name, wanted) in v["filters"].as_object().into_iter().flatten() {
        let Some(i) = p.c.iter().position(|(n, _)| n == name) else {
            return;
        };
        match field(i) {
            Field::Series(j) => series_filters.push((i, j, wanted)),
            Field::Number(j) => {
                sample_filters.push((j, request_filter::IntegerFilter::new(wanted)))
            }
        }
    }
    let check = |id: usize| {
        let series = &engine.series.rows[id];
        series_filters.iter().all(|&(i, j, wanted)| {
            if p.c[i].1 == "text" {
                let actual = series[j]
                    .as_deref()
                    .map(|b| std::str::from_utf8(b).unwrap());
                return label_matches(actual, wanted);
            }
            let actual = cell(&series[j], &p.c[i].1);
            wanted
                .as_array()
                .map_or_else(|| *wanted == actual, |options| options.contains(&actual))
        })
    };
    let limit = v["limit"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(usize::MAX);
    let mut remaining = limit;
    if limit == 0 {
        return;
    }
    use crate::engine::selection::Match;
    // A complete dictionary can rule out the entire run, including pending
    // rows. For larger dictionaries amortize classification only over full
    // scans. Keep narrow windows and LIMIT queries lazy.
    let count = engine.series.rows.len();
    let allowed = crate::engine::selection::Dictionary::new(if series_filters.is_empty() {
        0
    } else {
        count.min(4096)
    });
    let mut filtered = allowed.len() != 0;
    let classify = count <= 256
        || (limit == usize::MAX
            && engine
                .raw_inventory()
                .0
                .is_some_and(|(lo, hi)| start <= lo && hi < end));
    if filtered
        && count == allowed.len()
        && classify
        && series_filters
            .iter()
            .all(|(_, _, v)| v.as_array().is_none_or(|a| a.len() <= 64))
    {
        let hits = (0..count).map(|id| allowed.matches(id, || check(id)));
        match Match::classify(hits) {
            Match::None => return,
            Match::All => filtered = false,
            Match::Some => {}
        }
    }
    let accept = |id: usize| allowed.matches(id, || check(id));
    let columns: Vec<_> = p.selected.iter().map(|&i| (i, field(i))).collect();
    // Keep block checks conservative for IDs outside the cache.
    let possible = |id: usize| id >= allowed.len() || accept(id);
    let ids = (filtered && count <= 4096).then(|| {
        (0..count)
            .filter(|&i| possible(i))
            .map(|i| i as u32)
            .collect::<Vec<_>>()
    });
    engine.scan_numeric_blocks_while(
        "requests_raw",
        start,
        end,
        &p.physical,
        ids.as_deref(),
        limit != usize::MAX,
        |values| {
            if filtered && !accept(values[1].unwrap() as usize) {
                return true;
            }
            if !sample_filters
                .iter()
                .all(|(j, filter)| filter.matches(values[*j]))
            {
                return true;
            }
            if take(values, &columns) {
                remaining -= 1;
            }
            remaining != 0
        },
    );
}
