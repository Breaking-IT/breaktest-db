//! SQL-only layouts. Keep these out of the COPY registry and native wire schema.
use super::*;
use crate::engine::datasets::RunInput;
use crate::schema::{Dataset, Kind, Registry};
use std::sync::{LazyLock, RwLockReadGuard};

const SECOND: i64 = 1_000_000;
pub(in crate::engine) static CATALOG: LazyLock<Registry> = LazyLock::new(|| {
    let mut r = Registry::default();
    let mut metadata = tags::metadata_columns();
    metadata[0].1 = "timestamp with time zone".into();
    r.add(tags::METADATA, Kind::RunInput, metadata);
    let mut add = |name: &str, fields: &[(&str, &str)]| {
        r.add(
            name,
            Kind::RunView,
            std::iter::once(("time", "timestamp with time zone"))
                .chain(fields.iter().copied())
                .map(|(n, t)| (n.into(), t.into()))
                .collect(),
        );
    };
    let (n, f, t) = ("bigint", "double precision", "text");
    let requests = [
        ("sampler_name", t),
        ("transaction_name", t),
        ("count", n),
        ("error_count", n),
        ("successful", n),
        ("response_time_sum", n),
        ("response_latency_sum", n),
        ("connect_time_sum", n),
        ("response_size_sum", n),
        ("request_size_sum", n),
        ("response_time_count", n),
        ("response_latency_count", n),
        ("connect_time_count", n),
        ("response_size_count", n),
        ("request_size_count", n),
        ("min", n),
        ("max", n),
        ("mean_response_time", f),
        ("mean_latency", f),
        ("mean_connect_time", f),
    ];
    for name in ["requests_aggregated_1s", "requests_reduced"] {
        add(name, &requests);
    }
    add(
        "transaction_live",
        &[
            ("transaction_name", t),
            ("count", n),
            ("sum", n),
            ("n", n),
            ("min", n),
            ("max", n),
            ("passed", n),
            ("failed", n),
        ],
    );
    add("virtual_users_totals", &[("total", n), ("nodes", n)]);
    add(
        "error_groups",
        &[
            ("location", t),
            ("node_name", t),
            ("sampler_name", t),
            ("response_code", t),
            ("response_message", t),
            ("count", n),
        ],
    );
    add(
        "request_locations",
        &[("location", t), ("sum", n), ("count", n)],
    );
    add(
        "transaction_charts",
        &[("transaction_name", t), ("sum", n), ("count", n)],
    );
    add("jvm_chart", &[("node_name", t), ("value", f)]);
    add(
        "hardware_chart",
        &[("node_name", t), ("cpu", f), ("memory", f), ("network", f)],
    );
    add(
        "runtime_chart_buckets",
        &[("metric_name", t), ("generator", t), ("value", f)],
    );
    add(
        "hardware_chart_buckets",
        &[
            ("generator", t),
            ("cpu", f),
            ("memory", f),
            ("used", f),
            ("network", f),
        ],
    );
    add("tags", &[("tag", t), ("value", t)]);
    for (name, key) in [
        ("requests_by_tag", "sampler"),
        ("transactions_by_tag", "transaction"),
    ] {
        add(
            name,
            &[
                (key, t),
                ("count", n),
                ("errors", n),
                ("avg_ms", f),
                ("p95_ms", f),
                ("p99_ms", f),
            ],
        );
    }
    add(
        "final_statistics",
        &[
            ("sampler_name", t),
            ("transaction_name", t),
            ("total_count", n),
            ("total_errors", n),
            ("min", n),
            ("max", n),
            ("avg", f),
            ("p50", f),
            ("p75", f),
            ("p90", f),
            ("p95", f),
            ("p99", f),
        ],
    );
    add(
        "transactions_run_aggregated",
        &[
            ("run_id", t),
            ("transaction_name", t),
            ("min_response_time", f),
            ("avg_response_time", f),
            ("p50_response_time", f),
            ("p75_response_time", f),
            ("p90_response_time", f),
            ("p95_response_time", f),
            ("p99_response_time", f),
            ("max_response_time", f),
            ("max_rpm", f),
            ("count", n),
            ("failed_count", n),
        ],
    );
    add(
        "pooled_timings",
        &[
            ("source", t),
            ("avg", f),
            ("p50", f),
            ("p75", f),
            ("p90", f),
            ("p95", f),
            ("p99", f),
        ],
    );
    add(
        "summary_bounds",
        &[
            ("min_us", n),
            ("max_us", n),
            ("total_requests", n),
            ("total_errors", n),
        ],
    );
    add(
        "run_peaks",
        &[
            ("sampler_name", t),
            ("transaction_name", t),
            ("max_rpm", f),
            ("requests_max_rpm", f),
            ("transactions_max_rpm", f),
        ],
    );
    add(
        "sampler_counts",
        &[
            ("sampler_name", t),
            ("transaction_name", t),
            ("errors", n),
            ("success", n),
        ],
    );
    add(
        "response_times_by_response_code",
        &[
            ("response_code", t),
            ("success", "boolean"),
            ("count", n),
            ("sum", n),
            ("n", n),
        ],
    );
    for name in ["window_statistics", "transaction_window_statistics"] {
        add(
            name,
            &[
                ("transaction_name", t),
                ("sampler_name", t),
                ("count", n),
                ("failed_count", n),
                ("histogram", t),
            ],
        );
    }
    add(
        "requests_run_aggregated",
        &[
            ("sampler_name", t),
            ("transaction_name", t),
            ("count", n),
            ("failed_count", n),
            ("min_response_time", f),
            ("max_response_time", f),
            ("avg_response_time", f),
            ("p50_response_time", f),
            ("p75_response_time", f),
            ("p90_response_time", f),
            ("p95_response_time", f),
            ("p99_response_time", f),
        ],
    );
    add(
        "tests_aggregated",
        &[
            ("total_requests", n),
            ("total_errors", n),
            ("sampler_max_rpm", f),
            ("transaction_max_rpm", f),
        ],
    );
    add("generator_hardware", &[("statistics", t)]);
    add(
        "live_window",
        &[
            ("latest_us", n),
            ("stable_before_us", n),
            ("sealed", "boolean"),
            ("incarnation", t),
        ],
    );
    r
});

pub(in crate::engine) fn schema(name: &str) -> Option<&'static Dataset> {
    crate::schema::builtins()
        .get(name)
        .filter(|s| matches!(s.kind, Kind::RunInput | Kind::RunTelemetry))
        .or_else(|| CATALOG.get(name))
}

type Visit<'a> = dyn FnMut(RunInput<'_>) -> Result<bool> + 'a;

fn emit(name: &str, mut result: Value, origin: i64, visit: &mut Visit<'_>) -> Result<bool> {
    let width = CATALOG.get(name).unwrap().columns.len();
    let mut send = |mut row: Vec<Value>| {
        if row.len() != width {
            return Err(format!("409 unexpected {name} row shape"));
        }
        visit(RunInput::Row(&mut row))
    };
    if result["fallback"] == true {
        return Err("413 narrow the chart interval".into());
    }
    let start = Value::from(origin);
    match name {
        "tags" => {
            if let Some(tags) = result["tags"].as_object() {
                for (key, values) in tags {
                    for value in values.as_array().into_iter().flatten() {
                        if !send(vec![start.clone(), key.clone().into(), value.clone()])? {
                            return Ok(false);
                        }
                    }
                }
            }
            return Ok(true);
        }
        "pooled_timings" => {
            for source in ["requests", "transactions"] {
                let item = &result[source];
                if item.is_null() {
                    continue;
                }
                let mut row = vec![start.clone(), source.into(), item["avg"].clone()];
                row.extend((0..5).map(|i| item["percentiles"][i].clone()));
                if !send(row)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        "generator_hardware" => {
            return if result["statistics"].is_null() {
                Ok(true)
            } else {
                send(vec![start, result["statistics"].to_string().into()])
            };
        }
        "summary_bounds" | "live_window" => {
            if result.as_object().is_none_or(|o| o.is_empty()) {
                return Ok(true);
            }
            let mut row = vec![start];
            for c in &CATALOG.get(name).unwrap().columns[1..] {
                row.push(result[&c.name].take());
            }
            return send(row);
        }
        _ => {}
    }
    let retained = result.get("data_availability").is_some();
    let rows = if name == "run_peaks" {
        result["requests"]["rows"].take()
    } else {
        result["rows"].take()
    };
    let Value::Array(rows) = rows else {
        return Err(format!("409 {name} has no tabular result"));
    };
    for values in rows {
        let Value::Array(mut row) = values else {
            return Err("409 invalid view row".into());
        };
        match name {
            "requests_aggregated_1s" | "requests_reduced" => {
                if row.len() != 12 {
                    return Err("409 invalid request aggregate".into());
                }
                let tail = row.split_off(6);
                let sums = tail[0]
                    .as_array()
                    .filter(|v| v.len() == 5)
                    .ok_or("409 invalid metric sums")?;
                let counts = tail[1]
                    .as_array()
                    .filter(|v| v.len() == 5)
                    .ok_or("409 invalid metric counts")?;
                // Retained imports only know the means. Never infer historical
                // sample counts or label these means as exact sums.
                for array in [sums, counts] {
                    row.extend(array.iter().enumerate().map(|(i, v)| {
                        if retained && i < 3 {
                            Value::Null
                        } else {
                            v.clone()
                        }
                    }));
                }
                row.extend_from_slice(&tail[2..4]);
                for i in 0..3 {
                    let mean = if retained {
                        sums[i].as_f64().or_else(|| sums[i].as_str()?.parse().ok())
                    } else {
                        sums[i]
                            .as_f64()
                            .zip(counts[i].as_f64())
                            .filter(|(_, n)| *n > 0.)
                            .map(|(sum, n)| sum / n)
                    };
                    row.push(Value::from(mean));
                }
            }
            "response_times_by_response_code" => {
                let sum = row
                    .get(3)
                    .and_then(Value::as_str)
                    .and_then(|n| n.parse::<i64>().ok())
                    .ok_or("409 response sum overflow")?;
                row[3] = sum.into();
                row.insert(0, start.clone());
            }
            "window_statistics" | "transaction_window_statistics" => {
                let hist = row.pop().ok_or("409 missing histogram")?;
                row.push(Value::String(hist.to_string()));
                row.insert(0, start.clone());
            }
            "final_statistics" | "requests_run_aggregated" => {
                let pct = row.pop().ok_or("409 missing percentiles")?;
                row.insert(0, start.clone());
                row.extend((0..5).map(|i| pct[i].clone()));
            }
            "transactions_run_aggregated" => {
                // Older retained imports omit run_id in the transaction summary.
                if row.len() + 2 == width {
                    row.insert(0, Value::Null);
                }
                row.insert(0, start.clone());
            }
            "run_peaks" => {
                row.insert(0, start.clone());
                row.extend([
                    result["requests_max_rpm"].clone(),
                    result["transactions_max_rpm"].clone(),
                ]);
            }
            _ => {}
        }
        if !send(row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

// Sealed readers page through aligned one-second reductions. Live readers
// capture a single native snapshot and release the run guard before reduction.
pub(super) fn scan(
    state: RwLockReadGuard<'_, State>,
    q: &Value,
    visit: &mut Visit<'_>,
) -> Result<()> {
    let name = q["table"].as_str().unwrap();
    let origin = state.config["origin_us"].as_i64().unwrap_or(0);
    let from = q["start_us"].as_i64().unwrap();
    let until = q["end_us"].as_i64().unwrap();
    let summary = matches!(
        name,
        "final_statistics"
            | "requests_run_aggregated"
            | "tests_aggregated"
            | "response_times_by_response_code"
            | "window_statistics"
            | "transaction_window_statistics"
            | "transactions_run_aggregated"
            | "pooled_timings"
            | "summary_bounds"
            | "run_peaks"
            | "tags"
            | "generator_hardware"
            | "live_window"
    );
    if summary && !(from..until).contains(&origin) {
        return Ok(());
    }
    if !state.sealed && summary && !matches!(name, "live_window" | "tags") {
        return Err("409 this summary requires a sealed run".into());
    }
    let mut query = json!({"table":name});
    let last = (state.frontier * SECOND).max(state.window_bounds().0.saturating_add(1));
    let mut start = if summary {
        0
    } else {
        (origin / SECOND * SECOND).max(((from + SECOND - 1) / SECOND) * SECOND)
    };
    let stop = if summary {
        MAX_SECONDS * SECOND
    } else {
        ((until.min(last).min(MAX_SECONDS * SECOND) + SECOND - 1) / SECOND) * SECOND
    };
    if start >= stop {
        return Ok(());
    }
    match name {
        "sampler_counts" | "response_times_by_response_code" => {
            query = json!({"table":"request_analysis","mode":name.replace('_',"-"),"bucket_us":SECOND,"start_us":0,"end_us":MAX_SECONDS*SECOND});
        }
        "window_statistics" | "transaction_window_statistics" => {
            let requests = name == "window_statistics";
            let end = MAX_SECONDS * SECOND;
            if requests {
                let whole = json!({"table":"window_statistics","source":"requests","start_us":0,"end_us":end});
                if let Some(saved) = sealed_summary::answer(&state, &whole)? {
                    return emit(name, saved, origin, visit).map(|_| ());
                }
            }
            // Avoid constructing an intermediate JSON array per histogram bin.
            // Reuse the native typed reduction and render only requested bins.
            let groups = if requests {
                window_statistics::requests(&state, 0, end, false)
            } else {
                window_statistics::transactions(&state, 0, end, false)
            };
            let histogram = q["columns"]
                .as_array()
                .is_some_and(|cols| cols.iter().any(|c| c == "histogram"));
            for ((transaction, sampler), group) in groups {
                let mut row = vec![
                    origin.into(),
                    transaction.into(),
                    sampler.into(),
                    group.count.into(),
                    group.failed.into(),
                    Value::Null,
                ];
                if histogram {
                    let bins: Vec<_> = group.bins().into_iter().collect();
                    row[5] = serde_json::to_string(&bins)
                        .map_err(|_| "409 invalid histogram")?
                        .into();
                }
                if !visit(RunInput::Row(&mut row))? {
                    break;
                }
            }
            return Ok(());
        }
        "tests_aggregated" => {
            let mut bounds = state.read(&json!({"table":"summary_bounds"}))?;
            let mut peaks = state.read(&json!({"table":"run_peaks"}))?;
            let mut row = vec![
                origin.into(),
                bounds["total_requests"].take(),
                bounds["total_errors"].take(),
                peaks["requests_max_rpm"].take(),
                peaks["transactions_max_rpm"].take(),
            ];
            return visit(RunInput::Row(&mut row)).map(|_| ());
        }
        "final_statistics" | "requests_run_aggregated" => {
            query = json!({"table":"requests_aggregated_1s","collapse_time":true,"histograms":true,"final_statistics":true})
        }
        "requests_by_tag" => query["group_by"] = json!(["sampler"]),
        "transactions_by_tag" => query["group_by"] = json!(["transaction"]),
        _ => {}
    }
    if !summary {
        query["bucket_us"] = json!(SECOND);
        query["bucket_origin_us"] = json!(0);
    }
    let retained = state.root.join(retained::NAME).exists();
    // Bound a page by both elapsed time and the number of known series.
    let series = state.engine.as_ref().map_or(1, |e| e.labels.len().max(1));
    let page = (4096 / series).clamp(1, 30) as i64 * SECOND;
    while start < stop {
        crate::engine::memory::admit("/query")?;
        let end = if summary || !state.sealed {
            stop
        } else {
            stop.min(start.saturating_add(page))
        };
        if name == "runtime_chart_buckets" {
            query["gc_start_us"] = json!((origin / SECOND * SECOND).min(start));
        }
        if name == "hardware_chart_buckets" {
            query["samples_start_us"] = json!(start);
            query["samples_end_us"] = json!(end);
        }
        if !summary
            || matches!(
                name,
                "final_statistics" | "requests_run_aggregated" | "transactions_run_aggregated"
            )
        {
            query["start_us"] = json!(start);
            query["end_us"] = json!(end);
        }
        if !state.sealed {
            if end - start > 3600 * SECOND && !summary {
                return Err("413 limit live views to one hour".into());
            }
            if let Some(plan) = state.read_deferred(&query)? {
                drop(state);
                return emit(name, plan()?, origin, visit).map(|_| ());
            }
            if !matches!(
                name,
                "requests_aggregated_1s"
                    | "requests_reduced"
                    | "request_locations"
                    | "transaction_charts"
                    | "live_window"
            ) || (!summary && end - start > 60 * SECOND)
            {
                return Err(
                    "413 narrow live aggregate views to one minute or wait for sealing".into(),
                );
            }
            let answer = state.read(&query)?;
            drop(state);
            return emit(name, answer, origin, visit).map(|_| ());
        }
        let answer = if retained {
            state.read(&query)?
        } else if let Some(saved) = sealed_summary::answer(&state, &query)? {
            saved
        } else {
            state.read(&query)?
        };
        if !emit(name, answer, origin, visit)? {
            break;
        }
        start = end;
    }
    Ok(())
}
