//! Bucket request and error measurements from the retained raw edge and hourly states.
use super::monitor_store::{self as store, DAY, HOUR, Res, bad};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Default)]
struct Point {
    samples: i128,
    sum: i128,
    observed: i128,
    errors: i128,
}

pub(crate) fn scenario_trend(tenant: &Path, state: &Value, p: &Value) -> Res<Value> {
    let field = |key| {
        p[key]
            .as_str()
            .ok_or_else(|| store::Fail::Bad(format!("missing {key}")))
    };
    let scenario = field("scenario")?;
    let start = store::iso_micros(field("start")?)?;
    let raw_bucket = field("bucket")?;
    let mut parts = raw_bucket.split_whitespace();
    let count = parts.next().and_then(|v| v.parse::<i64>().ok());
    let unit = match parts.next().unwrap_or("").trim_end_matches('s') {
        "microsecond" => 1,
        "second" => 1_000_000,
        "minute" => 60_000_000,
        "hour" => HOUR,
        "day" => DAY,
        _ => return bad("invalid bucket"),
    };
    let bucket = count
        .and_then(|n| n.checked_mul(unit))
        .filter(|n| *n > 0 && parts.next().is_none())
        .ok_or_else(|| store::Fail::Bad("invalid bucket".into()))?;
    let hour = start.div_euclid(HOUR) * HOUR;
    let mut points = BTreeMap::new();
    for (raw, hourly, measure) in [
        ("requests_raw_sm", "hours_requests_raw_sm", "response_time"),
        ("requests_error_sm", "monitor_error_hours", "count"),
    ] {
        let errors = raw == "requests_error_sm";
        let day = start.div_euclid(DAY);
        let edge = hour != start
            && (state["expired"][raw].as_i64().is_none_or(|d| d <= day)
                || state["parts"][raw].get(day.to_string()).is_some());
        let boundary = if edge { hour + HOUR } else { hour };
        for detail in [false, true] {
            if detail && !edge {
                continue;
            }
            let stream = if detail { raw } else { hourly };
            let mut columns = vec![
                if detail { "time" } else { "bucket" },
                "scenario_name",
                "thread_group_name",
                "sampler_name",
            ];
            match (detail, errors) {
                (true, false) | (false, true) => columns.push(measure),
                (false, false) => {
                    columns.extend(["samples", "response_time_sum", "response_time_count"])
                }
                (true, true) => {}
            }
            store::scan_window(
                tenant,
                state,
                stream,
                &columns,
                if detail { start } else { boundary },
                detail.then_some(boundary),
                |time, row| {
                    if row[1].as_str() != Some(scenario)
                        || ["group", "sampler"]
                            .iter()
                            .enumerate()
                            .any(|(i, k)| !p[k].is_null() && row[i + 2] != p[k])
                    {
                        return;
                    }
                    // SQL ordering for these chart dimensions puts missing names last.
                    let dimension =
                        |i: usize| (row[i].is_null(), row[i].as_str().unwrap_or("").to_owned());
                    let point: &mut Point = points
                        .entry((time.div_euclid(bucket) * bucket, dimension(2), dimension(3)))
                        .or_default();
                    if errors {
                        point.errors += if detail {
                            1
                        } else {
                            i128::from(row[4].as_i64().unwrap_or(0))
                        };
                    } else if detail {
                        point.samples += 1;
                        if let Some(value) = row[4].as_i64() {
                            point.sum += i128::from(value);
                            point.observed += 1;
                        }
                    } else {
                        point.samples += i128::from(row[4].as_i64().unwrap_or(0));
                        point.sum += i128::from(row[5].as_i64().unwrap_or(0));
                        point.observed += i128::from(row[6].as_i64().unwrap_or(0));
                    }
                },
            )?;
        }
    }
    let mut rows = Vec::new();
    for ((bucket, (missing_group, group), (missing_sampler, sampler)), point) in points {
        if point.samples == 0 {
            continue;
        }
        rows.push(json!({"b":store::date_string(bucket)?, "thread_group_name":(!missing_group).then_some(group),
            "sampler_name":(!missing_sampler).then_some(sampler), "cnt":i64::try_from(point.samples).map_err(store::storage)?,
            "avg_rt":(point.observed != 0).then(|| point.sum as f64 / point.observed as f64),
            "errs":i64::try_from(point.errors).map_err(store::storage)?}));
    }
    Ok(Value::Array(rows))
}

/// Group a projected stream by its text dimensions and optional UTC bucket.
pub(crate) fn reduce(tenant: &Path, state: &Value, p: &Value, aggregate: bool) -> Res<Value> {
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        stream: String,
        start_us: i64,
        end_us: Option<i64>,
        columns: Vec<String>,
        #[serde(default)]
        filters: BTreeMap<String, Value>,
        #[serde(default)]
        coalesce: store::Aliases,
        #[serde(default)]
        required: Vec<String>,
        bucket_us: Option<i64>,
        metric: Option<String>,
        weight: Option<String>,
        max_text: Option<String>,
        elapsed_ms: Option<String>,
        #[serde(default)]
        percentiles: Vec<f64>,
    }
    #[derive(Default)]
    struct Stats {
        count: u64,
        observed: u64,
        sum: f64,
        histogram: Value,
        weight: f64,
        max_text: Option<String>,
        first_start: Option<i64>,
        min: Option<f64>,
        max: Option<f64>,
        first: i64,
        last: i64,
    }
    let req: Request =
        serde_json::from_value(p.clone()).map_err(|e| store::Fail::Bad(e.to_string()))?;
    let schema = store::columns(&req.stream)?;
    if (!aggregate && (req.columns.is_empty() || req.bucket_us.is_some() || req.metric.is_some()))
        || req.bucket_us.is_some_and(|size| size <= 0)
        || schema[0].1 != "TIMESTAMPTZ"
        || req.columns.iter().any(|column| {
            if req.coalesce.contains_key(column) {
                return false;
            }
            !schema
                .iter()
                .any(|(name, kind)| name == column && matches!(kind.as_str(), "VARCHAR" | "UUID"))
        })
    {
        return bad("invalid dimensions or bucket");
    }
    if req.filters.keys().chain(&req.required).any(|name| {
        !req.coalesce.contains_key(name) && !schema.iter().any(|(field, _)| field == name)
    }) {
        return bad("invalid filter");
    }
    let mut projection = vec![schema[0].0.as_str()];
    projection.extend(req.columns.iter().map(String::as_str));
    let filters = projection.len();
    projection.extend(req.filters.keys().map(String::as_str));
    let required = projection.len();
    projection.extend(req.required.iter().map(String::as_str));
    let metric = projection.len();
    if let Some(name) = &req.metric {
        if !schema.iter().any(|(col, kind)| {
            col == name
                && matches!(
                    kind.as_str(),
                    "INTEGER" | "BIGINT" | "DOUBLE" | "NUMERIC" | "BOOLEAN"
                )
        }) {
            return bad("invalid metric");
        }
        projection.push(name);
    }
    if !req.percentiles.is_empty()
        && (!aggregate
            || !req.metric.as_ref().is_some_and(|metric| {
                schema.iter().any(|(name, kind)| {
                    name == metric && matches!(kind.as_str(), "INTEGER" | "BIGINT")
                })
            })
            || req.percentiles.iter().any(|p| !(0.0..=1.0).contains(p)))
    {
        return bad("invalid percentile request");
    }
    let mut indices = [None; 3];
    for (slot, field) in indices
        .iter_mut()
        .zip([&req.weight, &req.max_text, &req.elapsed_ms])
    {
        if let Some(name) = field {
            if !schema.iter().any(|(n, _)| n == name) {
                return bad("unknown measure column");
            }
            *slot = Some(projection.len());
            projection.push(name);
        }
    }
    let [weight, max_text, elapsed] = indices;
    let mut groups = BTreeMap::new();
    store::scan_fields(
        tenant,
        state,
        &req.stream,
        &projection,
        &req.coalesce,
        req.start_us,
        req.end_us,
        |time, row| {
            if row[filters..required]
                .iter()
                .zip(req.filters.values())
                .any(|(value, filter)| match filter {
                    Value::Array(items) => !items.contains(value),
                    v => v != value,
                })
                || row[required..metric].iter().any(Value::is_null)
            {
                return;
            }
            let dimensions = row[1..filters]
                .iter()
                .map(|value| (value.is_null(), value.as_str().unwrap_or("").to_owned()))
                .collect::<Vec<_>>();
            let bucket = req.bucket_us.map(|size| time.div_euclid(size) * size);
            let point: &mut Stats = groups.entry((bucket, dimensions)).or_default();
            if aggregate {
                if point.count == 0 {
                    point.first = time;
                    point.last = time
                }
                point.count += 1;
                point.first = point.first.min(time);
                point.last = point.last.max(time);
                if let Some(text) = max_text.and_then(|i| row[i].as_str()) {
                    if point.max_text.as_deref().is_none_or(|old| text > old) {
                        point.max_text = Some(text.to_owned());
                    }
                }
                if let Some(first) = elapsed
                    .and_then(|i| row[i].as_i64())
                    .and_then(|ms| ms.checked_mul(1000))
                    .and_then(|us| time.checked_sub(us))
                {
                    point.first_start = Some(point.first_start.map_or(first, |old| old.min(first)));
                }
                let row_weight = weight.map_or(1., |i| row[i].as_f64().unwrap_or_default());
                point.weight += row_weight;
                if let Some(value) =
                    req.metric
                        .as_ref()
                        .and_then(|_| row.get(metric))
                        .and_then(|v| {
                            v.as_f64()
                                .or_else(|| v.as_bool().map(|b| f64::from(u8::from(b))))
                        })
                {
                    point.observed += 1;
                    point.sum += row_weight * value;
                    if !req.percentiles.is_empty()
                        && let Some(n) = row[metric].as_i64()
                    {
                        let count = &mut point.histogram[n.to_string()];
                        *count = json!(count.as_u64().unwrap_or(0) + 1);
                    }
                    point.min = Some(point.min.map_or(value, |n| n.min(value)));
                    point.max = Some(point.max.map_or(value, |n| n.max(value)));
                }
            }
        },
    )?;
    let mut out = Vec::with_capacity(groups.len());
    for ((bucket, dimensions), point) in groups {
        let mut item: serde_json::Map<_, _> = req
            .columns
            .iter()
            .cloned()
            .zip(
                dimensions
                    .into_iter()
                    .map(|(null, s)| if null { Value::Null } else { Value::String(s) }),
            )
            .collect();
        if aggregate {
            if let Some(bucket) = bucket {
                item.insert("b".into(), json!(store::date_string(bucket)?));
            }
            for (name, value) in [
                ("count", json!(point.count)),
                ("first", json!(store::date_string(point.first)?)),
                ("last", json!(store::date_string(point.last)?)),
            ] {
                item.insert(name.into(), value);
            }
            if req.metric.is_some() {
                for (name, value) in [
                    ("sum", json!(point.sum)),
                    ("observed", json!(point.observed)),
                    ("min", json!(point.min)),
                    ("max", json!(point.max)),
                ] {
                    item.insert(name.into(), value);
                }
            }
        }
        if weight.is_some() {
            item.insert("weight".into(), json!(point.weight));
        }
        if max_text.is_some() {
            item.insert("max_text".into(), json!(point.max_text));
        }
        if elapsed.is_some() {
            item.insert("first_start_us".into(), json!(point.first_start));
        }
        if !req.percentiles.is_empty() {
            let percentiles = req
                .percentiles
                .iter()
                .map(|&p| super::monitor_native::percentile(&point.histogram, p))
                .collect::<Res<Vec<_>>>()?;
            item.insert("percentiles".into(), Value::Array(percentiles));
        }
        out.push(Value::Object(item));
    }
    Ok(Value::Array(out))
}
