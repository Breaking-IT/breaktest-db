//! Immutable TimescaleDB aggregates survive independently of expired raw streams.
//! Stream the snapshot; never reconstruct deleted samples or percentile distributions.
use super::*;
use std::io::{BufRead, Seek, SeekFrom};
pub(super) const NAME: &str = "retained-timescaledb-v1.jsonl.zstd";
const TABLES: [&str; 4] = [
    "requests_aggregated_1s",
    "requests_run_aggregated",
    "transactions_run_aggregated",
    "tests_aggregated",
];
fn file(s: &State) -> Result<File> {
    let path = s.root.join(NAME);
    if fs::symlink_metadata(&path)
        .map_err(|_| "503 retained snapshot missing")?
        .file_type()
        .is_symlink()
    {
        return Err("503 retained snapshot symlink".into());
    }
    File::open(path).map_err(|_| "503 retained snapshot read".into())
}
fn reader(s: &State) -> Result<impl BufRead> {
    Ok(std::io::BufReader::new(
        zstd::stream::read::Decoder::new(file(s)?).map_err(|_| "503 retained compression")?,
    ))
}
fn line(r: &mut impl BufRead) -> Result<Option<String>> {
    let mut line = String::new();
    r.take(1_048_577)
        .read_line(&mut line)
        .map_err(|_| "503 retained row read")?;
    if line.is_empty() {
        return Ok(None);
    }
    if line.len() > 1_048_576 || !line.ends_with('\n') {
        return Err("503 retained row exceeds limit or truncated".into());
    }
    Ok(Some(line))
}
fn parse(line: &str) -> Result<Value> {
    serde_json::from_str(line).map_err(|_| "503 invalid retained JSON".into())
}
pub(super) fn header(s: &State) -> Result<Option<Value>> {
    if !s.root.join(NAME).exists() {
        return Ok(None);
    }
    let mut r = reader(s)?;
    let h = parse(&line(&mut r)?.ok_or("503 retained header missing")?)?;
    if h["format"] != "breaktest-retained-timescaledb-v1"
        || h["run_id"] != s.config["run_id"]
        || !h["origin_us"].as_i64().is_some_and(|n| n >= 0)
        || !h["end_us"].as_i64().is_some_and(|n| {
            n > h["origin_us"].as_i64().unwrap_or(i64::MAX) && n <= MAX_SECONDS * 1_000_000
        })
    {
        return Err("503 retained identity or bounds".into());
    }
    Ok(Some(h))
}
// Rows can straddle independent zstd frames. Record where each frame's
// first complete row starts and the bounds of every row that starts there.
pub(super) struct Frame {
    offset: u64,
    skip: u64,
    rows: usize,
    tables: u8,
    min: i64,
    max: i64,
}
fn classify(bytes: &[u8]) -> Result<(usize, Option<i64>)> {
    // The migration writer uses this prefix for the dominant one-second rows.
    // Other layouts use the JSON parser, including reordered object keys.
    const PREFIX: &[u8] = br#"{"table":"requests_aggregated_1s","row":{"time":"#;
    if let Some(rest) = bytes.strip_prefix(PREFIX)
        && let Some(end) = rest.iter().take(21).position(|&b| b == b',')
        && let Some(t) = std::str::from_utf8(&rest[..end])
            .ok()
            .and_then(|s| s.parse().ok())
    {
        return Ok((0, Some(t)));
    }
    let v: Value = serde_json::from_slice(bytes).map_err(|_| "503 invalid retained JSON")?;
    let table = TABLES
        .iter()
        .position(|t| v["table"].as_str() == Some(t))
        .ok_or("503 retained table")?;
    Ok((
        table,
        if table == 0 {
            Some(v["row"]["time"].as_i64().ok_or("503 retained time")?)
        } else {
            None
        },
    ))
}
fn build_index(s: &State) -> Result<Vec<Frame>> {
    let mut input = BufReader::new(file(s)?);
    let mut frames = Vec::<Frame>::new();
    let mut partial = Vec::new();
    let mut owner = None;
    let mut header = true;
    while !input
        .fill_buf()
        .map_err(|_| "503 retained frame")?
        .is_empty()
    {
        let offset = input
            .stream_position()
            .map_err(|_| "503 retained position")?;
        let decoder = zstd::stream::read::Decoder::with_buffer(&mut input)
            .map_err(|_| "503 retained compression")?
            .single_frame();
        let mut frame = BufReader::new(decoder);
        let mut pos = 0;
        let mut current = None;
        loop {
            let before = partial.len();
            let n = (&mut frame)
                .take((1_048_577 - before) as u64)
                .read_until(b'\n', &mut partial)
                .map_err(|_| "503 retained row read")?;
            if n == 0 {
                break;
            }
            if partial.len() > 1_048_576 {
                return Err("503 retained row exceeds limit".into());
            }
            if before == 0 && !header {
                owner = Some(*current.get_or_insert_with(|| {
                    frames.push(Frame {
                        offset,
                        skip: pos,
                        rows: 0,
                        tables: 0,
                        min: i64::MAX,
                        max: i64::MIN,
                    });
                    frames.len() - 1
                }));
            }
            pos += n as u64;
            if partial.last() == Some(&b'\n') {
                if let Some(i) = owner.take() {
                    let (table, time) = classify(&partial)?;
                    let f = &mut frames[i];
                    f.rows += 1;
                    f.tables |= 1 << table;
                    if let Some(t) = time {
                        f.min = f.min.min(t);
                        f.max = f.max.max(t);
                    }
                }
                header = false;
                partial.clear();
            }
        }
    }
    if !partial.is_empty() {
        return Err("503 truncated retained row".into());
    }
    Ok(frames)
}
fn scan(
    s: &State,
    tables: &[&str],
    range: Option<(i64, i64)>,
    mut f: impl FnMut(&str, &Value) -> Result<()>,
) -> Result<()> {
    scan_lines(s, tables, range, |line| visit_row(line, &mut f))
}

fn visit_row(line: &str, f: &mut impl FnMut(&str, &Value) -> Result<()>) -> Result<()> {
    let v = parse(line)?;
    let table = v["table"].as_str().ok_or("503 retained table")?;
    if !TABLES.contains(&table) || !v["row"].is_object() {
        return Err("503 unsupported retained row".into());
    }
    f(table, &v["row"])
}

fn scan_lines(
    s: &State,
    tables: &[&str],
    range: Option<(i64, i64)>,
    mut visit: impl FnMut(&str) -> Result<()>,
) -> Result<()> {
    let index = {
        let mut slot = s
            .retained_index
            .lock()
            .map_err(|_| "503 retained index lock")?;
        if slot.is_none() {
            *slot = Some(Arc::new(build_index(s)?));
        }
        Arc::clone(slot.as_ref().unwrap())
    };
    let mask = TABLES
        .iter()
        .enumerate()
        .filter(|(_, t)| tables.contains(t))
        .fold(0u8, |m, (i, _)| m | (1 << i));
    let mut source = file(s)?;
    let mut line = String::new();
    for frame in index
        .iter()
        .filter(|v| v.tables & mask != 0 && range.is_none_or(|(a, b)| v.max >= a && v.min < b))
    {
        source
            .seek(SeekFrom::Start(frame.offset))
            .map_err(|_| "503 retained seek")?;
        let mut data = BufReader::new(
            zstd::stream::read::Decoder::new(&mut source).map_err(|_| "503 retained frame")?,
        );
        std::io::copy(&mut (&mut data).take(frame.skip), &mut std::io::sink())
            .map_err(|_| "503 retained frame offset")?;
        for _ in 0..frame.rows {
            line.clear();
            (&mut data)
                .take(1_048_577)
                .read_line(&mut line)
                .map_err(|_| "503 retained row read")?;
            if line.len() > 1_048_576 || !line.ends_with('\n') {
                return Err("503 retained row exceeds limit or truncated".into());
            }
            visit(&line)?;
        }
    }
    Ok(())
}
pub(super) fn verify(s: &State) -> Result<Option<Value>> {
    let Some(h) = header(s)? else { return Ok(None) };
    let mut r = reader(s)?;
    line(&mut r)?;
    let mut hash = Sha256::new();
    let mut counts = BTreeMap::<String, u64>::new();
    while let Some(l) = line(&mut r)? {
        let v = parse(&l)?;
        let table = v["table"].as_str().ok_or("503 retained table")?;
        if !TABLES.contains(&table) || !v["row"].is_object() {
            return Err("503 retained table schema".into());
        }
        if table == "requests_aggregated_1s" {
            let row = &v["row"];
            if !row["time"].as_i64().is_some_and(|n| {
                n >= h["origin_us"].as_i64().unwrap() && n < h["end_us"].as_i64().unwrap()
            }) || !row["count"].as_i64().is_some_and(|n| n >= 0)
                || !row["error_count"]
                    .as_i64()
                    .is_some_and(|n| n >= 0 && n <= row["count"].as_i64().unwrap_or(-1))
            {
                return Err("503 invalid retained aggregate".into());
            }
        } else if v["row"]["run_id"] != s.config["run_id"] {
            return Err("503 retained row identity".into());
        }
        hash.update(l.as_bytes());
        *counts.entry(table.into()).or_default() += 1;
    }
    if hex::encode(hash.finalize()) != h["rows_sha256"].as_str().unwrap_or("")
        || TABLES
            .iter()
            .any(|t| h["tables"][t]["rows"].as_u64() != Some(counts.get(*t).copied().unwrap_or(0)))
    {
        return Err("503 retained snapshot checksum or count mismatch".into());
    }
    Ok(Some(h))
}
fn matches(q: &Value, r: &Value) -> bool {
    q["filters"].as_object().is_none_or(|filters| {
        filters.iter().all(|(k, v)| {
            if let Some(a) = v.as_array() {
                a.contains(&r[k])
            } else {
                *v == r[k]
            }
        })
    })
}
fn response(columns: Value, rows: Vec<Value>, h: &Value) -> Value {
    json!({"columns":columns,"rows":rows,"data_availability":h["raw"],"coverage":{"sealed":true,"frontier_us":h["end_us"],"retained_data":h["raw"]}})
}
pub(super) fn answer(s: &State, q: &Value) -> Result<Option<Value>> {
    let Some(h) = header(s)? else { return Ok(None) };
    let table = q["table"].as_str().unwrap_or("");
    if table == "retained_snapshot" {
        return verify(s);
    }
    if table == "summary_bounds" {
        return Ok(Some(
            json!({"min_us":h["origin_us"],"max_us":h["end_us"].as_i64().unwrap()-1,"total_requests":h["expected_requests"],"total_errors":h["expected_errors"],"data_availability":h["raw"]}),
        ));
    }
    if table == "retained_relation" {
        let name = q["relation"]
            .as_str()
            .filter(|t| TABLES.contains(t))
            .ok_or("400 retained relation")?;
        let mut rows = vec![];
        scan(s, &[name], None, |t, r| {
            if t == name {
                if rows.len() >= 100_000 {
                    return Err("413 retained relation limit".into());
                }
                rows.push(r.clone());
            }
            Ok(())
        })?;
        return Ok(Some(json!({"rows":rows,"data_availability":h["raw"]})));
    }
    if table == "run_peaks" {
        let mut items = vec![];
        let mut total = Value::Null;
        scan(
            s,
            &["requests_run_aggregated", "tests_aggregated"],
            None,
            |t, r| {
                if t == "requests_run_aggregated" {
                    items.push(json!([
                        r["sampler_name"],
                        r["transaction_name"],
                        r["max_rpm"]
                    ]));
                }
                if t == "tests_aggregated" {
                    total = r.clone();
                }
                Ok(())
            },
        )?;
        return Ok(Some(
            json!({"requests":{"columns":["sampler_name","transaction_name","max_rpm"],"rows":items},"requests_max_rpm":total["sampler_max_rpm"],"transactions_max_rpm":total["transaction_max_rpm"],"requests_bounds":[h["origin_us"],h["end_us"].as_i64().unwrap()-1],"transactions_bounds":[h["origin_us"],h["end_us"].as_i64().unwrap()-1]}),
        ));
    }
    if table == "transactions_run_aggregated"
        || (table == "requests_aggregated_1s" && q["final_statistics"] == true)
    {
        let sampler = table != "transactions_run_aggregated";
        let names = if sampler {
            vec![
                "sampler_name",
                "transaction_name",
                "total_count",
                "total_errors",
                "min",
                "max",
                "avg",
                "percentiles",
            ]
        } else {
            vec![
                "transaction_name",
                "min_response_time",
                "avg_response_time",
                "p50_response_time",
                "p75_response_time",
                "p90_response_time",
                "p95_response_time",
                "p99_response_time",
                "max_response_time",
                "max_rpm",
                "count",
                "failed_count",
            ]
        };
        let source = if sampler {
            "requests_run_aggregated"
        } else {
            table
        };
        let mut rows = vec![];
        scan(s, &[source], None, |t, r| {
            if t == source && matches(q, r) {
                if rows.len() >= 100_000 {
                    return Err("413 retained summary limit".into());
                }
                rows.push(if sampler {
                    json!([
                        r["sampler_name"],
                        r["transaction_name"],
                        r["count"],
                        r["failed_count"],
                        r["min_response_time"],
                        r["max_response_time"],
                        r["avg_response_time"],
                        [
                            r["p50_response_time"],
                            r["p75_response_time"],
                            r["p90_response_time"],
                            r["p95_response_time"],
                            r["p99_response_time"]
                        ]
                    ])
                } else {
                    Value::Array(names.iter().map(|n| r[n].clone()).collect())
                });
            }
            Ok(())
        })?;
        rows.sort_by_key(|r| {
            (
                r[0].is_null(),
                r[0].as_str().map(str::to_owned),
                r[1].is_null(),
                r[1].as_str().map(str::to_owned),
            )
        });
        return Ok(Some(response(json!(names), rows, &h)));
    }
    // Non-final cumulative statistics are raw-detail views (live dashboard SQL
    // reads requests_raw), so retain their original remaining-row semantics.
    if table != "requests_aggregated_1s" || q["collapse_time"] == true {
        return Ok(None);
    }
    let start = q["start_us"].as_i64().ok_or("400 start_us")?;
    let end = q["end_us"].as_i64().ok_or("400 end_us")?;
    if start < 0 || end <= start {
        return Err("400 retained query bounds".into());
    }
    let mut rows = vec![];
    let compact_ratios = q["retained_response_sum"] == true;
    let metrics = q["comparison_bucket_us"]
        .as_i64()
        .or_else(|| q["metrics_bucket_us"].as_i64());
    let sampler = q["sampler_bucket_us"].as_i64();
    if metrics.is_some_and(|n| n <= 0) || sampler.is_some_and(|n| n < 0) {
        return Err("400 retained bucket width".into());
    }
    if metrics.is_some() || sampler.is_some() {
        return bucketed_chart(s, q, &h, start, end, metrics, sampler, compact_ratios).map(Some);
    }
    scan(s, &[TABLES[0]], Some((start, end)), |t, r| {
        if t != TABLES[0] || !matches(q, r) {
            return Ok(());
        }
        let time = r["time"].as_i64().ok_or("503 retained time")?;
        if time < start || time >= end {
            return Ok(());
        }
        let count = r["count"].as_i64().ok_or("503 retained count")?;
        let errors = r["error_count"].as_i64().ok_or("503 retained errors")?;
        if rows.len() >= 100_000 {
            return Err("413 retained query rows".into());
        }
        // These are exact retained decimal ratios, not invented raw samples.
        rows.push(json!([
            time,
            r["sampler_name"],
            r["transaction_name"],
            count,
            errors,
            count - errors,
            [
                r["mean_response_time"],
                r["mean_latency"],
                r["mean_connect_time"],
                r["bytes_in"],
                r["bytes_out"]
            ],
            [
                if r["mean_response_time"].is_null() {
                    0
                } else {
                    1
                },
                if r["mean_latency"].is_null() { 0 } else { 1 },
                if r["mean_connect_time"].is_null() {
                    0
                } else {
                    1
                },
                1,
                1
            ],
            null,
            null,
            null,
            null
        ]));
        Ok(())
    })?;
    let columns = json!([
        "time",
        "sampler_name",
        "transaction_name",
        "count",
        "error_count",
        "successful",
        "sums",
        "counts",
        "min",
        "max",
        "all_histogram",
        "success_histogram"
    ]);
    Ok(Some(response(columns, rows, &h)))
}

// Borrow unescaped names and numeric text directly from the reusable line buffer.
// Escaped labels are decoded by serde before interning.
#[derive(serde::Deserialize)]
struct Field<'a>(#[serde(borrow)] std::borrow::Cow<'a, str>);

#[derive(serde::Deserialize)]
struct ChartRow<'a> {
    time: i64,
    count: i64,
    error_count: i64,
    #[serde(borrow)]
    sampler_name: Option<Field<'a>>,
    #[serde(borrow)]
    transaction_name: Option<Field<'a>>,
    #[serde(borrow)]
    mean_response_time: Option<Field<'a>>,
    #[serde(borrow)]
    mean_connect_time: Option<Field<'a>>,
}

#[derive(Default)]
struct ChartBucket {
    count: i64,
    errors: i64,
    response: indexed::DecimalMean,
    connect: indexed::DecimalMean,
    ratios: Vec<Value>,
}

#[derive(Default)]
struct Names {
    ids: HashMap<String, usize>,
    labels: Vec<String>,
}
impl Names {
    fn id(&mut self, name: Option<&str>) -> Option<usize> {
        name.map(|name| {
            if let Some(&id) = self.ids.get(name) {
                return id;
            }
            let id = self.labels.len();
            self.labels.push(name.to_owned());
            self.ids.insert(name.to_owned(), id);
            id
        })
    }
    fn label(&self, id: Option<usize>) -> Option<&str> {
        id.map(|id| self.labels[id].as_str())
    }
}

fn bucketed_chart(
    s: &State,
    q: &Value,
    h: &Value,
    start: i64,
    end: i64,
    metrics: Option<i64>,
    sampler: Option<i64>,
    compact_ratios: bool,
) -> Result<Value> {
    let width = metrics.or(sampler).unwrap();
    let comparison = q["comparison_bucket_us"].is_i64();
    let origin = if comparison {
        q["bucket_origin_us"]
            .as_i64()
            .filter(|v| (0..=start).contains(v))
            .ok_or("400 comparison bucket origin")?
    } else {
        0
    };
    let mut buckets = HashMap::<(i64, Option<usize>, Option<usize>), ChartBucket>::new();
    let mut names = Names::default();
    let mut ratio_count = 0;
    let mut add = |r: ChartRow<'_>| -> Result<()> {
        if r.time < start || r.time >= end {
            return Ok(());
        }
        let time = if width > 0 {
            origin + (r.time - origin).div_euclid(width) * width
        } else {
            r.time
        };
        let (sampler_id, transaction_id) = if metrics.is_some() {
            (None, None)
        } else {
            (
                names.id(r.sampler_name.as_ref().map(|v| v.0.as_ref())),
                names.id(r.transaction_name.as_ref().map(|v| v.0.as_ref())),
            )
        };
        let key = (time, sampler_id, transaction_id);
        if buckets.len() >= 100_000 && !buckets.contains_key(&key) {
            return Err("413 retained query groups".into());
        }
        let bucket = buckets.entry(key).or_default();
        bucket.count = bucket
            .count
            .checked_add(r.count)
            .ok_or("503 retained count overflow")?;
        bucket.errors = bucket
            .errors
            .checked_add(r.error_count)
            .ok_or("503 retained error count overflow")?;
        if let Some(mean) = r.mean_response_time {
            bucket
                .response
                .add_weighted_decimal_text(&mean.0, if comparison { r.count } else { 1 })?;
            if sampler.is_some() && !compact_ratios {
                ratio_count += 1;
                if ratio_count > 100_000 {
                    return Err("413 retained sampler ratios".into());
                }
                bucket.ratios.push(json!([mean.0, 1]));
            }
        }
        if metrics.is_some()
            && !comparison
            && let Some(mean) = r.mean_connect_time
        {
            bucket.connect.add_decimal_text(&mean.0)?;
        }
        Ok(())
    };
    let unfiltered = q["filters"].as_object().is_none_or(|f| f.is_empty());
    scan_lines(s, &[TABLES[0]], Some((start, end)), |line| {
        // The exporter wraps each row in this envelope. The general reader
        // below also accepts reordered keys, other relations and row filters.
        if unfiltered
            && let Some(row) = line
                .strip_prefix(r#"{"table":"requests_aggregated_1s","row":"#)
                .and_then(|s| s.strip_suffix("}\n"))
            && let Ok(row) = serde_json::from_str::<ChartRow>(row)
        {
            return add(row);
        }
        visit_row(line, &mut |table, r| {
            if table != TABLES[0] || !matches(q, r) {
                return Ok(());
            }
            let time = r["time"].as_i64().ok_or("503 retained time")?;
            if time < start || time >= end {
                return Ok(());
            }
            let field = |key: &str| r[key].as_str().map(|s| Field(s.into()));
            for key in ["mean_response_time", "mean_connect_time"] {
                if (key == "mean_response_time" || metrics.is_some())
                    && !r[key].is_null()
                    && !r[key].is_string()
                {
                    return Err("503 retained decimal string".into());
                }
            }
            add(ChartRow {
                time,
                count: r["count"].as_i64().ok_or("503 retained count")?,
                error_count: r["error_count"].as_i64().ok_or("503 retained errors")?,
                sampler_name: field("sampler_name"),
                transaction_name: field("transaction_name"),
                mean_response_time: field("mean_response_time"),
                mean_connect_time: field("mean_connect_time"),
            })
        })
    })?;
    let mut groups: Vec<_> = buckets
        .into_iter()
        .map(|((t, s, x), b)| ((t, names.label(s), names.label(x)), b))
        .collect();
    groups.sort_unstable_by_key(|(k, _)| *k);
    let mut rows = Vec::with_capacity(groups.len());
    let columns = if comparison {
        for ((t, _, _), b) in groups {
            let sum = b
                .response
                .sum_ratio()
                .map_or(json!(0), |pair| pair[0].clone());
            rows.push(json!([t, b.count, sum]));
        }
        json!(["time", "count", "weighted_response_sum"])
    } else if metrics.is_some() {
        for ((t, _, _), b) in groups {
            rows.push(json!([
                t,
                b.count,
                b.response.decimal(),
                b.connect.decimal(),
                b.response.state(),
                b.connect.state()
            ]));
        }
        json!([
            "time",
            "count",
            "response_mean",
            "connect_mean",
            "response_state",
            "connect_state"
        ])
    } else {
        for ((t, s, x), b) in groups {
            let ratios = if compact_ratios {
                b.response.sum_ratio().into_iter().collect()
            } else {
                b.ratios
            };
            rows.push(json!([t, s, x, b.count, b.errors, ratios]));
        }
        json!([
            "time",
            "sampler_name",
            "transaction_name",
            "count",
            "error_count",
            "response_ratios"
        ])
    };
    Ok(response(columns, rows, h))
}
