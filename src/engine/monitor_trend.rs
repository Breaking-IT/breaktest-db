//! Scan each retained hourly block once per multi-scenario dashboard. Detail is
//! only needed for an unaligned first/last hour while that detail is retained.
use super::*;
use std::collections::BTreeSet;
const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
type Key = (String, String);
type ErrorKey = (i64, Option<String>);
type SeriesKey = (i64, Option<String>, Option<String>, Option<String>);
#[derive(Default)]
struct Point {
    sum: f64,
    observations: i64,
    count: i64,
    errors: i64,
    archived: bool,
}
#[derive(Default)]
struct Group {
    series: [BTreeMap<SeriesKey, Point>; 2],
    errors: BTreeMap<ErrorKey, (i64, Option<String>)>,
}
fn periods<'a>(catalog: &'a Value, stream: &str) -> impl Iterator<Item = (&'a String, &'a Value)> {
    catalog["parts"][stream].as_object().into_iter().flatten()
}
fn text_cell(row: &Row, i: usize) -> Option<String> {
    row[i]
        .as_ref()
        .map(|v| String::from_utf8_lossy(v).into_owned())
}
fn integer(row: &Row, i: usize) -> i64 {
    row[i].as_ref().map_or(0, |v| i64v(v))
}
fn foreach(
    tenant: &Path,
    catalog: &Value,
    stream: &str,
    lo: i64,
    hi: i64,
    mut consume: impl FnMut(&Row),
) -> Result<(), String> {
    if lo > hi {
        return Ok(());
    }
    for (key, parts) in periods(catalog, stream) {
        if let Ok(day) = key.parse::<i64>() {
            if day < lo.div_euclid(DAY) || day > hi.div_euclid(DAY) {
                continue;
            }
        } else if key.starts_with("m-") {
            let month = |ts| {
                chrono::DateTime::from_timestamp_micros(ts)
                    .unwrap()
                    .format("m-%Y-%m")
                    .to_string()
            };
            if key < &month(lo) || key > &month(hi) {
                continue;
            }
        }
        for part in parts.as_array().ok_or("invalid monitoring inventory")? {
            let name = part.as_str().ok_or("invalid monitoring segment")?;
            if name.len() != 32 || !name.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err("invalid monitoring segment".into());
            }
            monitor_segments::blocks(
                &tenant.join("segments").join(name),
                Some(lo),
                Some(hi),
                |_, source| {
                    codec::read_stream(source, |row| {
                        if row[0].is_some() && (lo..=hi).contains(&integer(&row, 0)) {
                            consume(&row);
                        }
                    });
                    Ok(())
                },
            )?;
        }
    }
    Ok(())
}
fn add_error(group: &mut Group, time: i64, name: Option<String>, count: i64, code: Option<String>) {
    let e = group
        .errors
        .entry((time.div_euclid(HOUR) * HOUR, name))
        .or_default();
    e.0 += count;
    if code > e.1 {
        e.1 = code;
    }
}
pub(crate) fn query(root: &Path, cid: &str, body: &[u8]) -> Result<Value, String> {
    let q: Value = serde_json::from_slice(body).map_err(|_| "400 trend payload")?;
    let lo = q["start"].as_i64().ok_or("400 trend start")?;
    let hi = q["end"].as_i64().ok_or("400 trend end")?;
    if hi
        .checked_sub(lo)
        .filter(|d| (0..=730 * DAY).contains(d))
        .is_none()
        || chrono::DateTime::from_timestamp_micros(lo).is_none()
        || chrono::DateTime::from_timestamp_micros(hi).is_none()
    {
        return Err("400 trend range".into());
    }
    let names: BTreeSet<&str> = q["names"]
        .as_array()
        .ok_or("400 trend scenarios")?
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let tenant = root.join(".monitoring").join(cid);
    let lock = File::open(tenant.join(".sweep.lock")).map_err(|_| "404 monitoring dataset")?;
    if lock.lock_shared().is_err() {
        return Err("503 monitoring lock".into());
    }
    let catalog: Value = serde_json::from_reader(
        File::open(tenant.join("native.json")).map_err(|_| "404 native monitoring dataset")?,
    )
    .map_err(|_| "503 monitoring catalog")?;
    if catalog["customer_id"] != cid || catalog["version"] != 2 {
        return Err("409 monitoring catalog identity".into());
    }
    let mut groups = BTreeMap::<Key, Group>::new();
    for (slot, (legacy, live)) in [
        ("requests_aggregated_1h_sm", "hours_requests_raw_sm"),
        ("transactions_aggregated_1h_sm", "hours_transactions_sm"),
    ]
    .into_iter()
    .enumerate()
    {
        // An imported request rollup without transaction names counts every
        // transaction of a sampler, so it also covers the hourly states derived
        // from the imported samples of that hour.
        let covers_transactions = slot == 0
            && catalog["absent_columns"][legacy]
                .as_array()
                .is_some_and(|columns| columns.iter().any(|c| c == "transaction_name"));
        let mut covered = BTreeSet::new();
        for (archived, stream) in [(true, legacy), (false, live)] {
            foreach(&tenant, &catalog, stream, lo, hi, |r| {
                let scenario = text_cell(r, 1).unwrap_or_default();
                if !names.contains(scenario.as_str()) {
                    return;
                }
                let group = text_cell(r, 2);
                let tx = text_cell(r, 3);
                let name = if slot == 1 {
                    tx.clone()
                } else {
                    text_cell(r, 4)
                };
                if name.is_none() && slot == 0 {
                    return;
                }
                if covers_transactions {
                    let hour = (integer(r, 0), scenario.clone(), group.clone(), name.clone());
                    if archived {
                        covered.insert(hour);
                    } else if covered.contains(&hour) {
                        return;
                    }
                }
                let group_key = (scenario.clone(), group.clone().unwrap_or(scenario));
                let p = groups.entry(group_key).or_default().series[slot]
                    .entry((integer(r, 0), name, group, tx))
                    .or_default();
                let i = if slot == 0 { 5 } else { 4 };
                if archived {
                    p.sum = text_cell(r, i).and_then(|s| s.parse().ok()).unwrap_or(0.0);
                    p.observations = 1;
                    let n = if slot == 0 { 8 } else { 5 };
                    p.count = integer(r, n);
                    p.errors = integer(r, n + 1);
                    p.archived = true;
                } else if !p.archived {
                    p.count += integer(r, i + 1);
                    p.errors += integer(r, i + 2);
                    p.sum += integer(r, i + 3) as f64;
                    p.observations += integer(r, i + 4);
                }
            })?;
        }
    }
    let mut edge_hours = BTreeSet::new();
    if lo.rem_euclid(HOUR) != 0 {
        edge_hours.insert(lo.div_euclid(HOUR) * HOUR);
    }
    if hi.rem_euclid(HOUR) != HOUR - 1 {
        edge_hours.insert(hi.div_euclid(HOUR) * HOUR);
    }
    let expired = catalog["expired"]["requests_error_sm"]
        .as_i64()
        .unwrap_or(i64::MIN);
    // Retention can keep an older day when its hourly coverage cannot be verified.
    let has_detail = |hour: i64| {
        let day = hour.div_euclid(DAY);
        day >= expired
            || catalog["parts"]["requests_error_sm"]
                .get(day.to_string())
                .is_some()
    };
    let mut rounded = false;
    foreach(
        &tenant,
        &catalog,
        "monitor_error_hours",
        lo.div_euclid(HOUR) * HOUR,
        hi,
        |r| {
            let t = integer(r, 0);
            if edge_hours.contains(&t) {
                if has_detail(t) {
                    return;
                }
                rounded = true;
            }
            let scenario = text_cell(r, 1).unwrap_or_default();
            let key = (scenario.clone(), text_cell(r, 2).unwrap_or(scenario));
            if let Some(g) = groups.get_mut(&key) {
                add_error(g, t, text_cell(r, 4), integer(r, 5), text_cell(r, 6));
            }
        },
    )?;
    for t in edge_hours {
        if !has_detail(t) {
            continue;
        }
        foreach(
            &tenant,
            &catalog,
            "requests_error_sm",
            lo.max(t),
            hi.min(t + HOUR - 1),
            |r| {
                let s = text_cell(r, 1).unwrap_or_default();
                if let Some(g) = groups.get_mut(&(s.clone(), text_cell(r, 4).unwrap_or(s))) {
                    add_error(g, integer(r, 0), text_cell(r, 6), 1, text_cell(r, 7));
                }
            },
        )?;
    }
    let mut result = Vec::new();
    for ((scenario, group), data) in groups {
        let series = data.series.map(|points| {
            if hi - lo > 90 * DAY {
                let mut days = BTreeMap::new();
                for ((t, name, _, _), point) in points {
                    let day = days.entry((t.div_euclid(DAY) * DAY, name)).or_insert((
                        0.,
                        0i64,
                        0i64,
                        f64::INFINITY,
                        f64::NEG_INFINITY,
                    ));
                    let mean = if point.observations > 0 {
                        point.sum / point.observations as f64
                    } else {
                        0.
                    };
                    day.0 += mean * point.count as f64;
                    day.1 += point.count;
                    day.2 += point.errors;
                    day.3 = day.3.min(mean);
                    day.4 = day.4.max(mean);
                }
                return days
                    .into_iter()
                    .map(|((t, name), (sum, count, errors, min, max))| {
                        json!([
                            t,
                            name,
                            if count > 0 { sum / count as f64 } else { 0. },
                            count,
                            errors,
                            min,
                            max
                        ])
                    })
                    .collect();
            }
            points
                .into_iter()
                .map(|((t, n, _, _), p)| {
                    json!([
                        t,
                        n,
                        if p.observations > 0 {
                            p.sum / p.observations as f64
                        } else {
                            0.
                        },
                        p.count,
                        p.errors
                    ])
                })
                .collect::<Vec<_>>()
        });
        let mut buckets = BTreeMap::new();
        for ((t, name), (count, code)) in data.errors {
            let bucket = if hi - lo > 90 * DAY {
                t.div_euclid(DAY) * DAY
            } else {
                t
            };
            let entry = buckets.entry((bucket, name)).or_insert((0, None));
            entry.0 += count;
            if code > entry.1 {
                entry.1 = code;
            }
        }
        let errors: Vec<_> = buckets
            .into_iter()
            .map(|((t, name), (count, code))| json!([t, name, count, code]))
            .collect();
        result.push(json!({"scenario":scenario,"group":group,"series":series,"errors":errors}));
    }
    Ok(json!({"groups":result,"rounded_error_hours":rounded}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const CID: &str = "aaaaaaaaaaaaaaaaaaaaaaaa";
    /// An hour boundary that is also a day boundary.
    const T: i64 = 19_700 * DAY;
    const TIME: &str = "timestamp with time zone";
    const LIVE_REQUESTS: [(&str, &str); 10] = [
        ("bucket", TIME),
        ("scenario_name", "text"),
        ("thread_group_name", "text"),
        ("transaction_name", "text"),
        ("sampler_name", "text"),
        ("samples", "bigint"),
        ("count", "bigint"),
        ("error_count", "bigint"),
        ("response_time_sum", "bigint"),
        ("response_time_count", "bigint"),
    ];
    const ARCHIVED_REQUESTS: [(&str, &str); 10] = [
        ("bucket", TIME),
        ("scenario_name", "text"),
        ("thread_group_name", "text"),
        ("transaction_name", "text"),
        ("sampler_name", "text"),
        ("mean_response_time", "numeric"),
        ("mean_latency", "numeric"),
        ("mean_connect_time", "numeric"),
        ("count", "bigint"),
        ("error_count", "bigint"),
    ];
    const ERROR_HOURS: [(&str, &str); 7] = [
        ("bucket", TIME),
        ("scenario_name", "text"),
        ("thread_group_name", "text"),
        ("transaction_name", "text"),
        ("sampler_name", "text"),
        ("count", "bigint"),
        ("last_code", "text"),
    ];

    /// A tenant directory holding one sealed segment per given stream.
    struct Tenant {
        root: PathBuf,
        parts: serde_json::Map<String, Value>,
        absent: Value,
    }
    impl Tenant {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let root = std::env::temp_dir().join(format!(
                "bt-monitor-trend-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&root);
            let tenant = root.join(".monitoring").join(CID);
            fs::create_dir_all(tenant.join("segments")).unwrap();
            File::create(tenant.join(".sweep.lock")).unwrap();
            Self {
                root,
                parts: Default::default(),
                absent: json!({}),
            }
        }
        fn stream(mut self, stream: &str, columns: &[(&str, &str)], rows: Value) -> Self {
            let name = format!("{:032x}", self.parts.len() + 1);
            let mut input = json!({"columns":columns}).to_string();
            for row in rows.as_array().unwrap() {
                input.push('\n');
                input.push_str(&row.to_string());
            }
            let tenant = self.root.join(".monitoring").join(CID);
            monitor_segments::pack(&tenant.join("segments").join(&name), input.as_bytes()).unwrap();
            let day = rows[0][0].as_i64().unwrap().div_euclid(DAY).to_string();
            self.parts.insert(stream.into(), json!({day:[name]}));
            self
        }
        fn trend(&self, names: &[&str], start: i64, end: i64) -> Result<Value, String> {
            let tenant = self.root.join(".monitoring").join(CID);
            let catalog = json!({"customer_id":CID,"version":2,"parts":self.parts,"expired":{},"absent_columns":self.absent});
            fs::write(tenant.join("native.json"), catalog.to_string()).unwrap();
            query(
                &self.root,
                CID,
                json!({"names":names,"start":start,"end":end})
                    .to_string()
                    .as_bytes(),
            )
        }
    }
    impl Drop for Tenant {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn hourly_trend_merges_live_states_and_prefers_the_archived_hour() {
        let n = Value::Null;
        let tenant = Tenant::new()
            .stream(
                "hours_requests_raw_sm",
                &LIVE_REQUESTS,
                json!([
                    // Two batches of one hour merge: 3 requests, mean (300+60)/3.
                    [T, "Probe", "group", n, "sample", 2, 2, 1, 300, 2],
                    [T, "Probe", "group", n, "sample", 1, 1, 0, 60, 1],
                    // The archived rollup below already covers this hour.
                    [T + HOUR, "Probe", "group", n, "sample", 9, 9, 9, 9000, 9],
                    [T, "Other", "group", n, "sample", 5, 5, 5, 500, 5],
                ]),
            )
            .stream(
                "requests_aggregated_1h_sm",
                &ARCHIVED_REQUESTS,
                json!([[
                    T + HOUR,
                    "Probe",
                    "group",
                    n,
                    "sample",
                    "80.5",
                    "0",
                    "0",
                    4,
                    1
                ]]),
            )
            .stream(
                "monitor_error_hours",
                &ERROR_HOURS,
                json!([
                    [T, "Probe", "group", n, "sample", 2, "500"],
                    [T, "Probe", "group", n, "sample", 1, "503"],
                    [T, "Other", "group", n, "sample", 7, "500"],
                ]),
            );
        let result = tenant.trend(&["Probe"], T, T + 2 * HOUR - 1).unwrap();
        assert_eq!(
            result,
            json!({"rounded_error_hours":false,"groups":[{
                "scenario":"Probe","group":"group",
                "series":[[[T,"sample",120.0,3,1],[T+HOUR,"sample",80.5,4,1]],[]],
                "errors":[[T,"sample",3,"503"]],
            }]})
        );
    }

    #[test]
    fn a_rollup_without_transaction_names_covers_the_samples_of_its_hour() {
        let n = Value::Null;
        let mut tenant = Tenant::new()
            .stream(
                "hours_requests_raw_sm",
                &LIVE_REQUESTS,
                json!([
                    // Imported samples of the archived hour, by transaction.
                    [T, "Probe", "group", "login", "sample", 3, 3, 1, 300, 3],
                    [T, "Probe", "group", "pay", "sample", 1, 1, 0, 100, 1],
                    // An hour the rollup does not have.
                    [
                        T + HOUR,
                        "Probe",
                        "group",
                        "login",
                        "sample",
                        2,
                        2,
                        0,
                        80,
                        2
                    ],
                ]),
            )
            .stream(
                "requests_aggregated_1h_sm",
                &ARCHIVED_REQUESTS,
                json!([[T, "Probe", "group", n, "sample", "100", "0", "0", 4, 1]]),
            );
        let series = |tenant: &Tenant| {
            tenant.trend(&["Probe"], T, T + 2 * HOUR - 1).unwrap()["groups"][0]["series"][0].clone()
        };
        // A rollup that has the column only replaces its own transaction.
        assert_eq!(series(&tenant).as_array().unwrap().len(), 4);
        tenant.absent = json!({"requests_aggregated_1h_sm":["transaction_name"]});
        assert_eq!(
            series(&tenant),
            json!([[T, "sample", 100.0, 4, 1], [T + HOUR, "sample", 40.0, 2, 0]])
        );
    }

    #[test]
    fn ranges_over_ninety_days_report_one_weighted_point_per_day() {
        let n = Value::Null;
        let tenant = Tenant::new()
            .stream(
                "hours_requests_raw_sm",
                &LIVE_REQUESTS,
                json!([
                    [T, "Probe", "group", n, "sample", 1, 1, 0, 100, 1],
                    [T + 5 * HOUR, "Probe", "group", n, "sample", 3, 3, 2, 600, 3],
                ]),
            )
            .stream(
                "monitor_error_hours",
                &ERROR_HOURS,
                json!([
                    [T, "Probe", "group", n, "sample", 1, "500"],
                    [T + 5 * HOUR, "Probe", "group", n, "sample", 2, "404"],
                ]),
            );
        let result = tenant
            .trend(&["Probe"], T - 50 * DAY, T + 50 * DAY - 1)
            .unwrap();
        let group = &result["groups"][0];
        // Hourly means 100 and 200 weighted by 1 and 3 requests.
        assert_eq!(
            group["series"][0],
            json!([[T, "sample", 175.0, 4, 2, 100.0, 200.0]])
        );
        assert_eq!(group["errors"], json!([[T, "sample", 3, "500"]]));
    }

    #[test]
    fn invalid_ranges_and_datasets_are_refused() {
        let tenant = Tenant::new();
        let error = |start, end| tenant.trend(&["Probe"], start, end).unwrap_err();
        assert_eq!(error(T, T - 1), "400 trend range");
        assert_eq!(error(T, T + 730 * DAY + 1), "400 trend range");
        assert_eq!(
            tenant.trend(&["Probe"], T, T + 730 * DAY).unwrap()["groups"],
            json!([])
        );
        let missing = query(
            &tenant.root,
            "bbbbbbbbbbbbbbbbbbbbbbbb",
            br#"{"names":[],"start":0,"end":1}"#,
        );
        assert_eq!(missing.unwrap_err(), "404 monitoring dataset");
        // A catalog copied into another customer's directory is not served.
        let other = tenant
            .root
            .join(".monitoring")
            .join("bbbbbbbbbbbbbbbbbbbbbbbb");
        fs::create_dir_all(&other).unwrap();
        File::create(other.join(".sweep.lock")).unwrap();
        fs::copy(
            tenant
                .root
                .join(".monitoring")
                .join(CID)
                .join("native.json"),
            other.join("native.json"),
        )
        .unwrap();
        let foreign = query(
            &tenant.root,
            "bbbbbbbbbbbbbbbbbbbbbbbb",
            br#"{"names":[],"start":0,"end":1}"#,
        );
        assert_eq!(foreign.unwrap_err(), "409 monitoring catalog identity");
    }
}
