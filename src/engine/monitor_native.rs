//! Monitoring run lifecycle, checkpoint publication and expiration of verified UTC partitions.
use super::monitor_hourly::{seal_months, summarize};
use super::monitor_segments::Rec;
use super::monitor_store::{
    self as store, DAY, ERROR, Fail, RAW, Res, bad, catalog, compact, derived, locked, month_key,
    names, now_micros, object, part_names, period_of, periods, publish, read_part, storage, sweep,
    write_part,
};
use super::monitor_ingest;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs::{self, File},
    path::Path,
};

const RUNS: &str = "sm_runs";
const SCREENSHOTS: &str = "sm_screenshots";

fn field<'a>(payload: &'a Value, key: &str) -> Res<&'a Value> {
    payload.get(key).ok_or_else(|| Fail::Bad(format!("missing {key}")))
}
fn text<'a>(payload: &'a Value, key: &str) -> Res<&'a str> {
    field(payload, key)?.as_str().ok_or_else(|| Fail::Bad(format!("invalid {key}")))
}
fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}
fn now_seconds() -> f64 {
    now_micros() as f64 / 1e6
}
fn expired(assignment: &Value) -> Res<bool> {
    let expires =
        assignment["expires"].as_f64().ok_or_else(|| Fail::Bad("invalid assignment".into()))?;
    Ok(expires <= now_seconds())
}
fn run_fields() -> Res<Vec<&'static str>> {
    Ok(store::columns(RUNS)?.iter().map(|(name, _)| name.as_str()).collect())
}
fn count(value: &Value) -> i64 {
    value.as_i64().unwrap_or(0)
}
fn bump(stats: &mut Value, key: &str, by: &Value) {
    let sum = match (stats[key].as_i64(), by.as_i64()) {
        (Some(a), Some(b)) => json!(a + b),
        _ => json!(stats[key].as_f64().unwrap_or(0.0) + by.as_f64().unwrap_or(0.0)),
    };
    stats[key] = sum;
}

/// Seals a batch of detail rows together with their hourly state, and records
/// the proof that every sample was summarized. Retention expires a day of
/// detail only while that proof holds.
pub(crate) fn append_samples(
    tenant: &Path,
    state: &mut Value,
    stream: &str,
    day: &str,
    rows: &[Rec],
    merge: bool,
) -> Res<()> {
    let count_column = state["request_count_column"].as_str().unwrap_or("*").to_owned();
    let (derived, summaries) = summarize(stream, rows, &count_column)?;
    let sealed = write_part(tenant, state, stream, day, rows)?;
    write_part(tenant, state, &derived, day, &summaries)?;
    let n = store::position(&derived, if stream == ERROR { "count" } else { "samples" });
    let observations: i64 = summaries.iter().map(|s| count(&s[n])).sum();
    if observations as u64 != sealed {
        return Err(storage("hourly coverage mismatch"));
    }
    let stream_proofs = object(state, "coverage")?.entry(stream).or_insert_with(|| json!({}));
    let proof = object(stream_proofs, day)?;
    for key in ["samples", "summarized"] {
        let known = proof.get(key).map_or(0, count);
        proof.insert(key.into(), json!(known + observations));
    }
    if merge {
        compact(tenant, state, stream, day)?;
        compact(tenant, state, &derived, day)?;
    }
    Ok(())
}

/// Stores an image once under its content hash. `record` is
/// `[hash, base64 data, mime type, size, created]`.
pub(crate) fn screenshot(tenant: &Path, state: &mut Value, record: Rec) -> Res<()> {
    let key = record[0].as_str().ok_or_else(|| Fail::Bad("invalid screenshot hash".into()))?.to_owned();
    if state["screenshots"].get(&key).is_some() {
        return Ok(());
    }
    let day = period_of(&record[4]);
    write_part(tenant, state, SCREENSHOTS, &day, &[record])?;
    let part = part_names(state, SCREENSHOTS, &day).pop().ok_or_else(|| storage("screenshot not sealed"))?;
    object(state, "screenshots")?.insert(key, Value::String(part));
    Ok(())
}

fn summary_update(stats: &mut Value, table: &str, row: &[Value]) -> Res<()> {
    if !stats.is_object() {
        return bad("assignment without statistics");
    }
    let one = json!(1);
    if table == ERROR {
        bump(stats, "errors", &one);
    }
    if table == "requests_raw_sm" {
        let t = row[0].as_i64().ok_or_else(|| Fail::Bad("sample without a time".into()))?;
        let rt = &row[row.len() - 2];
        bump(stats, "requests", &one);
        if row[7] == Value::Bool(false) {
            bump(stats, "failed", &one);
        }
        let last = stats["last"].as_i64().filter(|last| *last != 0).unwrap_or(t);
        stats["last"] = json!(last.max(t));
        if let Some(rt) = rt.as_i64() {
            let start = t - rt * 1000;
            stats["first"] = json!(stats["first"].as_i64().map_or(start, |first| first.min(start)));
            let hist = object(stats, "hist")?;
            let seen = hist.get(&rt.to_string()).map_or(0, count);
            hist.insert(rt.to_string(), json!(seen + 1));
            bump(stats, "sum", &json!(rt));
        }
    }
    if table == "transactions_sm" && !row[row.len() - 2].is_null() {
        bump(stats, "transactions", &one);
        bump(stats, "tx_sum", &row[row.len() - 2]);
    }
    Ok(())
}

/// Linear interpolation between the closest ranks of a response-time histogram.
pub(super) fn percentile(hist: &Value, p: f64) -> Res<Value> {
    let mut values = Vec::new();
    for (k, n) in hist.as_object().into_iter().flatten() {
        values.push((k.parse::<i64>().map_err(|_| Fail::Bad("invalid histogram".into()))?, count(n)));
    }
    let total: i64 = values.iter().map(|(_, n)| n).sum();
    if total == 0 {
        return Ok(Value::Null);
    }
    values.sort_unstable();
    let rank = (total - 1) as f64 * p;
    let (lo, hi) = (rank.floor() as i64, rank.ceil() as i64);
    let (mut a, mut b) = (None, None);
    let mut pos = 0;
    for (v, n) in values {
        if pos <= lo && lo < pos + n {
            a = Some(v);
        }
        if pos <= hi && hi < pos + n {
            b = Some(v);
            break;
        }
        pos += n;
    }
    let (Some(a), Some(b)) = (a, b) else { return bad("invalid histogram") };
    Ok(json!(a as f64 + (b - a) as f64 * (rank - lo as f64)))
}

fn start(state: &mut Value, p: &Value) -> Res<()> {
    let run = text(p, "run")?;
    if state["deleted_scenarios"].get(text(p, "scenario_id")?).is_some() {
        return bad("scenario was deleted");
    }
    let digest = sha256_hex(text(p, "token")?.as_bytes());
    if let Some(prev) = state["assignments"].get(run) {
        if prev["token"] != digest {
            return bad("conflicting assignment");
        }
        return Ok(());
    }
    let values = json!({
        "run_id": run,
        "scenario_id": field(p, "scenario_id")?,
        "scenario_name": field(p, "scenario_name")?,
        "node_name": field(p, "node")?,
        "start_time": now_micros(),
        "request_count": 0,
    });
    let row: Rec = run_fields()?.iter().map(|k| values.get(*k).cloned().unwrap_or(Value::Null)).collect();
    let assignment = json!({
        "uploaded_screenshots": {},
        "row": row,
        "expires": field(p, "expires")?,
        "token": digest,
        "stats": {
            "hist": {},
            "requests": 0,
            "errors": 0,
            "failed": 0,
            "first": null,
            "last": null,
            "sum": 0,
            "transactions": 0,
            "tx_sum": 0,
        },
    });
    object(state, "assignments")?.insert(run.to_owned(), assignment);
    Ok(())
}

/// Publishes the run's row. False when the run was completed before: the first
/// completion is final, including one that reported a failed execution.
fn complete(tenant: &Path, state: &mut Value, p: &Value) -> Res<bool> {
    let run = text(p, "run")?;
    let a = &state["assignments"][run];
    if !a.is_object() || a["row"][2] != *field(p, "scenario_id")? {
        return bad("unknown execution");
    }
    if a["done"] == true {
        return Ok(false);
    }
    let fields = run_fields()?;
    let mut r: HashMap<&str, Value> = fields
        .iter()
        .zip(a["row"].as_array().ok_or_else(|| Fail::Bad("invalid assignment".into()))?)
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    let s = &a["stats"];
    if !s.is_object() {
        return bad("assignment without statistics");
    }
    let n: i64 = s["hist"].as_object().into_iter().flatten().map(|(_, n)| count(n)).sum();
    let tx = count(&s["transactions"]);
    let now = now_micros();
    let started = r["start_time"].as_i64().ok_or_else(|| Fail::Bad("invalid assignment".into()))?;
    let duration = match s["first"].as_i64() {
        Some(first) => count(&s["last"]) - first,
        None => now - started,
    };
    let ratio = |sum: &Value, n: i64| if n != 0 { json!(sum.as_f64().unwrap_or(0.0) / n as f64) } else { Value::Null };
    let or_null = |sum: &Value, n: i64| if n != 0 { sum.clone() } else { Value::Null };
    let success = p.get("execution_failed") != Some(&Value::Bool(true))
        && count(&s["errors"]) == 0
        && count(&s["failed"]) == 0;
    r.insert("end_time", json!(now));
    r.insert("running_time_ms", json!(duration as f64 / 1000.0));
    r.insert("request_count", s["requests"].clone());
    r.insert("success", json!(success));
    r.insert("avg_request_rt", ratio(&s["sum"], n));
    r.insert("sum_request_rt", or_null(&s["sum"], n));
    r.insert("avg_transaction_rt", ratio(&s["tx_sum"], tx));
    r.insert("sum_transaction_rt", or_null(&s["tx_sum"], tx));
    r.insert("p90_response_time", percentile(&s["hist"], 0.9)?);
    r.insert("p95_response_time", percentile(&s["hist"], 0.95)?);
    let row: Rec = fields.iter().map(|k| r.remove(k).unwrap_or(Value::Null)).collect();
    let day = period_of(&json!(started));
    write_part(tenant, state, RUNS, &day, &[row])?;
    compact(tenant, state, RUNS, &day)?;
    if let Some(a) = state["assignments"][run].as_object_mut() {
        a.remove("uploaded_screenshots");
        a.remove("stats");
        a.insert("done".into(), json!(true));
    }
    Ok(true)
}

fn upload_screenshots(tenant: &Path, state: &mut Value, run: &str, body: &[u8]) -> Res<()> {
    let batch: Value = serde_json::from_slice(body).map_err(|_| Fail::Bad("invalid screenshot batch".into()))?;
    let invalid = || Fail::Bad("invalid screenshot batch".into());
    let columns = field(&batch, "columns")?.as_array().ok_or_else(invalid)?;
    for row in field(&batch, "rows")?.as_array().ok_or_else(invalid)? {
        let row = row.as_array().filter(|row| row.len() == columns.len()).ok_or_else(invalid)?;
        let r: Map<String, Value> = columns
            .iter()
            .zip(row)
            .map(|(k, v)| Ok((k.as_str().ok_or_else(invalid)?.to_owned(), v.clone())))
            .collect::<Res<_>>()?;
        let r = Value::Object(r);
        let mut data = text(&r, "data")?;
        let hash = text(&r, "hash")?;
        let mut mime = r.get("mime_type").cloned().unwrap_or_else(|| json!("image/png"));
        if sha256_hex(data.as_bytes()) != hash {
            return bad("incorrect screenshot hash");
        }
        if let Some(rest) = data.strip_prefix("data:") {
            let (prefix, encoded) = rest.split_once(',').ok_or_else(invalid)?;
            mime = json!(prefix.split(';').next().unwrap_or_default());
            data = encoded;
        }
        let raw = STANDARD.decode(data).map_err(|_| Fail::Bad("invalid screenshot data".into()))?;
        if let Some(uploaded) = state["assignments"][run]["uploaded_screenshots"].as_object_mut() {
            uploaded.insert(hash.to_owned(), json!(true));
        }
        let size = r.get("size_bytes").cloned().unwrap_or_else(|| json!(raw.len()));
        screenshot(tenant, state, vec![json!(hash), json!(data), mime, size, json!(now_micros())])?;
    }
    Ok(())
}

fn ingest(tenant: &Path, state: &mut Value, m: &Value, body: &[u8]) -> Res<()> {
    let forbidden = || Fail::Forbidden("invalid producer".into());
    let run = m["run"].as_str().ok_or_else(forbidden)?;
    let a = &state["assignments"][run];
    if !a.is_object()
        || expired(a)?
        || !same(a["token"].as_str().unwrap_or(""), m["hash"].as_str().unwrap_or(""))
    {
        return Err(forbidden());
    }
    let path = text(m, "path")?;
    let receipt = sha256_hex(&[path.as_bytes(), b"\0", body].concat());
    if state["receipts"][run].get(&receipt).is_some() {
        return Ok(());
    }
    if a["done"] == true {
        return bad("execution already finalized");
    }
    if path == "/upsert/public.sm_screenshots" || path == "/upsert/sm_screenshots" {
        upload_screenshots(tenant, state, run, body)?;
    } else if path == "/ingest/batch" {
        let scenario = a["row"][3].clone();
        let cutoff = state["cutoff"].as_i64();
        let mut order = Vec::new();
        let mut groups = HashMap::<(String, String), Vec<Rec>>::new();
        let mut stats = state["assignments"][run]["stats"].take();
        for (table, row) in monitor_ingest::decode(&m["headers"], body, &scenario, run)? {
            let time = row[0].as_i64().ok_or_else(|| Fail::Bad("sample without a time".into()))?;
            let day = period_of(&row[0]);
            let floor = state["expired"][&table].as_i64().unwrap_or(-1_000_000_000);
            if cutoff.is_some_and(|cutoff| time < cutoff) || time.div_euclid(DAY) < floor {
                return bad("sample predates retained live coverage");
            }
            summary_update(&mut stats, &table, &row)?;
            let key = (table, day);
            if !groups.contains_key(&key) {
                order.push(key.clone());
            }
            groups.entry(key).or_default().push(row);
        }
        state["assignments"][run]["stats"] = stats;
        for key in order {
            append_samples(tenant, state, &key.0, &key.1, &groups[&key], true)?;
        }
    } else {
        return bad("unknown monitoring producer operation");
    }
    let receipts = object(state, "receipts")?.entry(run).or_insert_with(|| json!({}));
    receipts.as_object_mut().ok_or_else(|| storage("invalid monitoring catalog"))?.insert(receipt, json!(true));
    Ok(())
}

/// Seals closed months and drops the assignments whose producer token expired.
/// A run that never completed keeps the row it was started with.
fn housekeeping(tenant: &Path, state: &mut Value) -> Res<()> {
    seal_months(tenant, state, now_micros())?;
    let runs: Vec<String> =
        state["assignments"].as_object().map(|a| a.keys().cloned().collect()).unwrap_or_default();
    for run in runs {
        let a = &state["assignments"][&run];
        if !expired(a)? {
            continue;
        }
        if a["done"] != true {
            let row: Rec = a["row"].as_array().cloned().ok_or_else(|| Fail::Bad("invalid assignment".into()))?;
            let day = period_of(&row[0]);
            write_part(tenant, state, RUNS, &day, &[row])?;
            compact(tenant, state, RUNS, &day)?;
        }
        object(state, "assignments")?.remove(&run);
        object(state, "receipts")?.remove(&run);
    }
    Ok(())
}

fn image_key(value: &Value) -> &str {
    value.as_str().unwrap_or("").trim()
}
/// Unlists the images no retained row refers to any more.
///
/// Only images referenced by expired detail are eligible. An unrelated
/// standalone image may never have had an error referencing it.
fn release_screenshots(tenant: &Path, state: &mut Value, mut candidates: BTreeSet<String>) -> Res<()> {
    candidates.retain(|key| state["screenshots"].get(key).is_some());
    if candidates.is_empty() {
        return Ok(());
    }
    let run_image = store::position(RUNS, "screenshot_hash");
    for (stream, column) in [(ERROR, store::position(ERROR, "response_data")), (RUNS, run_image)] {
        store::rows(tenant, state, stream, |row| {
            candidates.remove(image_key(&row[column]));
            Ok(())
        })?;
        if candidates.is_empty() {
            return Ok(());
        }
    }
    let mut pending = BTreeSet::new();
    for assignment in state["assignments"].as_object().into_iter().flat_map(|a| a.values()) {
        if let Some(image) = assignment["row"][run_image].as_str() {
            candidates.remove(image);
        }
        if assignment["done"] != true {
            // An upload and its error can arrive in separate batches. Older
            // active assignments predate per-upload tracking.
            match assignment["uploaded_screenshots"].as_object() {
                Some(uploaded) => {
                    pending.extend(candidates.iter().filter(|key| uploaded.contains_key(*key)).cloned())
                }
                None => pending.extend(candidates.iter().cloned()),
            }
        }
    }
    if !pending.is_empty() {
        state["pending_screenshot_cleanup"] = json!(pending);
    }
    let mut removed = BTreeSet::new();
    for key in candidates.difference(&pending) {
        if let Some(Value::String(part)) = object(state, "screenshots")?.remove(key) {
            removed.insert(part);
        }
    }
    if !removed.is_empty() {
        if let Some(periods) = state["parts"][SCREENSHOTS].as_object_mut() {
            periods.retain(|_, parts| {
                let Some(parts) = parts.as_array_mut() else { return true };
                parts.retain(|part| !part.as_str().is_some_and(|part| removed.contains(part)));
                !parts.is_empty()
            });
        }
    }
    Ok(())
}

fn days(p: &Value, key: &str) -> Res<i64> {
    let value = field(p, key)?;
    value
        .as_i64()
        .or_else(|| value.as_f64().map(|v| v as i64))
        .or_else(|| value.as_str().and_then(|v| v.trim().parse().ok()))
        .ok_or_else(|| Fail::Bad(format!("invalid {key}")))
}
/// Expires the detail older than the policy and returns the days that were kept
/// because their hourly coverage could not be verified. Other days still expire.
fn expire(tenant: &Path, state: &mut Value, p: &Value) -> Res<Vec<(String, String)>> {
    let mut images: BTreeSet<String> =
        names(&state["pending_screenshot_cleanup"]).into_iter().collect();
    if let Some(state) = state.as_object_mut() {
        state.remove("pending_screenshot_cleanup");
    }
    let now = now_micros();
    let mut refused = Vec::new();
    let image_at = store::position(ERROR, "response_data");
    for stream in RAW.into_iter().chain([ERROR]) {
        let keep = days(p, if stream == ERROR { "errors_days" } else { "raw_days" })?;
        if keep <= 0 {
            continue;
        }
        let boundary = now.div_euclid(DAY) - keep;
        let derived = derived(stream);
        let n = store::position(&derived, if stream == ERROR { "count" } else { "samples" });
        let mut verified = HashMap::<String, HashMap<String, i64>>::new();
        for day in periods(state, stream) {
            let Ok(number) = day.parse::<i64>() else {
                if day == "unknown" {
                    continue;
                }
                return bad("invalid monitoring period");
            };
            if number >= boundary {
                continue;
            }
            let ids = part_names(state, stream, &day);
            let proof = state["coverage"][stream][&day].clone();
            let mut summaries = part_names(state, &derived, &day);
            summaries.extend(part_names(state, &derived, &month_key(&day)?));
            if summaries.is_empty() || !proof.as_object().is_some_and(|proof| !proof.is_empty()) {
                refused.push((stream.to_owned(), day));
                continue;
            }
            let mut sealed = 0;
            for id in &ids {
                sealed += store::row_count(tenant, id)? as i64;
            }
            let mut actual = 0;
            for part in &summaries {
                if !verified.contains_key(part) {
                    let mut counts = HashMap::new();
                    read_part(tenant, part, |r| {
                        *counts.entry(period_of(&r[0])).or_insert(0) += count(&r[n]);
                        Ok(())
                    })?;
                    verified.insert(part.clone(), counts);
                }
                actual += verified[part].get(&day).copied().unwrap_or(0);
            }
            if !(sealed == actual && proof["samples"].as_i64() == Some(actual) && proof["summarized"].as_i64() == Some(actual)) {
                refused.push((stream.to_owned(), day));
                continue;
            }
            if stream == ERROR && state["screenshots"].as_object().is_some_and(|s| !s.is_empty()) {
                for part in &ids {
                    read_part(tenant, part, |row| {
                        let key = image_key(&row[image_at]);
                        if state["screenshots"].get(key).is_some() {
                            images.insert(key.to_owned());
                        }
                        Ok(())
                    })?;
                }
            }
            if let Some(periods) = state["parts"][stream].as_object_mut() {
                periods.remove(&day);
            }
            if let Some(proofs) = state["coverage"].get_mut(stream).and_then(Value::as_object_mut) {
                proofs.remove(&day);
            }
        }
        let known = state["expired"][stream].as_i64().unwrap_or(boundary);
        object(state, "expired")?.insert(stream.into(), json!(boundary.max(known)));
    }
    release_screenshots(tenant, state, images)?;
    Ok(refused)
}

// The run ledger retains scenario IDs across renames. Hourly history (and
// legacy browser rows) only retains names, so overlapping ownership must be
// checked before publishing a destructive change.
fn history_periods(state: &Value, stream: &str, range: Option<(i64, i64)>) -> Res<Vec<String>> {
    let mut selected = Vec::new();
    for period in periods(state, stream) {
        if let Some((start, end)) = range
            && store::period_bounds(&period)?.is_some_and(|(lo, hi)| hi <= start || lo >= end)
        {
            continue;
        }
        selected.push(period);
    }
    Ok(selected)
}
fn visit_history(
    tenant: &Path,
    state: &Value,
    stream: &str,
    range: Option<(i64, i64)>,
    mut visit: impl FnMut(Rec) -> Res<()>,
) -> Res<()> {
    for period in history_periods(state, stream, range)? {
        for part in part_names(state, stream, &period) {
            read_part(tenant, &part, &mut visit)?;
        }
    }
    Ok(())
}
fn remove_rows(
    tenant: &Path,
    state: &mut Value,
    stream: &str,
    range: Option<(i64, i64)>,
    matches: impl Fn(&[Value]) -> bool,
    images: &mut BTreeSet<String>,
) -> Res<()> {
    for day in history_periods(state, stream, range)? {
        for part in part_names(state, stream, &day) {
            let mut removed = 0i64;
            read_part(tenant, &part, |row| {
                if matches(&row) {
                    removed += 1;
                    if stream == ERROR
                        && let Some(image) = row[store::position(ERROR, "response_data")].as_str()
                        && image.trim().len() == 64
                    {
                        images.insert(image.trim().to_owned());
                    }
                }
                Ok(())
            })?;
            if removed == 0 {
                continue;
            }
            if removed < store::row_count(tenant, &part)? as i64 {
                let mut replacement = store::Part::create(tenant, stream, &day)?;
                read_part(tenant, &part, |row| {
                    if matches(&row) { Ok(()) } else { replacement.push(&row) }
                })?;
                replacement.seal(state)?;
            }
            let parts = state["parts"][stream][&day]
                .as_array_mut()
                .ok_or_else(|| storage("invalid parts"))?;
            parts.retain(|v| v != &part);
            if let Some(proof) = state["coverage"]
                .get_mut(stream)
                .and_then(|v| v.get_mut(&day))
                .and_then(Value::as_object_mut)
            {
                for key in ["samples", "summarized"] {
                    if let Some(n) = proof.get(key).and_then(Value::as_i64) {
                        proof.insert(key.into(), json!(n - removed));
                    }
                }
            }
        }
        if state["parts"][stream][&day].as_array().is_some_and(Vec::is_empty) {
            object(&mut state["parts"], stream)?.remove(&day);
            if let Some(proofs) = state["coverage"].get_mut(stream).and_then(Value::as_object_mut) {
                proofs.remove(&day);
            }
        }
    }
    Ok(())
}

// The detail charts group NULL thread groups under the scenario name. Run-level
// records can describe several workflows and are only removed by a scenario purge.
// Browser request rows have no workflow column: they belong to the scenario-level flow.
fn delete_workflow(tenant: &Path, state: &mut Value, p: &Value) -> Res<Value> {
    let name = text(p, "name")?;
    let group = text(p, "group")?;
    let start = field(p, "start")?
        .as_i64()
        .ok_or_else(|| Fail::Bad("invalid start".into()))?;
    let end = field(p, "end")?
        .as_i64()
        .ok_or_else(|| Fail::Bad("invalid end".into()))?;
    if end <= start {
        return bad("invalid range");
    }
    let sid = text(p, "scenario_id")?;
    let mut shared = false;
    store::rows(tenant, state, RUNS, |r| {
        shared |= r[3] == name && r[2] != sid;
        Ok(())
    })?;
    if shared
        || state["assignments"]
            .as_object()
            .into_iter()
            .flat_map(|m| m.values())
            .any(|a| a["row"][3] == name && a["row"][2] != sid)
    {
        return Ok(json!({"conflict":"Another monitor used this historical name"}));
    }
    let hour = store::HOUR;
    let range = Some((start, end));
    let boundary = |t: i64| t < end && t + hour > start && (t < start || t + hour > end);
    let mut streams = vec!["requests_raw_sm", "transactions_sm", ERROR, "custom_metrics_sm"];
    if group == name {
        streams.push("k6_browser_requests_sm");
    }
    // Column positions of the scenario and (when present) workflow of each source.
    let mut positions = HashMap::<String, (usize, Option<usize>)>::new();
    for stream in &streams {
        let mut sources = vec![stream.to_string(), derived(stream)];
        sources.extend(store::rollup(stream).map(|spec| spec.view.to_owned()));
        for source in sources {
            let columns = store::columns(&source)?;
            let at = |column: &str| columns.iter().position(|(c, _)| c == column);
            let scenario_at = at("scenario_name").ok_or_else(|| storage("missing scenario column"))?;
            positions.insert(source, (scenario_at, at("thread_group_name")));
        }
    }
    let scoped = |source: &str, row: &[Value]| {
        let (scenario_at, group_at) = positions[source];
        row[scenario_at] == name
            && group_at.map_or(name, |i| row[i].as_str().unwrap_or(name)) == group
    };

    // Check every stream before writing anything, so a refused range changes nothing.
    let mut edges = HashMap::<&str, HashMap<i64, i64>>::new();
    for &stream in &streams {
        let hourly = derived(stream);
        // Imported historical aggregates may have no source samples. Never
        // discard the outside portion of an indivisible retained bucket.
        if let Some(spec) = store::rollup(stream) {
            let mut partial = false;
            visit_history(tenant, state, spec.view, range, |r| {
                partial |= scoped(spec.view, &r) && r[0].as_i64().is_some_and(boundary);
                Ok(())
            })?;
            if partial {
                return Ok(
                    json!({"conflict":"This range cuts through an archived hourly bucket. Select whole hours for archived data."}),
                );
            }
        }
        let mut summarized = HashMap::<i64, i64>::new();
        let count_at = store::position(&hourly, if stream == ERROR { "count" } else { "samples" });
        visit_history(tenant, state, &hourly, range, |r| {
            if let Some(t) = r[0].as_i64().filter(|t| boundary(*t) && scoped(&hourly, &r)) {
                *summarized.entry(t).or_default() += count(&r[count_at]);
            }
            Ok(())
        })?;
        let mut available = HashMap::<i64, i64>::new();
        visit_history(tenant, state, stream, range, |r| {
            if let Some(t) = r[0].as_i64().filter(|_| scoped(stream, &r)) {
                let bucket = t.div_euclid(hour) * hour;
                if summarized.contains_key(&bucket) {
                    *available.entry(bucket).or_default() += 1;
                }
            }
            Ok(())
        })?;
        if summarized != available {
            return Ok(
                json!({"conflict":"Only hourly summaries remain at the edge of this range. Select whole hours for archived data."}),
            );
        }
        edges.insert(stream, summarized);
    }

    let mut images = BTreeSet::new();
    let count_column = state["request_count_column"].as_str().unwrap_or("*").to_owned();
    for &stream in &streams {
        let hourly = derived(stream);
        if let Some(spec) = store::rollup(stream) {
            remove_rows(
                tenant,
                state,
                spec.view,
                range,
                |r| scoped(spec.view, r) && r[0].as_i64().is_some_and(|t| t >= start && t + hour <= end),
                &mut images,
            )?;
        }
        remove_rows(
            tenant,
            state,
            stream,
            range,
            |r| scoped(stream, r) && r[0].as_i64().is_some_and(|t| t >= start && t < end),
            &mut images,
        )?;
        remove_rows(
            tenant,
            state,
            &hourly,
            range,
            |r| scoped(&hourly, r) && r[0].as_i64().is_some_and(|t| t < end && t + hour > start),
            &mut images,
        )?;
        // A busy boundary hour may contain large response bodies. Rebuild
        // from the surviving segments in bounded batches.
        for bucket in edges[stream].keys() {
            let day = period_of(&json!(bucket));
            let parts = part_names(state, stream, &day);
            let mut rows = Vec::new();
            let mut flush = |rows: &mut Vec<Rec>| -> Res<()> {
                if !rows.is_empty() {
                    let (_, summaries) = summarize(stream, rows, &count_column)?;
                    write_part(tenant, state, &hourly, &day, &summaries)?;
                    rows.clear();
                }
                Ok(())
            };
            for part in parts {
                read_part(tenant, &part, |row| {
                    if row[0].as_i64().is_some_and(|t| t >= *bucket && t < bucket + hour) && scoped(stream, &row) {
                        rows.push(row);
                        if rows.len() == 64 { flush(&mut rows)?; }
                    }
                    Ok(())
                })?;
            }
            flush(&mut rows)?;
        }
    }
    release_screenshots(tenant, state, images)?;
    Ok(json!({}))
}

fn delete_scenario_history(tenant: &Path, state: &mut Value, p: &Value) -> Res<Value> {
    let sid = text(p, "scenario_id")?;
    if let Some(removed) = state["deleted_scenarios"].get(sid) {
        return Ok(json!({"names":removed}));
    }
    let mut owned = BTreeSet::from([text(p, "name")?.to_owned()]);
    if let Some(alias) = p["alias"].as_str() {
        owned.insert(alias.to_owned());
    }
    let mut other: BTreeSet<String> = names(field(p, "other_names")?).into_iter().collect();
    let mut runs = BTreeSet::new();
    let mut images = BTreeSet::new();
    let mut remember = |row: &[Value]| {
        let name = row[3].as_str();
        if row[2] == sid {
            if let Some(name) = name {
                owned.insert(name.to_owned());
            }
            if let Some(run) = row[1].as_str() {
                runs.insert(run.to_owned());
            }
            if let Some(image) = row[store::position(RUNS, "screenshot_hash")].as_str() {
                images.insert(image.to_owned());
            }
        } else if let Some(name) = name {
            other.insert(name.to_owned());
        }
    };
    store::rows(tenant, state, RUNS, |row| {
        remember(&row);
        Ok(())
    })?;
    for a in state["assignments"].as_object().into_iter().flat_map(|m| m.values()) {
        remember(a["row"].as_array().ok_or_else(|| storage("invalid run assignment"))?);
    }
    if !owned.is_disjoint(&other) {
        return Ok(
            json!({"conflict":"Another scenario shares a historical name. Its aggregated data cannot be separated safely."}),
        );
    }

    for (stream, columns) in store::schema() {
        let Some(name_at) = columns.iter().position(|(name, _)| name == "scenario_name") else {
            continue;
        };
        let run_at = columns.iter().position(|(name, _)| name == "run_id");
        let matches = |row: &[Value]| {
            if stream == RUNS {
                return row[2] == sid;
            }
            row[name_at].as_str().is_some_and(|s| owned.contains(s))
                || run_at.and_then(|i| row[i].as_str()).is_some_and(|id| runs.contains(id))
        };
        remove_rows(tenant, state, stream, None, matches, &mut images)?;
    }
    for run in runs {
        if let Some(a) = object(state, "assignments")?.remove(&run)
            && let Some(shots) = a["uploaded_screenshots"].as_object()
        {
            images.extend(shots.keys().cloned());
        }
        object(state, "receipts")?.remove(&run);
        object(state, "runs")?.remove(&run);
    }
    release_screenshots(tenant, state, images)?;
    // Reject a scheduler start already in flight when the scenario was deleted.
    object(state, "deleted_scenarios")?.insert(sid.into(), json!(owned));
    Ok(json!({"names":owned}))
}

fn touch(path: &Path) -> std::io::Result<()> {
    File::options().append(true).create(true).open(path).map(|_| ())
}

/// One monitoring operation for a tenant, under that tenant's lock.
///
/// `meta` names the `customer` and the `action`; a producer's `ingest` also
/// carries its `run`, request `path`, token `hash` and `headers`.
pub(crate) fn handle(root: &Path, meta: &Value, body: &[u8]) -> Res<Value> {
    let cid = meta["customer"].as_str().unwrap_or("");
    if cid.len() != 24 || !cid.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
        return bad("invalid customer");
    }
    let tenant = root.join(".monitoring").join(cid);
    let action = meta["action"].as_str().unwrap_or("");
    let readonly = matches!(action, "streams" | "records" | "aggregate" | "dimensions" | "screenshot" | "scenario-trend");
    if action == "initialize" {
        fs::create_dir_all(&tenant)?;
        touch(&tenant.join(".migration.lock"))?;
        touch(&tenant.join(".sweep.lock"))?;
    }
    let _lock = locked(&tenant, !readonly)?;
    if !tenant.join("native.json").exists() {
        if action != "initialize" {
            return Err(Fail::Missing("monitoring dataset requires native import".into()));
        }
        for entry in fs::read_dir(&tenant)? {
            let name = entry?.file_name();
            if name != ".migration.lock" && name != ".sweep.lock" {
                return bad("monitoring directory is missing its catalog");
            }
        }
        publish(&tenant.join("native.json"), &store::initial(cid))?;
    }
    let mut state = catalog(&tenant)?;
    let p: Value = if action == "ingest" {
        json!({})
    } else {
        serde_json::from_slice(body).map_err(|_| Fail::Bad("invalid request body".into()))?
    };
    match action {
        "streams" => return Ok(store::schema().iter().filter(|(name, _)| !name.starts_with("hours_")).map(|(name, _)| json!({"table_name":name})).collect()),
        "records" => return super::monitor_records::read(&tenant, &state, &p),
        "aggregate" => {
            let Some(requests) = p.as_array() else { return bad("expected aggregate requests") };
            return requests.iter().map(|q| super::monitor_series::reduce(&tenant, &state, q, true)).collect();
        }
        "dimensions" => return super::monitor_series::reduce(&tenant, &state, &p, false),
        "scenario-trend" => return super::monitor_series::scenario_trend(&tenant, &state, &p),
        "screenshot" => {
            let part = state["screenshots"]
                .get(text(&p, "hash")?)
                .and_then(Value::as_str)
                .ok_or_else(|| Fail::Missing("unknown screenshot".into()))?;
            let mut found = Vec::new();
            read_part(&tenant, part, |row| Ok(found.push(row)))?;
            let [row] = found.as_slice() else { return bad("invalid screenshot segment") };
            return Ok(json!({"data": row[1], "mime_type": row[2]}));
        }
        "initialize" => {
            let cutoff = state["cutoff"].as_i64().map(store::date_string).transpose()?;
            return Ok(json!({"cutoff": cutoff}));
        }
        _ => {}
    }
    if let Some(state) = state.as_object_mut() {
        state.remove("source_snapshot_only");
    }
    let mut response = json!({});
    let mut refused = Vec::new();
    match action {
        "start" => start(&mut state, &p)?,
        "complete" => {
            let completed = complete(&tenant, &mut state, &p)?;
            response["completed"] = json!(completed);
            if !completed {
                return Ok(response);
            }
        }
        "ingest" => ingest(&tenant, &mut state, meta, body)?,
        "delete-scenario-history" | "delete-workflow-data" => {
            response = if action == "delete-workflow-data" {
                delete_workflow(&tenant, &mut state, &p)?
            } else {
                delete_scenario_history(&tenant, &mut state, &p)?
            };
            if response.get("conflict").is_some() { return Ok(response); }
        }
        "retention" => {
            housekeeping(&tenant, &mut state)?;
            refused = expire(&tenant, &mut state, &p)?;
        }
        _ => return bad("unknown monitoring operation"),
    }
    // Expired assignments and superseded compacted extents must also be
    // collected for customers with unlimited detail retention.
    let hour = now_micros() / 1_000_000 / 3600;
    let collect = matches!(action, "retention" | "delete-scenario-history" | "delete-workflow-data") || state["collected_hour"] != json!(hour);
    if collect && action != "retention" {
        housekeeping(&tenant, &mut state)?;
    }
    if collect {
        state["collected_hour"] = json!(hour);
    }
    // Retire the optional release stamp on the next normal catalog update.
    state.as_object_mut().unwrap().remove("breaktest_db_version");
    publish(&tenant.join("native.json"), &state)?;
    if collect {
        // Ingestion holds this customer's write lock; never wait for readers.
        sweep(&tenant, &state, false)?;
    }
    if !refused.is_empty() {
        // Verified days are expired and published above. Report the rest.
        return bad("refusing expiration with incomplete hourly coverage");
    }
    Ok(response)
}
