//! The monitoring store end to end: run lifecycle, producer batches, hourly
//! state, retention, partition pruning and the queries the controller sends.
use super::monitor_hourly::summarize;
use super::monitor_native::{append_samples, handle, screenshot};
use super::monitor_store::{
    self as store, DAY, ERROR, Fail, HOUR, Res, catalog, publish, write_part,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

fn sha(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
fn uuid() -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(1);
    format!("00000000-0000-4000-8000-{:012x}", NEXT.fetch_add(1, Ordering::Relaxed))
}
fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

/// A store with one customer and one started run.
struct Fixture {
    root: PathBuf,
    customer: String,
    run: String,
}
const TOKEN: &str = "test producer";
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "bt-monitoring-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let fixture = Self { root, customer: "a".repeat(24), run: uuid() };
        fixture.call("initialize", json!({})).unwrap();
        fixture.start(&fixture.run);
        fixture
    }
    fn start(&self, run: &str) {
        let frame = json!({"run": run, "scenario_id": "monitor", "scenario_name": "Probe",
            "node": "node", "token": TOKEN, "expires": 4102444800u64});
        self.call("start", frame).unwrap();
    }
    fn tenant(&self) -> PathBuf {
        self.root.join(".monitoring").join(&self.customer)
    }
    fn call(&self, action: &str, payload: Value) -> Res<Value> {
        let meta = json!({"customer": self.customer, "action": action});
        handle(&self.root, &meta, &serde_json::to_vec(&payload).unwrap())
    }
    fn post_as(&self, run: &str, path: &str, body: &[u8], headers: Value, token: &str) -> Res<Value> {
        let meta = json!({"customer": self.customer, "action": "ingest", "run": run, "path": path,
            "hash": sha(token.as_bytes()), "headers": headers});
        handle(&self.root, &meta, body)
    }
    fn post(&self, path: &str, body: &[u8], headers: Value) -> Res<Value> {
        self.post_as(&self.run, path, body, headers, TOKEN)
    }
    fn records(&self, stream:&str, columns:&[&str], order:Value)->Value {
        self.call("records",json!({"stream":stream,"columns":columns,"order":order,"limit":10000})).unwrap()["rows"].clone()
    }
    fn count(&self,stream:&str)->Value {
        self.call("records",json!({"stream":stream,"columns":[store::columns(stream).unwrap()[0].0],"limit":0})).unwrap()["total"].clone()
    }
    fn state(&self) -> Value {
        catalog(&self.tenant()).unwrap()
    }
    fn save(&self, state: &Value) {
        publish(&self.tenant().join("native.json"), state).unwrap();
    }
    fn complete(&self, run: &str) -> Value {
        self.call("complete", json!({"run": run, "scenario_id": "monitor"})).unwrap()
    }
}
fn plain() -> Value {
    json!({"content-type": "multipart/mixed; boundary=p", "content-encoding": "identity"})
}
fn request(time: i64, success: bool, run: &str) -> Vec<Value> {
    json!([time, "Probe", "local", "node", "group", "tx", "sample", success, 0, 2, null, null, 0, 10, run])
        .as_array()
        .unwrap()
        .clone()
}
fn nulls(stream: &str) -> Vec<Value> {
    vec![Value::Null; store::columns(stream).unwrap().len()]
}
fn refused(result: Res<Value>) -> u16 {
    result.unwrap_err().code()
}

#[test]
fn failed_completion_is_final_across_replays() {
    let f = Fixture::new();
    let frame = json!({"run": f.run, "scenario_id": "monitor"});
    let columns = ["end_time","success","request_count"];
    let mut failed = frame.clone();
    failed["execution_failed"] = json!(true);
    assert_eq!(f.call("complete", failed).unwrap(), json!({"completed": true}));
    let original = f.records("sm_runs",&columns,json!([]));
    assert_eq!(original[0]["success"], false);
    assert_eq!(original[0]["request_count"], 0);
    assert_eq!(f.call("complete", frame).unwrap(), json!({"completed": false}));
    assert_eq!(f.records("sm_runs",&columns,json!([])), original);
}

#[test]
fn custom_metrics_are_retained_without_inflating_request_statistics() {
    let f = Fixture::new();
    let run = &f.run;
    let batch = format!(
        "--p\r\nX-Table: custom_metrics_sm\r\nX-Format: csv\r\n\r\n2026-01-02T10:00:00Z,Probe,local,node,Flow,Homepage › CLS,score,0.025,true,{run}\n\r\n\
         --p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n2026-01-02T10:00:00Z,Probe,local,node,Flow,,GET /,true,0,2,200,,0,10,{run}\n\r\n--p--\r\n"
    );
    f.post("/ingest/batch", batch.as_bytes(), plain()).unwrap();
    f.complete(run);
    assert_eq!(f.records("sm_runs",&["request_count","avg_request_rt","p95_response_time"],json!([])),
               json!([{"request_count":1,"avg_request_rt":10.0,"p95_response_time":10.0}]));
    assert_eq!(f.records("custom_metrics_1h_sm",&["metric_name","mean_value"],json!([])),
               json!([{"metric_name":"Homepage › CLS","mean_value":0.025}]));
}

#[test]
fn batch_is_atomic_and_retry_safe_after_reopen() {
    let f = Fixture::new();
    let batch = |runs: &[&str]| {
        let mut raw = String::new();
        for run in runs {
            raw += &format!(
                "--part\r\nX-Table: public.requests_raw_sm\r\nX-Format: csv\r\n\r\n\
                 2026-01-01T00:59:59.999999Z,Probe,,node,group,txn,request,true,1,2,200,,1,120,{run}\n\r\n"
            );
        }
        gzip((raw + "--part--\r\n").as_bytes())
    };
    let headers = json!({"content-type": "multipart/mixed; boundary=part", "content-encoding": "gzip"});
    let other = uuid();
    assert_eq!(refused(f.post("/ingest/batch", &batch(&[&f.run, &other]), headers.clone())), 403);
    let body = batch(&[&f.run, &f.run]);
    assert_eq!(refused(f.post_as(&f.run, "/ingest/batch", &body, headers.clone(), "another producer")), 403);
    f.post("/ingest/batch", &body, headers.clone()).unwrap();
    f.post("/ingest/batch", &body, headers.clone()).unwrap();
    f.complete(&f.run);
    assert_eq!(
        f.records("sm_runs",&["request_count","success","p95_response_time"],json!([])),
        json!([{"request_count": 2, "success": true, "p95_response_time": 120.0}])
    );
    f.post("/ingest/batch", &body, headers).unwrap();
    assert_eq!(f.records("requests_aggregated_1h_sm",&["count"],json!([])), json!([{"count": 2}]));
}

#[test]
fn earlier_run_arrives_after_newer_run_and_monthly_seal() {
    let f = Fixture::new();
    let newer = uuid();
    f.start(&newer);
    for (run, minute, duration) in [(newer.as_str(), "02", 20), (f.run.as_str(), "00", 10)] {
        let payload = format!(
            "--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n\
             2020-01-01T01:{minute}:00Z,Probe,,node,group,txn,request,true,1,2,200,,,{duration},{run}\n\r\n--p--\r\n"
        );
        f.post_as(run, "/ingest/batch", payload.as_bytes(), plain(), TOKEN).unwrap();
        f.complete(run);
        f.call("retention", json!({"raw_days": 0, "errors_days": 0})).unwrap();
    }
    assert_eq!(
        f.records("requests_aggregated_1h_sm",&["count","mean_response_time"],json!([])),
        json!([{"count": 2, "mean_response_time": 15.0}])
    );
}

#[test]
fn hourly_state_merges_batches_at_event_time() {
    let f = Fixture::new();
    let post = |rows: &[(&str, &str, &str)]| {
        let values: String = rows
            .iter()
            .map(|(ts, success, rt)| format!("{ts},Probe,,node,group,txn,request,{success},1,2,200,,,{rt},{}\n", f.run))
            .collect();
        let body = format!("--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n{values}\r\n--p--\r\n");
        f.post("/ingest/batch", body.as_bytes(), plain()).unwrap();
    };
    post(&[("2026-01-01T01:00:00Z", "true", "9"), ("2026-01-01T00:59:59Z", "true", "10")]);
    post(&[("2026-01-01T00:59:59Z", "false", "30"), ("2026-01-01T00:59:59Z", "true", "")]);
    assert_eq!(
        f.records("requests_aggregated_1h_sm",&["count","error_count","mean_response_time"],json!([["bucket",false]])),
        json!([
            {"count": 3, "error_count": 1, "mean_response_time": 20.0},
            {"count": 1, "error_count": 0, "mean_response_time": 9.0},
        ])
    );
}

#[test]
fn expire_each_detail_stream_after_seal_and_restart() {
    let f = Fixture::new();
    let tenant = f.tenant();
    let mut state = f.state();
    // One execution crosses midnight. Both hours and error events survive independently.
    for t in [DAY - 1, DAY] {
        let day = (t / DAY).to_string();
        append_samples(&tenant, &mut state, "requests_raw_sm", &day, &[request(t, false, &f.run)], true).unwrap();
        let mut err = nulls(ERROR);
        for (i, v) in [json!(t), json!("Probe"), json!("local"), json!("node"), json!("group"), json!("tx"), json!("sample"), json!("500"), json!(10)].into_iter().enumerate() {
            err[i] = v;
        }
        let width = err.len();
        err[width - 2] = json!(uuid());
        err[width - 1] = json!(f.run);
        append_samples(&tenant, &mut state, ERROR, &day, &[err], true).unwrap();
    }
    f.save(&state);
    let trend = || {
        f.call("scenario-trend", json!({"scenario": "Probe", "start": "1970-01-01T00:00:00+00:00", "bucket": "1 day"}))
            .unwrap()
    };
    let original = trend();
    let summary: Vec<_> = original.as_array().unwrap().iter().map(|r| (r["avg_rt"].clone(), r["errs"].clone(), r["cnt"].clone())).collect();
    assert_eq!(summary, vec![(json!(10.0), json!(1), json!(1)); 2]);
    f.call("retention", json!({"raw_days": 1, "errors_days": 0})).unwrap();
    assert_eq!(trend(), original);
    assert_eq!(f.count("requests_raw_sm"), 0);
    assert_eq!(f.count("requests_error_sm"), 2);
    assert_eq!(f.count("requests_aggregated_1h_sm"), 2);
    f.call("retention", json!({"raw_days": 1, "errors_days": 1})).unwrap();
    assert_eq!(f.count("requests_error_sm"), 0);
    assert_eq!(f.count("monitor_error_hours"), 2);
    assert_eq!(trend(), original);
    assert!(f.state()["parts"]["monitor_error_hours"].get("m-1970-01").is_some());
}

#[test]
fn retention_releases_only_last_expired_image_reference() {
    let f = Fixture::new();
    let tenant = f.tenant();
    let mut state = f.state();
    let error_image = store::position(ERROR, "response_data");
    let run_image = store::position("sm_runs", "screenshot_hash");
    let keys: Vec<String> = (0..5u8).map(|i| sha(&[i])).collect();
    for key in &keys {
        screenshot(&tenant, &mut state, vec![json!(key), json!("YQ=="), json!("image/png"), json!(1), json!(0)]).unwrap();
    }
    let today = store::now_micros() / DAY;
    for (day, hashes) in [(0, &keys[..4]), (today, &keys[1..2])] {
        let errors: Vec<_> = hashes
            .iter()
            .map(|key| {
                let mut row = nulls(ERROR);
                row[0] = json!(day * DAY);
                row[error_image] = json!(key);
                row
            })
            .collect();
        append_samples(&tenant, &mut state, ERROR, &day.to_string(), &errors, true).unwrap();
    }
    let mut run = state["assignments"][&f.run]["row"].as_array().unwrap().clone();
    run[run_image] = json!(keys[2]);
    write_part(&tenant, &mut state, "sm_runs", &today.to_string(), &[run]).unwrap();
    state["assignments"][&f.run]["uploaded_screenshots"][&keys[3]] = json!(true);
    f.save(&state);
    let listed = |f: &Fixture| -> Vec<String> {
        f.state()["screenshots"].as_object().unwrap().keys().cloned().collect()
    };
    let sorted = |keys: &[&String]| {
        let mut keys: Vec<String> = keys.iter().map(|k| (*k).clone()).collect();
        keys.sort();
        keys
    };
    f.call("retention", json!({"raw_days": 1, "errors_days": 0})).unwrap();
    assert_eq!(listed(&f), sorted(&keys.iter().collect::<Vec<_>>()));
    let policy = json!({"raw_days": 1, "errors_days": 1});
    f.call("retention", policy.clone()).unwrap();
    let released = state["screenshots"][&keys[0]].as_str().unwrap();
    assert!(!tenant.join("segments").join(released).exists());
    assert_eq!(listed(&f), sorted(&keys[1..].iter().collect::<Vec<_>>()));
    f.complete(&f.run);
    f.call("retention", policy).unwrap();
    assert_eq!(listed(&f), sorted(&[&keys[1], &keys[2], &keys[4]]));
}

#[test]
fn missing_rollup_refuses_detail_expiration() {
    let f = Fixture::new();
    let mut state = f.state();
    append_samples(&f.tenant(), &mut state, "requests_raw_sm", "0", &[request(1, true, &f.run)], true).unwrap();
    state["coverage"]["requests_raw_sm"]["0"]["summarized"] = json!(0);
    f.save(&state);
    assert_eq!(refused(f.call("retention", json!({"raw_days": 1, "errors_days": 0}))), 400);
    assert!(f.state()["parts"]["requests_raw_sm"].get("0").is_some());
}

#[test]
fn unverifiable_day_does_not_block_other_days() {
    let f = Fixture::new();
    let mut state = f.state();
    for day in [0, 1] {
        let row = request(day * DAY + 1, true, &f.run);
        append_samples(&f.tenant(), &mut state, "requests_raw_sm", &day.to_string(), &[row], true).unwrap();
    }
    state["coverage"]["requests_raw_sm"]["0"]["summarized"] = json!(0);
    f.save(&state);
    assert_eq!(refused(f.call("retention", json!({"raw_days": 1, "errors_days": 0}))), 400);
    let days: Vec<_> = f.state()["parts"]["requests_raw_sm"].as_object().unwrap().keys().cloned().collect();
    assert_eq!(days, ["0"]);
    // The first day's sample is before the window. Its unverified hourly
    // bucket must not reintroduce that sample while detail is available.
    let trend = f
        .call("scenario-trend", json!({"scenario": "Probe", "start": "1970-01-01T00:01:00Z", "bucket": "1 day"}))
        .unwrap();
    let counts: Vec<_> = trend.as_array().unwrap().iter().map(|r| r["cnt"].clone()).collect();
    assert_eq!(counts, [json!(1)]);
}

#[test]
fn dashboard_error_count_after_partial_retention() {
    let f = Fixture::new();
    let mut state = f.state();
    // Two errors in the same hour, one on either side of the query end.
    for (stream, times) in [("requests_raw_sm", vec![HOUR]), (ERROR, vec![HOUR + 1, HOUR + 3])] {
        let rows: Vec<_> = times
            .iter()
            .map(|stamp| {
                store::columns(stream)
                    .unwrap()
                    .iter()
                    .map(|(key, _)| match key.as_str() {
                        "time" => json!(stamp),
                        "scenario_name" => json!("Probe"),
                        "thread_group_name" => json!("group"),
                        "sampler_name" => json!("sample"),
                        _ => Value::Null,
                    })
                    .collect()
            })
            .collect();
        append_samples(&f.tenant(), &mut state, stream, "0", &rows, true).unwrap();
    }
    state["coverage"][ERROR]["0"]["summarized"] = json!(0);
    f.save(&state);
    let trend = || {
        let body = json!({"names": ["Probe"], "start": HOUR, "end": HOUR + 2});
        let result = super::monitor_trend::query(&f.root, &f.customer, &serde_json::to_vec(&body).unwrap()).unwrap();
        (result["groups"][0]["errors"][0][2].clone(), result["rounded_error_hours"].clone())
    };
    assert_eq!(trend(), (json!(1), json!(false)));
    let policy = json!({"errors_days": 1, "raw_days": 0});
    assert_eq!(refused(f.call("retention", policy.clone())), 400);
    assert_eq!(trend(), (json!(1), json!(false)));
    let mut state = f.state();
    state["coverage"][ERROR]["0"]["summarized"] = json!(2);
    f.save(&state);
    f.call("retention", policy).unwrap();
    assert_eq!(trend(), (json!(2), json!(true)));
}

#[test]
fn only_requests_that_can_never_succeed_are_refused_for_good() {
    let f = Fixture::new();
    assert_eq!(Fail::Bad(String::new()).code(), 400);
    assert_eq!(Fail::Forbidden(String::new()).code(), 403);
    assert_eq!(Fail::Missing(String::new()).code(), 404);
    // Producers retry these; a 4xx would make them drop the batch.
    assert_eq!(Fail::from(std::io::Error::from_raw_os_error(28)).code(), 503);
    assert_eq!(refused(f.call("screenshot", json!({"hash": "unknown"}))), 404);
    assert_eq!(refused(f.call("start", json!({}))), 400);
    // A damaged body is the producer's; it never reaches storage.
    for encoding in ["gzip", "zstd"] {
        assert!(super::monitor_ingest::damaged_body_is_refused(encoding));
        let headers = json!({"content-type": "multipart/mixed; boundary=p", "content-encoding": encoding});
        assert_eq!(refused(f.post("/ingest/batch", b"not compressed", headers)), 400);
    }
    // A damaged or foreign catalog is a storage failure, not a bad batch.
    let path = f.tenant().join("native.json");
    let whole = f.state();
    let mut without = whole.clone();
    without.as_object_mut().unwrap().remove("assignments");
    let mut mistyped = whole.clone();
    mistyped["parts"] = json!([]);
    for damaged in [
        b"{".to_vec(),
        b"[]".to_vec(),
        br#"{"version":2,"customer_id":"other"}"#.to_vec(),
        serde_json::to_vec(&without).unwrap(),
        serde_json::to_vec(&mistyped).unwrap(),
    ] {
        fs::write(&path, damaged).unwrap();
        assert_eq!(catalog(&f.tenant()).unwrap_err().code(), 503);
        assert_eq!(refused(f.post("/ingest/batch", b"", plain())), 503);
    }
}

#[test]
fn a_window_skips_unrelated_partitions() {
    let f=Fixture::new();
    let mut state=f.state();
    for d in 0..2 {
        append_samples(&f.tenant(),&mut state,"requests_raw_sm",&d.to_string(),&[request(d*DAY,true,&f.run)],true).unwrap();
    }
    let old=state["parts"]["requests_raw_sm"]["0"][0].as_str().unwrap();
    fs::remove_file(f.tenant().join("segments").join(old).join("seal.json")).unwrap();
    f.save(&state);
    assert_eq!(f.call("records",json!({"stream":"requests_raw_sm","columns":["time"],"start_us":DAY,"limit":0})).unwrap()["total"],1);
    assert_eq!(refused(f.call("records",json!({"stream":"requests_raw_sm","columns":["time"],"limit":0}))),503);
}

#[test]
fn window_start_does_not_prune_joined_runs() {
    let f = Fixture::new();
    let tenant = f.tenant();
    let mut state = f.state();
    let run_image = store::position("sm_runs", "screenshot_hash");
    let mut run = state["assignments"][&f.run]["row"].as_array().unwrap().clone();
    let id = uuid();
    (run[0], run[1], run[run_image]) = (json!(DAY - 1), json!(id), json!("shot"));
    write_part(&tenant, &mut state, "sm_runs", "0", &[run]).unwrap();
    let mut error = nulls(ERROR);
    let width = error.len();
    (error[0], error[width - 1]) = (json!(DAY + 1), json!(id));
    append_samples(&tenant, &mut state, ERROR, "1", &[error], true).unwrap();
    f.save(&state);
    let errors=f.call("records",json!({"stream":ERROR,"columns":["run_id"],"start_us":DAY,"limit":10})).unwrap();
    let runs=f.call("records",json!({"stream":"sm_runs","columns":["screenshot_hash"],"filters":{"run_id":errors["rows"][0]["run_id"]},"limit":1})).unwrap();
    assert_eq!(runs["rows"],json!([{"screenshot_hash":"shot"}]));
}

#[test]
fn k6_screenshot_identity_and_bytes() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let f = Fixture::new();
    let data = STANDARD.encode((0..=255u8).collect::<Vec<_>>());
    let key = sha(data.as_bytes());
    let body = json!({"columns": ["hash", "data", "mime_type", "size_bytes"],
        "rows": [[key, data, "image/png", data.len()]]});
    f.post("/upsert/public.sm_screenshots", &serde_json::to_vec(&body).unwrap(), json!({})).unwrap();
    assert_eq!(f.call("screenshot", json!({"hash": key})).unwrap(), json!({"data": data, "mime_type": "image/png"}));
}

#[test]
fn legacy_hourly_count_skips_a_null_response_code() {
    let row = json!([0, "probe", "site", "node", "group", "tx", "sample", false, 0, 0, null, null, null, 10, "run"]);
    let rows = [row.as_array().unwrap().clone()];
    for (column, expected) in [("*", 1), ("response_code", 0)] {
        let (_, states) = summarize("requests_raw_sm", &rows, column).unwrap();
        assert_eq!(states[0][5..8], [json!(1), json!(expected), json!(1)]);
    }
}

#[test]
fn a_run_spans_a_restart_and_reports_what_it_measured() {
    let f = Fixture::new();
    // PostgreSQL binary COPY, as the JMeter writer sends it.
    let mut copy = b"PGCOPY\n\xff\r\n\0".to_vec();
    copy.extend([0; 8]);
    let text = |copy: &mut Vec<u8>, value: &str| {
        copy.extend((value.len() as i32).to_be_bytes());
        copy.extend(value.as_bytes());
    };
    for (micros, rt, success) in [(0i64, 100i32, true), (1_000_000, 300, false)] {
        copy.extend(15i16.to_be_bytes());
        copy.extend(8i32.to_be_bytes());
        copy.extend((820_540_800_000_000i64 + micros).to_be_bytes());
        for value in ["Probe", "local", "node", "group", "tx", "sample"] {
            text(&mut copy, value);
        }
        copy.extend(1i32.to_be_bytes());
        copy.push(success as u8);
        for value in [7i32, 9] {
            copy.extend(4i32.to_be_bytes());
            copy.extend(value.to_be_bytes());
        }
        text(&mut copy, "200");
        copy.extend((-1i32).to_be_bytes());
        copy.extend((-1i32).to_be_bytes());
        copy.extend(4i32.to_be_bytes());
        copy.extend(rt.to_be_bytes());
        copy.extend(16i32.to_be_bytes());
        copy.extend(hex::decode(f.run.replace('-', "")).unwrap());
    }
    copy.extend((-1i16).to_be_bytes());
    let mut body = b"--p\r\nX-Table: public.requests_raw_sm\r\nX-Format: binary\r\n\r\n".to_vec();
    body.extend(&copy);
    body.extend(b"\r\n--p--\r\n");
    f.post("/ingest/batch", &body, plain()).unwrap();
    // Everything a run has measured so far is in the catalog, not in memory.
    let stats = f.state()["assignments"][&f.run]["stats"].clone();
    assert_eq!(stats["hist"], json!({"100": 1, "300": 1}));
    assert_eq!((stats["requests"].clone(), stats["failed"].clone(), stats["sum"].clone()), (json!(2), json!(1), json!(400)));
    assert_eq!(f.complete(&f.run), json!({"completed": true}));
    let run = &f.records("sm_runs",&store::columns("sm_runs").unwrap().iter().map(|(n,_)|n.as_str()).collect::<Vec<_>>(),json!([]))[0];
    assert_eq!(run["success"], false);
    assert_eq!(run["avg_request_rt"], 200.0);
    assert_eq!(run["p90_response_time"], 280.0);
    assert_eq!(run["running_time_ms"], 1100.0);
    assert_eq!(run["start_time"].as_str().map(|t| t.ends_with("+00:00")), Some(true));
    assert_eq!(
        f.records("requests_raw_sm",&["time","response_time"],json!([["time",false]])),
        json!([
            {"time": "2026-01-01T00:00:00+00:00", "response_time": 100},
            {"time": "2026-01-01T00:00:01+00:00", "response_time": 300},
        ])
    );
    assert_eq!(refused(f.post("/ingest/batch", b"--p\r\n\r\n--p--\r\n", plain())), 400);
}

/// A CSV batch of `rows` request samples of this run, about 200 bytes each.
fn csv_batch(f: &Fixture, rows: usize) -> Vec<u8> {
    let mut body = String::from("--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n");
    for i in 0..rows {
        body += &format!(
            "2026-01-01T00:{:02}:{:02}.{:06}Z,Probe,ams,node,group,tx,request {},true,{},2,200,1,2,{},{}\n",
            i / 3600 % 60, i / 60 % 60, i % 1_000_000, i % 97, i, 10 + i % 400, f.run
        );
    }
    body += "\r\n--p--\r\n";
    body.into_bytes()
}

#[test]
fn a_zstd_batch_compressed_in_one_shot_is_accepted_whatever_its_window() {
    let f = Fixture::new();
    let body = csv_batch(&f, 2200);
    assert!(body.len() > 250_000, "{}", body.len());
    let headers = json!({"content-type": "multipart/mixed; boundary=p", "content-encoding": "zstd"});
    // One-shot compression declares the whole body as the frame window (here
    // well above 32 KiB); the Python store accepted such batches.
    let one_shot = zstd::bulk::compress(&body, 3).unwrap();
    f.post("/ingest/batch", &one_shot, headers.clone()).unwrap();
    // A streamed frame with a large window, as `zstd --long` writes.
    let mut encoder = zstd::Encoder::new(Vec::new(), 19).unwrap();
    encoder.window_log(25).unwrap();
    encoder.include_contentsize(false).unwrap();
    encoder.write_all(&body).unwrap();
    f.post("/ingest/batch", &encoder.finish().unwrap(), headers.clone()).unwrap();
    // Receipts are per body, so the same samples in another frame count twice.
    assert_eq!(f.count("requests_raw_sm"), json!(4400));
    // The decoded size limit holds whatever the window.
    let huge = zstd::bulk::compress(&vec![b'a'; 32 * 1024 * 1024 + 1], 1).unwrap();
    assert_eq!(super::monitor_ingest::decompressed_size("zstd", &huge).unwrap(), 32 * 1024 * 1024 + 1);
    assert_eq!(refused(f.post("/ingest/batch", &huge, headers)), 400);
}

#[test]
fn every_gzip_member_of_a_batch_is_read() {
    let f = Fixture::new();
    let body = csv_batch(&f, 10);
    // The closing boundary is in the second member.
    let split = body.len() - 4;
    let members = [gzip(&body[..split]), gzip(&body[split..])].concat();
    let headers = json!({"content-type": "multipart/mixed; boundary=p", "content-encoding": "gzip"});
    f.post("/ingest/batch", &members, headers.clone()).unwrap();
    assert_eq!(f.count("requests_raw_sm"), json!(10));
    // The size limit covers all members together.
    let half = gzip(&vec![b'a'; 16 * 1024 * 1024 + 1]);
    assert_eq!(super::monitor_ingest::decompressed_size("gzip", &[half.clone(), half].concat()).unwrap(), 32 * 1024 * 1024 + 1);
    // Bytes after the last member are damage, not padding.
    assert_eq!(refused(f.post("/ingest/batch", &[gzip(&body), b"junk".to_vec()].concat(), headers)), 400);
}

#[test]
fn an_empty_csv_field_is_null_unless_it_was_quoted() {
    let f = Fixture::new();
    let body = format!(
        "--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n\
         2026-01-01T00:00:00Z,Probe,\"\",node,\"a,\"\"b\"\"\",,request,t,1,2,,,,5,{}\r\n\r\n--p--\r\n",
        f.run
    );
    f.post("/ingest/batch", body.as_bytes(), plain()).unwrap();
    assert_eq!(
        f.records("requests_raw_sm",&["location","thread_group_name","transaction_name","response_code","success"],json!([])),
        json!([{"location": "", "thread_group_name": "a,\"b\"", "transaction_name": null, "response_code": null, "success": true}])
    );
}

#[test]
fn the_controller_time_bucket_and_list_parameters_are_understood() {
    let f = Fixture::new();
    let mut state = f.state();
    let rows = [request(HOUR + 1, true, &f.run), request(3 * HOUR, false, &f.run)];
    append_samples(&f.tenant(), &mut state, "requests_raw_sm", "0", &rows, true).unwrap();
    f.save(&state);
    let op=json!({"stream":"requests_raw_sm","start_us":0,"columns":[],"filters":{"scenario_name":["Probe","Other"]},"metric":"response_time","bucket_us":2*HOUR});
    let points=f.call("aggregate",json!([op])).unwrap();
    assert_eq!(points[0][0]["b"],store::date_string(0).unwrap());
    assert_eq!(points[0][1]["b"],store::date_string(2*HOUR).unwrap());
    assert_eq!(points[0][0]["count"],1);
    let tables=f.call("streams",json!({})).unwrap();
    assert!(tables.as_array().unwrap().contains(&json!({"table_name":"requests_aggregated_1h_sm"})));
    assert_eq!(refused(f.call("records",json!({"stream":"sm_runs","columns":["nope"],"limit":1}))),400);

}

#[test]
fn iso_times_and_periods() {
    assert_eq!(store::iso_micros("1970-01-02T00:00:00Z").unwrap(), DAY);
    assert_eq!(store::iso_micros("1970-01-01 01:00:00.25+01:00").unwrap(), 250_000);
    assert_eq!(store::iso_micros("19700102T0000").unwrap(), DAY);
    assert!(store::iso_micros("1970-13-01").is_err());
    // ISO week dates, as Python's datetime.fromisoformat reads them.
    assert_eq!(store::iso_micros("2026-W50-1T00:00:00Z").unwrap(), store::iso_micros("2026-12-07").unwrap());
    assert_eq!(store::iso_micros("2026W507").unwrap(), store::iso_micros("2026-12-13").unwrap());
    assert_eq!(store::iso_micros("2026-W50 12").unwrap(), store::iso_micros("2026-12-07T12").unwrap());
    assert_eq!(store::iso_micros("2020-W53-7").unwrap(), store::iso_micros("2021-01-03").unwrap());
    // An offset may carry a fraction of a second.
    assert_eq!(store::iso_micros("2026-W50-1T01:00:00+01:00:00.5").unwrap(), store::iso_micros("2026-12-06T23:59:59.5Z").unwrap());
    assert_eq!(store::iso_micros("1970-01-01T00:00:00-0000.25").unwrap(), 250_000);
    for refused in ["2025-W53-1", "2026-W50-8", "2026-W00-1", "2026W50-1", "2026-W501", "2026-341"] {
        assert!(store::iso_micros(refused).is_err(), "{refused}");
    }
    assert_eq!(store::date_string(DAY).unwrap(), "1970-01-02T00:00:00+00:00");
    assert_eq!(store::date_string(1).unwrap(), "1970-01-01T00:00:00.000001+00:00");
    assert_eq!(store::month_key("31").unwrap(), "m-1970-02");
    assert_eq!(store::period_bounds("m-1970-12").unwrap(), Some((334 * DAY, 365 * DAY)));
    assert_eq!(store::period_bounds("unknown").unwrap(), None);
}


#[test]
fn numbers_follow_python_digit_grouping() {
    use super::monitor_ingest::number;
    for (text, value) in [("1_2", 12), (" +5 ", 5), ("-5", -5), ("1_000_000", 1_000_000)] {
        assert_eq!(number(text, "BIGINT").unwrap(), json!(value), "{text}");
    }
    for text in ["1__2", "+-5", "_1", "1_", "-_1", "1 2", ""] {
        assert_eq!(number(text, "BIGINT").unwrap_err().code(), 400, "{text}");
    }
    for (text, value) in [("1_0.5", 10.5), ("1e1_0", 1e10), ("-.5", -0.5)] {
        assert_eq!(number(text, "DOUBLE").unwrap(), json!(value), "{text}");
    }
    for text in ["1_e5", "1._5", "1_.5", "inf", "nan"] {
        assert_eq!(number(text, "DOUBLE").unwrap_err().code(), 400, "{text}");
    }
}

#[test]
fn a_sample_timed_with_an_iso_week_date_is_stored() {
    let f = Fixture::new();
    let body = format!(
        "--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n\
         2026-W50-1T00:00:00Z,Probe,,node,group,tx,request,true,1,2,200,,,5,{}\n\r\n--p--\r\n",
        f.run
    );
    f.post("/ingest/batch", body.as_bytes(), plain()).unwrap();
    assert_eq!(f.records("requests_raw_sm",&["time"],json!([])), json!([{"time": "2026-12-07T00:00:00+00:00"}]));
}

#[test]
fn the_catalog_is_readable_by_its_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    f.save(&f.state());
    let mode = fs::metadata(f.tenant().join("native.json")).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[test]
fn a_damaged_inventory_is_refused_and_sweeps_nothing() {
    let f = Fixture::new();
    f.post("/ingest/batch", &csv_batch(&f, 3), plain()).unwrap();
    let state = f.state();
    let segments = || fs::read_dir(f.tenant().join("segments")).unwrap().count();
    let before = segments();
    assert!(before > 0);
    let (stream, periods) = state["parts"].as_object().unwrap().iter().next().unwrap();
    let (period, parts) = periods.as_object().unwrap().iter().next().unwrap();
    let id = parts[0].clone();
    for damaged in [json!(id), json!({}), json!(null), json!([id, 7]), json!(["../x"])] {
        let mut copy = state.clone();
        copy["parts"][stream][period] = damaged.clone();
        assert_eq!(store::sweep(&f.tenant(), &copy, true).unwrap_err().code(), 503, "{damaged}");
        assert_eq!(segments(), before);
        f.save(&copy);
        assert_eq!(catalog(&f.tenant()).unwrap_err().code(), 503, "{damaged}");
        assert_eq!(refused(f.call("records", json!({"stream":"sm_runs","columns":["run_id"],"limit":0}))), 503);
    }
    f.save(&state);
    assert_eq!(f.count("requests_raw_sm"), json!(3));
}

#[test]
fn an_excess_csv_field_is_refused_before_later_rows_are_read() {
    let f = Fixture::new();
    let good = format!("2026-01-01T00:00:00Z,Probe,,node,group,tx,request,true,1,2,200,,,5,{}", f.run);
    // The second row is too wide; the third would fail on its timestamp.
    let body = format!(
        "--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n{good}\n{good}{}\nnot-a-time{}\n\r\n--p--\r\n",
        ",".repeat(1_000_000),
        &good[20..]
    );
    assert_eq!(refused(f.post("/ingest/batch", body.as_bytes(), plain())), 403);
    // A short row is refused the same way, and a valid batch still lands.
    let short = "--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n2026-01-01T00:00:00Z,Probe\n\r\n--p--\r\n";
    assert_eq!(refused(f.post("/ingest/batch", short.as_bytes(), plain())), 403);
    assert_eq!(f.count("requests_raw_sm"), json!(0));
    f.post("/ingest/batch", &csv_batch(&f, 2), plain()).unwrap();
    assert_eq!(f.count("requests_raw_sm"), json!(2));
}

/// Pressure that builds after admission ends a request with a retryable
/// failure that publishes nothing; the same request succeeds once it eases.
#[test]
fn pressure_during_a_batch_fails_it_retryably() {
    let f = Fixture::new();
    let body = csv_batch(&f, 5000);
    super::memory::pressure_after(Some(0));
    let result = f.post("/ingest/batch", &body, plain());
    super::memory::pressure_after(None);
    assert_eq!(refused(result), 503);
    assert_eq!(f.count("requests_raw_sm"), json!(0));
    f.post("/ingest/batch", &body, plain()).unwrap();
    assert_eq!(f.count("requests_raw_sm"), json!(5000));
}

#[test]
fn pressure_during_a_read_fails_it_retryably() {
    let f = Fixture::new();
    f.post("/ingest/batch", &csv_batch(&f, 100), plain()).unwrap();
    super::memory::pressure_after(Some(0));
    let result = f.call("records", json!({"stream":"requests_raw_sm","columns":["time"],"limit":0}));
    super::memory::pressure_after(None);
    assert_eq!(refused(result), 503);
    assert_eq!(f.count("requests_raw_sm"), json!(100));
}

#[test]
fn pressure_while_folding_a_closed_month_publishes_nothing() {
    let f = Fixture::new();
    // More distinct hourly groups in a closed month than one pressure check covers.
    let mut body = String::from("--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n");
    for i in 0..4100 {
        body += &format!("2020-01-01T01:00:00Z,Probe,,node,group,txn,request {i},true,1,2,200,,,{i},{}\n", f.run);
    }
    body += "\r\n--p--\r\n";
    f.post("/ingest/batch", body.as_bytes(), plain()).unwrap();
    let before = f.state();
    let retention = json!({"raw_days": 0, "errors_days": 0});
    super::memory::pressure_after(Some(0));
    let result = f.call("retention", retention.clone());
    super::memory::pressure_after(None);
    assert_eq!(refused(result), 503);
    assert_eq!(f.state(), before);
    f.call("retention", retention).unwrap();
    let hours = f.state()["parts"]["hours_requests_raw_sm"].clone();
    assert!(hours.get("m-2020-01").is_some(), "{hours}");
    let req=json!({"stream":"requests_aggregated_1h_sm","columns":[],"start_us":0,"metric":"count"});
    let mut means=req.clone();means["metric"]=json!("mean_response_time");
    let answers=f.call("aggregate",json!([req,means])).unwrap();
    assert_eq!(answers[0][0]["count"],4100);
    assert_eq!(answers[0][0]["sum"],4100.0);
    assert_eq!(answers[1][0]["sum"],8_402_950.0);
}


#[test]
fn native_reads_include_active_runs_and_preserve_missing_dimensions() {
    let f = Fixture::new();
    let mut state = f.state();
    let mut first = request(10, true, &f.run);
    first[4] = Value::Null;
    let mut second = request(20, false, &f.run);
    second[13] = Value::Null;
    append_samples(&f.tenant(), &mut state, "requests_raw_sm", "0", &[first, second], true).unwrap();
    f.save(&state);
    let grouping = json!({"stream":"requests_raw_sm","start_us":10,"end_us":21,
        "columns":["thread_group_name"],"filters":{"scenario_name":"Probe"}});
    assert_eq!(f.call("dimensions",grouping.clone()).unwrap(),json!([{"thread_group_name":"group"},{"thread_group_name":null}]));
    let mut reduction = grouping;
    reduction["metric"] = json!("response_time");
    let stats=f.call("aggregate",json!([reduction])).unwrap();
    assert_eq!(stats[0][0]["count"],1);
    assert_eq!(stats[0][0]["observed"],0);
    assert_eq!(stats[0][1]["sum"],10.0);
    let page=f.call("records",json!({"stream":"requests_raw_sm","columns":["time","response_time"],
        "filters":{"scenario_name":"Probe"},"order":[["time",true]],"limit":1,"offset":1})).unwrap();
    assert_eq!(page,json!({"total":2,"rows":[{"time":"1970-01-01T00:00:00.000010+00:00","response_time":10}]}));
    let first = f.call("records",json!({"stream":"requests_raw_sm","columns":["time"],
        "first_per":"run_id","order":[["time",true]],"limit":1})).unwrap();
    assert_eq!(first,json!({"total":1,"rows":[{"time":"1970-01-01T00:00:00.000020+00:00"}]}));
    let runs = json!({"stream":"sm_runs","columns":["run_id","success"],"filters":{"run_id":f.run},"limit":1});
    let active=f.call("records",runs.clone()).unwrap();
    assert_eq!(active,json!({"total":1,"rows":[{"run_id":f.run,"success":null}]}));
    f.complete(&f.run);
    assert_eq!(f.call("records",runs).unwrap()["total"],1);
}

#[test]
fn workflow_deletion_rebuilds_partial_hours_and_preserves_siblings() {
    let f = Fixture::new();
    let t = 20000 * DAY;
    let mut other = request(t + 2, true, &f.run);
    other[4] = json!("sibling");
    let rows = vec![
        request(t + 1, true, &f.run),
        request(t + 2, false, &f.run),
        request(t + 3, true, &f.run),
        other,
    ];
    let mut state = f.state();
    append_samples(&f.tenant(), &mut state, "requests_raw_sm", "20000", &rows, false).unwrap();
    f.save(&state);
    let response = f
        .call(
            "delete-workflow-data",
            json!({"scenario_id":"monitor","name":"Probe","group":"group","start":t+2,"end":t+3}),
        )
        .unwrap();
    assert!(response.get("conflict").is_none());
    assert_eq!(f.count("requests_raw_sm"), 3);
    assert_eq!(
        f.call(
            "aggregate",
            json!([{"stream":"requests_aggregated_1h_sm","columns":[],"start_us":0,"metric":"count",
                "filters":{"thread_group_name":"group"}}])
        )
        .unwrap()[0][0]["sum"],
        2.0
    );
    assert_eq!(f.state()["coverage"]["requests_raw_sm"]["20000"]["samples"], 3);
    f.complete(&f.run);
    let payload = json!({"name":"Renamed","scenario_id":"monitor","other_names":[]});
    let cleared = f.call("delete-scenario-history", payload.clone()).unwrap();
    assert_eq!(cleared["names"], json!(["Probe", "Renamed"]));
    assert_eq!(f.count("requests_raw_sm"), 0);
    assert_eq!(f.count("sm_runs"), 0);
    assert_eq!(f.call("delete-scenario-history", payload).unwrap(), cleared);
}

#[test]
fn workflow_deletion_removes_browser_requests_of_the_scenario_level_flow_only() {
    let f = Fixture::new();
    let t = 20000 * DAY;
    let browser = |time: i64| {
        json!([time, "Probe", "local", "node", "https", "example.com", "/", "page", "GET", "document", "200", 12.0, 100.0, false])
            .as_array()
            .unwrap()
            .clone()
    };
    let mut state = f.state();
    let rows = vec![browser(t + 1), browser(t + 2)];
    append_samples(&f.tenant(), &mut state, "k6_browser_requests_sm", "20000", &rows, false).unwrap();
    f.save(&state);
    let delete = |group: &str| {
        f.call(
            "delete-workflow-data",
            json!({"scenario_id":"monitor","name":"Probe","group":group,"start":t,"end":t+3}),
        )
        .unwrap()
    };
    assert!(delete("group").get("conflict").is_none());
    assert_eq!(f.count("k6_browser_requests_sm"), 2);
    assert!(delete("Probe").get("conflict").is_none());
    assert_eq!(f.count("k6_browser_requests_sm"), 0);
}
