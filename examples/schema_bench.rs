//! Deterministic embedded workload. Run the release executable once per sample.
use breaktest_db::Embedded;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fs, time::Instant};

const BATCHES: usize = 50;
const ROWS: usize = 1500;

fn batch(second: usize) -> Vec<u8> {
    synthetic_batch(second, false, 1000)
}

fn synthetic_batch(index: usize, milliseconds: bool, batch_ms: i64) -> Vec<u8> {
    let mut body = b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
    for i in 0..ROWS {
        let n = (index * ROWS + i) as i32;
        let time = index as i64 * batch_ms * 1000 + i as i64 * 600 * batch_ms / 1000;
        let time = if milliseconds {
            time / 1000 * 1000
        } else {
            time
        };
        let ok = n % 17 != 0;
        let sampler = format!("request-{}", n % 32);
        let cells: &[&[u8]] = &[
            &time.to_be_bytes(),
            b"example",
            b"here",
            b"visit",
            sampler.as_bytes(),
            &[ok as u8],
            &120_i32.to_be_bytes(),
            &(n % 4096).to_be_bytes(),
            if ok { b"200" } else { b"500" },
            &0_i32.to_be_bytes(),
            &1_i32.to_be_bytes(),
            &(2 + n % 251).to_be_bytes(),
        ];
        body.extend_from_slice(&(cells.len() as i16).to_be_bytes());
        for cell in cells {
            body.extend_from_slice(&(cell.len() as i32).to_be_bytes());
            body.extend_from_slice(cell);
        }
    }
    body.extend_from_slice(b"\xff\xff\r\n--b--\r\n");
    zstd::bulk::compress(&body, 1).unwrap()
}

fn main() {
    if let Some(dir) = std::env::var_os("BT_EXPORT_FIXTURE") {
        let count = std::env::var("BT_FIXTURE_SECONDS").map_or(BATCHES, |s| s.parse().unwrap());
        let milliseconds = std::env::var_os("BT_FIXTURE_MS").is_some();
        let batch_ms = std::env::var("BT_FIXTURE_BATCH_MS").map_or(1000, |s| s.parse().unwrap());
        assert!(batch_ms > 0 && 1000 % batch_ms == 0);
        for i in 0..count * (1000 / batch_ms) as usize {
            fs::write(
                std::path::Path::new(&dir).join(i.to_string()),
                synthetic_batch(i, milliseconds, batch_ms),
            )
            .unwrap();
        }
        return;
    }
    // Keep the original in-memory fixture for the short CI gate. Long runs
    // read one exported batch at a time outside the timed dispatch call.
    let stream = std::env::var_os("BT_BENCH_STREAM_DIR").map(std::path::PathBuf::from);
    let count = if stream.is_some() {
        let n: usize = std::env::var("BT_FIXTURE_SECONDS")
            .unwrap()
            .parse()
            .unwrap();
        assert!((BATCHES..=i32::MAX as usize / ROWS).contains(&n));
        n
    } else {
        BATCHES
    };
    let batches: Vec<_> = if stream.is_none() {
        (0..count).map(batch).collect()
    } else {
        Vec::new()
    };
    let dir = std::env::temp_dir().join(format!("bt-schema-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let admin = "local-admin".repeat(4);
    let producer = "producer".repeat(6);
    let store = Embedded::open(&dir, admin.clone(), false).unwrap();
    let block_seconds =
        std::env::var("BT_BENCH_BLOCK_SECONDS").map_or(300, |n| n.parse::<u32>().unwrap());
    let mut config = json!({"run_id":"example","source_tokens":[producer],"origin_us":0,"block_seconds":block_seconds});
    if std::env::var("BT_BENCH_LEGACY_COLUMNS").as_deref() == Ok("1") {
        config["compact_request_columns"] = json!(false);
    }
    let path = if let Some(file) = std::env::var_os("BT_RUN_PROFILE") {
        config["profile"] = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
        config["profile"]["settings"]["block_seconds"] = json!(block_seconds);
        config.as_object_mut().unwrap().remove("block_seconds");
        "/profiles/create"
    } else {
        "/runs/create"
    };
    let run = store.admin(path, &config).unwrap();
    let mut headers = HashMap::from([
        ("authorization".into(), format!("Bearer {producer}")),
        (
            "x-incarnation".into(),
            run["incarnation"].as_str().unwrap().into(),
        ),
        ("content-type".into(), "multipart/mixed; boundary=b".into()),
    ]);
    let mut durations = vec![];
    let mut live = vec![];
    let mut live_hash = Sha256::new();
    for i in 0..count {
        let buffer;
        let body = if let Some(path) = &stream {
            buffer = fs::read(path.join(i.to_string())).unwrap();
            &buffer
        } else {
            &batches[i]
        };
        headers.insert("x-sequence".into(), (i + 1).to_string());
        headers.insert("x-watermark-us".into(), ((i + 1) * 1_000_000).to_string());
        let start = Instant::now();
        store
            .dispatch("/runs/example/ingest/batch", &headers, body)
            .unwrap();
        durations.push(start.elapsed().as_secs_f64());
        if i % 2 == 1 {
            let q = json!({"table":"requests_aggregated_1s","start_us":(i-1)*1000000,"end_us":(i+1)*1000000});
            let start = Instant::now();
            let reply = store.admin("/runs/example/query", &q).unwrap();
            live.push(start.elapsed().as_nanos());
            let rows = reply["rows"].as_array().unwrap();
            assert!(!rows.is_empty());
            live_hash.update(serde_json::to_vec(rows).unwrap());
        }
    }
    let rss = store.admin("/status", &json!({})).unwrap()["memory"]["rss_bytes"]
        .as_u64()
        .unwrap();
    let mut ingest_cpu_ms = 0.;
    if std::env::var("BT_STORAGE_PROFILE").as_deref() == Ok("1") {
        let scopes = store.admin("/profile", &json!({})).unwrap();
        for name in ["full_decode", "full_ingest"] {
            let scope = &scopes["scopes"][name];
            assert_eq!(scope["calls"], count);
            ingest_cpu_ms += 1000. * scope["thread_cpu_seconds"].as_f64().unwrap();
        }
    }
    live.sort_unstable();
    let ingest = durations.iter().sum::<f64>();
    let peak = (ROWS * 5) as f64
        / durations
            .windows(5)
            .map(|w| w.iter().sum::<f64>())
            .fold(f64::INFINITY, f64::min);
    let start = Instant::now();
    store
        .dispatch("/runs/example/finish", &headers, &[])
        .unwrap();
    store.admin("/runs/example/finalize", &json!({})).unwrap();
    drop(store);
    let seal = start.elapsed().as_secs_f64();
    let db = Embedded::open(&dir, admin, true).unwrap();
    let query = |q| db.admin("/runs/example/query", &q).unwrap();
    let totals = query(json!({"table":"summary_bounds"}));
    assert_eq!(totals["total_requests"], count * ROWS);
    assert_eq!(totals["total_errors"], (count * ROWS).div_ceil(17));
    let mut times = Vec::new();
    let mut results = Sha256::new();
    for index in 0..40_u64 {
        // Preserve the short benchmark windows. Sample the full time span
        // (including the last second) when using a long fixture.
        let i = if stream.is_some() {
            index * (count as u64 - 1) / 39
        } else {
            index
        };
        let q = json!({"table":"requests_raw","start_us":i*1_000_000,"end_us":(i+1)*1_000_000,"limit":500});
        let start = Instant::now();
        let reply = query(q);
        times.push(start.elapsed().as_nanos());
        assert_eq!(reply["rows"].as_array().unwrap().len(), 500);
        results.update(serde_json::to_vec(&reply).unwrap());
    }
    times.sort_unstable();
    drop(db);
    let root = dir.join("example/data");
    let marker = fs::read(root.join("bundle.json")).unwrap();
    let bundle: Value = serde_json::from_slice(&marker).unwrap();
    let mut bytes = marker.len() as u64;
    let mut payload = Vec::new();
    for f in bundle["files"].as_array().unwrap() {
        let data = fs::read(root.join(f["name"].as_str().unwrap())).unwrap();
        bytes += data.len() as u64;
        if f["metadata"] != true {
            payload.push(Sha256::digest(data));
        }
    }
    assert!(!payload.is_empty());
    payload.sort();
    let mut digest = Sha256::new();
    for hash in payload {
        digest.update(hash);
    }
    let mut report = json!({
        "live_rss_mib": rss as f64 / 1048576.0,
        "ingest_cpu_ms": ingest_cpu_ms,
        "peak_rows_s": peak,
        "live_p95_us": live[(live.len() * 95).div_ceil(100) - 1] / 1000,
        "live_sha256": hex::encode(live_hash.finalize()),
        "rows_per_s": (count * ROWS) as f64 / ingest,
        "seal_ms": seal * 1000.,
        "query_p50_us": times[19] / 1000,
        "query_p95_us": times[37] / 1000,
        "bundle_bytes": bytes,
        "payload_sha256": hex::encode(digest.finalize()),
        "results_sha256": hex::encode(results.finalize())
    });
    if stream.is_some() {
        report["streamed_seconds"] = json!(count);
    }
    println!("{report}");
    fs::remove_dir_all(dir).unwrap();
}
