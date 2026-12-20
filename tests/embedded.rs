//! Exercise the public API without relying on any private engine types.
use breaktest_db::Embedded;
use serde_json::json;
use std::collections::HashMap;

#[test]
fn populated_run_survives_embedded_reopen() {
    let dir = std::env::temp_dir().join(format!("bt-db-api-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let admin = "local-admin".repeat(4);
    let producer = "producer".repeat(6);
    let store = Embedded::open(&dir, admin.clone(), false).unwrap();
    let run = store
        .admin(
            "/runs/create",
            &json!({
                "run_id":"example", "source_tokens":[producer], "origin_us":0
            }),
        )
        .unwrap();
    let headers = HashMap::from([
        ("authorization".into(), format!("Bearer {producer}")),
        (
            "x-incarnation".into(),
            run["incarnation"].as_str().unwrap().into(),
        ),
        ("x-sequence".into(), "1".into()),
        ("content-type".into(), "multipart/mixed; boundary=b".into()),
    ]);
    // Catalog discovery must never expand the COPY allowlist. Even an empty
    // stream needs validation before the writer can acknowledge the sequence.
    for table in [
        "requests_aggregated_1s",
        "load_generator_metrics",
        "system_metrics",
        "requests_raw_sm",
        "unknown",
    ] {
        let mut invalid =
            format!("--b\r\nX-Table: public.{table}\r\nX-Format: binary\r\n\r\n").into_bytes();
        invalid.extend_from_slice(b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\xff\xff\r\n--b--\r\n");
        let compressed = zstd::bulk::compress(&invalid, 1).unwrap();
        let err = store
            .dispatch("/runs/example/ingest/batch", &headers, &compressed)
            .unwrap_err();
        assert!(err.contains("400"), "{table}: {err}");
    }
    let mut body = b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
    for (time, success, elapsed) in [(1_i64, true, 12_i32), (2, false, 900)] {
        let cells: &[&[u8]] = &[
            &time.to_be_bytes(),
            b"example",
            b"here",
            b"visit",
            b"GET",
            &[success as u8],
            &1_i32.to_be_bytes(),
            &4_i32.to_be_bytes(),
            if success { b"200" } else { b"500" },
            &0_i32.to_be_bytes(),
            &1_i32.to_be_bytes(),
            &elapsed.to_be_bytes(),
        ];
        body.extend_from_slice(&(cells.len() as i16).to_be_bytes());
        for cell in cells {
            body.extend_from_slice(&(cell.len() as i32).to_be_bytes());
            body.extend_from_slice(cell);
        }
    }
    body.extend_from_slice(b"\xff\xff\r\n--b--\r\n");
    let compressed = zstd::bulk::compress(&body, 1).unwrap();
    store
        .dispatch("/runs/example/ingest/batch", &headers, &compressed)
        .unwrap();
    store
        .dispatch("/runs/example/finish", &headers, &[])
        .unwrap();
    store.admin("/runs/example/finalize", &json!({})).unwrap();
    drop(store);
    let reader = Embedded::open(&dir, admin, true).unwrap();
    let result = reader
        .admin(
            "/runs/example/query",
            &json!({"table":"requests_aggregated_1s","start_us":0,"end_us":1000000}),
        )
        .unwrap();
    let view = breaktest_db::schema::builtins()
        .get("requests_aggregated_1s")
        .unwrap();
    let names: Vec<_> = view.columns.iter().map(|column| &column.name).collect();
    assert_eq!(result["columns"], json!(names));
    assert_eq!(result["rows"][0][3], 2);
    let (requests, transactions) = reader.pooled_timings("example").unwrap();
    assert_eq!(requests["avg"], 12.0);
    assert_eq!(requests["percentiles"][3], 12.0);
    let query = reader
        .admin("/runs/example/query", &json!({"table":"pooled_timings"}))
        .unwrap();
    assert_eq!(query["requests"], requests);
    assert_eq!(query["transactions"], transactions);
    let compare = json!({"baseline_run_id":"example","start_us":0,"end_us":1000000,"baseline_start_us":0,"baseline_end_us":1000000,"bucket_us":1000000});
    // Reject invalid primary IDs before parsing the comparison or dispatching a query.
    for id in ["", "..", "bad.id", &"x".repeat(65)] {
        let path = format!("/runs/{id}/compare");
        assert_eq!(reader.admin(&path, &json!({})).unwrap_err(), "400 run id");
    }
    let mut invalid = compare.clone();
    invalid["baseline_run_id"] = json!("..");
    assert!(
        reader
            .admin("/runs/example/compare", &invalid)
            .unwrap_err()
            .starts_with("400")
    );
    let paired = reader.admin("/runs/example/compare", &compare).unwrap();
    assert_eq!(paired["rows"][0][3], 2);
    assert_eq!(paired["rows"][0][4], 2);
    assert_eq!(paired["rows"][0][9], 0.0);
    assert_eq!(paired["rows"][0][10], 0.0);
    drop(reader);
    std::fs::remove_dir_all(dir).unwrap();
}
