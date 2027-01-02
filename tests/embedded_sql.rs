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
    #[cfg(feature = "run-sql")]
    {
        body.extend_from_slice(b"\xff\xff\r\n--b\r\nX-Table: public.transactions\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0");
        let cells: &[&[u8]] = &[
            &3_i64.to_be_bytes(),
            b"example",
            b"here",
            b"visit",
            &[1],
            &1_i32.to_be_bytes(),
            &4_i32.to_be_bytes(),
            &33_i32.to_be_bytes(),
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
    #[cfg(feature = "run-sql")]
    {
        assert_eq!(
            store.admin("/runs/active", &json!({})).unwrap()["runs"][0]["run_id"],
            "example"
        );
        assert!(
            store.admin("/runs/list", &json!({})).unwrap()["runs"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert!(store.dispatch("/runs/active", &headers, b"{}").is_err());
        assert!(
            store
                .dispatch("/runs/example/sql", &headers, b"{}")
                .is_err()
        );
        check_run_sql(&store);
    }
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
    #[cfg(feature = "run-sql")]
    {
        assert_eq!(
            reader.admin("/runs/active", &json!({})).unwrap()["runs"],
            json!([])
        );
        check_run_sql(&reader);
        let sql = |q: &str| reader.admin("/runs/example/sql", &json!({"sql":q}));
        assert!(
            reader
                .dispatch("/runs/example/sql", &headers, b"{}")
                .is_err()
        );
        assert_eq!(
            sql("SHOW VALUES sampler_name FROM requests_raw").unwrap()["rows"],
            json!([["GET"]])
        );
        assert_eq!(
            sql("SELECT response_time FROM requests_raw ORDER BY response_time DESC LIMIT 1")
                .unwrap()["rows"],
            json!([[900]])
        );
        assert_eq!(
            sql("DESCRIBE requests_raw").unwrap()["rows"][0][1],
            "timestamp_us"
        );
        assert_eq!(
            sql("SELECT time,response_time FROM requests_raw ORDER BY time DESC LIMIT 1").unwrap()
                ["rows"],
            json!([[946684800000002_i64, 900]])
        );
        assert_eq!(sql("SELECT sampler_name,count(*),avg(response_time),min(response_time),max(response_time),sum(response_time) FROM requests_raw WHERE sampler_name IN ('GET','POST') GROUP BY sampler_name").unwrap()["rows"], json!([["GET",2,456.0,12,900,912]]));
        assert_eq!(sql("SELECT response_time FROM requests_raw WHERE time >= '2000-01-01T00:00:00.000002Z' AND NOT success = true AND response_time > 100").unwrap()["rows"], json!([[900]]));
        assert_eq!(
            sql("SELECT transaction_name, count(*), avg(response_time) FROM transactions WHERE success=true GROUP BY transaction_name").unwrap()["rows"],
            json!([["visit",1,33.0]])
        );
        assert_eq!(
            sql("SELECT count(*), avg(response_time) FROM requests_raw WHERE time < 5").unwrap()["rows"],
            json!([[0, null]])
        );
        for q in [
            "DROP TABLE requests_raw",
            "SELECT * FROM other",
            "SELECT * FROM requests_raw; DROP DATABASE example",
            "SELECT * FROM requests_raw LIMIT 10001",
        ] {
            assert!(sql(q).is_err());
        }
    }
    drop(reader);
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature = "run-sql")]
#[path = "support/sql_functions.rs"]
mod sql_functions;

#[cfg(feature = "run-sql")]
fn check_run_sql(db: &Embedded) {
    let sql = |q: &str| db.admin("/runs/example/sql", &json!({"sql":q})).unwrap()["rows"].clone();
    let all = db.admin("/runs/example/sql", &json!({"sql":"SELECT * FROM requests_raw ORDER BY time DESC LIMIT 1"})).unwrap();
    let names = all["columns"].as_array().unwrap();
    assert_eq!(names.len(), all["rows"][0].as_array().unwrap().len());
    for (name, value) in [("response_time", json!(900)), ("sampler_name", json!("GET")), ("time", json!(946684800000002_i64))] {
        assert_eq!(all["rows"][0][names.iter().position(|c| c==name).unwrap()], value);
    }
    sql_functions::catalog("requests_raw", "response_time", sql);
    assert_eq!(
        sql(
            "SELECT first(response_time),last(response_time),mode(sampler_name),round(stddev(response_time),2) as sd, round(integral(response_time,'1us'),2) AS area FROM requests_raw"
        ),
        json!([[12, 900, "GET", 627.91, 456.0]])
    );
    assert_eq!(
        sql("SELECT DISTINCT sampler_name FROM requests_raw"),
        json!([["GET"]])
    );
    assert_eq!(
        sql("SELECT top(response_time,1) FROM requests_raw"),
        json!([[900]])
    );
    assert_eq!(
        sql(
            "SELECT difference(response_time), moving_average(response_time,2),relative_strength_index(response_time,1) FROM requests_raw"
        ),
        json!([[null, null, null], [888.0, 456.0, 100.0]])
    );
    assert_eq!(
        sql("SELECT ROUND(HOLT_WINTERS(response_time,1,0),0) FROM requests_raw"),
        json!([[1788.0]])
    );
    assert_eq!(
        sql("SELECT count(distinct(sampler_name)) FROM requests_raw"),
        json!([[1]])
    );
    assert_eq!(
        sql("SELECT difference(response_time) FROM requests_raw ORDER BY time DESC LIMIT 1"),
        json!([[888.0]])
    );
    let wrapped = db.admin("/runs/example/sql", &json!({"sql":"SELECT ROUND(AVG(response_time)/1000,2) AS seconds, SPREAD(response_time) FROM requests_raw"})).unwrap();
    assert_eq!(wrapped["plan"]["source"], "aggregate_state");
    assert_eq!(wrapped["rows"], json!([[0.46, 888]]));
    assert_eq!(
        sql(
            "SELECT transaction_name, COUNT(*) AS requests, ROUND(AVG(response_time),2) AS avg_ms, ROUND(P95(response_time),2) AS p95_ms FROM requests_raw GROUP BY transaction_name ORDER BY p95_ms DESC"
        ),
        json!([["visit", 2, 456.0, 855.6]])
    );
    assert_eq!(
        sql("SELECT ROUND(AVG(response_time),2) FROM requests_raw WHERE sampler_name='absent'"),
        json!([[null]])
    );
    let query = "SELECT time_bucket('1s', time) AS t, count(*), count(response_time), sum(response_time), avg(response_time), min(response_time), max(response_time) FROM requests_raw";
    let result = db
        .admin(
            "/runs/example/sql",
            &json!({"sql":format!("{query} GROUP BY t")}),
        )
        .unwrap();
    assert_eq!(result["plan"]["source"], "aggregate_state");
    assert_eq!(result["plan"]["matched_rows"], 2);
    let grouped = db.admin("/runs/example/sql", &json!({"sql":"SELECT transaction_name,count(*),avg(response_time) FROM requests_raw WHERE sampler_name IN ('GET','POST') AND transaction_name='visit' GROUP BY transaction_name"})).unwrap();
    assert_eq!(grouped["plan"]["source"], "aggregate_state");
    assert_eq!(grouped["rows"], json!([["visit", 2, 456.0]]));
    assert_eq!(
        sql("SELECT count(*), avg(response_time) FROM requests_raw WHERE sampler_name='absent'"),
        json!([[0, null]])
    );
    assert_eq!(
        result["rows"],
        json!([[946684800000000_i64, 2, 2, 912, 456.0, 12, 900]])
    );
    assert_eq!(
        result["rows"],
        sql(&format!("{query} WHERE response_time >= 0 GROUP BY t"))
    );
    assert_eq!(
        sql("SELECT count(*),avg(response_time) FROM requests_raw WHERE time < 946684800000002"),
        json!([[1, 12.0]])
    );
    let mut result = sql(
        "SELECT time_bucket('1s', time) AS bucket, sampler_name, count(*), avg(response_time), percentile(response_time,0.5), percentile_cont(0.95) WITHIN GROUP (ORDER BY response_time) FROM requests_raw GROUP BY bucket,sampler_name",
    );
    let p95 = result[0]
        .as_array_mut()
        .unwrap()
        .pop()
        .unwrap()
        .as_f64()
        .unwrap();
    assert!((p95 - 855.6).abs() < 1e-10);
    assert_eq!(
        result,
        json!([[946684800000000_i64, "GET", 2, 456.0, 456.0]])
    );
    assert_eq!(
        sql(
            "SELECT time_bucket('2us', time) AS t, count(*) FROM requests_raw GROUP BY t ORDER BY t"
        ),
        json!([[946684800000000_i64, 1], [946684800000002_i64, 1]])
    );
    assert_eq!(
        sql("SELECT time_bucket('2us', time, '1us') AS t, count(*) FROM requests_raw GROUP BY 1"),
        json!([[946684800000001_i64, 2]])
    );
    assert_eq!(
        sql(
            "SELECT sampler_name, response_time FROM requests_raw WHERE sampler_name IN ('GET','POST') AND success = false"
        ),
        json!([["GET", 900]])
    );
    assert_eq!(
        sql("SELECT percentile(response_time,0), percentile(response_time,1) FROM requests_raw"),
        json!([[12.0, 900.0]])
    );
    assert_eq!(
        sql("SELECT percentile(response_time,0.95) FROM requests_raw WHERE sampler_name='absent'"),
        json!([[null]])
    );
    assert_eq!(
        sql(
            "SELECT transaction_name,percentile(response_time,0.99) FROM transactions GROUP BY transaction_name"
        ),
        json!([["visit", 33.0]])
    );
    for q in [
        "SELECT percentile(response_time,1.1) FROM requests_raw",
        "SELECT percentile(sampler_name,0.1) FROM requests_raw",
        "SELECT time_bucket('0s',time),count(*) FROM requests_raw GROUP BY time",
        "SELECT time_bucket('1s',time),count(*) FROM requests_raw",
    ] {
        assert!(db.admin("/runs/example/sql", &json!({"sql":q})).is_err());
    }
}
