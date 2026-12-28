use super::*;

#[test]
fn reload_changes_readers_and_policy_preserving_buffers_and_metrics() {
    let mut s = dataset(false);
    let initial = r#"
[[readers]]
token_env="BREAKTEST_DB_DATASET_READ_TOKEN"
datasets=["other"]
[databases.demo]
flush_rows=200
"#;
    s.configure(initial);
    let status = "/datasets/demo/status";
    let reload = "/admin/reload";
    s.post(status, "r", false, b"{}", 403);
    s.post(reload, "r", false, b"{}", 403);
    s.post("/metrics", "r", false, b"{}", 403);
    let write = "/write?db=demo&precision=us";
    s.post(write, "w", false, b"net bytes=42u 100", 204);
    let before = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(before["datasets"]["demo"]["pending_rows"], 1);
    s.write_config(&initial.replace("other", "demo").replace("200", "0"));
    s.post(reload, "a", false, b"{}", 400);
    s.post(status, "r", false, b"{}", 403);
    s.write_config(&initial.replace("other", "demo"));
    s.post(reload, "a", false, b"{}", 200);
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 1);
    s.write_config(&initial.replace("other", "demo").replace("200", "50"));
    s.post(reload, "a", false, b"{}", 200);
    assert_eq!(
        s.post(status, "r", false, b"{}", 200)["effective_settings"]["flush_rows"],
        50
    );
    s.post(write, "w", false, b"net bytes=43u 101", 204);
    let v = s.post("/metrics", "a", false, b"{}", 200);
    let d = &v["datasets"]["demo"];
    assert_eq!(d["committed_rows"], 1);
    assert_eq!(d["pending_rows"], 1);
    assert_eq!(d["rows"], 2);
    assert!(d["bytes"].as_u64().unwrap() > 0);
    assert_eq!(v["influx_routes"]["demo"]["accepted_points"], 2);
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    s.reboot();
    let v = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(v["datasets"]["demo"]["committed_rows"], 2);
}

#[test]
fn query_password_requires_explicit_v1_opt_in_and_one_credential() {
    let mut s = dataset(false);
    let request = |path: &str, auth: &str| {
        format!(
            "POST {path} HTTP/1.1\r\n{auth}Connection: close\r\nContent-Length: 15\r\n\r\nnet bytes=9u 12"
        )
    };
    let path = format!("/write?db=demo&u=poller&p=%77{}", "w".repeat(47));
    readers::raw(&s, &request(&path, ""), 401);
    s.configure(
        r#"
[ingestion.influxdb]
enabled=true
allow_query_password=true
[databases.demo.ingestion.influxdb]
enabled=true
token_env="BREAKTEST_DB_INFLUX_TOKEN"
"#,
    );
    readers::raw(&s, &request(&path, ""), 204);
    readers::raw(&s, &request(&path, "Authorization: Token foo\r\n"), 400);
    readers::raw(&s, &request(&format!("{path}&p=wrong"), ""), 400);
    readers::raw(&s, &request("/write?db=demo&p=wrong", ""), 403);
    readers::raw(&s, &request("/api/v2/write?bucket=demo&p=wrong", ""), 401);
    readers::raw(
        &s,
        &format!(
            "GET /metrics HTTP/1.1\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
            "a".repeat(48)
        ),
        200,
    );
}

#[test]
fn reader_reload_does_not_interrupt_live_writes() {
    let mut s = dataset(false);
    let config = r#"
[[readers]]
token_env="BREAKTEST_DB_DATASET_READ_TOKEN"
datasets=["demo"]
[ingestion.influxdb]
enabled=true
[databases.demo.ingestion.influxdb]
enabled=true
token_env="BREAKTEST_DB_INFLUX_TOKEN"
"#;
    s.configure(config);
    let next = config.replace("[\"demo\"]", "[\"demo\",\"solar\"]")
        + "\n[databases.solar]\nflush_rows=123\n";
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 1..=64 {
                s.post(
                    "/write?db=demo&precision=us",
                    "w",
                    false,
                    format!("net bytes=9u {i}").as_bytes(),
                    204,
                );
            }
        });
        for _ in 0..4 {
            s.write_config(&next);
            s.post("/admin/reload", "a", false, b"{}", 200);
        }
    });
    let metrics = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(metrics["datasets"]["demo"]["rows"], 64);
    assert_eq!(metrics["influx_routes"]["demo"]["accepted_points"], 64);
    s.post("/datasets/solar/create","a",false,br#"{"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_bytes":65536},"tables":{"pv":[["time","timestamp_s",false],["watts","int32",true]]}}"#,200);
    assert_eq!(
        s.post("/datasets/solar/status", "r", false, b"{}", 200)["effective_settings"]["flush_rows"],
        123
    );
}

#[test]
fn reload_rechecks_cached_json_route_credentials_and_preserves_counts() {
    let mut s = dataset(false);
    let routes = json!({"metrics":{"token":"s".repeat(48),"tables":{"net":{}}}});
    fs::write(s.root.join("routes.json"), routes.to_string()).unwrap();
    s.configure("");
    let path = "/api/v2/write?bucket=metrics&precision=us";
    s.post(path, "s", false, b"net bytes=42u 100", 204);
    s.write_config("[[readers]]\ntoken_env='SECOND_WRITER'\ndatasets=['demo']");
    s.post("/admin/reload", "a", false, b"{}", 400);
    s.post("/datasets/demo/status", "s", false, b"{}", 403);
    s.write_config("");
    s.post("/admin/reload", "a", false, b"{}", 200);
    s.post(path, "s", false, b"net bytes=43u 101", 204);
    let m = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(m["influx_routes"]["metrics"]["accepted_points"], 2);
}

#[test]
fn reload_durability_transitions_checkpoint_before_switch_and_recover() {
    let mut s = dataset(false);
    s.configure("[storage]\ndurability='buffered'\nflush_interval='2m'\n");
    let append = "/datasets/demo/append";
    let flush = "/datasets/demo/flush";
    let query = "/datasets/demo/query";
    let q = br#"{"table":"net","start":0,"end":10}"#;
    s.post(
        append,
        "a",
        false,
        br#"{"table":"net","rows":[[1,10]]}"#,
        200,
    );
    s.write_config("[storage]\ndurability='sync'\nflush_interval='2m'\n");
    s.post("/admin/reload", "a", false, b"{}", 200);
    let ack = s.post(
        append,
        "a",
        false,
        br#"{"table":"net","rows":[[2,20]]}"#,
        200,
    );
    assert_eq!(ack["durable"], true);
    s.reboot();
    assert_eq!(
        s.post(query, "a", false, q, 200)["rows"],
        json!([[1, 10], [2, 20]])
    );
    s.write_config("[storage]\ndurability='buffered'\nflush_interval='2m'\n");
    s.post("/admin/reload", "a", false, b"{}", 200);
    s.post(
        append,
        "a",
        false,
        br#"{"table":"net","rows":[[3,30]]}"#,
        200,
    );
    s.post(flush, "a", false, b"{}", 200);
    s.reboot();
    assert_eq!(
        s.post(query, "a", false, q, 200)["rows"],
        json!([[1, 10], [2, 20], [3, 30]])
    );
}
