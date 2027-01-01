use super::*;

fn create(s: &Server, dataset: &str, tables: &[&str]) {
    let tables = tables
        .iter()
        .map(|name| {
            (
                name.to_string(),
                json!([["time", "timestamp_us", false], ["tx_rate", "int64", false]]),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let schema = json!({"version":1,"lifecycle":"continuous","settings":{
        "flush_ms":60000,"flush_rows":500,"flush_bytes":65536,
        "partition":"month","durable_writes":true
    },"tables":tables});
    s.post(
        &format!("/datasets/{dataset}/create"),
        "a",
        false,
        schema.to_string().as_bytes(),
        200,
    );
}

fn rows(s: &Server, dataset: &str, table: &str, start: i64) -> Value {
    let q = json!({"table":table,"start":start,"end":start+100});
    s.post(
        &format!("/datasets/{dataset}/query"),
        "a",
        false,
        q.to_string().as_bytes(),
        200,
    )["rows"]
        .clone()
}

#[test]
fn routes_use_independent_datasets_and_warm_new_tables_after_reload() {
    let mut s = server();
    create(&s, "demo", &["net", "radio"]);
    create(&s, "devices", &["wifi"]);
    let path = s.root.join("routes.json");
    let mut rules = json!({
        "poller":{"dataset":"devices","token_env":"BREAKTEST_DB_INFLUX_TOKEN","tables":{"wifi":{}}},
        "sys":{"token":"s".repeat(48),"tables":{"net":{}, "radio":{}}}
    });
    fs::write(&path, rules.to_string()).unwrap();
    s.reboot();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    let radio = format!("radio tx_rate=7i {now}");
    let wifi = format!("wifi tx_rate=1i {now}");
    let net = format!("net tx_rate=3i {now}");
    let poller = "/write?db=poller&precision=us";
    let sys = "/api/v2/write?bucket=sys&precision=us";
    s.post(poller, "s", false, wifi.as_bytes(), 403);
    s.post(sys, "w", false, net.as_bytes(), 403);
    s.post(poller, "w", false, wifi.as_bytes(), 204);
    s.post(sys, "s", false, format!("{net}\n{radio}").as_bytes(), 204);
    rules["sys"]["tables"]
        .as_object_mut()
        .unwrap()
        .remove("radio");
    fs::write(&path, rules.to_string()).unwrap();
    s.reboot();
    s.post(sys, "s", false, net.as_bytes(), 204);
    s.post(sys, "s", false, radio.as_bytes(), 403);
    // Warm the newly allowed table even when this destination already has a hot cache.
    rules["sys"]["tables"]["radio"] = json!({});
    fs::write(&path, rules.to_string()).unwrap();
    s.post(sys, "s", false, radio.as_bytes(), 204);
    s.post(
        poller,
        "w",
        false,
        format!("{wifi}\nwifi tx_rate=2i {now}").as_bytes(),
        204,
    );
    assert_eq!(
        rows(&s, "devices", "wifi", now),
        json!([[now, 1], [now, 2]])
    );
    assert_eq!(rows(&s, "demo", "radio", now), json!([[now, 7]]));
    assert_eq!(rows(&s, "demo", "net", now), json!([[now, 3]]));
    let info = s.post("/status", "a", false, b"{}", 200);
    let status = &info["influx_routes"];
    assert_eq!(status["poller"]["dataset"], "devices");
    assert_eq!(status["poller"]["accepted_points"], 1);
    assert_eq!(status["poller"]["duplicate_points"], 1);
    assert_eq!(status["sys"]["duplicate_points"], 2);
    assert_eq!(status["sys"]["unknown_measurements"], 1);
    assert_eq!(status["sys"]["rejected_requests"], 1);
    assert_eq!(status["sys"]["rejected_points"], 1);
    assert!(status["poller"]["last_write_us"].as_i64().unwrap() >= now);
    assert!(status["poller"]["points_per_second"].as_f64().unwrap() > 0.);
    assert!(!info.to_string().contains(&"s".repeat(48)));
}

#[test]
fn toml_mapping_reuses_json_rules_and_point_dedup_without_changing_plain_writers() {
    let mut s = server();
    create(&s, "demo", &["wifi"]);
    create(&s, "other", &["wifi"]);
    s.configure(
        r#"
[ingestion.influxdb]
enabled = true
[databases.demo.ingestion.influxdb]
enabled = true
bucket = "test"
token_env = "BREAKTEST_DB_INFLUX_TOKEN"
normalize_keys = "hyphen_to_underscore"
[databases.demo.ingestion.influxdb.tables.wifi.field_aliases]
speed = "tx_rate"
[databases.other.ingestion.influxdb]
enabled = true
token_env = "SECOND_WRITER"
"#,
    );
    let test = "/write?db=test&precision=us";
    let other = "/write?db=other&precision=us";
    s.post(test, "w", false, b"wifi speed=1i 3\nwifi tx-rate=1i 3", 204);
    s.post(
        test,
        "w",
        false,
        b"wifi speed=1i 4\nwifi tx-rate=2i,speed=1i 4",
        400,
    );
    s.post(test, "w", false, b"wifi wrong=1i 5", 400);
    for _ in 0..2 {
        s.post(
            other,
            "s",
            false,
            b"wifi tx_rate=1i 3\nwifi tx_rate=1i 3",
            204,
        );
    }
    assert_eq!(rows(&s, "demo", "wifi", 1), json!([[3, 1]]));
    assert_eq!(rows(&s, "other", "wifi", 1), json!([[3, 1], [3, 1]]));
    let info = s.post("/status", "a", false, b"{}", 200);
    let stats = &info["influx_routes"];
    assert_eq!(stats["test"]["mapping_collisions"], 1);
    assert_eq!(stats["test"]["unknown_keys"], 1);
    assert_eq!(stats["test"]["rejected_points"], 3);
    assert_eq!(stats["test"]["duplicate_points"], 1);
    assert_eq!(stats["other"]["duplicate_points"], 2);
    s.reboot();
    s.post(
        other,
        "s",
        false,
        b"wifi tx_rate=1i 3\nwifi tx_rate=1i 3",
        204,
    );
    let status = s.post("/status", "a", false, b"{}", 200);
    assert_eq!(status["influx_routes"]["other"]["duplicate_points"], 2);
    assert_eq!(rows(&s, "other", "wifi", 1), json!([[3, 1], [3, 1]]));
}

#[test]
fn malformed_routes_never_fall_back_to_the_default_writer() {
    let mut s = server();
    create(&s, "demo", &["wifi"]);
    let file = s.root.join("routes.json");
    let good = json!({"token":"w".repeat(48),"tables":{"wifi":{}}});
    fs::write(&file, json!({"demo":good}).to_string()).unwrap();
    s.reboot();
    let path = "/write?db=demo&precision=us";
    for patch in [
        json!({"dataset":"../other"}),
        json!({"dataset":""}),
        json!({"dataset":null}),
        json!({"token":"a".repeat(48)}),
        json!({"token":"r".repeat(48)}),
        json!({"token_env":"BREAKTEST_DB_INFLUX_TOKEN"}),
        json!({"typo":1}),
        json!({"tables":{}}),
        json!({"token":"short"}),
    ] {
        let mut bad = good.clone();
        bad.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        fs::write(&file, json!({"demo":bad}).to_string()).unwrap();
        s.post(path, "w", false, b"wifi tx_rate=1i 3", 503);
    }
    fs::write(&file, format!(r#"{{"demo":{good},"demo":{good}}}"#)).unwrap();
    s.post(path, "w", false, b"wifi tx_rate=1i 3", 503);
    assert_eq!(rows(&s, "demo", "wifi", 1), json!([]));
}

#[test]
fn scoped_reader_and_writer_may_not_share_credentials() {
    let s = server();
    let data = s.root.join("unused");
    let config = s.root.join("bad.toml");
    fs::write(
        &config,
        format!(
            r#"
[server]
listen = "127.0.0.1:0"
data_dir = {data:?}
[[readers]]
datasets = ["demo"]
token_env = "READER"
[ingestion.influxdb]
enabled = true
[databases.demo.ingestion.influxdb]
enabled = true
token_env = "WRITER"
"#
        ),
    )
    .unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .args(["serve", "--config"])
        .arg(config)
        .env_remove("BREAKTEST_DB_ADMIN_TOKEN")
        .env("READER", "x".repeat(48))
        .env("WRITER", "x".repeat(48))
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(2));
    assert!(!data.exists());
}

#[test]
fn explicit_destination_works_without_global_bucket_and_rejects_reused_reader() {
    let mut s = server();
    create(&s, "devices", &["wifi"]);
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    let file = s.root.join("routes.json");
    s.write_config("[[readers]]\ntoken_env='GRAFANA'\ndatasets=['devices']");
    let mut rule =
        json!({"poller":{"dataset":"devices","token_env":"GRAFANA","tables":{"wifi":{}}}});
    fs::write(&file, rule.to_string()).unwrap();
    s.child = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .args(["serve", "--config"])
        .arg(s.root.join("server.toml"))
        .arg("--generic")
        .env_remove("BREAKTEST_DB_INFLUX_BUCKET")
        .env_remove("BREAKTEST_DB_ROLE")
        .env("BREAKTEST_DB_ADMIN_TOKEN", "a".repeat(48))
        .env("BREAKTEST_DB_INFLUX_ROUTES", &file)
        .env("GRAFANA", "r".repeat(48))
        .env("WRITER", "w".repeat(48))
        .spawn()
        .unwrap();
    for _ in 0..500 {
        if TcpStream::connect(&s.addr).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let path = "/api/v2/write?bucket=poller&precision=us";
    s.post(path, "r", false, b"wifi tx_rate=7i 8", 503);
    rule["poller"]["token_env"] = json!("WRITER");
    fs::write(&file, rule.to_string()).unwrap();
    s.post(path, "r", false, b"wifi tx_rate=7i 8", 403);
    s.post(path, "w", false, b"wifi tx_rate=9i 8", 204);
    assert_eq!(rows(&s, "devices", "wifi", 1), json!([[8, 9]]));
}

#[test]
fn toml_unknown_inputs_are_opt_in_atomic_and_counted() {
    let mut s = server();
    create(&s, "demo", &["wifi", "private"]);
    s.configure(
        r#"
[ingestion.influxdb]
enabled = true
[databases.demo.ingestion.influxdb]
enabled = true
token_env = "BREAKTEST_DB_INFLUX_TOKEN"
ignore_unknown_measurements = true
[databases.demo.ingestion.influxdb.tables.wifi]
drop_unknown = true
field_aliases = { speed = "tx_rate" }
"#,
    );
    let path = "/write?db=demo&precision=us";
    s.post(path, "s", false, b"other x=1i", 403);
    s.post(path, "w", false, b"other x=1i", 204);
    let mixed = b"other x=2i\nwifi,unmapped=tag speed=4i,junk=2i 1";
    let mut gzip = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    gzip.write_all(mixed).unwrap();
    s.post(path, "w", true, &gzip.finish().unwrap(), 204);
    s.post(path, "w", false, mixed, 204);
    for (bad, status) in [
        ("other malformed", 400),
        ("other x=3i -1", 400),
        ("private tx_rate=2i 2", 403),
        ("wifi speed=4i,tx_rate=1i 3", 400),
        ("wifi speed=4i,z=1i,z=2i 3", 400),
        ("wifi speed=\"invalid\" 3", 400),
        ("wifi missing=2i 3", 400),
    ] {
        s.post(
            path,
            "w",
            false,
            format!("wifi speed=5i,x=0i 2\nother x=2i\n{bad}").as_bytes(),
            status,
        );
    }
    assert_eq!(rows(&s, "demo", "wifi", 0), json!([[1, 4]]));
    let status = s.post("/status", "a", false, b"{}", 200);
    let stats = &status["influx_routes"]["demo"];
    assert_eq!(stats["accepted_points"], 1);
    assert_eq!(stats["duplicate_points"], 1);
    assert_eq!(stats["ignored_points"], 3);
    assert_eq!(stats["dropped_keys"], 4);
    assert_eq!(stats["rejected_requests"], 7);
    s.reboot();
    assert_eq!(rows(&s, "demo", "wifi", 0), json!([[1, 4]]));
}
