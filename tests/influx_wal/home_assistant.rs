//! Home Assistant uses units as measurement names and emits both numeric
//! and textual entity states. Exercise the wire path and the reopened store.
use super::*;

const WRITE: &str = "/api/v2/write?org=home&bucket=ha";
const QUERY: &str = "/datasets/demo/query";

fn home() -> Server {
    let s = server();
    let spec = json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,
                    "partition":"month","durable_writes":true},
        "tables":{
            "samples":[["time","timestamp_ns",false],["unit","text",true],
                       ["domain","text",true],["entity_id","text",true],["friendly_name","text",true],
                       ["value","float64",true],["state","text",true],["attributes","json",true],
                       ["flag","boolean",true],["other","int64",true]],
            "power":[["time","timestamp_ns",false],["value","float64",false]],
            "private":[["time","timestamp_ns",false],["value","float64",false]]
        },
        "tags":{"samples":["unit","domain","entity_id"]}
    });
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
    s
}

fn rules() -> Value {
    json!({"ha":{
        "dataset":"demo","token_env":"BREAKTEST_DB_INFLUX_TOKEN",
        "default_table":"samples","measurement_column":"unit",
        "tables":{
            "samples":{"extra":"attributes","string_fallback":{"value":"state"}},
            "power":{}
        }
    }})
}

fn save(s: &Server, routes: &Value) {
    fs::write(s.root.join("routes.json"), routes.to_string()).unwrap();
}

fn rows(s: &Server, table: &str, start: i64) -> Value {
    let q = json!({"table":table,"start":start,"end":start+100});
    s.post(QUERY, "r", false, q.to_string().as_bytes(), 200)["rows"].take()
}

#[test]
fn units_numeric_values_and_dynamic_attributes_survive_gzip_retry_and_crash() {
    let mut s = home();
    save(&s, &rules());
    s.reboot();
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let points = [
        r#"°C,domain=sensor,entity_id=hall,friendly_name=Hall\ temperature value=20.25,device_class="temperature",battery=91i"#,
        r#"kWh,domain=sensor,entity_id=energy value=18.5,state="measured""#,
        r#"W,domain=sensor,entity_id=plug value=37i"#,
        r#"%,domain=sensor,entity_id=humidity value="unavailable",restored=true"#,
        r#"m³,domain=sensor,entity_id=water,area=kitchen value=0.25,source_id="m-2""#,
        r#"state,domain=binary_sensor,entity_id=door value="on",icon="mdi:door""#,
        r#"state,domain=light,entity_id=desk state="off",brightness=0i"#,
    ];
    let body = points
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{p} {}", t + i as i64))
        .collect::<Vec<_>>()
        .join("\n");
    let mut gzip = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    gzip.write_all(body.as_bytes()).unwrap();
    let bytes = gzip.finish().unwrap();
    s.post(WRITE, "r", true, &bytes, 403);
    s.post("/api/v2/write?bucket=demo", "w", true, &bytes, 403);
    s.post(QUERY, "w", false, b"{}", 403);
    s.post(WRITE, "w", true, &bytes, 204);
    s.post(WRITE, "w", false, body.as_bytes(), 204);
    let expected = json!([
        [t,"°C","sensor","hall","Hall temperature",20.25,null,{"device_class":"temperature","battery":91},null,null],
        [t+1,"kWh","sensor","energy",null,18.5,"measured",{},null,null],
        [t+2,"W","sensor","plug",null,37.0,null,{},null,null],
        [t+3,"%","sensor","humidity",null,null,"unavailable",{"restored":true},null,null],
        [t+4,"m³","sensor","water",null,0.25,null,{"area":"kitchen","source_id":"m-2"},null,null],
        [t+5,"state","binary_sensor","door",null,null,"on",{"icon":"mdi:door"},null,null],
        [t+6,"state","light","desk",null,null,"off",{"brightness":0},null,null],
    ]);
    assert_eq!(rows(&s, "samples", t), expected);
    s.reboot();
    assert_eq!(rows(&s, "samples", t), expected);
    // Repack a single point instead of retrying the complete batch hash.
    s.post(
        WRITE,
        "w",
        false,
        format!("{} {}", points[3], t + 3).as_bytes(),
        204,
    );
    assert_eq!(rows(&s, "samples", t), expected);
    let stats = s.post("/status", "a", false, b"{}", 200);
    assert_eq!(stats["influx_routes"]["ha"]["duplicate_points"], 1);
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    s.reboot();
    assert_eq!(rows(&s, "samples", t), expected);
    let q = json!({"table":"samples","tag":"unit","start":t,"end":t+7,
        "filters":[["tag.entity_id","eq","water"]]});
    assert_eq!(
        s.post(
            "/datasets/demo/tags",
            "r",
            false,
            q.to_string().as_bytes(),
            200
        )["values"],
        json!(["m³"])
    );
}

#[test]
fn toml_catch_all_respects_named_tables_and_preserves_distinct_units() {
    let mut s = home();
    s.configure(
        r#"
[ingestion.influxdb]
enabled = true
[databases.demo.ingestion.influxdb]
enabled = true
bucket = "ha"
token_env = "BREAKTEST_DB_INFLUX_TOKEN"
default_table = "samples"
measurement_column = "unit"
[databases.demo.ingestion.influxdb.tables.samples]
extra = "attributes"
[databases.demo.ingestion.influxdb.tables.samples.field_aliases]
reading = "value"
[databases.demo.ingestion.influxdb.tables.samples.string_fallback]
value = "state"
[databases.demo.ingestion.influxdb.tables.power]
"#,
    );
    let path = "/write?db=ha&precision=n";
    // Reuse the same mapper across direct and catch-all points in one request.
    let body = b"samples value=1 1\nW value=2 2\nsamples value=3 3\npower value=4 4\nstate reading=\"on\" 5";
    s.post(path, "w", false, body, 204);
    assert_eq!(rows(&s, "power", 0), json!([[4, 4.0]]));
    assert_eq!(
        rows(&s, "samples", 0),
        json!([
            [1, null, null, null, null, 1.0, null, {}, null, null],
            [2, "W", null, null, null, 2.0, null, {}, null, null],
            [3, null, null, null, null, 3.0, null, {}, null, null],
            [5, "state", null, null, null, null, "on", {}, null, null],
        ])
    );
    s.post(path, "w", false, b"W value=1 6\nV value=1 6", 204);
    let v = rows(&s, "samples", 6);
    let mut units = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[1].as_str().unwrap())
        .collect::<Vec<_>>();
    units.sort();
    assert_eq!(units, ["V", "W"]);
    // A name matching an unlisted table can only write the default table.
    s.post(path, "w", false, b"private value=7 8", 204);
    assert_eq!(rows(&s, "samples", 8)[0][1], "private");
    assert_eq!(rows(&s, "private", 0), json!([]));
}

#[test]
fn strict_defaults_and_optional_measurement_capture() {
    let mut s = home();
    let mut route = json!({"ha":{"token":"w".repeat(48),"tables":{"samples":{}}}});
    save(&s, &route);
    s.reboot();
    s.post(WRITE, "w", false, b"W value=1 1", 400);
    s.post(WRITE, "w", false, b"power value=1 2", 403);
    s.post(WRITE, "w", false, b"samples value=\"on\" 3", 400);
    route["ha"]["default_table"] = json!("samples");
    save(&s, &route);
    s.post(WRITE, "w", false, b"W value=3 4", 204);
    s.post(WRITE, "w", false, b"state value=\"unknown\" 5", 400);
    assert_eq!(
        rows(&s, "samples", 0),
        json!([[4, null, null, null, null, 3.0, null, null, null, null]])
    );
}

#[test]
fn reserved_slots_and_string_fallback_reject_ambiguous_points_atomically() {
    let mut s = home();
    let mut route = rules();
    let mapping = &mut route["ha"]["tables"]["samples"];
    mapping["string_fallback"]["other"] = json!("state");
    mapping["aliases"] = json!({"u":"unit"});
    save(&s, &route);
    s.reboot();
    for invalid in [
        "W,unit=forged value=2",
        "W unit=\"forged\",value=2",
        "W,u=forged value=2",
        "W u=\"forged\",value=2",
        "state state=\"x\",value=\"y\"",
        "state value=\"x\",state=\"y\"",
        "state value=\"x\",other=\"y\"",
        "W value=true",
        "W,value=abc other=3i",
        "W attributes=\"oops\"",
    ] {
        let body = format!("power value=1 1\nW value=3 2\n{invalid} 3");
        s.post(WRITE, "w", false, body.as_bytes(), 400);
    }
    assert_eq!(rows(&s, "power", 0), json!([]));
    assert_eq!(rows(&s, "samples", 0), json!([]));
}

#[test]
fn invalid_route_and_fallback_configuration_never_acknowledge_points() {
    let mut s = home();
    save(&s, &rules());
    s.reboot();
    let check = |route: Value| {
        save(&s, &route);
        s.post(WRITE, "w", false, b"W value=3 4", 503);
    };
    let mut missing = rules();
    missing["ha"]
        .as_object_mut()
        .unwrap()
        .remove("default_table");
    check(missing);
    for table in ["", "unknown", "bad-name"] {
        let mut r = rules();
        r["ha"]["default_table"] = json!(table);
        check(r);
    }
    for column in ["", "missing", "time", "attributes", "value", "flag"] {
        let mut r = rules();
        r["ha"]["measurement_column"] = json!(column);
        check(r);
    }
    for (from, to) in [
        ("time", "state"),
        ("missing", "state"),
        ("flag", "state"),
        ("domain", "state"),
        ("attributes", "state"),
        ("value", "time"),
        ("value", "missing"),
        ("value", "attributes"),
        ("value", "flag"),
        ("value", "other"),
        ("value", "unit"),
    ] {
        let mut r = rules();
        r["ha"]["tables"]["samples"]["string_fallback"] = json!({(from):to});
        check(r);
    }
    assert_eq!(rows(&s, "samples", 0), json!([]));
}

#[test]
fn existing_profile_rejects_bad_static_mappings_before_accepting_connections() {
    let mut s = home();
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    s.write_config(
        r#"
[ingestion.influxdb]
enabled = true
[databases.demo.ingestion.influxdb]
enabled = true
token_env = "HA_TOKEN"
default_table = "samples"
measurement_column = "value"
[databases.demo.ingestion.influxdb.tables.samples]
extra = "attributes"
"#,
    );
    let result = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .args(["serve", "--config"])
        .arg(s.root.join("server.toml"))
        .env("BREAKTEST_DB_ADMIN_TOKEN", "a".repeat(48))
        .env("HA_TOKEN", "w".repeat(48))
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&result.stderr).contains("invalid measurement column"));
}
