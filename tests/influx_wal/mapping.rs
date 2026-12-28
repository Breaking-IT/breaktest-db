use super::*;

const WRITE: &str = "/api/v2/write?bucket=west&precision=us";

fn routes(s: &Server, options: Value) {
    let mut route = options;
    route["token"] = json!("w".repeat(48));
    fs::write(
        s.root.join("routes.json"),
        json!({"west":route}).to_string(),
    )
    .unwrap();
}

fn prepare(columns: Value, options: Value) -> Server {
    let mut s = server();
    let spec = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
        "tables":{"wifi":columns}});
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
    routes(&s, options);
    s.reboot();
    s
}

fn rows(s: &Server) -> Value {
    s.post(
        "/datasets/demo/query",
        "r",
        false,
        br#"{"table":"wifi","start":0,"end":100}"#,
        200,
    )["rows"]
        .clone()
}

#[test]
fn separate_namespaces_and_typed_values_reproduce_bridge_rows() {
    let s = prepare(
        json!([
            ["time", "timestamp_us", false],
            ["channel", "text", true],
            ["channel_num", "float64", true],
            ["radio", "text", true],
            ["radio_field", "text", true],
            ["rx_bytes", "int64", true],
            ["influx_extra", "json", true]
        ]),
        json!({"tables":{"wifi":{
            "aliases_only":true, "extra_tag_prefix":"tag:", "coerce":true,
            "tag_aliases":{"channel":"channel","radio":"radio"},
            "field_aliases":{"channel":"channel_num","radio":"radio_field","rx-bytes":"rx_bytes"}
        }}}),
    );
    let line = b"wifi,channel=36,radio=5G radio=\"phy0\",channel=36i,rx-bytes=41.0 1\nwifi,foo=west,rx_bytes=key foo=5i,rx-bytes=\"42\" 2";
    s.post(WRITE, "w", false, line, 204);
    s.post(WRITE, "w", false, line, 204);
    s.post(WRITE, "w", false, b"wifi rx-bytes=1.5 3", 400);
    s.post(
        WRITE,
        "w",
        false,
        b"wifi rx-bytes=9223372036854775808.0 4",
        400,
    );
    s.post(WRITE, "w", false, b"wifi,new=one tag:new=2i 5", 400);
    assert_eq!(
        rows(&s),
        json!([
            [1,"36",36.0,"5G","phy0",41,null],
            [2,null,null,null,null,42,{"tag:foo":"west","tag:rx_bytes":"key","foo":5}]
        ])
    );
}

#[test]
fn suffixes_are_schema_bound_for_sparse_points_and_explicit_aliases_win() {
    let s = prepare(
        json!([
            ["time", "timestamp_us", false],
            ["radio_tag", "text", true],
            ["radio_field", "text", true],
            ["rx_bytes", "int64", true],
            ["radio_name", "text", true]
        ]),
        json!({"normalize_keys":"snake_case","collision":"suffix",
            "tables":{"wifi":{"aliases":{"label":"radio_field"},"tag_aliases":{"label":"radio_name"}}}}),
    );
    s.post(WRITE,"w",false,b"wifi,Radio=5G Radio=\"phy0\",Rx-Bytes=17i 1\nwifi radio=\"phy1\",RXBytes=20i 2\nwifi,label=west label=\"phy2\" 3",204);
    s.post(
        WRITE,
        "w",
        false,
        b"wifi rx_bytes=30i 4\nwifi rx-bytes=1i,rx_bytes=2i 5",
        400,
    );
    s.post(WRITE, "w", false, b"wifi time=12i 6", 400);
    s.post(
        WRITE,
        "w",
        false,
        b"wifi,radio=5G radio_tag=\"oops\" 7",
        400,
    );
    assert_eq!(
        rows(&s),
        json!([
            [1, "5G", "phy0", 17, null],
            [2, null, "phy1", 20, null],
            [3, null, "phy2", null, "west"]
        ])
    );
}

#[test]
fn ordinary_keys_keep_strict_defaults_and_route_changes_drop_old_plans() {
    let s = prepare(
        json!([
            ["time", "timestamp_us", false],
            ["radio", "text", true],
            ["rx_bytes", "int64", true]
        ]),
        json!({"tables":{"wifi":{}}}),
    );
    s.post(WRITE, "w", false, b"wifi,radio=a radio=\"other\" 1", 400);
    s.post(WRITE, "w", false, b"wifi rx-bytes=42i 2", 400);
    routes(
        &s,
        json!({"normalize_keys":"snake_case","tables":{"wifi":{"normalize_keys":"hyphen_to_underscore"}}}),
    );
    s.post(WRITE, "w", false, b"wifi RXBytes=42i 3", 400);
    s.post(WRITE, "w", false, b"wifi rx-bytes=42i 4", 204);
    for invalid in [
        json!({"aliases":{"rx":"time"}}),
        json!({"tag_aliases":{"b":"missing"}}),
        json!({"extra_tag_prefix":"tag:"}),
        json!({"normalize_keys":"unsupported"}),
    ] {
        routes(&s, json!({"tables":{"wifi":invalid}}));
        s.post(WRITE, "w", false, b"wifi rx_bytes=1i 5", 503);
    }
    assert_eq!(rows(&s), json!([[4, null, 42]]));
}

#[test]
fn named_exclusions_only_apply_to_unmapped_inputs() {
    let s = prepare(
        json!([["time", "timestamp_us", false], ["value", "int64", false]]),
        json!({"ignore_measurements":["noise"],"tables":{"wifi":{"ignore_keys":["junk","value"]}}}),
    );
    s.post(
        WRITE,
        "w",
        false,
        b"noise v=3i\nwifi value=4i,junk=1i 1",
        204,
    );
    s.post(WRITE, "w", false, b"other v=3i", 400);
    s.post(WRITE, "w", false, b"wifi value=4i,typo=1i 2", 400);
    s.post(WRITE, "w", false, b"wifi value=4i,value=5i 3", 400);
    assert_eq!(rows(&s), json!([[1, 4]]));
    routes(
        &s,
        json!({"default_table":"wifi","ignore_unknown_measurements":true,"tables":{"wifi":{}}}),
    );
    s.post(WRITE, "w", false, b"noise value=8i 4", 204);
    assert_eq!(rows(&s), json!([[1, 4], [4, 8]]));
}

#[test]
fn dynamic_measurements_can_keep_typed_state_without_attributes() {
    let mut route = json!({"default_table":"wifi","measurement_column":"unit",
        "tables":{"wifi":{"aliases_only":true,"drop_unknown":true,
            "tag_aliases":{"entity_id":"entity"},
            "field_aliases":{"value":"value","state":"state"},
            "string_fallback":{"value":"state"}}}});
    let s = prepare(
        json!([
            ["time", "timestamp_us", false],
            ["unit", "text", false],
            ["entity", "text", false],
            ["value", "float64", true],
            ["state", "text", true]
        ]),
        route.clone(),
    );
    s.post(WRITE, "w", false,
        b"W,entity_id=meter,room=hall value=2.5,brightness=3i 1\nstate,entity_id=door value=\"open\",friendly_name=\"Door\" 2", 204);
    s.post(
        WRITE,
        "w",
        false,
        b"state,entity_id=door value=\"open\",state=\"closed\" 3",
        400,
    );
    assert_eq!(
        rows(&s),
        json!([
            [1, "W", "meter", 2.5, null],
            [2, "state", "door", null, "open"]
        ])
    );
    route["tables"]["wifi"]["drop_unknown"] = json!(false);
    routes(&s, route);
    s.post(
        WRITE,
        "w",
        false,
        b"W,entity_id=meter value=3.0,brightness=3i 4",
        400,
    );
}

#[test]
fn selective_ignores_keep_overflow_and_enforce_line_budget() {
    let s = prepare(
        json!([
            ["time", "timestamp_us", false],
            ["value", "int64", false],
            ["influx_extra", "json", true]
        ]),
        json!({"ignore_unknown_measurements":true,"tables":{"wifi":{"ignore_keys":["junk"]}}}),
    );
    s.post(WRITE, "w", false, b"wifi value=1i,junk=2i,keep=3i 1", 204);
    s.post(WRITE, "w", false, b"other x=1i,x=2i", 400);
    s.post(WRITE, "w", false, &b"x y=1i\n".repeat(65537), 413);
    assert_eq!(rows(&s), json!([[1,1,{"keep":3}]]));
    routes(&s, json!({"tables":{"wifi":{"drop_unknown":true}}}));
    s.post(WRITE, "w", false, b"wifi value=2i 2", 503);
}

#[test]
fn discarded_names_keep_tag_and_field_namespaces_separate() {
    let line = b"wifi,radio=5G value=1i,radio=\"wifi0\" 1";
    let columns = json!([
        ["time", "timestamp_us", false],
        ["value", "int64", false],
        ["influx_extra", "json", true]
    ]);
    let s = prepare(
        columns.clone(),
        json!({"tables":{"wifi":{"extra_tag_prefix":"tag_","ignore_keys":["radio"]}}}),
    );
    s.post(WRITE, "w", false, line, 204);
    assert_eq!(rows(&s), json!([[1, 1, null]]));

    let s = prepare(
        json!([columns[0], columns[1]]),
        json!({"tables":{"wifi":{"drop_unknown":true}}}),
    );
    s.post(WRITE, "w", false, line, 204);
    // Repeating a name within one namespace is still malformed.
    for repeated in [
        "wifi,radio=a,radio=b value=2i 2",
        "wifi value=2i,radio=1i,radio=2i 2",
    ] {
        s.post(WRITE, "w", false, repeated.as_bytes(), 400);
    }
    assert_eq!(rows(&s), json!([[1, 1]]));
    let status = s.post("/status", "a", false, b"{}", 200);
    assert_eq!(status["influx_routes"]["west"]["dropped_keys"], 2);
}
