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
