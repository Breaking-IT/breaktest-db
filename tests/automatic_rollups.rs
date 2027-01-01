//! Check automatic rollup plans against forced raw scans of the same snapshot.
use breaktest_db::Embedded;
use serde_json::{json, Value};
use std::{fs, path::PathBuf};

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("rollups-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn db(&self, readonly: bool) -> Embedded {
        Embedded::open(&self.0, "admin".repeat(12), readonly).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn profile(kind: &str) -> Value {
    json!({
        "version":1,"lifecycle":"continuous",
        "tables":{"points":[["time","timestamp_s",false],["watts",kind,true],
            ["other","int32",true],["meter","text",false]]},
        "settings":{"flush_ms":60000,"flush_bytes":65536,"flush_rows":500},
        "aggregate_rollups":{"points":{"fields":["watts","other"],"intervals":[10,20,47],"origin":3}}
    })
}

fn call(db: &Embedded, op: &str, body: &Value) -> Result<Value, String> {
    db.admin(&format!("/datasets/test/{op}"), body)
}

fn append(db: &Embedded, rows: Value) {
    call(db, "append", &json!({"table":"points","rows":rows})).unwrap();
}

fn flush(db: &Embedded) {
    call(db, "flush", &json!({})).unwrap();
}

fn compare(db: &Embedded, q: &Value, interval: Option<i64>) -> Value {
    let mut request = q.clone();
    request["explain"] = json!(true);
    let mut auto = call(db, "aggregate", &request).unwrap();
    assert_eq!(
        auto["plan"].get("interval"),
        Some(&json!(interval)),
        "{request}: {auto}"
    );
    request["use_rollups"] = json!(false);
    let raw = call(db, "aggregate", &request).unwrap();
    assert_eq!(raw["plan"].get("interval"), Some(&Value::Null));
    assert_eq!(auto["columns"], raw["columns"]);
    assert_eq!(auto["rows"], raw["rows"], "{request}");
    auto["rows"].take()
}

#[test]
fn aligned_levels_merge_late_data_null_buckets_and_clipped_edges() {
    let dir = Temp::new("aligned");
    let db = dir.db(false);
    call(&db, "create", &profile("uint64")).unwrap();
    let large = (1_u64 << 63) + 1;
    append(
        &db,
        json!([
            [0, 1, 1, "epoch"],
            [4, 500, 500, "excluded"],
            [6, 1, -1, "a"],
            [22, 2, null, "a"],
            [23, null, null, "a"],
            [43, large, -8, "a"],
            [62, 1, 1, "b"],
            [83, null, null, "b"],
            [123, 6, 6, "b"],
            [129, 500, 500, "excluded"]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [43, 2, 4, "late"],
            [9, 5, 5, "late"],
            [106, null, null, "late"]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([[78, 4, null, "pending"], [124, null, 2, "pending"]]),
    );
    let mut q = json!({"table":"points","start":6,"end":129,"interval":40,"origin":3,
        "aggregates":[["sum","watts"],["min","watts"],["max","watts"],["count","watts"],
            ["avg","other"],["count","other"],["count","*"]]});
    let expected = json!([
        [3, 8, 1, 5, 3, 2.0, 2, 4],
        [43, large + 7, 1, large, 4, -1.0, 3, 4],
        [83, null, null, null, 0, null, 0, 2],
        [123, 6, 6, 6, 1, 4.0, 2, 2]
    ]);
    assert_eq!(compare(&db, &q, Some(20)), expected);
    flush(&db);
    drop(db);
    let db = dir.db(true);
    let status = call(&db, "status", &json!({})).unwrap();
    assert_eq!(status["profile"]["storage_format_version"], 3);
    assert_eq!(compare(&db, &q, Some(20)), expected);
    for (width, origin, level) in [
        (40, 13, Some(10)),
        (30, 3, Some(10)),
        (94, 3, Some(47)),
        (40, 4, None),
        (7, 3, None),
    ] {
        q["interval"] = json!(width);
        q["origin"] = json!(origin);
        compare(&db, &q, level);
        let mut endpoints = q.clone();
        endpoints["aggregates"] = json!([["first","watts"],["last","other"],["count","*"]]);
        compare(&db, &endpoints, level);
    }
    // The bucket that straddles the epoch must stay distinct from the first full bucket.
    q["start"] = json!(0);
    q["origin"] = json!(3);
    q["interval"] = json!(20);
    assert_eq!(
        compare(&db, &q, Some(20))[0],
        json!([-17, 1, 1, 1, 1, 1.0, 1, 1])
    );
}

#[test]
fn float_sums_replay_duplicate_partials_in_original_order() {
    let dir = Temp::new("floats");
    let db = dir.db(false);
    call(&db, "create", &profile("float64")).unwrap();
    append(
        &db,
        json!([
            [3, 1e16, 4, "a"],
            [13, 10.0, 1, "a"],
            [23, null, null, "a"],
            [34, 1e16, -1, "a"]
        ]),
    );
    flush(&db);
    // Merging the two partial sums would round the first and last results to 0 and 4.
    append(
        &db,
        json!([
            [4, -1e16, 6, "b"],
            [5, 1.0, null, "b"],
            [34, -1e16, 2, "b"],
            [35, 3.0, 4, "b"]
        ]),
    );
    let mut q = json!({"table":"points","start":3,"end":43,"interval":10,"origin":3,
        "aggregates":[["sum","watts"],["avg","watts"],["count","*"]]});
    let expected = json!([
        [3, 1.0, 1.0 / 3.0, 3],
        [13, 10.0, 10.0, 1],
        [23, null, null, 1],
        [33, 3.0, 1.0, 3]
    ]);
    assert_eq!(compare(&db, &q, Some(10)), expected);
    flush(&db);
    assert_eq!(compare(&db, &q, Some(10)), expected);
    q["interval"] = json!(20);
    q["origin"] = json!(13);
    compare(&db, &q, None);
    q["origin"] = json!(3);
    q["interval"] = json!(40);
    compare(&db, &q, None);
    q["aggregates"] = json!([
        ["min", "watts"],
        ["max", "watts"],
        ["count", "watts"],
        ["sum", "other"]
    ]);
    assert_eq!(compare(&db, &q, Some(20)), json!([[3, -1e16, 1e16, 7, 16]]));
}

#[test]
fn float_bucket_spanning_months_matches_each_raw_snapshot() {
    let dir = Temp::new("months");
    let db = dir.db(false);
    let mut spec = profile("float64");
    spec["settings"]["partition"] = json!("month");
    spec["aggregate_rollups"]["points"] = json!({"fields":["watts"],"intervals":[5184000]});
    call(&db, "create", &spec).unwrap();
    // February arrives first. After publication the raw scan visits January
    // first, so an exact sum must replay the bucket in calendar order.
    append(
        &db,
        json!([
            [2678401, 1e16, null, "a"],
            [2678402, -1e16, null, "a"],
            [2678399, 1.0, null, "a"]
        ]),
    );
    let q = json!({"table":"points","start":0,"end":5184000,"interval":5184000,
        "aggregates":[["sum","watts"],["count","*"]]});
    assert_eq!(compare(&db, &q, Some(5184000)), json!([[0, 1.0, 3]]));
    flush(&db);
    assert_eq!(compare(&db, &q, None), json!([[0, 0.0, 3]]));
}

#[test]
fn float_rollups_match_raw_json_across_uneven_flushes_restart_and_backfill() {
    let dir = Temp::new("backfill");
    let mut db = dir.db(false);
    let mut spec = profile("float64");
    spec["tables"]["points"][3] = json!(["amps", "float32", true]);
    spec["aggregate_rollups"]["points"]["fields"] = json!(["amps", "other", "watts"]);
    call(&db, "create", &spec).unwrap();

    let check = |db: &Embedded| {
        let mut metrics = json!([
            ["sum", "watts"],
            ["avg", "amps"],
            ["count", "*"],
            ["sum", "other"],
            ["count", "amps"],
            ["sum", "amps"],
            ["avg", "watts"]
        ]);
        for (start, end, interval) in [(3, 153, 10), (7, 135, 20), (0, 157, 47), (23, 103, 10)] {
            metrics.as_array_mut().unwrap().reverse();
            let mut q = json!({"table":"points","start":start,"end":end,
                "interval":interval,"origin":3,"aggregates":metrics});
            let read =
                |q: &Value| serde_json::to_string(&call(db, "aggregate", q).unwrap()).unwrap();
            let auto = read(&q);
            q["use_rollups"] = json!(false);
            assert_eq!(auto, read(&q), "{q}");
        }
    };

    // Restart mid-bucket, then interleave newer observations and overlapping backfills.
    for batch in [
        3..9,
        9..12,
        12..26,
        26..58,
        58..67,
        80..117,
        14..37,
        65..84,
        117..145,
    ] {
        if batch.start == 58 {
            check(&db);
            drop(db);
            db = dir.db(false);
        }
        let rows = batch
            .map(|t: i32| {
                let x = [1e16, -1e16, 1.0, 0.125, -0.75, 9.3][t as usize % 6];
                json!([
                    t,
                    (t % 7 != 0).then_some(x),
                    (t % 3 != 0).then_some(t - 20),
                    (t % 5 != 3).then_some(x / 7.0)
                ])
            })
            .collect();
        append(&db, Value::Array(rows));
        flush(&db);
    }
    check(&db);
}

#[test]
fn complete_buckets_skip_raw_reads_and_unsupported_metrics_use_raw() {
    let dir = Temp::new("pruning");
    let db = dir.db(false);
    let mut spec = profile("int32");
    spec["aggregate_rollups"]["points"]["fields"] = json!(["watts"]);
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[4, 1, 10, "a"], [12, 2, 20, "b"]]));
    flush(&db);
    let mut q = json!({"table":"points","start":3,"end":23,"interval":20,"origin":3});
    for field in [
        json!(["first", "watts"]),
        json!(["last", "watts"]),
        json!(["sum", "other"]),
    ] {
        q["aggregates"] = json!([["sum", "watts"], field]);
        compare(&db, &q, (field[1] == "watts").then_some(20));
    }
    drop(db);

    // Flip the first raw frame after the 40-byte container header. Summaries remain intact.
    let path = fs::read_dir(dir.0.join(".datasets/dataset-test"))
        .unwrap()
        .map(|f| f.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let mut bytes = fs::read(&path).unwrap();
    bytes[40] ^= 1;
    fs::write(path, bytes).unwrap();
    let db = dir.db(true);
    q["aggregates"] = json!([["sum", "watts"]]);
    let auto = call(&db, "aggregate", &q).unwrap();
    assert_eq!(auto, json!({"columns":["time","sum_watts"],"rows":[[3,3]]}));
    q["use_rollups"] = json!(false);
    assert!(call(&db, "aggregate", &q).unwrap_err().contains("checksum"));
}

#[test]
fn legacy_dimension_summaries_only_serve_exact_operations() {
    for kind in ["int16", "int64"] {
        let dir = Temp::new(kind);
        let db = dir.db(false);
        let mut spec = profile(kind);
        spec.as_object_mut().unwrap().remove("aggregate_rollups");
        spec["rollups"] =
            json!({"points":{"dimension":"meter","field":"watts","intervals":[10,20]}});
        call(&db, "create", &spec).unwrap();
        let wide = kind == "int64";
        let value = if wide { 9_007_199_254_740_993_i64 } else { 10 };
        append(
            &db,
            json!([
                [4, 1, 0, "a"],
                [20, null, 0, "a"],
                [40, value, 0, "a"],
                [42, -2, 0, "b"],
                [43, null, 0, "b"]
            ]),
        );
        flush(&db);
        let mut q = json!({"table":"points","start":4,"end":61,"interval":20,
            "aggregates":[["sum","watts"],["min","watts"],["max","watts"],
                ["avg","watts"],["count","watts"]]});
        let rows = compare(&db, &q, (!wide).then_some(20));
        assert_eq!(rows[1], json!([20, null, null, null, null, 0]));
        assert_eq!(rows[2][3], value);
        q["aggregates"] = json!([["count", "*"]]);
        assert_eq!(compare(&db, &q, None), json!([[0, 1], [20, 1], [40, 3]]));
    }
}

#[test]
fn invalid_rollup_settings_are_rejected_before_publication() {
    let dir = Temp::new("validation");
    let db = dir.db(false);
    let mut bounded = profile("int32");
    bounded["lifecycle"] = json!("bounded");
    assert!(call(&db, "create", &bounded)
        .unwrap_err()
        .starts_with("400"));
    for (key, bad) in [
        ("fields", json!([])),
        ("fields", json!(["watts", "watts"])),
        ("fields", json!(["missing"])),
        ("fields", json!(["meter"])),
        ("intervals", json!([])),
        ("intervals", json!([10, 10])),
        ("intervals", json!([20, 10])),
        ("intervals_us", json!([10_000_000])),
        ("intervals", json!([0])),
        ("intervals", json!([-1])),
        ("origin", json!(0.5)),
    ] {
        let mut spec = profile("int32");
        spec["aggregate_rollups"]["points"][key] = bad;
        assert!(
            call(&db, "create", &spec).unwrap_err().starts_with("400"),
            "{spec}"
        );
    }
    call(&db, "create", &profile("int32")).unwrap();
}

#[test]
fn signed_zero_and_disjoint_backfill_choose_exact_replay() {
    let dir = Temp::new("replay");
    let db = dir.db(false);
    call(&db, "create", &profile("float64")).unwrap();
    // Different sub-bucket order must not change the sign of a tied extremum.
    append(&db, json!([[24, 0.0, 1, "a"], [4, -0.0, 1, "b"]]));
    flush(&db);
    let mut q = json!({"table":"points","start":3,"end":43,"interval":40,"origin":3,
        "aggregates":[["min","watts"],["max","watts"]]});
    let result = call(&db, "aggregate", &q).unwrap();
    q["use_rollups"] = json!(false);
    assert_eq!(
        result.to_string(),
        call(&db, "aggregate", &q).unwrap().to_string()
    );
    for name in ["use_rollups", "explain"] {
        let mut bad = q.clone();
        bad[name] = json!("true");
        assert!(call(&db, "aggregate", &bad).unwrap_err().starts_with("400"));
    }

    // More than 64 disjoint split buckets should cost one raw pass.
    for value in [1.0, 2.0] {
        let rows: Vec<_> = (0..70)
            .map(|i| json!([1003 + i * 20, value, i, "x"]))
            .collect();
        append(&db, json!(rows));
        flush(&db);
    }
    let mut q = json!({"table":"points","start":1003,"end":2403,"interval":10,"origin":3,
        "aggregates":[["sum","watts"]],"explain":true});
    let auto = call(&db, "aggregate", &q).unwrap();
    q["use_rollups"] = json!(false);
    let raw = call(&db, "aggregate", &q).unwrap();
    assert_eq!(auto["rows"], raw["rows"]);
    assert_eq!(auto["plan"]["full_raw_fallback"], true);
    assert_eq!(auto["plan"]["interval"], Value::Null);
    assert_eq!(auto["plan"]["raw_blocks"], raw["plan"]["raw_blocks"]);
}

fn grouped_profile(kind: &str) -> Value {
    let mut profile = profile(kind);
    profile["tables"]["points"].as_array_mut().unwrap().extend([
        json!(["zone", "text", true]),
        json!(["ok", "boolean", true]),
        json!(["id", "int32", true]),
    ]);
    profile["grouped_rollups"]["points"] = json!({
        "dimensions":["meter","zone","ok","id"], "fields":["watts"], "intervals":[10,20], "origin":3
    });
    profile["settings"]["max_block_rows"] = json!(2);
    profile
}

#[test]
fn grouped_levels_match_raw_for_subsets_edges_and_live_rows() {
    let dir = Temp::new("grouped");
    let db = dir.db(false);
    let p = grouped_profile("int64");
    call(&db, "create", &p).unwrap();
    assert_eq!(
        call(&db, "status", &json!({})).unwrap()["profile"]["storage_format_version"],
        4
    );
    let mut q = json!({"table":"points","group_by":["zone","meter"],"start":0,"end":44,"interval":20,"origin":3,
        "aggregates":[["count","*"],["count","watts"],["sum","watts"],["avg","watts"],["min","watts"],["max","watts"]],"explain":true});
    append(
        &db,
        json!([
            [0, 99, 1, "a", null, true, 1],
            [3, 4, 0, "a", null, true, 1],
            [7, 2, 1, "a", "", false, null],
            [4, 6, 1, "a", null, false, 2],
            [9, null, 0, "b", "Z", true, 1],
            [23, 11, 0, "ab", "c", true, 1],
            [23, 10, 1, "a", "bc", true, 1]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [3, -1, 3, "a", null, false, 1],
            [42, 7, 0, "ab", "c", true, 1],
            [43, 8, 2, "a", null, true, -1]
        ]),
    );
    let expected = json!([
        [-17, null, "a", 1, 1, 99, 99., 99, 99],
        [3, null, "a", 3, 3, 9, 3., -1, 6],
        [3, "", "a", 1, 1, 2, 2., 2, 2],
        [3, "Z", "b", 1, 0, null, null, null, null],
        [23, "bc", "a", 1, 1, 10, 10., 10, 10],
        [23, "c", "ab", 2, 2, 18, 9., 7, 11],
        [43, null, "a", 1, 1, 8, 8., 8, 8]
    ]);
    assert_eq!(compare(&db, &q, Some(20)), expected);
    flush(&db);
    drop(db);
    let db = dir.db(true);
    assert_eq!(compare(&db, &q, Some(20)), expected);
    let answer = call(&db, "aggregate", &q).unwrap();
    assert_eq!(
        answer["columns"],
        json!([
            "time",
            "zone",
            "meter",
            "count_all",
            "count_watts",
            "sum_watts",
            "avg_watts",
            "min_watts",
            "max_watts"
        ])
    );
    for field in ["summary_blocks", "raw_blocks"] {
        assert!(answer["plan"][field].as_u64().unwrap() > 0);
    }
    q["start"] = json!(3);
    q["end"] = json!(63);
    q["interval"] = json!(30);
    q["group_by"] = json!(["meter", "zone", "ok", "id"]);
    compare(&db, &q, Some(10));
    assert_eq!(call(&db, "aggregate", &q).unwrap()["plan"]["raw_blocks"], 0);
    q["group_by"] = json!(["ok"]);
    q["aggregates"] = json!([["count", "*"]]);
    compare(&db, &q, Some(10));
    q["interval"] = json!(17);
    compare(&db, &q, None);
    q["interval"] = json!(20);
    q["origin"] = json!(0);
    compare(&db, &q, None);
    q["origin"] = json!(3);
    q["aggregates"] = json!([["sum", "other"], ["first", "meter"], ["last", "zone"]]);
    compare(&db, &q, None);
    q.as_object_mut().unwrap().remove("group_by");
    q["aggregates"] = json!([["sum", "other"], ["count", "*"]]);
    compare(&db, &q, Some(20));
}

#[test]
fn grouped_floats_replay_fragmented_sums_exactly() {
    let dir = Temp::new("grouped-float");
    let db = dir.db(false);
    let mut spec = grouped_profile("float64");
    spec.as_object_mut().unwrap().remove("aggregate_rollups");
    call(&db, "create", &spec).unwrap();
    let q = json!({"table":"points","group_by":["meter"],"start":3,"end":23,"interval":20,"origin":3,"explain":true,
       "aggregates":[["sum","watts"],["avg","watts"]]});
    append(&db, json!([[3, 1e20, 0, "a", "Z", true, 1]]));
    flush(&db);
    compare(&db, &q, Some(20));
    append(
        &db,
        json!([
            [4, -1e20, 0, "a", "Z", true, 1],
            [5, 1.0, 0, "a", "Z", true, 1]
        ]),
    );
    assert_eq!(
        compare(&db, &q, Some(20)),
        json!([[3, "a", 1.0, 1.0 / 3.0]])
    );
    flush(&db);
    assert_eq!(compare(&db, &q, None), json!([[3, "a", 1.0, 1.0 / 3.0]]));
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["plan"]["full_raw_fallback"],
        true
    );
}

#[test]
fn grouped_validation_and_unmaterialized_queries() {
    let dir = Temp::new("grouped-validation");
    let db = dir.db(false);
    for (field, v) in [
        ("dimensions", json!([])),
        ("dimensions", json!(["meter", "meter"])),
        ("dimensions", json!(["missing"])),
        ("dimensions", json!(["time"])),
        ("dimensions", json!(["watts"])),
        ("unknown", json!(1)),
        ("fields", json!(["meter"])),
        ("intervals", json!([0])),
    ] {
        let mut spec = grouped_profile("float32");
        spec["grouped_rollups"]["points"][field] = v;
        assert!(call(&db, "create", &spec).unwrap_err().starts_with("400"));
    }
    call(&db, "create", &profile("int32")).unwrap();
    append(&db, json!([[3, 1, 0, "x"], [4, 2, 1, "x"]]));
    flush(&db);
    let mut q = json!({"table":"points","start":3,"end":23,"interval":20,"origin":3,"group_by":["meter"],"aggregates":[["sum","watts"]]});
    assert_eq!(compare(&db, &q, None), json!([[3, "x", 3]]));
    for v in [
        json!([]),
        json!(["meter", "meter"]),
        json!("meter"),
        json!(["time"]),
        json!(["missing"]),
        Value::Null,
    ] {
        q["group_by"] = v;
        assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
    }
}

#[test]
fn grouped_projection_and_sparse_backfill_across_calendar_files() {
    let dir = Temp::new("grouped-month");
    let mut spec = grouped_profile("uint64");
    spec["settings"]["partition"] = json!("month");
    spec["settings"]["max_block_rows"] = json!(17);
    // One bucket straddles January/February 1970. Rows arrive in a
    // different order on every flush, including duplicate timestamps.
    let boundary = 31 * 86_400;
    let db = dir.db(false);
    call(&db, "create", &spec).unwrap();
    let mut expected = std::collections::BTreeMap::new();
    for batch in 0..4 {
        let mut rows = vec![];
        for i in 0..150 {
            let time = boundary - 50 + (i * 37 + batch * 19) % 103;
            let meter = format!("meter-{}", i % 5);
            let zone = match i % 4 {
                0 => Value::Null,
                1 => json!(""),
                2 => json!("a/b"),
                _ => json!("\u{0000}猫"),
            };
            let value = (i * 3 + batch) as u64;
            rows.push(json!([time, value, -i, meter, zone, i % 2 == 0, i - 15]));
            if (boundary - 39..boundary + 46).contains(&time) {
                let key = (time - (time - 3) % 20, meter);
                let entry = expected.entry(key).or_insert((0_u64, 0_u64));
                entry.0 += value;
                entry.1 += 1;
            }
        }
        append(&db, Value::Array(rows));
        flush(&db);
    }
    drop(db);
    let db = dir.db(true);
    let mut q = json!({"table":"points","group_by":["meter"],"start":boundary-39,"end":boundary+46,
        "interval":20,"origin":3,"aggregates":[["sum","watts"],["count","*"]]});
    let rows = compare(&db, &q, Some(20));
    let expected = expected
        .into_iter()
        .map(|((tick, key), (sum, n))| json!([tick, key, sum, n]))
        .collect();
    assert_eq!(rows, Value::Array(expected));
    for keys in [
        json!(["zone", "ok"]),
        json!(["id", "zone", "meter"]),
        json!(["meter", "ok", "zone", "id"]),
    ] {
        q["group_by"] = keys;
        compare(&db, &q, Some(20));
    }
}

#[test]
fn grouped_rollups_preserve_wide_integers_and_reject_bad_version() {
    let dir = Temp::new("grouped-wide");
    let db = dir.db(false);
    let mut spec = grouped_profile("uint64");
    spec.as_object_mut().unwrap().remove("aggregate_rollups");
    call(&db, "create", &spec).unwrap();
    let x = (1_u64 << 63) + 3;
    append(
        &db,
        json!([[6, x, 0, "a", "b", true, 1], [9, 1, 1, "a", "c", false, 2]]),
    );
    flush(&db);
    let q = json!({"table":"points","group_by":["meter"],"start":3,"end":23,"interval":20,"origin":3,
        "aggregates":[["sum","watts"],["min","watts"],["max","watts"]]});
    assert_eq!(compare(&db, &q, Some(20)), json!([[3, "a", x + 1, 1, x]]));
    drop(db);
    let path = dir.0.join(".datasets/dataset-test/profile.json");
    let mut saved: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["storage_format_version"], 4);
    for v in [Some(3), None] {
        if let Some(v) = v {
            saved["storage_format_version"] = json!(v);
        } else {
            saved
                .as_object_mut()
                .unwrap()
                .remove("storage_format_version");
        }
        fs::write(&path, serde_json::to_vec(&saved).unwrap()).unwrap();
        assert!(call(&dir.db(true), "aggregate", &q)
            .unwrap_err()
            .contains("unsupported dataset storage format"));
    }
}

#[test]
fn continuous_multiblock_flush_preserves_backfills_and_both_rollup_streams() {
    let dir = Temp::new("multi-block");
    let mut profile = grouped_profile("int32");
    profile["settings"] = json!({
        "max_block_rows":512, "flush_rows":50000, "flush_bytes":8388608,
        "flush_ms":60000, "max_file_bytes":65536
    });
    let query = json!({"table":"points","start":3,"end":1003,"interval":20,"origin":3,
        "aggregates":[["count","*"],["sum","watts"],["min","watts"],["max","watts"]]});
    let mut grouped = query.clone();
    grouped["group_by"] = json!(["meter"]);
    let expected = {
        let db = dir.db(false);
        call(&db, "create", &profile).unwrap();
        for n in 0..10 {
            let rows = (0..1000)
                .map(|i| {
                    let value = n * 1000 + i;
                    json!([
                        3 + i * 17 % 1000,
                        value,
                        null,
                        if i % 2 == 0 { "a" } else { "b" },
                        null,
                        true,
                        null
                    ])
                })
                .collect();
            append(&db, Value::Array(rows));
        }
        let expected = [&query, &grouped].map(|q| call(&db, "aggregate", q).unwrap());
        flush(&db);
        expected
    };
    let db = dir.db(true);
    for (q, expected) in [&query, &grouped].into_iter().zip(expected) {
        let result = compare(&db, q, Some(20));
        assert_eq!(result, expected["rows"]);
    }
}

#[test]
fn grouped_replay_keeps_other_buckets_and_pending_rows() {
    let dir = Temp::new("grouped-partial");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("float64")).unwrap();
    let q = json!({"table":"points","group_by":["meter"],"start":2,"end":64,
        "interval":20,"origin":3,"explain":true,
        "aggregates":[["count","*"],["count","watts"],["min","watts"],["max","watts"],
                      ["sum","watts"],["avg","watts"]]});
    append(
        &db,
        json!([
            [2, 0.0, 0, "a", "Z", true, 1],
            [3, 0.0, 0, "a", "Z", true, 1],
            [23, 1e20, 0, "a", "Z", true, 1],
            [24, null, 0, "b", "Z", true, 1],
            [43, -0.0, 0, "a", "Z", true, 1],
            [63, 5.0, 0, "a", "Z", true, 1]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [25, -1e20, 0, "a", "Z", true, 1],
            [26, 1.0, 0, "a", "Z", true, 1]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [27, 2.0, 0, "a", "Z", true, 1],
            [45, 3.0, 0, "c", "Z", true, 1]
        ]),
    );
    compare(&db, &q, Some(20));
    let auto = call(&db, "aggregate", &q).unwrap();
    assert_eq!(auto["plan"]["replayed_buckets"], 1);
    assert_eq!(auto["plan"]["full_raw_fallback"], false);
    assert_eq!(
        auto["rows"][2],
        json!([23, "a", 4, 4, -1e20, 1e20, 3., 0.75])
    );
}

#[test]
fn grouped_extrema_distinguish_zero_signs_when_projecting_dimensions() {
    let dir = Temp::new("grouped-zero");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("float64")).unwrap();
    let mut q = json!({"table":"points","group_by":["meter"],"start":3,"end":63,
        "interval":20,"origin":3,"explain":true,
        "aggregates":[["count","*"],["min","watts"],["max","watts"]]});
    append(
        &db,
        json!([
            [3, 0.0, 0, "a", "Z", true, 1],
            [4, 0.0, 0, "a", "A", true, 1],
            [23, -0.0, 0, "a", "Z", true, 1],
            [24, 0.0, 0, "a", "A", true, 1],
            [43, -0.0, 0, "a", "Z", true, 1],
            [44, -0.0, 0, "a", "A", true, 1]
        ]),
    );
    flush(&db);
    let auto = call(&db, "aggregate", &q).unwrap();
    assert_eq!(auto["plan"]["replayed_buckets"], 1);
    assert_eq!(auto["plan"]["raw_blocks"], 1);
    q["use_rollups"] = json!(false);
    let raw = call(&db, "aggregate", &q).unwrap();
    assert_eq!(auto["rows"].to_string(), raw["rows"].to_string());
    assert!(auto["rows"][1][3].as_f64().unwrap().is_sign_negative());
    q["use_rollups"] = json!(true);
    q["group_by"] = json!(["meter", "zone"]);
    let exact = call(&db, "aggregate", &q).unwrap();
    assert_eq!(exact["plan"]["raw_blocks"], 0);
    q["use_rollups"] = json!(false);
    assert_eq!(
        exact["rows"].to_string(),
        call(&db, "aggregate", &q).unwrap()["rows"].to_string()
    );
}

#[test]
fn grouped_fragmented_backfill_bounds_raw_seeks() {
    let dir = Temp::new("grouped-seeks");
    let db = dir.db(false);
    let mut spec = grouped_profile("float32");
    spec["settings"]["max_block_rows"] = json!(512);
    call(&db, "create", &spec).unwrap();
    for value in [1.0, 2.0] {
        let rows: Vec<_> = (0..65)
            .map(|i| json!([3 + i * 20, value, i, "x", null, true, 1]))
            .collect();
        append(&db, json!(rows));
        flush(&db);
    }
    let mut q = json!({"table":"points","group_by":["meter"],"start":3,"end":1303,"interval":10,
        "origin":3,"aggregates":[["avg","watts"],["count","*"]],"explain":true});
    compare(&db, &q, None);
    let auto = call(&db, "aggregate", &q).unwrap();
    assert_eq!(auto["plan"]["full_raw_fallback"], true);
    assert_eq!(auto["plan"]["replayed_buckets"], 65);
    q["use_rollups"] = json!(false);
    assert_eq!(
        auto["plan"]["raw_blocks"],
        call(&db, "aggregate", &q).unwrap()["plan"]["raw_blocks"]
    );
}

#[test]
fn ordered_groups_keep_slots_after_overlap_and_deep_backfill() {
    let dir = Temp::new("grouped-order");
    let db = dir.db(false);
    let mut spec = grouped_profile("float64");
    spec["settings"]["max_block_rows"] = json!(512);
    call(&db, "create", &spec).unwrap();
    let rows: Vec<_> = (0..100)
        .map(|i| json!([3, i as f64, i, format!("m{:03}", i * 2), null, true, 1]))
        .collect();
    append(&db, json!(rows));
    flush(&db);
    // New key near the tail, then a repeat of an existing slot.
    append(
        &db,
        json!([
            [4, 4., 1, "m195", null, true, 1],
            [4, 2., 1, "m196", null, true, 1]
        ]),
    );
    flush(&db);
    let q = json!({"table":"points","group_by":["meter"],"start":3,"end":43,
        "origin":3,"interval":20,"aggregates":[["count","*"],["max","watts"]]});
    let rows = compare(&db, &q, Some(20));
    assert_eq!(rows[98], json!([3, "m195", 1, 4.]));
    assert_eq!(rows[99], json!([3, "m196", 2, 98.]));
    // Insert at the front to force a tree, then update both earlier slots.
    append(
        &db,
        json!([
            [5, 8., 1, "a", null, true, 1],
            [5, 6., 1, "m195", null, true, 1],
            [5, 99., 1, "m196", null, true, 1]
        ]),
    );
    flush(&db);
    let rows = compare(&db, &q, Some(20));
    assert_eq!(rows[0], json!([3, "a", 1, 8.]));
    assert_eq!(rows[99], json!([3, "m195", 2, 6.]));
    assert_eq!(rows[100], json!([3, "m196", 3, 99.]));
}

#[test]
fn filtered_counter_ranges_use_hidden_dimensions_and_exact_subtraction() {
    let dir = Temp::new("hidden-filter");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("uint64")).unwrap();
    let n = 1u64 << 63;
    append(
        &db,
        json!([
            [3, n, null, "a", "west", true, 1],
            [3, n + 5, 1, "a", "west", true, 1],
            [4, 0, 2, "a", null, true, 1],
            [6, 11, 3, "a", "west2", true, 1],
            [7, null, null, "b", "west", true, 1]
        ]),
    );
    flush(&db);
    let mut q = json!({"table":"points","group_by":["meter"],"start":3,"end":23,
        "origin":3,"interval":20,"aggregates":[["delta","watts"],["rate","watts"],["count","*"]],
        "filters":[["zone","starts_with","we"],["zone","ne","west2"]]});
    assert_eq!(
        compare(&db, &q, Some(20)),
        json!([[3, "a", 5, 0.25, 2], [3, "b", null, null, 1]])
    );
    q.as_object_mut().unwrap().remove("group_by");
    q["filters"] = json!([["meter", "eq", "a"], ["zone", "not_starts_with", "west2"]]);
    assert_eq!(compare(&db, &q, Some(20)), json!([[3, 5, 0.25, 2]]));
    q["filters"] = json!([["zone", "is_null"], ["other", "is_not_null"]]);
    assert_eq!(compare(&db, &q, None), json!([[3, 0, 0.0, 1]]));
    for invalid in [
        json!([]),
        json!([["watts", "eq", "1"]]),
        json!([["meter", "is_null", true]]),
        json!([["missing", "is_null"]]),
    ] {
        q["filters"] = invalid;
        assert!(call(&db, "aggregate", &q).is_err());
    }
}

#[test]
fn aligned_flush_preserves_open_bucket_and_sparse_columns() {
    let dir = Temp::new("aligned-tail");
    let db = dir.db(false);
    let mut profile = grouped_profile("uint64");
    profile["settings"]["align_rollups"] = json!(true);
    profile["settings"]["flush_rows"] = json!(4);
    profile["settings"]["max_block_rows"] = json!(8);
    call(&db, "create", &profile).unwrap();
    let n = u64::MAX;
    append(
        &db,
        json!([
            [3, n, 0, "a", null, true, 1],
            [9, null, 0, "b", "", false, 2],
            [23, 1, 1, "a", null, null, 1],
            [24, 4, 0, "a", null, true, 1]
        ]),
    );
    for _ in 0..200 {
        if call(&db, "status", &json!({})).unwrap()["pending_rows"] == 2 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(call(&db, "status", &json!({})).unwrap()["pending_rows"], 2);
    let mut q = json!({"table":"points","start":3,"end":43,"interval":20,"origin":3,
        "group_by":["meter","zone"],"aggregates":[["max","watts"],["count","*"]],
        "format":"columnar","explain":true});
    for _ in 0..2 {
        let v = call(&db, "aggregate", &q).unwrap();
        assert_eq!(v["times"], json!([3, 23]));
        assert_eq!(v["offsets"], json!([0, 2, 3]));
        assert_eq!(v["groups"], json!([["a", null], ["b", ""]]));
        assert_eq!(v["group_ids"], json!([0, 1, 0]));
        assert_eq!(v["values"], json!([[n, null, 4], [1, 1, 2]]));
        assert!(v.get("rows").is_none());
        let raw = call(
            &db,
            "query",
            &json!({"table":"points","start":3,"end":43,"format":"columnar"}),
        )
        .unwrap();
        assert_eq!(raw["data"][1], json!([n, null, 1, 4]));
        flush(&db);
    }
    assert_eq!(call(&db, "status", &json!({})).unwrap()["pending_rows"], 0);
    drop(db);
    let db = dir.db(true);
    q.as_object_mut().unwrap().remove("group_by");
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["values"],
        json!([[n, 4], [2, 2]])
    );
    q["start"] = json!(42);
    let v = call(&db, "aggregate", &q).unwrap();
    assert_eq!(v["offsets"], json!([0]));
    assert_eq!(v["values"], json!([[], []]));
    q["format"] = json!("unrecognized");
    assert!(call(&db, "aggregate", &q).is_err());
    assert!(call(&db, "query", &q).is_err());
}

fn wait_for_pending(db: &Embedded, expected: usize) {
    for _ in 0..300 {
        if call(db, "status", &json!({})).unwrap()["pending_rows"] == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("pending row count did not reach {expected}")
}

#[test]
fn aligned_flush_timer_publishes_below_threshold() {
    let dir = Temp::new("aligned-timer");
    let db = dir.db(false);
    let mut profile = grouped_profile("float64");
    profile["settings"]["align_rollups"] = json!(true);
    profile["settings"]["flush_rows"] = json!(4);
    profile["settings"]["flush_ms"] = json!(700);
    call(&db, "create", &profile).unwrap();
    append(&db, json!([[46, 0.1, null, "meter", null, true, 1]]));
    wait_for_pending(&db, 0);
    let q = json!({"table":"points","group_by":["meter"],"start":43,"end":63,
        "origin":3,"interval":20,"aggregates":[["avg","watts"],["count","*"]]});
    assert_eq!(compare(&db, &q, Some(20))[0][3], 1);
}

#[test]
fn aligned_flush_repeated_cuts_late_rows() {
    let dir = Temp::new("aligned-late");
    let db = dir.db(false);
    let mut profile = grouped_profile("float64");
    profile["settings"]["align_rollups"] = json!(true);
    profile["settings"]["flush_rows"] = json!(4);
    // Keep the 60 s profile timer away from the intermediate row counts.
    // Slow filesystem commits can outlast the short timer tested separately.
    call(&db, "create", &profile).unwrap();
    let add = |times: &[i64]| {
        let rows: Vec<_> = times
            .iter()
            .map(|t| json!([t, 0.1, null, "meter", null, true, 1]))
            .collect();
        append(&db, json!(rows));
    };
    add(&[3, 4, 5, 23]);
    wait_for_pending(&db, 1);
    add(&[24, 43, 44]);
    wait_for_pending(&db, 2);
    // The last bucket is interleaved with older data. Preserve append order.
    add(&[7, 45]);
    wait_for_pending(&db, 0);
    add(&[46]);
    flush(&db);
    wait_for_pending(&db, 0);
    let q = json!({"table":"points","group_by":["meter"],"start":3,"end":63,
        "origin":3,"interval":20,"aggregates":[["avg","watts"],["count","*"]]});
    let rows = compare(&db, &q, Some(20));
    assert_eq!(rows[0][3], 4);
    assert_eq!(rows[1][3], 2);
    assert_eq!(rows[2][3], 4);
}

fn confirmed(db: &Embedded, body: Value) -> Value {
    let p = call(db, "delete", &body).unwrap();
    call(
        db,
        "delete",
        &json!({"dry_run":false,"confirmation":p["confirmation"]}),
    )
    .unwrap()
}

#[test]
fn maintenance_repairs_exact_keys_and_retains_independent_levels() {
    let dir = Temp::new("repair-keys");
    let db = dir.db(false);
    let mut spec = grouped_profile("uint64");
    spec["tables"]["points"][0][1] = json!("timestamp_ns");
    spec["grouped_rollups"]["points"]["dimensions"] = json!(["zone", "meter", "id", "ok"]);
    spec["aggregate_rollups"]["points"]["intervals"] = json!([10, 20]);
    spec["settings"]["max_block_rows"] = json!(16);
    call(&db, "create", &spec).unwrap();
    let big = 9007199254740993u64;
    append(
        &db,
        json!([
            [3, 2, 1, "tmp-a", null, true, 1],
            [4, big, 2, "tmp-a", null, true, 1],
            [5, 7, 3, "keep", "x", false, 2],
            [13, 8, 4, "tmp-b", null, true, 1],
            [23, 9, 5, "keep", "x", false, 2]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [8, 11, 6, "tmp-a", null, true, 1],
            [13, 10, 7, "tmp-c", "y", false, 2]
        ]),
    );
    let mut q = json!({"table":"points","start":3,"end":43,"interval":10,"origin":3,"aggregates":[["count","*"],["sum","watts"],["min","watts"],["max","watts"]]});
    let filters = json!([
        ["meter", "regex", "^tmp-[ab]$"],
        ["watts", "gt", 9007199254740992u64],
        ["watts", "lte", big]
    ]);
    let mut filtered = q.clone();
    filtered["filters"] = filters.clone();
    assert_eq!(
        call(&db, "aggregate", &filtered).unwrap()["rows"],
        json!([[3, 1, big, big, big]])
    );
    let p = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"start":4,"end":5,"filters":filters}),
    );
    assert_eq!(p["total"], 1);
    assert_eq!(p["summary_rows_written"], 4);
    assert_eq!(compare(&db, &q, Some(10))[0], json!([3, 3, 20, 2, 11]));
    q["aggregates"] = json!([["first","watts"],["last","watts"],["sum","watts"]]);
    compare(&db, &q, Some(10));
    q["group_by"] = json!(["meter", "zone"]);
    compare(&db, &q, Some(10));
    q["interval"] = json!(20);
    compare(&db, &q, Some(20));
    let p = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"filters":[["meter","regex","^tmp-b$"]]}),
    );
    assert_eq!(p["summary_rows_written"], 2);
    let p = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"start":13,"end":23}),
    );
    assert_eq!(p["total"], 1);
    let expected = compare(&db, &q, Some(20));
    call(&db, "compact", &json!({"confirm":true})).unwrap();
    assert_eq!(compare(&db, &q, Some(20)), expected);
    let kept = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"mode":"raw_only","end":23}),
    );
    assert_eq!(kept["total"], 3);
    assert_eq!(kept["summary_rows_removed"], 0);
    call(&db, "compact", &json!({"confirm":true})).unwrap();
    drop(db);
    let db = dir.db(false);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    assert_eq!(
        call(&db, "query", &json!({"table":"points","start":0,"end":23})).unwrap()["rows"],
        json!([])
    );
    q["start"] = json!(4);
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("409"));
    q["use_rollups"] = json!(false);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    append(&db, json!([[6, 7, 1, "late", null, true, 1]]));
    assert!(
        call(
            &db,
            "delete",
            &json!({"tables":["points"],"dry_run":true,"end":13})
        )
        .unwrap_err()
        .starts_with("409")
    );
}

#[test]
fn maintenance_expired_partition_skips_payload_and_reuses_month_safely() {
    let dir = Temp::new("drop-month");
    let db = dir.db(false);
    let mut spec = profile("int32");
    spec["settings"]["partition"] = json!("month");
    spec.as_object_mut().unwrap().remove("aggregate_rollups");
    spec["rollups"] = json!({"points":{"dimension":"meter","field":"watts","intervals":[10]}});
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!([
            [1, 2, 0, "a"],
            [3, 7, 0, "a"],
            [4, 11, 0, "b"],
            [3000000, 4, 0, "b"]
        ]),
    );
    let q = json!({"table":"points","start":0,"end":10,"interval":10});
    confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"start":3,"end":4}),
    );
    assert_eq!(
        call(&db, "query", &q).unwrap()["rows"][0],
        json!([0, "a", 1, 2.0, 2.0, 2.0, 2.0])
    );
    call(&db, "compact", &json!({"confirm":true})).unwrap();
    let p = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"end":2678400}),
    );
    assert_eq!(p["summary_rows_written"], 0);
    let c = call(&db, "compact", &json!({"confirm":true,"adaptive":true})).unwrap();
    assert_eq!(c["partitions_dropped"], json!([197001]));
    assert_eq!(c["bytes_written"], 0);
    append(&db, json!([[1, 33, 0, "late"]]));
    flush(&db);
    call(
        &db,
        "compact",
        &json!({"purge_retired":true,"readers_stopped":true}),
    )
    .unwrap();
    drop(db);
    let db = dir.db(false);
    assert_eq!(
        call(&db, "query", &q).unwrap()["rows"],
        json!([[0, "late", 1, 33.0, 33.0, 33.0, 33.0]])
    );
}

#[test]
fn maintenance_retained_float_fragments_and_validation() {
    let dir = Temp::new("float-retention");
    let db = dir.db(false);
    let mut spec = grouped_profile("float64");
    spec["aggregate_rollups"]["points"]["intervals"] = json!([10]);
    call(&db, "create", &spec).unwrap();
    let q = json!({"table":"points","start":3,"end":13,"origin":3,"interval":10,"group_by":["meter"],"aggregates":[["avg","watts"],["count","*"]]});
    for x in [1.25, 3.75] {
        append(&db, json!([[3, x, 0, "name", null, true, 1]]));
        flush(&db);
    }
    for body in [
        json!({"tables":["points"],"dry_run":true,"start":0}),
        json!({"tables":["points"],"dry_run":true,"filters":[["meter","regex","("]]}),
        json!({"tables":["points"],"dry_run":true,"filters":[["meter","gt","x"]]}),
        json!({"tables":["points"],"dry_run":true,"end":13,"include_rollups":true,"mode":"raw_only"}),
    ] {
        assert!(call(&db, "delete", &body).is_err());
    }
    let expected = call(&db, "aggregate", &q).unwrap()["rows"].clone();
    let p = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"mode":"raw_only","filters":[["watts","gte",1.25],["watts","lt",3.75]]}),
    );
    assert_eq!(p["total"], 1);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    assert_eq!(
        call(&db, "distinct", &json!({"table":"points","column":"watts"})).unwrap()["rows"][0]["value"],
        3.75
    );
}

#[test]
fn single_projected_dimension_and_filter_only_rollups_match_raw() {
    let dir = Temp::new("single-dimension");
    let db = dir.db(false);
    let mut p = grouped_profile("float64");
    p["settings"]["max_block_rows"] = json!(257);
    p["grouped_rollups"]["points"]["dimensions"] = json!(["zone"]);
    call(&db, "create", &p).unwrap();
    let rows = (0..4096)
        .map(|i| json!([3+i, i%23, null,"meter", if i%7==0 {None} else {Some("west")}, true, i%9]))
        .collect();
    append(&db, Value::Array(rows));
    flush(&db);
    let mut q = json!({"table":"points","start":3,"end":4103,"interval":20,"origin":3,
        "group_by":["zone"],"aggregates":[["avg","watts"],["count","*"]]});
    compare(&db, &q, Some(20));
    q["filters"] = json!([["zone","is_null"]]);
    compare(&db, &q, Some(20));
    q.as_object_mut().unwrap().remove("group_by");
    compare(&db, &q, Some(20));
}

#[test]
fn filtered_numeric_partitions_match_generic_scan_and_prune_empty_frames() {
    let dir = Temp::new("numeric-partitions");
    let db = dir.db(false);
    let mut schema = grouped_profile("float64");
    schema.as_object_mut().unwrap().remove("grouped_rollups");
    schema.as_object_mut().unwrap().remove("aggregate_rollups");
    call(&db, "create", &schema).unwrap();
    for offset in [1, 0] {
        let rows: Vec<_> = (0..196)
            .map(|i| {
                let x = [Some(1e20), Some(-1e20), None, Some(0.125)][i % 4];
                let zone = [Some("a"), None, Some("b")][i % 3];
                let meter = if i % 7 == 0 { "drop" } else { "keep" };
                json!([2 * i + offset, x, null, meter, zone, true, 1])
            })
            .collect();
        append(&db, json!(rows));
        flush(&db);
    }
    append(&db, json!([[21, 0.5, null, "keep", null, true, 1]]));
    let mut q = json!({"table":"points","group_by":["zone"],"start":1,"end":390,
        "origin":5,"interval":17,"explain":true,"use_rollups":false,
        "aggregates":[["avg","watts"],["min","watts"],["count","watts"],["count","*"],
            ["sum","watts"],["max","watts"]],
        "filters":[["meter","starts_with","k"],["meter","ne","drop"]]});
    let fast = call(&db, "aggregate", &q).unwrap();
    assert!(fast["plan"]["scan_workers"].as_u64().unwrap() >= 1);
    // Adding a text measure forces the generic row path on the same snapshot.
    q["aggregates"]
        .as_array_mut()
        .unwrap()
        .push(json!(["count", "meter"]));
    let mut reference = call(&db, "aggregate", &q).unwrap();
    for row in reference["rows"].as_array_mut().unwrap() {
        row.as_array_mut().unwrap().pop();
    }
    assert_eq!(fast["rows"], reference["rows"]);
    q["aggregates"].as_array_mut().unwrap().pop();
    q["filters"] = json!([["meter", "eq", "absent"]]);
    let empty = call(&db, "aggregate", &q).unwrap();
    assert_eq!(empty["rows"], json!([]));
    assert_eq!(empty["plan"]["pruned_blocks"], empty["plan"]["raw_blocks"]);
    assert!(empty["plan"]["pruned_blocks"].as_u64().unwrap() > 0);
}

#[test]
fn fixed_group_dimensions_keep_order_nulls_and_filters() {
    let dir = Temp::new("fixed-group-keys");
    let db = dir.db(false);
    let mut schema = grouped_profile("float64");
    schema["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &schema).unwrap();
    for offset in [1, 0] {
        let rows: Vec<_> = (0..196)
            .map(|i| {
                let x = [Some(1e20), Some(-1e20), None, Some(-0.125)][i % 4];
                let zone = [Some("a"), None, Some("b")][i % 3];
                let meter = if i % 7 == 0 { "drop" } else { "keep" };
                json!([2 * i + offset, x, null, meter, zone, true, i % 2])
            })
            .collect();
        append(&db, json!(rows));
        flush(&db);
    }
    append(&db, json!([[21, 0.5, null, "keep", null, true, 1]]));
    for (dims, filters) in [
        (json!(["meter", "zone"]), json!([["meter", "eq", "keep"]])),
        (json!(["zone", "meter"]), json!([["meter", "in", ["keep"]]])),
        (
            json!(["zone", "meter", "id"]),
            json!([["zone", "is_null"], ["id", "eq", 1]]),
        ),
        (
            json!(["zone", "id"]),
            json!([["zone", "is_null"], ["id", "eq", 1]]),
        ),
        (
            json!(["zone", "meter"]),
            json!([["meter", "eq", "keep"], ["meter", "eq", "drop"]]),
        ),
        (
            json!(["zone", "meter"]),
            json!([["meter", "in", ["keep", "drop"]]]),
        ),
    ] {
        let mut q = json!({"table":"points","group_by":dims,"start":1,"end":390,
            "origin":5,"interval":17,"explain":true,"use_rollups":false,
            "aggregates":[["avg","watts"],["min","watts"],["count","*"],["sum","watts"]],
            "filters":filters});
        let fast = call(&db, "aggregate", &q).unwrap();
        // Force row decoding without changing the requested numeric states.
        q["aggregates"]
            .as_array_mut()
            .unwrap()
            .push(json!(["count", "meter"]));
        let mut reference = call(&db, "aggregate", &q).unwrap();
        for row in reference["rows"].as_array_mut().unwrap() {
            row.as_array_mut().unwrap().pop();
        }
        assert_eq!(fast["rows"], reference["rows"], "{q}");
        if filters[0][0] == "meter" && filters.as_array().unwrap().len() == 2 {
            assert_eq!(fast["rows"], json!([]));
            let projected = cfg!(feature = "multi-key-scan")
                || cfg!(all(feature = "generic", not(feature = "breaktest")));
            assert_eq!(fast["plan"]["pruned_blocks"].as_u64().unwrap() > 0, projected);
        }
    }
}

#[test]
fn raw_numeric_and_histogram_scans_respect_deletions_and_null_keys() {
    let dir = Temp::new("masked-projections");
    let db = dir.db(false);
    let mut schema = grouped_profile("float64");
    schema.as_object_mut().unwrap().remove("grouped_rollups");
    schema.as_object_mut().unwrap().remove("aggregate_rollups");
    schema["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &schema).unwrap();
    append(
        &db,
        json!([
            [1, 0.25, null, "stay", "a", true, 1],
            [2, 0.5, null, "drop", "a", true, 1],
            [3, 0.75, null, "stay", "b", true, null],
            [4, 1.0, null, "stay", "b", true, 3],
            [5, 1.5, null, "drop", "c", true, 4]
        ]),
    );
    flush(&db);
    let removed = confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"filters":[["meter","eq","drop"]]}),
    );
    assert_eq!(removed["total"], 2);
    let mut q = json!({"table":"points","group_by":["id"],"start":0,"end":10,
        "interval":10,"use_rollups":false,"aggregates":[["count","id"]]});
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, null, 0], [0, 1, 1], [0, 3, 1]])
    );
    q["aggregates"] = json!([["count", "*"]]);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, null, 1], [0, 1, 1], [0, 3, 1]])
    );
    q["aggregates"] = json!([["sum", "watts"], ["sum", "id"], ["count", "*"]]);
    q["group_by"] = json!(["zone"]);
    q["filters"] = json!([["watts", "gte", 0.25], ["meter", "regex", "^(drop|stay)$"]]);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, "a", 0.25, 1, 1], [0, "b", 1.75, 3, 2]])
    );
    // Both deleted rows satisfy the fixed boolean dimension.
    q["group_by"] = json!(["ok", "zone"]);
    q["filters"] = json!([["ok", "eq", true]]);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, true, "a", 0.25, 1, 1], [0, true, "b", 1.75, 3, 2]])
    );
}

#[test]
fn raw_integer_total_merges_overlapping_blocks_masks_and_pending_rows() {
    let dir = Temp::new("integer-total");
    let db = dir.db(false);
    let schema = json!({
        "version":1,"lifecycle":"continuous",
        "tables":{"points":[["time","timestamp_s",false],["x","int64",false],
            ["y","int32",true],["meter","text",false],["f","float64",false]]},
        "settings":{"flush_ms":60000,"flush_bytes":8388608,"flush_rows":50000,"max_block_rows":16}
    });
    call(&db, "create", &schema).unwrap();
    // Two overlapping runs with irregular timestamps and negative values.
    let mut input = Vec::new();
    for pass in 0..2 {
        let mut rows = Vec::new();
        for i in 0..2048_i64 {
            let time = 7 + 3 * i + i % 2;
            let x = i - 1000 + pass;
            let y = (i % 3 != 0).then_some(-i);
            let drop = i % 29 == 0;
            let f = [1e20, -1e20, 0.125, 0.25][i as usize % 4];
            rows.push(json!([time, x, y, if drop { "drop" } else { "keep" }, f]));
            if !drop {
                input.push((time, x, y));
            }
        }
        append(&db, Value::Array(rows));
        flush(&db);
    }
    let mut q = json!({"table":"points","origin":7,"start":7,"end":7007,
        "interval":7000,"use_rollups":false,"explain":true,
        "aggregates":[["count","x"],["sum","x"],["count","y"],["sum","y"],["count","*"]]});
    let all = call(&db, "aggregate", &q).unwrap();
    assert_eq!(all["plan"]["raw_blocks"], 256);
    assert_eq!(all["rows"][0][1], 4096);
    assert_eq!(all["rows"][0][2], 98304);
    assert_eq!(all["columns"][1], "count_x");
    confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"filters":[["meter","eq","drop"]]}),
    );
    append(&db, json!([[37, -5, null, "keep", 0.5]]));
    input.push((37, -5, None));
    for (a, b, w) in [
        (7, 7007, 7000),
        (11, 6115, 7000),
        (11, 6115, 117),
        (10, 11, 7000),
    ] {
        q["start"] = json!(a);
        q["end"] = json!(b);
        q["interval"] = json!(w);
        let mut expected = std::collections::BTreeMap::new();
        for &(t, x, y) in &input {
            if !(a..b).contains(&t) {
                continue;
            }
            let key = 7 + (t - 7) / w * w;
            let e = expected.entry(key).or_insert((0, 0, 0, 0));
            e.0 += 1;
            e.1 += x;
            if let Some(y) = y {
                e.2 += 1;
                e.3 += y;
            }
        }
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(t, (n, x, m, y))| json!([t, n, x, m, (m > 0).then_some(y), n]))
            .collect();
        assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], json!(expected));
    }
    q["start"] = json!(7);
    q["end"] = json!(7007);
    q["aggregates"] = json!([["sum", "f"], ["count", "x"]]);
    let floats = call(&db, "aggregate", &q).unwrap();
    assert_eq!(floats["plan"]["scan_workers"], 1);
    q["aggregates"] = json!([["first", "x"], ["last", "x"]]);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[7, -999, 1048]])
    );
}

#[test]
fn selective_grouped_summaries_match_raw_for_visible_and_hidden_filters() {
    let dir = Temp::new("grouped-selective");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("int64")).unwrap();
    for i in 0..4 {
        append(
            &db,
            json!([
                [3 + i, 4, 0, "a", null, true, 1],
                [4 + i, 6, 1, "b", "hall", false, 2],
                [5 + i, 8, 1, "a", "hall", true, 3]
            ]),
        );
        flush(&db);
    }
    let base = json!({"table":"points","start":3,"end":23,"interval":20,"origin":3,
        "aggregates":[["count","*"],["sum","watts"]]});
    for filters in [
        json!([["meter", "eq", "a"], ["zone", "is_null"]]),
        json!([["zone", "eq", "hall"], ["meter", "eq", "a"]]),
        json!([["meter", "eq", "a"], ["meter", "eq", "b"]]),
        json!([["zone", "starts_with", "h"], ["id", "gt", 1]]),
        json!([["meter", "eq", "absent"]]),
    ] {
        for dims in [json!(null), json!(["meter"]), json!(["zone", "meter"])] {
            let mut query = base.clone();
            query["filters"] = filters.clone();
            if !dims.is_null() {
                query["group_by"] = dims;
            }
            compare(&db, &query, Some(20));
        }
    }
}

#[test]
fn sparse_replay_scans_only_split_hours_and_restores_fixed_keys() {
    let dir = Temp::new("sparse-hours");
    let db = dir.db(false);
    let mut spec = grouped_profile("float64");
    spec["settings"]["max_block_rows"] = json!(2);
    call(&db, "create", &spec).unwrap();
    // Alternate clean and split buckets. The two samples in each late
    // fragment must be added individually after the large earlier value.
    let mut original = vec![];
    let mut late = vec![];
    for i in 0..140 {
        let t = 3 + 20 * i;
        original.push(json!([t, 1e20, 1, "x", "north", true, 7]));
        original.push(json!([t, 4.0, 1, "other", null, false, 8]));
        if i % 2 == 0 {
            late.push(json!([t + 1, -1e20, 1, "x", "north", true, 7]));
            late.push(json!([t + 2, 1.0, 1, "x", "north", true, 7]));
        }
    }
    append(&db, json!(original));
    flush(&db);
    append(&db, json!(late));
    flush(&db);
    let mut q = json!({"table":"points","group_by":["zone","meter","id"],"start":3,
        "end":2803,"interval":20,"origin":3,"explain":true,
        "aggregates":[["avg","watts"],["sum","watts"],["count","*"]],
        "filters":[["meter","eq","x"],["id","eq",7],["zone","eq","north"]]});
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(
        result["rows"][0],
        json!([3, "north", "x", 7, 1. / 3., 1., 3])
    );
    assert_eq!(result["plan"]["replayed_buckets"], 70);
    assert_eq!(result["plan"]["full_raw_fallback"], false);
    q["use_rollups"] = json!(false);
    let raw = call(&db, "aggregate", &q).unwrap();
    assert!(result["plan"]["raw_blocks"].as_u64() < raw["plan"]["raw_blocks"].as_u64());
    assert_eq!(result["rows"].to_string(), raw["rows"].to_string());
    // Exercise two genuinely variable keys, nonaligned edges and nulls.
    q["filters"] = json!([["meter", "ne", "absent"]]);
    q["start"] = json!(4);
    q["end"] = json!(2798);
    q["group_by"] = json!(["zone", "meter"]);
    let fast = call(&db, "aggregate", &q).unwrap();
    q["aggregates"]
        .as_array_mut()
        .unwrap()
        .push(json!(["count", "meter"]));
    let mut generic = call(&db, "aggregate", &q).unwrap();
    for row in generic["rows"].as_array_mut().unwrap() {
        row.as_array_mut().unwrap().pop();
    }
    assert_eq!(fast["rows"].to_string(), generic["rows"].to_string());
}

#[test]
fn grouped_float_consolidation_preserves_order_across_blocks_and_flushes() {
    let dir = Temp::new("grouped-continuation");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("float64")).unwrap();
    append(
        &db,
        json!([
            [3, 1e20, 0, "a", "Z", true, 1],
            [3, 7., 0, "b", "Z", true, 1],
            [4, -1e20, 0, "a", "Z", true, 1],
            [5, 1., 0, "a", "Z", true, 1],
            [6, 9007199254740992.0, 0, "c", "Z", true, 1]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([[7, 1., 0, "c", "Z", true, 1], [8, 1., 0, "c", "Z", true, 1]]),
    );
    flush(&db);
    drop(db);
    let db = dir.db(true);
    let mut q = json!({"table":"points","group_by":["meter","zone","ok","id"],
        "start":3,"end":23,"interval":20,"origin":3,"explain":true,
        "aggregates":[["sum","watts"],["avg","watts"]]});
    let rows = compare(&db, &q, Some(20));
    assert_eq!(rows[0][5], 1.);
    assert_eq!(rows[2][5], 9007199254740992.0);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["plan"]["raw_blocks"], 0);
    // Projected tuples can interleave and cannot use constant continuation.
    q["group_by"] = json!(["zone"]);
    compare(&db, &q, None);
}

#[test]
fn historical_grouped_consolidation_keeps_exact_order_and_other_levels() {
    let dir = Temp::new("historical-grouped");
    let db = dir.db(false);
    let mut spec = grouped_profile("float64");
    spec["settings"]["partition"] = json!("month");
    spec["grouped_rollups"]["points"]["origin"] = json!(0);
    call(&db, "create", &spec).unwrap();
    let feb = 31 * 86400;
    append(
        &db,
        json!([
            [1, 1e20, 0, "a", null, true, 1],
            [2, null, 0, "a", null, true, 1],
            [86402, -0., 0, "b", "", false, 2],
            [feb, 5., 0, "a", null, true, 1]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [4, -1e20, 0, "a", null, true, 1],
            [3, 1., 0, "a", null, true, 1],
            [86401, 2., 0, "b", "", false, 2]
        ]),
    );
    flush(&db);
    let mut q = json!({"table":"points","group_by":["meter","zone","id","ok"],
        "start":0,"end":feb+20,"interval":20,"explain":true,
        "aggregates":[["count","*"],["count","watts"],["avg","watts"],["sum","watts"],
            ["min","watts"],["max","watts"],["delta","watts"],["rate","watts"],
            ["first","watts"],["last","watts"]]});
    let before = call(&db, "aggregate", &q).unwrap();
    assert!(before["plan"]["raw_blocks"].as_u64().unwrap() > 0);
    let req = json!({"confirm":true,"consolidate_grouped":{"table":"points","interval":20,"period":197001}});
    for invalid in [
        json!({"confirm":false,"consolidate_grouped":req["consolidate_grouped"]}),
        json!({"confirm":true,"consolidate_grouped":{"table":"points","interval":19,"period":197001}}),
        json!({"confirm":true,"consolidate_grouped":{"table":"points","interval":20,"period":197003}}),
        json!({"confirm":true,"adaptive":true,"consolidate_grouped":req["consolidate_grouped"]}),
    ] {
        assert!(call(&db, "compact", &invalid).is_err());
    }
    let report = call(&db, "compact", &req).unwrap();
    assert_eq!(report["raw_rows"], 6);
    assert_eq!(report["summary_rows"], 2);
    drop(db);
    let db = dir.db(false);
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(result["plan"]["raw_blocks"], 0);
    assert_eq!(result["rows"].to_string(), before["rows"].to_string());
    assert_eq!(compare(&db, &q, Some(20))[0][5], 4);
    q["interval"] = json!(10);
    compare(&db, &q, Some(10));
    q["interval"] = json!(20);
    append(
        &db,
        json!([
            [8, 7., 0, "a", null, true, 1],
            [7, 2., 0, "a", null, true, 1]
        ]),
    );
    flush(&db);
    let expected = compare(&db, &q, Some(20));
    call(&db, "compact", &req).unwrap();
    assert_eq!(compare(&db, &q, Some(20)), expected);
    drop(db);
    let db = dir.db(false);
    call(
        &db,
        "compact",
        &json!({"purge_retired":true,"readers_stopped":true}),
    )
    .unwrap();
    drop(db);
    assert_eq!(compare(&dir.db(true), &q, Some(20)), expected);
}

#[test]
fn historical_rebuild_rejects_retained_history_after_mask_compaction() {
    let dir = Temp::new("historical-retained");
    let db = dir.db(false);
    let mut spec = grouped_profile("float64");
    spec["settings"]["partition"] = json!("month");
    spec["grouped_rollups"]["points"]["origin"] = json!(0);
    spec.as_object_mut().unwrap().remove("aggregate_rollups");
    call(&db, "create", &spec).unwrap();
    for time in [2, 86402] {
        append(&db, json!([[time, 1.25, 0, "a", null, true, 1]]));
        flush(&db);
    }
    let q = json!({"table":"points","group_by":["meter"],"start":0,"end":86420,"interval":20,
        "aggregates":[["avg","watts"],["count","*"]]});
    let expected = call(&db, "aggregate", &q).unwrap();
    confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"mode":"raw_only","end":20}),
    );
    let req = json!({"confirm":true,"consolidate_grouped":{"table":"points","interval":20,"period":197001}});
    for pass in 0..2 {
        if pass == 1 {
            call(&db, "compact", &json!({"confirm":true})).unwrap();
        }
        let status = call(&db, "status", &json!({})).unwrap();
        assert!(call(&db, "compact", &req).unwrap_err().starts_with("409"));
        assert_eq!(
            call(&db, "status", &json!({})).unwrap()["generations"],
            status["generations"]
        );
        assert_eq!(call(&db, "aggregate", &q).unwrap(), expected);
    }
}

#[test]
fn historical_rebuild_staging_failure_leaves_previous_catalog_readable() {
    let dir = Temp::new("historical-fail");
    let mut spec = grouped_profile("float64");
    spec["settings"]["partition"] = json!("month");
    spec["grouped_rollups"]["points"]["origin"] = json!(0);
    let db = dir.db(false);
    call(&db, "create", &spec).unwrap();
    for x in [1.25, 2.5] {
        append(&db, json!([[2, x, 0, "a", null, true, 1]]));
        flush(&db);
    }
    let req = json!({"confirm":true,"consolidate_grouped":{"table":"points","interval":20,"period":197001}});
    let q = json!({"table":"points","group_by":["meter"],"start":0,"end":20,"interval":20,
        "aggregates":[["sum","watts"],["count","*"]]});
    let expected = call(&db, "aggregate", &q).unwrap();
    let root = dir.0.join(".datasets/dataset-test");
    let pending = root.join(".catalog.pending");
    let old = fs::read(root.join("catalog.bt")).unwrap();
    fs::create_dir(&pending).unwrap();
    assert!(call(&db, "compact", &req).is_err());
    assert_eq!(fs::read(root.join("catalog.bt")).unwrap(), old);
    assert_eq!(call(&db, "aggregate", &q).unwrap(), expected);
    fs::remove_dir(&pending).unwrap();
    drop(db);
    let replacements = || {
        fs::read_dir(&root)
            .unwrap()
            .filter(|f| {
                let name = f.as_ref().unwrap().file_name();
                name.to_string_lossy().starts_with("new-")
            })
            .count()
    };
    assert_eq!(replacements(), 1);
    let db = dir.db(false);
    assert_eq!(call(&db, "aggregate", &q).unwrap(), expected);
    // Opening the dataset reclaims the unpublished shard, never a published one.
    assert_eq!(replacements(), 0);
    call(&db, "compact", &req).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), expected);
    drop(db);
    assert_eq!(call(&dir.db(false), "aggregate", &q).unwrap(), expected);
    assert_eq!(replacements(), 1);
}

#[test]
fn endpoints_preserve_raw_ties_nulls_and_projected_groups() {
    let dir = Temp::new("endpoint-ties");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("uint64")).unwrap();
    let big = u64::MAX;
    append(
        &db,
        json!([
            [12, 7, 10, "a", "z", true, 1],
            [4, big, -5, "a", "z", true, 1],
            [4, 2, 1, "a", "b", true, 1],
            [3, null, null, "a", "b", true, 1],
            [23, null, null, "a", "b", true, 1]
        ]),
    );
    flush(&db);
    append(
        &db,
        json!([
            [4, 3, null, "a", "z", true, 1],
            [12, 8, 2, "a", "z", true, 1]
        ]),
    );
    flush(&db);
    let mut q = json!({"table":"points","start":3,"end":43,"interval":20,"origin":3,"explain":true,
        "aggregates":[["first","watts"],["last","watts"],["first","other"],["last","other"]]});
    assert_eq!(
        compare(&db, &q, Some(20)),
        json!([[3, big, 8, -5, 2], [23, null, null, null, null]])
    );
    q["aggregates"] = json!([["first", "watts"], ["last", "watts"], ["count", "*"]]);
    q["group_by"] = json!(["meter", "zone", "ok", "id"]);
    compare(&db, &q, Some(20));
    assert_eq!(call(&db, "aggregate", &q).unwrap()["plan"]["raw_blocks"], 0);
    q["group_by"] = json!(["meter"]);
    assert_eq!(
        compare(&db, &q, Some(20)),
        json!([[3, "a", big, 8, 6], [23, "a", null, null, 1]])
    );
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["plan"]["replayed_buckets"],
        1
    );
    append(&db, json!([[12, 9, null, "a", "b", true, 1]]));
    q["start"] = json!(4);
    assert_eq!(compare(&db, &q, Some(20))[0][3], 9);
    q["aggregates"] = json!([["first", "time"], ["last", "time"]]);
    compare(&db, &q, None);
}

#[test]
fn legacy_endpoint_replay_and_independent_checksum() {
    use sha2::{Digest, Sha256};
    let dir = Temp::new("legacy-endpoints");
    let db = dir.db(false);
    call(&db, "create", &profile("float64")).unwrap();
    append(&db, json!([[5, -0., null, "a"], [9, 0., null, "a"]]));
    flush(&db);
    drop(db);
    let root = dir.0.join(".datasets/dataset-test");
    let catalog = root.join("catalog.bt");
    let mut bytes = fs::read(&catalog).unwrap();
    assert_eq!(&bytes[..8], b"BTCONT01");
    let mut index: Value = serde_json::from_slice(&bytes[40..]).unwrap();
    let part = &mut index["partitions"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap()[0];
    let node = &mut part["trees"]["@points/20"][0];
    let at = (node["at"].as_u64().unwrap() + node["len"].as_u64().unwrap()) as usize;
    let q = json!({"table":"points","start":3,"end":23,"interval":20,"origin":3,
        "aggregates":[["first","watts"],["last","watts"]]});
    assert_eq!(
        compare(&dir.db(true), &q, Some(20)).to_string(),
        "[[3,-0.0,0.0]]"
    );
    let path = fs::read_dir(root)
        .unwrap()
        .map(|f| f.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let mut data = fs::read(&path).unwrap();
    data[at] ^= 1;
    fs::write(path, data).unwrap();
    let db = dir.db(true);
    assert!(call(&db, "aggregate", &q).unwrap_err().contains("checksum"));
    let mut avg = q.clone();
    avg["aggregates"] = json!([["avg", "watts"]]);
    compare(&db, &avg, Some(20));
    drop(db);
    node.as_object_mut().unwrap().remove("endpoints").unwrap();
    let json = serde_json::to_vec(&index).unwrap();
    bytes.truncate(8);
    bytes.extend(Sha256::digest(&json));
    bytes.extend(json);
    fs::write(catalog, bytes).unwrap();
    assert_eq!(
        compare(&dir.db(true), &q, None).to_string(),
        "[[3,-0.0,0.0]]"
    );
}

#[test]
fn filtered_endpoints_preserve_fixed_dimensions_and_hidden_predicates() {
    let dir = Temp::new("filtered-endpoints");
    let db = dir.db(false);
    call(&db, "create", &grouped_profile("int32")).unwrap();
    append(
        &db,
        json!([
            [3, 900, null, "other", "x", true, 1],
            [4, null, null, "a", "x", true, 1],
            [5, -4, null, "a", "x", true, 1],
            [6, 12, null, "a", null, true, 1],
            [7, 90, null, "a", "x", false, 1],
            [8, 0, null, "a", "x", true, 1],
            [9, 901, null, "a", "x", true, 2]
        ]),
    );
    flush(&db);
    let mut q = json!({"table":"points","start":3,"end":23,"interval":20,"origin":3,
        "group_by":["zone","meter"],"explain":true,
        "filters":[["meter","in",["a"]],["ok","eq",true],["id","eq",1]],
        "aggregates":[["first","watts"],["last","watts"],["count","*"]]});
    assert_eq!(
        compare(&db, &q, Some(20)),
        json!([[3, null, "a", 12, 12, 1], [3, "x", "a", -4, 0, 3]])
    );
    assert_eq!(call(&db, "aggregate", &q).unwrap()["plan"]["raw_blocks"], 0);
    append(&db, json!([[10, 7, null, "a", "x", true, 1]]));
    q["group_by"] = json!(["meter", "zone"]);
    assert_eq!(
        compare(&db, &q, Some(20)),
        json!([[3, "a", null, 12, 12, 1], [3, "a", "x", -4, 7, 4]])
    );
}

#[test]
fn integer_block_stats_mix_legacy_pending_clipped_and_deleted_rows() {
    // Each process caches both writer flags on first use.
    const CASE: &str = "BT_TEST_METADATA_CASE";
    let Ok(case) = std::env::var(CASE) else {
        for flags in ["default", "01", "10", "00", "11"] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            for (i, name) in ["BREAKTEST_DB_COLUMN_INTEGRITY", "BREAKTEST_DB_BLOCK_STATS"]
                .iter()
                .enumerate()
            {
                if flags == "default" {
                    child.env_remove(name);
                } else {
                    child.env(name, &flags[i..i + 1]);
                }
            }
            assert!(
                child.env(CASE, flags)
                    .args(["--exact", "integer_block_stats_mix_legacy_pending_clipped_and_deleted_rows"])
                    .status().unwrap().success(),
                "metadata settings {flags}"
            );
        }
        return;
    };
    let headers = !case.starts_with('0');
    let stats = !case.ends_with('0');
    let dir = Temp::new("integer-stats");
    let db = dir.db(false);
    let mut spec = profile("int64");
    spec.as_object_mut().unwrap().remove("aggregate_rollups");
    spec["settings"] = json!({"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,
        "max_block_rows":512, "partition":"year"});
    call(&db, "create", &spec).unwrap();
    // Two indexed blocks and a short final block without statistics.
    let rows = (0..1025)
        .map(|i| json!([i, i - 600, (i != 1).then_some(i), "a"]))
        .collect();
    append(&db, Value::Array(rows));
    flush(&db);
    drop(db);
    let bytes = fs::read(dir.0.join(".datasets/dataset-test/catalog.bt")).unwrap();
    let index: Value = serde_json::from_slice(&bytes[40..]).unwrap();
    let parts = index["partitions"].as_object().unwrap().values().next().unwrap();
    let leaf = &parts[0]["trees"]["points/0"][0];
    assert!(leaf["digest"].is_string());
    assert_eq!(leaf["h"].is_string(), headers);
    assert_eq!(leaf["s"].is_string(), stats);
    let db = dir.db(false);
    let compare = |mut q: Value, hits: u64| {
        let fast = call(&db, "aggregate", &q).unwrap();
        assert_eq!(fast["plan"]["stats_blocks"], if stats { hits } else { 0 }, "{fast}");
        q["use_block_stats"] = json!(false);
        let full = call(&db, "aggregate", &q).unwrap();
        assert_eq!(full["plan"]["stats_blocks"], 0);
        assert_eq!(full["rows"], fast["rows"]);
        fast["rows"].clone()
    };
    let mut q = json!({"table":"points","explain":true,"use_rollups":false,
        "start":0,"end":2000,"interval":2000,
        "aggregates":[["count","*"],["count","watts"],["sum","watts"]]});
    assert_eq!(compare(q.clone(), 2)[0][1], 1025);
    // Filters and conditional aggregates must never use whole-block totals.
    let mut filtered = q.clone();
    filtered["filters"] = json!([["watts", "gt", 0]]);
    assert_eq!(compare(filtered, 0), json!([[0, 424, 424, 90100]]));
    let mut conditional = q.clone();
    conditional["aggregates"] = json!([["count_if", "*", ["watts", "gt", 0]]]);
    assert_eq!(compare(conditional, 0), json!([[0, 424]]));
    append(&db, json!([[1100, 7, 42, "a"]]));
    assert_eq!(compare(q.clone(), 2)[0][1], 1026);
    q["start"] = json!(7);
    compare(q.clone(), 1);
    q["start"] = json!(0);
    q["aggregates"] = json!([["sum", "other"], ["count", "other"]]);
    assert_eq!(compare(q.clone(), 1), json!([[0, 524841, 1025]]));
    q["aggregates"] = json!([["min", "watts"]]);
    compare(q.clone(), 0);
    flush(&db);
    confirmed(
        &db,
        json!({"dry_run":true,"tables":["points"],"start":10,"end":11}),
    );
    q["aggregates"] = json!([["count", "*"], ["sum", "watts"]]);
    assert_eq!(compare(q, 1)[0][1], 1025);
    // Force several complete index pages plus loose leaves with clipped
    // endpoints. Every lane must count its selected children exactly once.
    let rows = (0..(512 * 81)).map(|i| json!([3000+i, i, 0, "b"])).collect();
    append(&db, Value::Array(rows));
    flush(&db);
    let span = json!({"table":"points","explain":true,"use_rollups":false,
        "start":3001,"end":3000+512*81-1,"interval":100000,
        "aggregates":[["count","*"],["sum","watts"]]});
    let n = 512i64 * 81 - 2;
    assert_eq!(compare(span, 79), json!([[0, n, n*(n+1)/2]]));
}


#[test]
fn aligned_flush_repeated_cuts_late_rows_and_timer() {
    let dir = Temp::new("aligned-late-timer");
    let db = dir.db(false);
    let mut profile = grouped_profile("float64");
    profile["settings"]["align_rollups"] = json!(true);
    profile["settings"]["flush_rows"] = json!(4);
    profile["settings"]["flush_ms"] = json!(700);
    call(&db, "create", &profile).unwrap();
    let wait = |n: usize| {
        for _ in 0..300 {
            if call(&db, "status", &json!({})).unwrap()["pending_rows"] == n {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("pending row count did not reach {n}")
    };
    let add = |times: &[i64]| {
        let rows: Vec<_> = times
            .iter()
            .map(|t| json!([t, 0.1, null, "meter", null, true, 1]))
            .collect();
        append(&db, json!(rows));
    };
    add(&[3, 4, 5, 23]);
    wait(1);
    add(&[24, 43, 44]);
    wait(2);
    // The last bucket is interleaved with older data. Preserve append order.
    add(&[7, 45]);
    wait(0);
    add(&[46]);
    wait(0);
    let q = json!({"table":"points","group_by":["meter"],"start":3,"end":63,
        "origin":3,"interval":20,"aggregates":[["avg","watts"],["count","*"]]});
    let rows = compare(&db, &q, Some(20));
    assert_eq!(rows[0][3], 4);
    assert_eq!(rows[1][3], 2);
    assert_eq!(rows[2][3], 4);
}
