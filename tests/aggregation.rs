//! Exercise aggregation through the same dataset routes as an HTTP client.
use breaktest_db::Embedded;
use serde_json::{Value, json};
use std::{fs, path::PathBuf};

struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("aggregate-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn db(&self, readonly: bool) -> Embedded {
        Embedded::open(&self.0, "admin".repeat(12), readonly).unwrap()
    }

    fn dataset(&self) -> PathBuf {
        self.0.join(".datasets/dataset-test")
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn profile(lifecycle: &str) -> Value {
    json!({
        "version":1, "lifecycle":lifecycle,
        "tables":{"points":[["time","timestamp_s",false],["watts","int64",true],["state","text",true]]},
        "settings":{"flush_ms":60000,"flush_bytes":8388608,"flush_rows":200000,"max_block_rows":2}
    })
}

fn call(db: &Embedded, op: &str, body: &Value) -> Result<Value, String> {
    db.admin(&format!("/datasets/test/{op}"), body)
}

fn append(db: &Embedded, rows: Value) {
    call(db, "append", &json!({"table":"points","rows":rows})).unwrap();
}

#[test]
fn live_and_sealed_buckets_respect_partial_edges_nulls_and_ties() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(mode);
        let db = dir.db(false);
        call(&db, "create", &profile(mode)).unwrap();
        let q = json!({
            "table":"points","start":6,"end":49,"interval":10,"origin":3,
            "aggregates":[["avg","watts"],["sum","watts"],["min","watts"],["max","watts"],
                ["count","watts"],["count","*"],["first","state"],["last","state"]]
        });
        assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], json!([]));
        append(
            &db,
            json!([
                [5, 900, "excluded"],
                [12, 2, "old"],
                [13, null, null],
                [12, 3, "tying"],
                [45, -1, "end"],
                [49, 900, "excluded"]
            ]),
        );
        let initial = call(&db, "aggregate", &q).unwrap();
        assert_eq!(
            initial["rows"],
            json!([
                [3, 2.5, 5, 2, 3, 2, 2, "old", "tying"],
                [13, null, null, null, null, 0, 1, null, null],
                [43, -1.0, -1, -1, -1, 1, 1, "end", "end"]
            ])
        );
        call(&db, "flush", &json!({})).unwrap();
        assert_eq!(call(&db, "aggregate", &q).unwrap(), initial);

        // These arrive out of time order and share a timestamp with persisted samples.
        append(
            &db,
            json!([
                [12, null, "new"],
                [6, 7, "first"],
                [33, 1, "on"],
                [33, 2, "off"],
                [34, 3, null]
            ]),
        );
        let mixed = call(&db, "aggregate", &q).unwrap();
        assert_eq!(
            mixed["columns"],
            json!([
                "time",
                "avg_watts",
                "sum_watts",
                "min_watts",
                "max_watts",
                "count_watts",
                "count_all",
                "first_state",
                "last_state"
            ])
        );
        assert_eq!(
            mixed["rows"],
            json!([
                [3, 4.0, 12, 2, 7, 3, 4, "first", "new"],
                [13, null, null, null, null, 0, 1, null, null],
                [33, 2.0, 6, 1, 3, 3, 3, "on", "off"],
                [43, -1.0, -1, -1, -1, 1, 1, "end", "end"]
            ])
        );
        let op = if mode == "bounded" { "seal" } else { "flush" };
        call(&db, op, &json!({})).unwrap();
        drop(db);
        assert_eq!(call(&dir.db(true), "aggregate", &q).unwrap(), mixed);
    }
}

#[test]
fn upgraded_generations_merge_with_published_and_failed_flush_buffers_once() {
    let dir = Temp::new("upgrade");
    let root = dir.dataset();
    // An unversioned continuous profile without a calendar partition writes generations.
    fs::create_dir_all(&root).unwrap();
    fs::write(
        root.join("profile.json"),
        serde_json::to_vec(&profile("continuous")).unwrap(),
    )
    .unwrap();
    let db = dir.db(false);
    append(&db, json!([[5, 10, "legacy"]]));
    call(&db, "flush", &json!({})).unwrap();
    call(&db, "upgrade", &json!({})).unwrap();
    append(&db, json!([[5, 20, "published"], [6, 30, "tail"]]));
    call(&db, "flush", &json!({})).unwrap();
    append(&db, json!([[6, 40, "retry"]]));
    let q = json!({"table":"points","start":0,"end":7,"interval":7,
        "aggregates":[["avg","watts"],["count","*"],["first","state"],["last","state"]]});
    let expected = json!([[0, 25.0, 4, "legacy", "retry"]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);

    // Keep an unpublished buffer frozen and verify the writer and reader snapshots independently.
    let pending = root.join(".catalog.pending");
    fs::create_dir(&pending).unwrap();
    assert!(call(&db, "flush", &json!({})).is_err());
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    assert_eq!(
        call(&dir.db(true), "aggregate", &q).unwrap()["rows"],
        json!([[0, 20.0, 3, "legacy", "tail"]])
    );
    fs::remove_dir(&pending).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    drop(db);
    assert_eq!(
        call(&dir.db(true), "aggregate", &q).unwrap()["rows"],
        expected
    );
}

#[test]
fn projections_preserve_integer_precision_and_float_types() {
    let dir = Temp::new("numbers");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([
        ["time", "timestamp_ns", false],
        ["watts", "int64", true],
        ["ticks", "uint64", false],
        ["volts", "float32", true],
        ["price", "float64", true],
        ["enabled", "boolean", true]
    ]);
    call(&db, "create", &spec).unwrap();
    // Adjacent integers above 2^53 must remain distinct, including after compression.
    let base = 1_700_000_000_000_000_000_i64;
    let large = 9_007_199_254_740_993_i64;
    append(
        &db,
        json!([
            [base + 1, large, u64::MAX - 1, 15.25, 2.5, true],
            [base + 2, 2, 1, -1.25, 0.5, false],
            [base + 3, null, 0, null, null, null]
        ]),
    );
    let q = json!({"table":"points","start":base,"end":base+4,"interval":4,
        "aggregates":[["last","enabled"],["sum","ticks"],["max","watts"],["sum","watts"],
            ["min","ticks"],["max","ticks"],["avg","volts"],["avg","price"],["count","enabled"]]});
    let expected = json!([[
        base,
        false,
        u64::MAX,
        large,
        large + 2,
        0,
        u64::MAX - 1,
        7.0,
        1.5,
        2
    ]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
}

#[test]
fn first_and_last_preserve_non_numeric_values() {
    let dir = Temp::new("types");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([
        ["time", "timestamp_us", false],
        ["cost", "decimal", true],
        ["event", "uuid_v7", true],
        ["body", "binary", true],
        ["detail", "json", true]
    ]);
    call(&db, "create", &spec).unwrap();
    let event = "017f22e2-79b0-7cc3-98c4-dc0c0c07398f";
    let detail = json!({"samples":[true,null,u64::MAX]});
    append(
        &db,
        json!([
            [0, "-12345678901234567890.500", null, "AAH+/w==", null],
            [1, null, event, null, detail]
        ]),
    );
    let mut q = json!({"table":"points","start":0,"end":2,"interval":2,
        "aggregates":[["last","cost"],["first","event"],["last","body"],["first","detail"]]});
    let expected = json!([[0, "-12345678901234567890.500", event, "AAH+/w==", detail]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    q["aggregates"] = json!([["sum", "cost"]]);
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
}

#[test]
fn aggregation_scans_more_rows_than_a_raw_response_can_return() {
    let dir = Temp::new("large");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] =
        json!([["time", "timestamp_ms", false], ["watts", "float64", false]]);
    spec["settings"]["max_block_rows"] = json!(8192);
    call(&db, "create", &spec).unwrap();
    for start in [0, 50_001] {
        let rows: Vec<_> = (start..start + 50_001).map(|t| [t, t % 2]).collect();
        append(&db, json!(rows));
        call(&db, "flush", &json!({})).unwrap();
    }
    drop(db);
    let q = json!({"table":"points","start":0,"end":100002,"interval":50000,
        "aggregates":[["avg","watts"],["count","*"]]});
    assert_eq!(
        call(&dir.db(true), "aggregate", &q).unwrap()["rows"],
        json!([[0, 0.5, 50000], [50000, 0.5, 50000], [100000, 0.5, 2]])
    );
}

#[test]
fn legacy_microsecond_bounds_convert_exactly_to_table_ticks() {
    let dir = Temp::new("legacy-bounds");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([
            [5, 1, null],
            [6, 2, null],
            [12, 4, null],
            [13, 8, null],
            [16, 16, null]
        ]),
    );
    let q = json!({"table":"points","start_us":6000000,"end_us":16000000,
        "interval_us":10000000,"origin_us":13000000,"aggregates":[["sum","watts"]]});
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[3, 6], [13, 8]])
    );
    for key in ["start", "end", "interval", "origin"] {
        let mut bad = q.clone();
        let legacy = format!("{key}_us");
        let micros = q[&legacy].as_i64().unwrap();
        bad[&legacy] = json!(micros + 1);
        assert!(call(&db, "aggregate", &bad).unwrap_err().starts_with("400"));
        let mut conflicting = q.clone();
        conflicting[key] = json!(micros / 1_000_000);
        assert!(
            call(&db, "aggregate", &conflicting)
                .unwrap_err()
                .starts_with("400")
        );
    }
}

#[test]
fn bad_queries_fail_before_the_scan() {
    let dir = Temp::new("bad");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    let valid =
        json!({"table":"points","start":0,"end":10,"interval":2,"aggregates":[["avg","watts"]]});
    for patch in [
        json!({"table":"missing"}),
        json!({"interval":0}),
        json!({"interval":-1}),
        json!({"start":10}),
        json!({"origin":0.5}),
        json!({"aggregates":[]}),
        json!({"aggregates":[["unknown","watts"]]}),
        json!({"aggregates":[["sum","state"]]}),
        json!({"aggregates":[["sum","*"]]}),
        json!({"aggregates":[["count","unknown"]]}),
        json!({"aggregates":[["avg","watts","alias"]]}),
        json!({"filters":{"state":"on"}}),
    ] {
        let mut bad = valid.clone();
        bad.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let err = call(&db, "aggregate", &bad).unwrap_err();
        assert!(err.starts_with("400"), "{bad} returned {err}");
    }
    let mut missing = valid;
    missing.as_object_mut().unwrap().remove("interval");
    assert!(call(&db, "aggregate", &missing).is_err());
}

#[test]
fn projected_reads_check_the_selected_blocks_and_skip_unrelated_damage() {
    let dir = Temp::new("corrupt");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([[0, 10, "a"], [1, 20, "a"], [2, 30, "b"], [3, 40, "b"]]),
    );
    call(&db, "flush", &json!({})).unwrap();
    drop(db);
    let file = fs::read_dir(dir.dataset())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let mut bytes = fs::read(&file).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(file, bytes).unwrap();
    let db = dir.db(true);
    let mut q =
        json!({"table":"points","start":0,"end":2,"interval":2,"aggregates":[["sum","watts"]]});
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, 30]])
    );
    q["end"] = json!(4);
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("503"));
}

#[test]
fn regular_strides_match_pending_rows_at_non_aligned_boundaries() {
    let dir = Temp::new("stride");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([
        ["time", "timestamp_ms", false],
        ["watts", "float64", true],
        ["meter", "int32", false]
    ]);
    spec["settings"]["max_block_rows"] = json!(257);
    call(&db, "create", &spec).unwrap();
    let data: Vec<_> = (0..1000)
        .map(|i| {
            json!([
                9 + i * 7,
                (i % 5 != 0).then_some((i % 13) as f64 * 0.125),
                i
            ])
        })
        .collect();
    append(&db, json!(data));
    let cases = [
        (0, 100, 1, 0),
        (0, 253, 45, 50),
        (12, 7003, 13, -9),
        (0, 7003, i64::MAX, i64::MIN),
        (1800, 1801, 99, 0),
    ];
    let run = || {
        cases
            .iter()
            .map(|(start, end, interval, origin)| {
                call(&db,"aggregate",&json!({
            "table":"points","start":start,"end":end,"interval":interval,"origin":origin,
            "aggregates":[["count","*"],["count","watts"],["min","watts"],["avg","watts"],
                ["max","watts"],["sum","meter"]]
        })).unwrap()
            })
            .collect::<Vec<_>>()
    };
    let live = run();
    assert_eq!(live[1]["rows"][0], json!([5, 6, 4, 0.125, 0.3125, 0.5, 15]));
    assert_eq!(live[4]["rows"], json!([]));
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(run(), live);
}

#[test]
fn rejects_overflow_ambiguous_names_and_unbounded_output() {
    let dir = Temp::new("limits");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([
        ["time", "timestamp_s", false],
        ["all", "uint64", false],
        ["watts", "float64", false]
    ]);
    spec["settings"]["max_block_rows"] = json!(8192);
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[0, u64::MAX, f64::MAX], [1, 1, f64::MAX]]));
    for aggregates in [
        json!([["sum", "all"]]),
        json!([["sum", "watts"]]),
        json!([["count", "*"], ["count", "all"]]),
        json!([["avg", "watts"], ["avg", "watts"]]),
        json!(vec![["count", "all"]; 65]),
    ] {
        assert!(
            call(
                &db,
                "aggregate",
                &json!({"table":"points","start":0,"end":2,"interval":2,"aggregates":aggregates})
            )
            .unwrap_err()
            .starts_with("400")
        );
    }
    let rows: Vec<_> = (2..50003).map(|t| [t, 1, 1]).collect();
    append(&db, json!(rows));
    let too_many = json!({"table":"points","start":2,"end":50003,"interval":1,
        "aggregates":[["avg","watts"],["first","watts"],["last","watts"],["min","watts"],["max","watts"],
                    ["avg","all"],["first","all"],["last","all"],["min","all"],["max","all"]]});
    assert!(
        call(&db, "aggregate", &too_many)
            .unwrap_err()
            .starts_with("400")
    );
}

#[test]
fn float_continuations_survive_retry_and_require_complete_prefixes() {
    let dir = Temp::new("carry");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("float64");
    spec["aggregate_rollups"] = json!({"points":{"fields":["watts"],"intervals":[10,20]}});
    let q = json!({"table":"points","start":0,"end":20,"interval":10,"explain":true,
       "aggregates":[["sum","watts"],["avg","watts"],["count","watts"],["count","*"]]});
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[0, 1e16, null]]));
    call(&db, "flush", &json!({})).unwrap();
    append(
        &db,
        json!([[1, -1e16, null], [2, 1.0, null], [3, null, null]]),
    );
    let pending = dir.dataset().join(".catalog.pending");
    fs::create_dir(&pending).unwrap();
    assert!(call(&db, "flush", &json!({})).is_err());
    let expected = json!([[0, 1.0, 1.0 / 3., 3, 4]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    fs::remove_dir(&pending).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(result["rows"], expected);
    assert_eq!(result["plan"]["raw_blocks"], 0);
    assert_eq!(result["plan"]["summary_blocks"], 2);
    drop(db);

    let db = dir.db(false);
    assert_eq!(call(&db, "aggregate", &q).unwrap(), result);
    // New samples in a bucket from before this writer started cannot claim
    // the old prefix. A different complete bucket still uses its summary.
    append(
        &db,
        json!([[4, 2.0, null], [5, 4.0, null], [10, 5.0, null]]),
    );
    call(&db, "flush", &json!({})).unwrap();
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(
        result["rows"],
        json!([[0, 7.0, 1.4, 5, 6], [10, 5.0, 5.0, 1, 1]])
    );
    assert_eq!(result["plan"]["replayed_buckets"], 1);
    assert!(result["plan"]["raw_blocks"].as_u64().unwrap() > 0);
}

#[test]
fn legacy_bounded_summary_is_checked_and_never_silently_truncated() {
    let dir = Temp::new("legacy-summary");
    let db = dir.db(false);
    let mut spec = profile("bounded");
    spec["tables"]["points"][1][1] = json!("float64");
    spec["tables"]["points"][2][2] = json!(false);
    spec["rollups"] = json!({"points":{"field":"watts","dimension":"state","intervals":[10]}});
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[0, 1.0, "x"], [1, 2.0, "x"], [15, 3.0, "x"]]));
    call(&db, "seal", &json!({})).unwrap();
    drop(db);
    let q = json!({"table":"points","start":0,"end":20,"interval":10,
                 "aggregates":[["avg","watts"]],"explain":true});
    let db = dir.db(true);
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(result["rows"], json!([[0, 1.5], [10, 3.0]]));
    assert_eq!(result["plan"]["interval"], 10);
    assert_eq!(result["plan"]["summary_blocks"], 1);
    let folder = dir
        .dataset()
        .join("generation-00000000000000000000/agg-points-10");
    let file = fs::read_dir(folder)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    fs::write(file, []).unwrap();
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("503"));
}

#[test]
fn integer_scans_match_pending_rows_across_dictionary_and_bucket_changes() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("int-scan-{mode}"));
        let db = dir.db(false);
        let mut spec = profile(mode);
        spec["settings"]["max_block_rows"] = json!(1024);
        spec["tables"]["points"] = json!([
            ["time", "timestamp_ms", false],
            ["route", "text", true],
            ["a", "int16", true],
            ["b", "int32", false],
            ["c", "int64", false],
            ["d", "uint32", false],
            ["e", "uint64", true],
            ["flag", "int64", false],
            ["latency", "int64", false]
        ]);
        call(&db, "create", &spec).unwrap();
        let rows: Vec<_> = (0..4000i64)
            .map(|i| {
                json!([
                    (i * 193) % 4000,
                    ([None, Some(""), Some("a"), Some("b")][(i % 4) as usize]),
                    (i % 7 != 0).then_some((i % 17) - 8),
                    i32::MIN as i64 + i,
                    if i % 2 == 0 {
                        i64::MAX - i
                    } else {
                        i64::MIN + i
                    },
                    u32::MAX as i64 - i,
                    (i % 5 != 0).then_some(u64::MAX - i as u64),
                    i % 2,
                    (i * 17037) % 49157 - 12000
                ])
            })
            .collect();
        append(&db, Value::Array(rows));
        let mut q = json!({"table":"points","start":17,"end":3901,"origin":89,"interval":277,"use_rollups":false,
          "aggregates":[["count","*"],["count","b"],["count","a"],["avg","a"],["sum","b"],["min","c"],["max","c"],["max","d"],["min","e"],["max","e"],["sum","flag"],["sum","latency"],["avg","latency"]]});
        let plain = call(&db, "aggregate", &q).unwrap();
        q["group_by"] = json!(["route"]);
        let grouped = call(&db, "aggregate", &q).unwrap();
        call(&db, "flush", &json!({})).unwrap();
        assert_eq!(call(&db, "aggregate", &q).unwrap(), grouped);
        q.as_object_mut().unwrap().remove("group_by");
        assert_eq!(call(&db, "aggregate", &q).unwrap(), plain);
    }
}

#[test]
fn integer_histogram_matches_pending_counts_across_snapshot_and_partial_edges() {
    let dir = Temp::new("integer-histogram");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["partition"] = json!("year");
    call(&db, "create", &spec).unwrap();
    let q = json!({
        "table":"points","start":2,"end":10,"interval":20,"group_by":["watts"],
        "aggregates":[["count","*"]],"use_rollups":false
    });
    let rows = json!([
        [1, 5, null], [2, null, null], [3, -1, null], [4, 65535, null],
        [5, 65536, null], [6, i64::MIN, null], [7, i64::MAX, null],
        [8, 65535, null], [9, 0, null], [10, -1, null]
    ]);
    append(&db, rows.clone());
    let expected = call(&db, "aggregate", &q).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), expected);
    append(&db, rows);
    let mut doubled = expected;
    for row in doubled["rows"].as_array_mut().unwrap() {
        row[2] = json!(2 * row[2].as_u64().unwrap());
    }
    assert_eq!(call(&db, "aggregate", &q).unwrap(), doubled);
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), doubled);
}

#[test]
fn integer_histogram_merges_dense_blocks_without_losing_unsigned_keys() {
    let dir = Temp::new("unsigned-histogram");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["partition"] = json!("year");
    spec["tables"]["points"][1] = json!(["watts","uint64",false]);
    call(&db, "create", &spec).unwrap();
    let q = json!({
        "table":"points","start":0,"end":128,"interval":128,"group_by":["watts"],
        "aggregates":[["count","watts"]],"use_rollups":false
    });
    let rows: Vec<_> = (0..128).map(|t| json!([t, ([u64::MAX,0,65535,65536][t % 4]), null])).collect();
    append(&db, Value::Array(rows));
    let expected = call(&db, "aggregate", &q).unwrap();
    assert_eq!(expected["rows"][3], json!([0, u64::MAX, 32]));
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), expected);
}

#[test]
fn parallel_integer_partials_match_pending_rows_with_gaps_and_empty_measures() {
    let dir = Temp::new("parallel-int");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(64);
    spec["tables"]["points"] = json!([
        ["time", "timestamp_s", false],
        ["route", "text", true],
        ["ticks", "int32", false],
        ["reading", "int64", true]
    ]);
    call(&db, "create", &spec).unwrap();
    let rows = (0..4096i64).map(|i| json!([
        i * 7 % 83,
        ([None, Some("a"), Some("b")][(i%3) as usize]),
        if i%2==0 {i32::MIN} else {i32::MAX},
        (i%3==1).then_some((1i64<<54)+i)
    ])).collect();
    append(&db, Value::Array(rows));
    let mut q = json!({"table":"points","start":0,"end":84,"origin":2,"interval":9,"use_rollups":false,
          "aggregates":[["count","*"],["count","reading"],["sum","ticks"],["avg","ticks"],
                        ["min","reading"],["max","reading"]]});
    let plain = call(&db, "aggregate", &q).unwrap();
    q["group_by"] = json!(["route"]);
    let grouped = call(&db, "aggregate", &q).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), grouped);
    q.as_object_mut().unwrap().remove("group_by");
    assert_eq!(call(&db, "aggregate", &q).unwrap(), plain);
}

#[test]
fn raw_selection_and_text_membership_across_flushes() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("raw-selection-{mode}"));
        let db = dir.db(false);
        call(&db, "create", &profile(mode)).unwrap();
        append(&db, json!([[1,90,"a"],[3,100,"a"],[4,99,"b"],[5,98,"c"]]));
        call(&db, "flush", &json!({})).unwrap();
        append(&db, json!([[2,91,"a"],[3,null,"a"],[4,97,"b"],[6,100,"a"]]));
        let mut q = json!({"table":"points","start":1,"end":6,"latest_by":["state"]});
        let check_rows = || {
            let v = call(&db, "query", &q).unwrap();
            assert_eq!(v["rows"], json!([[3,null,"a"],[4,97,"b"],[5,98,"c"]]));
        };
        check_rows();
        call(&db, "flush", &json!({})).unwrap();
        check_rows();
        q = json!({"table":"points","start":1,"end":6,
                   "filters":[["state","eq","a"],["watts","gt",90]]});
        let v = call(&db, "query", &q).unwrap();
        assert_eq!(v["rows"], json!([[2,91,"a"],[3,100,"a"]]));
        q["filters"] = json!([["watts","gt","90"]]);
        assert!(call(&db, "query", &q).is_err());
        q["interval"] = json!(10);
        q["aggregates"] = json!([["count","*"],["max","watts"]]);
        q["filters"] = json!([["state","in",["b","c","b"]]]);
        let v = call(&db, "aggregate", &q).unwrap();
        assert_eq!(v["rows"], json!([[0,3,99]]));
        q["filters"] = json!([["state","in",[]]]);
        assert!(call(&db, "aggregate", &q).is_err());
    }
}

#[test]
fn descending_limit_skips_empty_buckets() {
    let dir = Temp::new("descending");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[33,5,"a"],[1,2,"b"],[19,7,"b"],[31,8,"a"]]));
    let mut q = json!({"table":"points","start":0,"end":100,"interval":10,
                       "aggregates":[["max","watts"]],"order":"desc","limit":2});
    let v = call(&db, "aggregate", &q).unwrap();
    assert_eq!(v["rows"], json!([[30,8],[10,7]]));
    q["limit"] = json!(0);
    assert!(call(&db, "aggregate", &q).is_err());
}

#[test]
fn typed_group_slots_preserve_null_keys_order_and_endpoint_ties() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("typed-slots-{mode}"));
        let db = dir.db(false);
        let mut spec = profile(mode);
        spec["settings"]["max_block_rows"] = json!(64);
        spec["tables"]["points"] = json!([
            ["time", "timestamp_s", false],
            ["v", "float64", true],
            ["n", "int16", true],
            ["label", "text", true],
            ["uid", "uint64", true],
            ["ratio", "float32", true],
            ["tag", "text", true],
            ["ok", "boolean", true]
        ]);
        call(&db, "create", &spec).unwrap();
        let data = (0..1024i64)
            .map(|i| {
                json!([
                    (i * 37) % 120,
                    (i % 7 != 0).then_some((i - 101) as f64 / 4.0),
                    ([None, Some(-32768), Some(0), Some(19)][i as usize % 4]),
                    ([None, Some(""), Some("rack")][i as usize % 3]),
                    ([Some(u64::MAX), Some(0), None][(i / 4) as usize % 3]),
                    (i % 9 != 0).then_some(i as f32 / 8.0),
                    if i % 2 == 0 { "a" } else { "b" },
                    (i % 3 != 0).then_some(i % 2 == 0)
                ])
            })
            .collect();
        append(&db, Value::Array(data));
        let mut probes = vec![];
        for dims in [
            json!(["n"]),
            json!(["label"]),
            json!(["uid", "label", "n"]),
            json!(["label", "tag"]),
            json!(["ok", "label"]),
        ] {
            let base = json!({"table":"points","start":3,"end":118,"interval":17,"origin":23,
                "group_by":dims,"use_rollups":false,
                "aggregates":[["count","*"],["count","n"],["avg","v"],["sum","ratio"],["first","v"],
                    ["last","v"],["last","uid"],["first","n"],["max","n"],["min","uid"]]});
            probes.push(base.clone());
            let mut filtered = base.clone();
            filtered["filters"] = json!([
                ["v", "is_not_null"],
                ["tag", "eq", "b"],
                ["n", "is_not_null"]
            ]);
            probes.push(filtered);
            let mut columnar = base;
            columnar["format"] = json!("columnar");
            probes.push(columnar);
        }
        let read = || {
            probes
                .iter()
                .map(|q| call(&db, "aggregate", q).unwrap())
                .collect::<Vec<_>>()
        };
        let pending = read();
        call(&db, "flush", &json!({})).unwrap();
        for (i, (a, b)) in pending.iter().zip(read()).enumerate() {
            assert_eq!(a, &b, "{} {}", mode, probes[i]);
        }
    }
}

#[test]
fn typed_endpoints_skip_nulls_and_choose_first_and_last_at_equal_times() {
    let dir = Temp::new("endpoint-ties");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1] = json!(["watts", "float64", true]);
    call(&db, "create", &spec).unwrap();
    let q = json!({"table":"points","start":0,"end":10,"interval":10,
        "group_by":["state"],"aggregates":[["first","watts"],["last","watts"],["count","watts"]]});
    for rows in [
        json!([[4, 1, "a"], [3, null, "a"], [4, 2, "a"], [3, null, "b"]]),
        json!([[4, 3, "a"], [5, null, "a"]]),
    ] {
        append(&db, rows);
        call(&db, "flush", &json!({})).unwrap();
    }
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, "a", 1.0, 3.0, 3], [0, "b", null, null, 0]])
    );
    append(&db, json!([[4, 4, "a"]]));
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"][0],
        json!([0, "a", 1.0, 4.0, 4])
    );
}

#[test]
fn grouped_block_bounds_respect_partial_ranges_buckets_and_nulls() {
    let dir = Temp::new("grouped-bounds");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    // Blocks of two rows. Include a constant key, a crossing of the
    // bucket boundary, two null keys and a partially selected block.
    append(
        &db,
        json!([
            [1, 100, "a"],
            [2, 1, "a"],
            [3, 2, "a"],
            [4, 3, "a"],
            [9, 4, "a"],
            [10, 5, "a"],
            [11, 6, null],
            [12, 7, null],
            [13, 8, "a"],
            [14, 100, "a"]
        ]),
    );
    call(&db, "flush", &json!({})).unwrap();
    let mut q = json!({"table":"points","start":2,"end":14,"interval":10,"origin":0,
        "group_by":["state"],"aggregates":[["count","*"],["sum","watts"]]});
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, "a", 4, 10], [10, null, 2, 13], [10, "a", 2, 13]])
    );
    q.as_object_mut().unwrap().remove("group_by");
    q["filters"] = json!([["state", "eq", "a"]]);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, 4, 10], [10, 2, 13]])
    );
}

#[test]
fn cached_bucket_runs_preserve_origin_offsets_ranges_and_disorder() {
    let dir = Temp::new("bucket-runs");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!([
            [23, 9, "a"],
            [3, 1, "a"],
            [13, null, "a"],
            [1, 2, "a"],
            [10, 7, "a"],
            [20, 5, "a"]
        ]),
    );
    let mut checks = vec![];
    for (start, end, interval, origin) in [
        (0, 30, 10, 0),
        (0, 30, 10, 3),
        (0, 30, 10, -7),
        (3, 23, 10, 3),
        (0, 30, 5, 0),
    ] {
        for extra in [
            json!({}),
            json!({"group_by":["state"]}),
            json!({"filters":[["state","not_in",["b","c"]]]}),
        ] {
            let mut query = json!({"table":"points","start":start,"end":end,"interval":interval,"origin":origin,
                "aggregates":[["count","*"],["count","watts"],["avg","watts"],["sum","watts"]]});
            query
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            checks.push((query.clone(), call(&db, "aggregate", &query).unwrap()));
        }
    }
    for (start, end, interval) in [(0, 30, 30), (3, 23, 30), (0, 30, 10)] {
        let q = json!({"table":"points","start":start,"end":end,"interval":interval,
            "aggregates":[["count","*"],["first","time"],["last","time"]]});
        checks.push((q.clone(), call(&db, "aggregate", &q).unwrap()));
    }
    call(&db, "flush", &json!({})).unwrap();
    for _ in 0..2 {
        for (q, expected) in &checks {
            assert_eq!(call(&db, "aggregate", q).unwrap(), *expected, "{q}");
        }
    }
}

#[test]
fn uniform_and_mixed_frames_match_pending_filters_and_group_slots() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("frame-spans-{mode}"));
        let db = dir.db(false);
        let mut spec = profile(mode);
        spec["tables"]["points"] = json!([
            ["time", "timestamp_s", false],
            ["n", "int16", true],
            ["name", "text", true],
            ["v", "float64", true],
            ["uid", "uint64", true]
        ]);
        call(&db, "create", &spec).unwrap();
        // Two rows per block. Include an all-null block, a mixed block,
        // disordered timestamps and a tie across two blocks.
        append(
            &db,
            json!([
                [1, null, null, null, null],
                [2, null, null, null, null],
                [9, -1, "a", 9, u64::MAX],
                [4, -1, "a", 4, u64::MAX],
                [9, -1, "a", 90, 0],
                [8, 3, "b", null, 1],
                [6, 2, null, 6, 2],
                [7, 2, null, 7, 2]
            ]),
        );
        let base = json!({"table":"points","start":0,"end":10,"interval":10,
            "aggregates":[["count","*"],["count","v"],["avg","v"]]});
        let mut checks = vec![];
        for (filters, rows) in [
            (json!([["v", "is_null"]]), json!([[0, 3, 0, null]])),
            (json!([["v", "is_not_null"]]), json!([[0, 5, 5, 23.2]])),
            (
                json!([["n", "not_in", [2, 3, 65535]]]),
                json!([[0, 3, 3, 103.0 / 3.0]]),
            ),
            (json!([["n", "in", [2, 2, 65535]]]), json!([[0, 2, 2, 6.5]])),
            (json!([["uid", "in", [u64::MAX]]]), json!([[0, 2, 2, 6.5]])),
            (
                json!([["uid", "not_in", [-1, 0, 1, 2]]]),
                json!([[0, 2, 2, 6.5]]),
            ),
            (
                json!([["name", "eq", "a"], ["uid", "not_in", [u64::MAX]]]),
                json!([[0, 1, 1, 90.0]]),
            ),
            (json!([["n", "in", [99]]]), json!([])),
        ] {
            let mut q = base.clone();
            q["filters"] = filters;
            assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], rows, "{q}");
            checks.push(q);
        }
        let mut groups = base.clone();
        groups["group_by"] = json!(["name", "n"]);
        groups["aggregates"] = json!([["count", "*"], ["first", "v"], ["last", "v"], ["sum", "n"]]);
        checks.push(groups.clone());
        groups["filters"] = json!([["n", "not_in", [3]], ["uid", "is_not_null"]]);
        assert_eq!(
            call(&db, "aggregate", &groups).unwrap()["rows"],
            json!([[0, null, 2, 2, 6.0, 7.0, 4], [0, "a", -1, 3, 4.0, 90.0, -3]])
        );
        checks.push(groups.clone());
        groups["start"] = json!(5);
        groups["interval"] = json!(3);
        checks.push(groups);
        for (op, start, end) in [("is_null", 6, 8), ("is_not_null", 0, 3)] {
            let mut q = base.clone();
            q["start"] = json!(start);
            q["end"] = json!(end);
            q["filters"] = json!([["v", op]]);
            assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], json!([]));
            checks.push(q);
        }
        let read = |q: &Value| call(&db, "aggregate", q).unwrap();
        let pending: Vec<_> = checks.iter().map(read).collect();
        call(&db, "flush", &json!({})).unwrap();
        for (q, expected) in checks.iter().zip(pending) {
            assert_eq!(read(q), expected, "{mode} {q}");
        }
        for filter in [
            json!(["n", "in", []]),
            json!(["n", "in", [null]]),
            json!(["uid", "not_in", [1.5]]),
            json!(["n", "in", ["1"]]),
            json!(["v", "in", [1]]),
            json!(["n", "in", vec![0; 1025]]),
        ] {
            let mut q = base.clone();
            q["filters"] = json!([filter]);
            assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
        }
    }
}

#[test]
fn numeric_ranges_cover_nulls_boundaries_and_disordered_runs() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("ranges-{mode}"));
        let db = dir.db(false);
        let mut spec = profile(mode);
        spec["settings"]["max_block_rows"] = json!(64);
        spec["tables"]["points"] = json!([
            ["time", "timestamp_s", false],
            ["n", "int16", true],
            ["v", "float64", true],
            ["uid", "uint64", true],
            ["ratio", "float32", true]
        ]);
        call(&db, "create", &spec).unwrap();
        append(
            &db,
            json!([
                [1, -32768, 0.0, u64::MAX, 0.1],
                [11, -1, 10.0, 0, 0.2],
                [3, 0, 20.0, 1, 0.3],
                [11, 1, 21.0, 9007199254740993u64, 0.4],
                [19, 32767, -1.0, 9007199254740992u64, 0.5],
                [21, null, null, null, null]
            ]),
        );
        let query = |filters: Value| {
            json!({"table":"points","start":0,"end":30,"interval":30,
            "aggregates":[["count","*"],["count","v"],["sum","v"],["min","v"],["max","v"]],"filters":filters})
        };
        let mut checks = vec![];
        for (f, expected) in [
            (
                json!([["v", "between", [10, 20]]]),
                json!([[0, 2, 2, 30., 10., 20.]]),
            ),
            (
                json!([["v", "ge", 10], ["v", "le", 20]]),
                json!([[0, 2, 2, 30., 10., 20.]]),
            ),
            (
                json!([["v", "not_between", [10, 20]]]),
                json!([[0, 3, 3, 20., -1., 21.]]),
            ),
            (
                json!([["v", "not_between", [20, 10]]]),
                json!([[0, 5, 5, 50., -1., 21.]]),
            ),
            (json!([["v", "between", [20, 10]]]), json!([])),
            (json!([["v", "gt", 21]]), json!([])),
            (
                json!([["uid", "gt", 9007199254740992u64]]),
                json!([[0, 2, 2, 21., 0., 21.]]),
            ),
            (
                json!([["uid", "gt", -1], ["n", "lt", 0]]),
                json!([[0, 2, 2, 10., 0., 10.]]),
            ),
            (
                json!([["ratio", "between", [0.1, 0.2]]]),
                json!([[0, 2, 2, 10., 0., 10.]]),
            ),
        ] {
            let q = query(f);
            assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected, "{q}");
            checks.push((q, expected));
        }
        let mut daily = query(json!([["v", "ge", 0]]));
        daily["interval"] = json!(10);
        checks.push((
            daily.clone(),
            json!([[0, 2, 2, 20., 0., 20.], [10, 2, 2, 31., 10., 21.]]),
        ));
        daily["start"] = json!(3);
        checks.push((
            daily,
            json!([[0, 1, 1, 20., 20., 20.], [10, 2, 2, 31., 10., 21.]]),
        ));
        let mut signed = query(json!([["n", "lt", 0]]));
        signed["aggregates"] = json!([["count", "*"], ["sum", "n"], ["max", "n"]]);
        checks.push((signed, json!([[0, 2, -32769, -1]])));
        for pass in 0..3 {
            if pass == 1 {
                call(&db, "flush", &json!({})).unwrap();
            }
            for (q, expected) in &checks {
                assert_eq!(
                    &call(&db, "aggregate", q).unwrap()["rows"],
                    expected,
                    "{mode} {pass} {q}"
                );
            }
            let raw =
                json!({"table":"points","start":0,"end":30,"filters":[["uid","ge",u64::MAX]]});
            let rows = call(&db, "query", &raw).unwrap();
            assert_eq!(rows["rows"].as_array().unwrap().len(), 1);
            assert_eq!(rows["rows"][0][3], u64::MAX);
        }
        if mode == "continuous" {
            let mut absent = query(json!([["v", "gt", 1000]]));
            absent["explain"] = json!(true);
            let plan = &call(&db, "aggregate", &absent).unwrap()["plan"];
            assert_eq!(plan["raw_blocks"], 0);
            assert!(plan["numeric_skipped_blocks"].as_u64().unwrap() > 0);
            assert!(plan.get("text_skipped_blocks").is_none());
        }
        for f in [
            json!(["v", "between", [1]]),
            json!(["n", "le", 1.25]),
            json!(["uid", "gt", null]),
            json!(["ratio", "gt", 1e100]),
            json!(["v", "not_between", [2, "3"]]),
        ] {
            let mut q = query(json!([f]));
            assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
            q.as_object_mut().unwrap().remove("interval");
            q.as_object_mut().unwrap().remove("aggregates");
            assert!(call(&db, "query", &q).unwrap_err().starts_with("400"));
        }
    }
}

#[test]
fn shared_reductions_keep_nulls_and_float_order_across_blocks() {
    let dir = Temp::new("shared-numbers");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([
        ["time", "timestamp_s", false], ["v", "float64", true], ["i", "int32", false]
    ]);
    call(&db, "create", &spec).unwrap();
    let query = json!({"table":"points","start":0,"end":20,"interval":10,
        "aggregates":[["count","*"],["count","v"],["sum","v"],["min","v"],["max","v"],
                      ["avg","v"],["sum","i"],["min","i"],["max","i"],["avg","i"]]});
    let read = |db: &Embedded| call(db, "aggregate", &query).unwrap()["rows"].clone();
    append(&db, json!([[0, 1e16, 2000000000], [1, null, 2000000000]]));
    call(&db, "flush", &json!({})).unwrap();
    // Summing the second block separately would lose the 1.0.
    append(&db, json!([[2, -1e16, -1], [3, 1.0, 1], [10, null, 2], [11, null, 4]]));
    let expected = json!([
        [0,4,3,1.0,-1e16,1e16,1.0/3.,4000000000i64,-1,2000000000,1e9],
        [10,2,0,null,null,null,null,6,2,4,3.0]
    ]);
    assert_eq!(read(&db), expected);
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(read(&db), expected);
    drop(db);
    assert_eq!(read(&dir.db(true)), expected);
}

#[test]
fn grouped_float_collisions_and_cross_block_sums_preserve_row_order() {
    let dir = Temp::new("grouped-float");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("float64");
    spec["settings"]["max_block_rows"] = json!(210);
    call(&db, "create", &spec).unwrap();
    let mut rows = vec![];
    for v in [Some(1e16), Some(-1e16), Some(1.0), None] {
        for key in 0..140 {
            rows.push(json!([rows.len(), v, format!("group-{key}")]));
        }
    }
    append(&db, Value::Array(rows));
    let q = json!({
        "table":"points","start":0,"end":1000,"interval":1000,"group_by":["state"],
        "aggregates":[["count","*"],["count","watts"],["sum","watts"],
                      ["min","watts"],["max","watts"],["avg","watts"]]
    });
    let query = |db: &Embedded| call(db, "aggregate", &q).unwrap()["rows"].clone();
    let expected = query(&db);
    assert_eq!(expected.as_array().unwrap().len(), 140);
    for row in expected.as_array().unwrap() {
        assert_eq!(row[2], 4);
        assert_eq!(row[3], 3);
        assert_eq!(row[4], 1.0);
        assert_eq!(row[7], 1.0 / 3.0);
    }
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(query(&db), expected);
    drop(db);
    assert_eq!(query(&dir.db(true)), expected);
}
