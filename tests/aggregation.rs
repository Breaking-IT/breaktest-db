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
    // Block publication before the background worker can see the retry row.
    let pending = root.join(".catalog.pending");
    fs::create_dir(&pending).unwrap();
    append(&db, json!([[6, 40, "retry"]]));
    let q = json!({"table":"points","start":0,"end":7,"interval":7,
        "aggregates":[["avg","watts"],["count","*"],["first","state"],["last","state"]]});
    let expected = json!([[0, 25.0, 4, "legacy", "retry"]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);

    // Keep an unpublished buffer frozen and verify the writer and reader snapshots independently.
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
fn decimal_order_preserves_precision_stable_ties_and_nulls_across_pages() {
    let dir = Temp::new("decimal-order");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([["time", "timestamp_us", false], ["cost", "decimal", true]]);
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!([
            [0, null],
            [1, "10.0"],
            [2, "2.00"],
            [3, "9007199254740992.02"],
            [4, "-1.25"],
            [5, "2.0"],
            [6, "9007199254740992.01"],
            [7, null]
        ]),
    );
    for _ in 0..2 {
        for (dir, expected) in [
            ("asc", [4, 2, 5, 1, 6, 3, 0, 7]),
            ("desc", [3, 6, 1, 2, 5, 4, 0, 7]),
        ] {
            for (page, ids) in expected.chunks(2).enumerate() {
                let q = json!({"table":"points","start":0,"end":8,"columns":["time"],
                    "order_by":["cost",dir],"limit":2,"offset":page*2});
                assert_eq!(
                    call(&db, "query", &q).unwrap()["rows"],
                    json!([[ids[0]], [ids[1]]])
                );
            }
        }
        let q = json!({"table":"points","start":0,"end":8,"order_by":["cost","asc"]});
        assert_eq!(
            call(&db, "query", &q).unwrap()["rows"][1],
            json!([2, "2.00"])
        );
        call(&db, "flush", &json!({})).unwrap();
    }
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
    let latest = json!({"table":"points","start":0,"end":100002,
        "columns":["time"],"order_by":["time","desc"],"limit":3,"offset":1});
    assert_eq!(
        call(&dir.db(true), "query", &latest).unwrap()["rows"],
        json!([[100000], [99999], [99998]])
    );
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
    // The last frame contains state. With projected verification the
    // intact watts column is still readable. Legacy readers check the leaf.
    if std::env::var_os("BREAKTEST_DB_COLUMN_INTEGRITY").is_none_or(|v| v == "1") {
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([[0, 30], [2, 70]])
        );
    } else {
        assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("503"));
    }
    q["group_by"] = json!(["state"]);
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
fn selective_delete_snapshot_and_restart() {
    let dir = Temp::new("deletion");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["durable_writes"] = json!(true);
    spec["settings"]["partition"] = json!("month");
    spec["grouped_rollups"] =
        json!({"points":{"dimensions":["state"],"fields":["watts"],"intervals":[10]}});
    spec["aggregate_rollups"] = json!({"points":{"fields":["watts"],"intervals":[10]}});
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!([
            [0, 1, "tmp-a"],
            [1, 2, "tmp-a"],
            [2, 3, "keep"],
            [3, 4, null],
            [3000000, 5, "tmp-b"]
        ]),
    );
    let q = json!({"table":"points","start":0,"end":10,"interval":10,"aggregates":[["count","*"],["sum","watts"]]});
    let mut g = q.clone();
    g["group_by"] = json!(["state"]);
    g["filters"] = json!([["state", "not_in", ["keep"]], ["state", "ends_with", "-a"]]);
    for bad in [
        json!({"tables":["points"],"dry_run":true}),
        json!({"tables":["points"],"filters":null,"end":10,"dry_run":true}),
        json!({"tables":["points"],"filters":[],"dry_run":true}),
        json!({"tables":["points"],"filters":[["state","not_in",[]]],"dry_run":true}),
        json!({"tables":["points"],"filters":[["state","eq","keep"]],"strat":1,"dry_run":true}),
        json!({"dry_run":false,"confirmation":"guess"}),
    ] {
        assert!(call(&db, "delete", &bad).is_err());
    }
    let names: Vec<_> = (0..1000)
        .map(|i| format!("tmp-{i}"))
        .chain(["tmp-a".to_owned(), "tmp-b".to_owned()])
        .collect();
    let preview = call(
        &db,
        "delete",
        &json!({"tables":["points"],"filters":[["state","in",names]],"start":1,"dry_run":true}),
    )
    .unwrap();
    assert_eq!(preview["total"], 2);
    assert_eq!(preview["partitions"], json!([197001, 197002]));
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, 4, 10]])
    );
    append(&db, json!([[1, 77, "tmp-a"]]));
    call(&db, "flush", &json!({})).unwrap();
    let execute = json!({"dry_run":false,"confirmation":preview["confirmation"]});
    call(&db, "delete", &execute).unwrap();
    let verify = |db: &Embedded| {
        #[cfg(feature="sql")]
        {
            let sql = |sql:&str| call(db,"sql",&json!({"sql":sql})).unwrap()["rows"].clone();
            assert_eq!(sql("SELECT count(*),sum(watts) FROM points"), json!([[4,85]]));
            assert_eq!(sql("SELECT watts FROM points WHERE state = 'tmp-a' ORDER BY time DESC LIMIT 2"), json!([[77],[1]]));
            assert_eq!(sql("SELECT watts FROM points WHERE state = 'tmp-b'"), json!([]));
        }

        assert_eq!(
            call(db, "aggregate", &q).unwrap()["rows"],
            json!([[0, 4, 85]])
        );
        assert_eq!(
            call(db, "aggregate", &g).unwrap()["rows"],
            json!([[0, "tmp-a", 2, 78]])
        );
        assert_eq!(call(db,"query",&json!({"table":"points","start":0,"end":4000000,"filters":[["state","starts_with","tmp-"]],"columns":["watts"]})).unwrap()["rows"],json!([[1],[77]]));
        let raw = call(
            db,
            "query",
            &json!({"table":"points","start":0,"end":4000000}),
        )
        .unwrap();
        assert_eq!(
            raw["rows"],
            json!([
                [0, 1, "tmp-a"],
                [1, 77, "tmp-a"],
                [2, 3, "keep"],
                [3, 4, null]
            ])
        );
        let d = call(
            db,
            "distinct",
            &json!({"table":"points","column":"state","sort":"count","descending":true,"limit":1}),
        )
        .unwrap();
        assert_eq!(
            d["rows"],
            json!([{"value":"tmp-a","count":2,"first_seen":0,"last_seen":1}])
        );
    };
    verify(&db);
    drop(db);
    fs::write(dir.dataset().join(".catalog.pending"), b"interrupted").unwrap();
    let db = dir.db(false);
    assert_eq!(call(&db, "delete", &execute).unwrap()["total"], 2);
    verify(&db);
    call(&db, "compact", &json!({"confirm":true})).unwrap();
    verify(&db);
    call(
        &db,
        "compact",
        &json!({"purge_retired":true,"readers_stopped":true}),
    )
    .unwrap();
    drop(db);
    verify(&dir.db(false));
}

#[test]
fn selective_delete_multitable_failure_retry_and_restore() {
    let dir = Temp::new("deletion-retry");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points_5m"] = spec["tables"]["points"].clone();
    call(&db, "create", &spec).unwrap();
    for table in ["points", "points_5m"] {
        call(
            &db,
            "append",
            &json!({"table":table,"rows":[[0,1,"tmp"],[300,2,"keep"]]}),
        )
        .unwrap();
    }
    let mut request = json!({"tables":["points"],"dry_run":true,"filters":[["state","starts_with","tm"]],"end":300});
    assert!(call(&db, "delete", &request).is_err());
    request["include_rollups"] = json!(true);
    let p = call(&db, "delete", &request).unwrap();
    assert_eq!(p["matched_rows"], json!({"points":1,"points_5m":1}));
    let execute = json!({"dry_run":false,"confirmation":p["confirmation"]});
    let stage = dir.dataset().join(".catalog.pending");
    fs::create_dir(&stage).unwrap();
    assert!(call(&db, "delete", &execute).is_err());
    let query = |db: &Embedded, table: &str| {
        call(db, "query", &json!({"table":table,"start":0,"end":600})).unwrap()["rows"].clone()
    };
    for table in ["points", "points_5m"] {
        assert_eq!(query(&db, table).as_array().unwrap().len(), 2)
    }
    fs::remove_dir(stage).unwrap();
    call(&db, "delete", &execute).unwrap();
    append(&db, json!([[0, 3, "tmp"]]));
    let q = json!({"table":"points","column":"watts","filters":[["watts","in",[1,3]]]});
    assert_eq!(
        call(&db, "distinct", &q).unwrap()["rows"],
        json!([{"value":3,"count":1,"first_seen":0,"last_seen":0}])
    );
    drop(db);
    let copy = Temp::new("restored");
    fs::create_dir_all(copy.dataset()).unwrap();
    for file in fs::read_dir(dir.dataset()).unwrap() {
        let file = file.unwrap();
        if file.file_type().unwrap().is_file() {
            fs::copy(file.path(), copy.dataset().join(file.file_name())).unwrap();
        }
    }
    let restored = copy.db(true);
    assert_eq!(query(&restored, "points_5m"), json!([[300, 2, "keep"]]));
    assert_eq!(
        query(&restored, "points"),
        json!([[0, 3, "tmp"], [300, 2, "keep"]])
    );
}

#[test]
fn dead_leaf_is_never_read_even_during_adaptive_reclamation() {
    use std::io::{Seek, SeekFrom, Write};
    let dir = Temp::new("dead-leaf");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([
            [0, 1, "drop"],
            [1, 2, "drop"],
            [2, 3, "keep"],
            [3, 4, "keep"]
        ]),
    );
    let p = call(
        &db,
        "delete",
        &json!({"dry_run":true,"tables":["points"],"end":2}),
    )
    .unwrap();
    assert_eq!(p["total"], 2);
    call(
        &db,
        "delete",
        &json!({"dry_run":false,"confirmation":p["confirmation"]}),
    )
    .unwrap();
    let preview = call(&db, "status", &json!({"maintenance_plan":true})).unwrap();
    let adaptive = &preview["maintenance_plan"]["adaptive"];
    assert_eq!(adaptive["eligible_partitions"], 1);
    assert_eq!(adaptive["candidates"][0]["operation"], "rewrite");
    // Only the first block in this disposable shard is dead. Its payload
    // checksum would reject a reader that still touched the obsolete bytes.
    let mut f = fs::OpenOptions::new()
        .write(true)
        .open(dir.dataset().join("period-197000-0000.breaktest-db"))
        .unwrap();
    f.seek(SeekFrom::Start(40)).unwrap();
    f.write_all(b"dead").unwrap();
    drop(f);
    let query = json!({"table":"points","start":0,"end":10});
    let kept = json!([[2, 3, "keep"], [3, 4, "keep"]]);
    assert_eq!(call(&db, "query", &query).unwrap()["rows"], kept);
    let result = call(&db, "compact", &json!({"confirm":true,"adaptive":true})).unwrap();
    assert_eq!(result["bytes_retired"], adaptive["rewrite_input_bytes"]);
    assert!(
        result["bytes_retired"].as_u64().unwrap() > result["bytes_published"].as_u64().unwrap()
    );
    call(
        &db,
        "compact",
        &json!({"purge_retired":true,"readers_stopped":true}),
    )
    .unwrap();
    drop(db);
    assert_eq!(call(&dir.db(true), "query", &query).unwrap()["rows"], kept);
}

#[test]
fn preview_isolates_float_continuations_from_later_retention() {
    let dir = Temp::new("preview-float");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("float64");
    spec["aggregate_rollups"] = json!({"points":{"fields":["watts"],"intervals":[10]}});
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[1, 100.0, "drop"], [2, 2.0, "keep"]]));
    let cascade = json!({"tables":["points"],"dry_run":true,"filters":[["state","eq","drop"]]});
    let preview = call(&db, "delete", &cascade).unwrap();
    assert!(call(&db, "compact", &json!({"confirm":false})).is_err());
    let purge = json!({"purge_retired":true,"readers_stopped":true});
    assert_eq!(call(&db, "compact", &purge).unwrap()["unlinked_bytes"], 0);
    assert!(call(&db, "delete", &json!([false, preview["confirmation"]])).is_err());
    append(&db, json!([[3, 3.0, "late"]]));
    call(&db, "flush", &json!({})).unwrap();
    let confirm = |p: Value| {
        call(
            &db,
            "delete",
            &json!({"dry_run":false,"confirmation":p["confirmation"]}),
        )
        .unwrap();
    };
    confirm(preview);
    let q = json!({"table":"points","start":0,"end":10,"interval":10,"aggregates":[["sum","watts"],["count","*"]]});
    let expected = json!([[0, 5.0, 2]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    confirm(
        call(
            &db,
            "delete",
            &json!({"tables":["points"],"dry_run":true,"mode":"raw_only","end":10}),
        )
        .unwrap(),
    );
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    drop(db);
    assert_eq!(
        call(&dir.db(false), "aggregate", &q).unwrap()["rows"],
        expected
    );
}

#[test]
fn forced_compaction_keeps_masks_when_a_hole_breaks_regular_timestamps() {
    let dir = Temp::new("compact-regular");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(8192);
    call(&db, "create", &spec).unwrap();
    let rows: Vec<_> = (0..8192).map(|i| json!([i, 1, "same"])).collect();
    append(&db, Value::Array(rows));
    let p = call(
        &db,
        "delete",
        &json!({"tables":["points"],"dry_run":true,"start":4000,"end":4001}),
    )
    .unwrap();
    call(
        &db,
        "delete",
        &json!({"dry_run":false,"confirmation":p["confirmation"]}),
    )
    .unwrap();
    let catalog = dir.dataset().join("catalog.bt");
    let original = fs::read(&catalog).unwrap();
    let report = call(&db, "compact", &json!({"confirm":true})).unwrap();
    assert!(report["bytes_written"].as_u64().unwrap() > 0);
    assert_eq!(report["shards_skipped"], 1);
    assert_eq!(report["net_shard_bytes"], 0);
    assert_eq!(report["bytes_published"], 0);
    assert_eq!(fs::read(catalog).unwrap(), original);
    assert!(!fs::read_dir(dir.dataset()).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("compact-")
    }));
    drop(db);
    let db = dir.db(false);
    let q = json!({"table":"points","start":3999,"end":4002});
    assert_eq!(
        call(&db, "query", &q).unwrap()["rows"],
        json!([[3999, 1, "same"], [4001, 1, "same"]])
    );
}

#[test]
#[ignore = "release query timing probe"]
fn query_timing() {
    let dir = Temp::new("timing");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["settings"]["max_block_rows"] = json!(4096);
    call(&db, "create", &p).unwrap();
    for b in 0..8 {
        append(
            &db,
            Value::Array(
                (b * 10000..(b + 1) * 10000)
                    .map(|i| json!([i, i % 1000, "sensor"]))
                    .collect(),
            ),
        );
    }
    call(&db, "flush", &json!({})).unwrap();
    for (name, op, options) in [
        ("raw", "query", json!({})),
        (
            "avg",
            "aggregate",
            json!({"interval":60,"aggregates":[["avg","watts"]]}),
        ),
        (
            "latest",
            "query",
            json!({"columns":["time"],"filters":[["watts","gt",900]],"order_by":["time","desc"],"limit":20}),
        ),
    ] {
        let mut q = options;
        q["table"] = json!("points");
        q["start"] = json!(0);
        q["end"] = json!(80000);
        let mut times = vec![];
        for _ in 0..15 {
            let start = std::time::Instant::now();
            let result = call(&db, op, &q).unwrap();
            times.push(start.elapsed().as_micros());
            if name == "latest" {
                assert_eq!(result["rows"].as_array().unwrap().len(), 20);
            }
        }
        times.sort();
        eprintln!("{name} median {} us", times[times.len() / 2]);
    }
}

#[test]
fn raw_projection_filter_and_top_k() {
    for mode in ["bounded", "continuous", "calendar"] {
        let dir = Temp::new(&format!("page-{mode}"));
        let db = dir.db(false);
        let mut p = profile(if mode == "calendar" {
            "continuous"
        } else {
            mode
        });
        if mode == "calendar" {
            p["settings"]["partition"] = json!("month");
        }
        call(&db, "create", &p).unwrap();
        append(
            &db,
            json!([
                [4, 4, "a"],
                [3, 9, "a"],
                [2, 10, "b"],
                [1, null, "a"],
                [5, 9, "a"]
            ]),
        );
        let mut q = json!({"table":"points","start":1,"end":6,"columns":["state","time"],"filters":[["state","regex","^a"]],"order_by":["watts","desc"],"limit":2,"offset":1});
        for _ in 0..2 {
            assert_eq!(
                call(&db, "query", &q).unwrap(),
                json!({"columns":["state","time"],"rows":[["a",5],["a",4]]})
            );
            call(&db, "flush", &json!({})).unwrap();
        }
        append(&db, json!([[2, 14, "a"]]));
        q["format"] = json!("columnar");
        q["filters"] = json!([["state", "in", ["a"]], ["watts", "gte", 9]]);
        assert_eq!(
            call(&db, "query", &q).unwrap()["data"],
            json!([["a", "a"], [3, 5]])
        );
        for (field, v) in [
            ("filters", json!([])),
            ("columns", json!(["time", "time"])),
            ("order_by", json!(["watts", "down"])),
            ("limit", json!(0)),
            ("offset", json!(100000)),
            ("interval", json!(1)),
        ] {
            let mut bad = q.clone();
            bad[field] = v;
            assert!(call(&db, "query", &bad).unwrap_err().starts_with("400"));
        }
    }
}

#[test]
fn sample_measures_sort_per_group_and_preserve_uint64() {
    let dir = Temp::new("sample-stats");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["settings"]["partition"] = json!("month");
    p["tables"]["points"][1][1] = json!("uint64");
    p["grouped_rollups"] =
        json!({"points":{"dimensions":["state"],"fields":["watts"],"intervals":[10]}});
    call(&db, "create", &p).unwrap();
    append(
        &db,
        json!([
            [15, 3, "a"],
            [3, 100, "a"],
            [1, 95, "a"],
            [5, 9007199254740993u64, "b"],
            [6, 9007199254740994u64, "b"],
            [13, 1, "a"],
            [14, null, "b"]
        ]),
    );
    let q = json!({"table":"points","start":0,"end":20,"interval":10,"group_by":["state"],"aggregates":[["p95","watts"],["percentile","watts",50],["increase","watts"],["counter_rate","watts"],["count","*"]]});
    for _ in 0..2 {
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([
                [0, "a", 100, 95, 5.0, 0.5, 2],
                [
                    0,
                    "b",
                    9007199254740994u64,
                    9007199254740993u64,
                    1.0,
                    0.1,
                    2
                ],
                [10, "a", 3, 1, 3.0, 0.3, 2],
                [10, "b", null, null, null, null, 1]
            ])
        );
        call(&db, "flush", &json!({})).unwrap();
    }
}

#[test]
fn bucket_comparison_and_calculations() {
    let dir = Temp::new("compare");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([
            [0, 10, "a"],
            [1, 0, "b"],
            [10, 40, "c"],
            [35, 15, "a"],
            [35, 1, "b"],
            [55, 25, "a"]
        ]),
    );
    let mut q = json!({"table":"points","start":35,"end":65,"origin":35,"interval":10,"group_by":["state"],"aggregates":[["avg","watts"]],"compare":{"shift":"-35s"}});
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(
        result["rows"],
        json!([
            [35, "a", 15.0, 10.0, 5.0, 50.0],
            [35, "b", 1.0, 0.0, 1.0, null],
            [45, "c", null, 40.0, null, null],
            [55, "a", 25.0, null, null, null]
        ])
    );
    q["compare"] = json!({"start":0,"end":30});
    assert_eq!(call(&db, "aggregate", &q).unwrap(), result);
    q["format"] = json!("columnar");
    let r = call(&db, "aggregate", &q).unwrap();
    assert_eq!(r["offsets"], json!([0, 2, 3, 4]));
    assert_eq!(r["values"][2], json!([5.0, 1.0, null, null]));
    let mut q = json!({"table":"points","start":35,"end":65,"origin":35,"interval":10,"filters":[["state","eq","a"]],"aggregates":[["avg","watts"]],"calculate":[["scaled","avg_watts","*",2],["percent","scaled","%",100],["invalid","scaled","/",0]]});
    for (fill, expected) in [
        ("null", json!(null)),
        ("linear", json!(20.0)),
        ("previous", json!(15.0)),
        ("zero", json!(0)),
    ] {
        q["fill"] = json!(fill);
        let r = call(&db, "aggregate", &q).unwrap();
        assert_eq!(r["rows"][1][1], expected);
        assert_eq!(r["rows"][0], json!([35, 15.0, 30.0, 30.0, null]));
    }
    for (name, value) in [
        ("end", json!(i64::MAX)),
        ("compare", json!({"shift":-40})),
        ("compare", json!({"start":0,"end":20})),
        ("calculate", json!([["x", "bad", "*", 2]])),
        ("fill", json!("bad")),
        ("aggregates", json!([["percentile", "watts", 101]])),
    ] {
        let mut bad = q.clone();
        bad[name] = value;
        assert!(call(&db, "aggregate", &bad).unwrap_err().starts_with("400"));
    }
}

#[test]
fn precise_integer_statistics_and_resets() {
    let dir = Temp::new("precise");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["tables"]["points"][1][1] = json!("uint64");
    call(&db, "create", &p).unwrap();
    let x = 1u64 << 63;
    let y = 1u64 << 53;
    append(
        &db,
        json!([
            [0, x, "a"],
            [10, x + 1, "a"],
            [20, 0, "b"],
            [21, y, "b"],
            [22, 0, "b"],
            [23, 1, "b"],
            [24, 2, "b"]
        ]),
    );
    for _ in 0..2 {
        let q = json!({"table":"points","start":0,"end":20,"interval":20,"aggregates":[["stddev","watts"],["min","watts"],["max","watts"]],"calculate":[["diff","max_watts","-","min_watts"],["literal","max_watts","-",x]]});
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([[0, 0.5, x, x + 1, 1.0, 1.0]])
        );
        let q = json!({"table":"points","start":10,"end":20,"interval":10,"aggregates":[["max","watts"]],"compare":{"shift":-10}});
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([[10, x + 1, x, 1.0, 100. / x as f64]])
        );
        let q = json!({"table":"points","start":20,"end":30,"interval":10,"aggregates":[["increase","watts"],["counter_rate","watts"]]});
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([[20, (y + 2) as f64, (y + 2) as f64 / 10.]])
        );
        call(&db, "flush", &json!({})).unwrap();
    }
}

#[test]
fn latest_page_preserves_ties_across_overlapping_blocks() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("prune-{mode}"));
        let db = dir.db(false);
        let mut p = profile(mode);
        if mode == "continuous" {
            p["settings"]["partition"] = json!("month");
        }
        call(&db, "create", &p).unwrap();
        for b in 0..3 {
            append(
                &db,
                Value::Array((0..80).map(|i| json!([i % 40, b * 80 + i, "ok"])).collect()),
            );
            call(&db, "flush", &json!({})).unwrap();
        }
        append(
            &db,
            json!([[39, 300, "ok"], [40, 301, "skip"], [38, 302, "ok"]]),
        );
        let q = json!({"table":"points","start":0,"end":41,"filters":[["state","eq","ok"]],"order_by":["time","desc"],"columns":["watts"],"offset":2,"limit":6});
        assert_eq!(
            call(&db, "query", &q).unwrap()["rows"],
            json!([[119], [159], [199], [239], [300], [38]])
        );
    }
}

#[test]
fn percentiles_share_one_sample_buffer_per_field() {
    let dir = Temp::new("percentile-batch");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["settings"]["max_block_rows"] = json!(8192);
    p["tables"]["points"][1][1] = json!("float64");
    call(&db, "create", &p).unwrap();
    // At 64 ranks even eight bytes per rank per input would exceed 32 MiB.
    // Use reverse order and negative values to exercise rank and bit ordering.
    for batch in 0..2 {
        append(
            &db,
            Value::Array(
                (0..40000)
                    .map(|i| {
                        let t = batch * 40000 + i;
                        json!([t, 39999.5 - t as f64, null])
                    })
                    .collect(),
            ),
        );
        call(&db, "flush", &json!({})).unwrap();
    }
    let ranks: Vec<_> = (0..63).chain([100]).rev().collect();
    let specs: Vec<_> = ranks
        .iter()
        .map(|p| json!(["percentile", "watts", p]))
        .collect();
    let q = json!({"table":"points","start":0,"end":80000,"interval":80000,"aggregates":specs});
    let result = call(&db, "aggregate", &q).unwrap();
    let mut conditional = q.clone();
    conditional["aggregates"] = json!(
        ranks
            .iter()
            .map(|p| json!(["percentile_if", "watts", p, ["state", "is_null"]]))
            .collect::<Vec<_>>()
    );
    conditional["explain"] = json!(true);
    let shared = call(&db, "aggregate", &conditional).unwrap();
    assert_eq!(shared["plan"]["conditional_distributions"], 1);
    assert_eq!(shared["rows"], result["rows"]);
    for (i, p) in ranks.iter().enumerate() {
        assert_eq!(
            result["rows"][0][i + 1],
            json!((p * 800).max(1) as f64 - 40000.5)
        );
    }
}

#[test]
fn limited_time_page_skips_irrelevant_blocks_but_filters_before_pruning() {
    let dir = Temp::new("page-damage");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([[0, 1, "a"], [1, 2, "a"], [2, 3, "b"], [3, 4, "b"]]),
    );
    call(&db, "flush", &json!({})).unwrap();
    drop(db);
    let file = fs::read_dir(dir.dataset())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let mut bytes = fs::read(&file).unwrap();
    let first = bytes
        .windows(4)
        .position(|w| w == b"BTC4" || w == b"BTC3")
        .unwrap();
    bytes[first] ^= 1;
    fs::write(file, bytes).unwrap();
    let db = dir.db(true);
    let mut q = json!({"table":"points","start":0,"end":4,"order_by":["time","desc"],"limit":1});
    assert_eq!(
        call(&db, "query", &q).unwrap()["rows"],
        json!([[3, 4, "b"]])
    );
    q["filters"] = json!([["state", "eq", "a"]]);
    assert!(call(&db, "query", &q).unwrap_err().starts_with("503"));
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
        [1, 5, null],
        [2, null, null],
        [3, -1, null],
        [4, 65535, null],
        [5, 65536, null],
        [6, i64::MIN, null],
        [7, i64::MAX, null],
        [8, 65535, null],
        [9, 0, null],
        [10, -1, null]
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
    spec["tables"]["points"][1] = json!(["watts", "uint64", false]);
    call(&db, "create", &spec).unwrap();
    let q = json!({
        "table":"points","start":0,"end":128,"interval":128,"group_by":["watts"],
        "aggregates":[["count","watts"]],"use_rollups":false
    });
    let rows: Vec<_> = (0..128)
        .map(|t| json!([t, ([u64::MAX, 0, 65535, 65536][t % 4]), null]))
        .collect();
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
    let rows = (0..4096i64)
        .map(|i| {
            json!([
                i * 7 % 83,
                ([None, Some("a"), Some("b")][(i % 3) as usize]),
                if i % 2 == 0 { i32::MIN } else { i32::MAX },
                (i % 3 == 1).then_some((1i64 << 54) + i)
            ])
        })
        .collect();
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
fn raw_total_widens_before_merging_and_preserves_null_only_buckets() {
    let dir = Temp::new("wide-total");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    // A worker's subtotal may exceed u64 even though the final sum fits.
    // Equal timestamps must not duplicate rows or prevent splitting leaves.
    let rows = (0..256)
        .map(|i| {
            json!([
                9,
                if (i / 2) % 2 == 0 {
                    i64::MAX
                } else {
                    -i64::MAX
                },
                null
            ])
        })
        .collect();
    append(&db, Value::Array(rows));
    call(&db, "flush", &json!({})).unwrap();
    let q = json!({"table":"points","start":9,"end":10,"interval":1,
        "use_rollups":false,"aggregates":[["count","*"],["count","watts"],["sum","watts"]]});
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[9, 256, 256, 0]])
    );
    append(&db, Value::Array(vec![json!([10, null, null]); 256]));
    call(&db, "flush", &json!({})).unwrap();
    let mut nulls = q.clone();
    nulls["start"] = json!(10);
    nulls["end"] = json!(11);
    assert_eq!(
        call(&db, "aggregate", &nulls).unwrap()["rows"],
        json!([[10, 256, 0, null]])
    );
    append(&db, Value::Array(vec![json!([9, i64::MAX, null]); 3]));
    assert!(call(&db, "aggregate", &q).unwrap_err().contains("overflow"));
}

#[test]
fn single_bucket_integer_groups_merge_overlapping_pages_and_pending_rows() {
    let dir = Temp::new("one-bucket-groups");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &spec).unwrap();
    let data = |start, stop| {
        Value::Array(
            (start..stop)
                .map(|i: i64| {
                    let key = [None, Some("north"), Some("west"), Some("empty")][(i % 4) as usize];
                    let value = (i % 4 != 3 && i % 11 != 0).then_some((i - 1700) * 10000000000);
                    json!([i % 300, value, key])
                })
                .collect(),
        )
    };
    let query = || {
        let q = json!({"table":"points","start":3,"end":296,"interval":300,
            "group_by":["state"],"use_rollups":false,
            "aggregates":[["count","*"],["count","watts"],["avg","watts"],
                ["sum","watts"],["min","watts"],["max","watts"]]});
        call(&db, "aggregate", &q).unwrap()
    };
    append(&db, data(0, 8192));
    let before = query();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(query(), before);
    append(&db, data(8192, 8235));
    let mixed = query();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(query(), mixed);
}

#[test]
fn paired_keys_keep_query_order_nulls_and_plain_fallback() {
    let dir = Temp::new("paired-keys");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(1024);
    spec["tables"]["points"] = json!([
        ["time", "timestamp_s", false],
        ["a", "text", true],
        ["b", "text", true],
        ["x", "int64", false]
    ]);
    call(&db, "create", &spec).unwrap();
    let rows = (0..4096)
        .map(|i| {
            let a = (i % 5 != 0).then(|| format!("a{}", (i + i / 1024) % 4));
            let b = (i % 7 != 0).then(|| format!("b{}", if i >= 3072 { i } else { i % 3 }));
            json!([i % 1024, a, b, i - 11])
        })
        .collect();
    append(&db, Value::Array(rows));
    let query = |keys| {
        let q = json!({"table":"points","start":0,"end":1024,"interval":1024,
            "group_by":keys,"use_rollups":false,"aggregates":[["count","*"],["sum","x"]]});
        call(&db, "aggregate", &q).unwrap()
    };
    let before = [query(["b", "a"]), query(["a", "b"])];
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(before, [query(["b", "a"]), query(["a", "b"])]);
}

#[test]
fn dictionary_groups_and_histograms_match_row_scans_across_block_boundaries() {
    let dir = Temp::new("group-codes");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(128);
    spec["tables"]["points"] = json!([
        ["time", "timestamp_s", false],
        ["x", "int64", false],
        ["label", "text", true],
        ["y", "int32", true],
        ["z", "float64", false],
        ["w", "int32", false]
    ]);
    call(&db, "create", &spec).unwrap();
    // Alternate dictionary order, nullable keys and overlapping time ranges.
    let rows: Vec<_> = (0..16384_i64)
        .map(|i| {
            let key =
                [None, Some("north"), Some("west"), Some("east")][((i + i / 128) % 4) as usize];
            let x = if i % 1024 == 0 { 1i64 << 40 } else { i % 113 };
            json!([
                i % 8192,
                x,
                key,
                (i % 7 != 0).then_some(i - 230),
                ([1e20, -1e20, 0.5][(i % 3) as usize]),
                i % 91 - 40
            ])
        })
        .collect();
    append(&db, Value::Array(rows));
    let grouped = json!({"table":"points","start":0,"end":8192,"interval":1024,
      "group_by":["label"],"use_rollups":false,
      "aggregates":[["count","*"],["count","x"],["sum","x"],["avg","x"],
        ["sum","y"],["count","y"],["sum","z"],["sum","w"],["count","w"]]});
    let mut filtered = grouped.clone();
    filtered["filters"] = json!([["x", "gt", 37]]);
    let mut clipped = grouped.clone();
    clipped["start"] = json!(27);
    clipped["end"] = json!(8171);
    clipped["origin"] = json!(13);
    let mut queries = vec![grouped, filtered, clipped];
    for op in ["min", "max"] {
        let q = json!({"table":"points","start":0,"end":8192,"interval":1024,
            "group_by":["label"],"use_rollups":false,"aggregates":[[op,"w"]]});
        queries.push(q.clone());
        let mut fixed = q;
        fixed["filters"] = json!([["label","eq","west"]]);
        fixed["aggregates"] = json!([["min","w"],["max","w"],["count","*"]]);
        queries.push(fixed);
    }
    for key in ["x", "y", "w"] {
        for measure in ["*", key] {
            for (a, b) in [(0, 8192), (17, 8171)] {
                queries.push(json!({"table":"points","start":a,"end":b,"interval":8192,
                    "group_by":[key],"use_rollups":false,"aggregates":[["count",measure]]}));
            }
        }
    }
    let scan = || {
        queries
            .iter()
            .map(|q| call(&db, "aggregate", q).unwrap())
            .collect::<Vec<_>>()
    };
    let before = scan();
    call(&db, "flush", &json!({})).unwrap();
    for ((q, expected), actual) in queries.iter().zip(before).zip(scan()) {
        assert_eq!(expected, actual, "{q}");
    }
    let preview = call(
        &db,
        "delete",
        &json!({"tables":["points"],"dry_run":true,"start":33,"end":39}),
    )
    .unwrap();
    call(
        &db,
        "delete",
        &json!({"dry_run":false,"confirmation":preview["confirmation"]}),
    )
    .unwrap();
    append(&db, json!([[37, 9, null, 7, 0.125, -3]]));
    let mut count = queries[3].clone();
    count["explain"] = json!(true);
    let h = call(&db, "aggregate", &count).unwrap();
    assert_eq!(h["plan"]["raw_blocks"], 128);
    for q in [&queries[0], &queries[3]] {
        let got = call(&db, "aggregate", q).unwrap();
        let mut reference = q.clone();
        reference["aggregates"]
            .as_array_mut()
            .unwrap()
            .push(json!(["first", "label"]));
        let mut generic = call(&db, "aggregate", &reference).unwrap();
        for row in generic["rows"].as_array_mut().unwrap() {
            row.as_array_mut().unwrap().pop();
        }
        assert_eq!(got["rows"], generic["rows"]);
    }
}

#[test]
fn sparse_histogram_merges_repeated_outliers_across_workers() {
    let dir = Temp::new("sparse-histogram");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(512);
    call(&db, "create", &spec).unwrap();
    for _ in 0..2 {
        let rows = (0..20000_i64)
            .map(|i| json!([0, 70000 + i, null]))
            .collect();
        append(&db, Value::Array(rows));
        call(&db, "flush", &json!({})).unwrap();
    }
    let q = json!({"table":"points","start":0,"end":1,"interval":1,
        "group_by":["watts"],"aggregates":[["count","*"]],"use_rollups":false});
    let got = call(&db, "aggregate", &q).unwrap();
    let rows = got["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 20000);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row, &json!([0, 70000 + i, 2]));
    }
}

#[test]
fn latest_by_preserves_complete_rows_and_snapshot_boundaries() {
    for mode in ["bounded", "continuous"] {
        let dir = Temp::new(&format!("latest-by-{mode}"));
        let db = dir.db(false);
        call(&db, "create", &profile(mode)).unwrap();
        append(
            &db,
            json!([
                [7, 1, "a"],
                [3, 4, "b"],
                [6, 12, "a"],
                [7, null, "a"],
                [5, 9, null]
            ]),
        );
        let q = json!({"table":"points","start":0,"end":10,"latest_by":["state"],"columns":["watts","time"]});
        for _ in 0..3 {
            assert_eq!(
                call(&db, "query", &q).unwrap()["rows"],
                json!([[9, 5], [null, 7], [4, 3]])
            );
            call(&db, "flush", &json!({})).unwrap();
        }
        let mut cut = q.clone();
        cut["end"] = json!(7);
        assert_eq!(
            call(&db, "query", &cut).unwrap()["rows"],
            json!([[9, 5], [12, 6], [4, 3]])
        );
        let mut filtered = q.clone();
        filtered["filters"] = json!([["watts", "gt", 10]]);
        filtered["format"] = json!("columnar");
        assert_eq!(
            call(&db, "query", &filtered).unwrap()["data"],
            json!([[12], [6]])
        );
        append(&db, json!([[1, 17, "c"], [8, 19, "b"]]));
        for _ in 0..2 {
            assert_eq!(
                call(&db, "query", &q).unwrap()["rows"],
                json!([[9, 5], [null, 7], [19, 8], [17, 1]])
            );
            call(&db, "flush", &json!({})).unwrap();
        }
        for (k, v) in [
            ("latest_by", json!([])),
            ("latest_by", json!(["watts"])),
            ("order", json!("desc")),
            ("limit", json!(2)),
        ] {
            let mut bad = q.clone();
            bad[k] = v;
            assert!(call(&db, "query", &bad).is_err());
        }
    }
}

#[test]
fn projected_predicates_and_sparse_max_match_pending_rows() {
    let dir = Temp::new("sparse-max");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["settings"]["max_block_rows"] = json!(2048);
    call(&db, "create", &p).unwrap();
    let rows: Vec<_> = (0..8192i64)
        .map(|i| json!([i, (i * 71) % 99 - 70, format!("k{}", i % 37)]))
        .collect();
    append(&db, Value::Array(rows));
    let raw = json!({"table":"points","start":19,"end":7831,"columns":["watts","state","time"],"filters":[["state","in",["k0","k21"]],["watts","gte",-2]]});
    let agg = json!({"table":"points","start":19,"end":7831,"interval":413,"filters":[["state","eq","k13"]],"aggregates":[["max","watts"],["count","*"]]});
    let expected = call(&db, "query", &raw).unwrap();
    let maxima = call(&db, "aggregate", &agg).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "query", &raw).unwrap(), expected);
    assert_eq!(call(&db, "aggregate", &agg).unwrap(), maxima);
}

#[test]
fn raw_dictionary_has_exact_codes_nulls_and_plain_fallback() {
    let dir = Temp::new("dict-rows");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([[4, 4, "a"], [3, 3, null], [2, 2, null], [1, 1, "a"]]),
    );
    let q = json!({"table":"points","columns":["time","state"],"start":0,"end":10,"format":"dictionary"});
    for _ in 0..2 {
        assert_eq!(
            call(&db, "query", &q).unwrap(),
            json!({"columns":["time","state"],"codes":[null,"AAEBAA=="],"data":[[1,2,3,4],["a",null]]})
        );
        call(&db, "flush", &json!({})).unwrap();
    }
}

#[test]
fn latest_by_invalidates_tail_after_deleting_winner() {
    let dir = Temp::new("latest-by-delete");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["settings"]["partition"] = json!("month");
    p["settings"]["durable_writes"] = json!(true);
    call(&db, "create", &p).unwrap();
    append(&db, json!([[1, 1, "a"], [3, 3, "a"], [4, 4, "b"]]));
    call(&db, "flush", &json!({})).unwrap();
    let q = json!({"table":"points","start":0,"end":10,"latest_by":["state"],"columns":["watts"]});
    assert_eq!(call(&db, "query", &q).unwrap()["rows"], json!([[3], [4]]));
    let preview = call(
        &db,
        "delete",
        &json!({"tables":["points"],"start":3,"end":4,"dry_run":true}),
    )
    .unwrap();
    call(
        &db,
        "delete",
        &json!({"dry_run":false,"confirmation":preview["confirmation"]}),
    )
    .unwrap();
    assert_eq!(call(&db, "query", &q).unwrap()["rows"], json!([[1], [4]]));
}

#[test]
fn dictionary_sorts_and_falls_back_after_256_keys() {
    let dir = Temp::new("dict-wide");
    let db = dir.db(false);
    let mut p = profile("continuous");
    p["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &p).unwrap();
    let rows: Vec<_> = (0..514)
        .rev()
        .map(|i| json!([i, i % 3, format!("k{}", i / 2)]))
        .collect();
    append(&db, Value::Array(rows));
    call(&db, "flush", &json!({})).unwrap();
    let q = json!({"table":"points","columns":["state","watts"],"start":0,"end":514,"format":"dictionary"});
    let out = call(&db, "query", &q).unwrap();
    assert!(out["codes"][0].is_null());
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let codes = STANDARD.decode(out["codes"][1].as_str().unwrap()).unwrap();
    assert_eq!(codes.len(), 514);
    for (i, &id) in codes.iter().enumerate() {
        assert_eq!(out["data"][0][i], format!("k{}", i / 2));
        assert_eq!(out["data"][1][id as usize], i % 3);
    }
}

#[test]
fn conditional_and_shared_statistics_preserve_groups_and_nulls() {
    let dir = Temp::new("conditional");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    let mut q = json!({"table":"points","start":0,"end":30,"interval":10,
        "aggregates":[["count_if","*",["state","eq","on"]],["fraction_if","watts",["watts","gt",1]],
        ["sum_if","watts",["state","eq","on"]],["avg_if","watts",["state","eq","on"]],
        ["min_if","watts",["state","eq","on"]],["max_if","watts",["state","eq","on"]],
        ["percentile_if","watts",90,["state","eq","on"]],["variance_sample","watts"],
        ["stddev","watts"],["stddev_sample","watts"],["variance","watts"],["p50","watts"]]});
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], json!([]));
    append(
        &db,
        json!([[1, 1, "on"], [1, 3, "on"], [10, 2, "off"], [20, null, "on"]]),
    );
    let expected = json!([
        [0, 2, 0.5, 4, 2.0, 1, 3, 3, 2.0, 1.0, 2f64.sqrt(), 1.0, 1],
        [
            10, 0, 1.0, null, null, null, null, null, null, 0.0, null, 0.0, 2
        ],
        [
            20, 1, null, null, null, null, null, null, null, null, null, null, null
        ]
    ]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    q["group_by"] = json!(["state"]);
    q["filters"] = json!([["watts", "is_not_null"]]);
    append(&db, json!([[0, 2, "on"]]));
    let before = call(&db, "aggregate", &q).unwrap();
    assert_eq!(before["rows"][0][2], 3);
    assert_eq!(before["rows"][0][4], 6);
    call(&db, "flush", &json!({})).unwrap();
    drop(db);
    assert_eq!(call(&dir.db(true), "aggregate", &q).unwrap(), before);
}

#[test]
fn chart_budget_and_catalog_previews() {
    let dir = Temp::new("preview");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["aggregate_rollups"] = json!({"points":{"fields":["watts"],"intervals":[10]}});
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!((0..100).map(|t| json!([t, t, "on"])).collect::<Vec<_>>()),
    );
    let mut q = json!({"table":"points","start":1,"end":99,"max_points":10,"aggregates":[["avg","watts"]],"explain":"plan"});
    let plan = call(&db, "aggregate", &q).unwrap();
    assert_eq!(plan["plan"]["candidate_interval"], 10);
    assert_eq!(plan["plan"]["projected_columns"], json!(["time", "watts"]));
    assert!(plan.get("rows").is_none());
    q["aggregates"] = json!([["count_if", "*", ["state", "eq", "on"]]]);
    let plan = call(&db, "aggregate", &q).unwrap();
    assert_eq!(plan["plan"]["projected_columns"], json!(["time", "state"]));
    assert_eq!(plan["plan"]["raw_reason"], "raw_samples_required");
    q["aggregates"] = json!([["avg", "watts"]]);
    q["explain"] = json!(true);
    call(&db, "flush", &json!({})).unwrap();
    for i in 1..40 {
        q["origin"] = json!(-i);
        q["max_points"] = json!(i);
        let got = call(&db, "aggregate", &q).unwrap();
        assert!(got["rows"].as_array().unwrap().len() <= i as usize);
        let mut raw = q.clone();
        raw.as_object_mut().unwrap().remove("max_points");
        raw["interval"] = got["plan"]["bucket_interval"].clone();
        raw["use_rollups"] = json!(false);
        assert_eq!(got["rows"], call(&db, "aggregate", &raw).unwrap()["rows"]);
    }
    for bad in [
        json!({"max_points":0}),
        json!({"max_points":true}),
        json!({"interval":1}),
        json!({"aggregates":[["sum_if","watts",["missing","gt",1]]]}),
        json!({"aggregates":[["percentile_if","watts",101,["state","is_null"]]]}),
        json!({"aggregates":[["count_if","*"]]}),
        json!({"aggregates":[["variance","watts",1]]}),
    ] {
        let mut invalid = q.clone();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(bad.as_object().unwrap().clone());
        assert!(
            call(&db, "aggregate", &invalid)
                .unwrap_err()
                .starts_with("400")
        );
    }
    let status = call(&db, "status", &json!({"maintenance_plan":true})).unwrap();
    assert_eq!(
        status["maintenance_plan"]["adaptive"]["eligible_partitions"],
        0
    );
    assert_eq!(status["maintenance_plan"]["partitions"], 1);
    assert!(
        call(&db, "status", &json!({}))
            .unwrap()
            .get("maintenance_plan")
            .is_none()
    );
}

#[test]
fn series_windows_follow_fill_and_restart_per_group() {
    let dir = Temp::new("windows");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!([
            [30, 4, "a"],
            [0, 1, "a"],
            [10, 2, "a"],
            [0, 7, "b"],
            [40, 8, "a"]
        ]),
    );
    let mut q = json!({"table":"points","start":0,"end":50,"max_points":5,
        "group_by":["state"],"fill":"null","aggregates":[["sum","watts"]],
        "calculate":[["prior","sum_watts","lag",1],["next","sum_watts","lead",1],
        ["change","sum_watts","difference",1],["smooth","sum_watts","moving_avg",3],
        ["total","sum_watts","moving_sum",3]]});
    let result = call(&db, "aggregate", &q).unwrap();
    assert_eq!(result["bucket_interval"], 10);
    assert_eq!(
        result["rows"][0],
        json!([0, "a", 1, null, 2, null, 1.0, 1.0])
    );
    assert_eq!(
        result["rows"][2],
        json!([10, "a", 2, 1, null, 1.0, 1.5, 3.0])
    );
    assert_eq!(
        result["rows"][6],
        json!([30, "a", 4, null, 8, null, 3.0, 6.0])
    );
    assert_eq!(
        result["rows"][7],
        json!([30, "b", null, null, null, null, null, null])
    );
    assert_eq!(
        result["rows"][8],
        json!([40, "a", 8, 4, null, 4.0, 6.0, 12.0])
    );
    q["calculate"][0][3] = json!(0);
    assert!(call(&db, "aggregate", &q).is_err());
}

#[test]
fn conditional_filters_match_independent_scans_across_block_boundaries() {
    let dir = Temp::new("conditional-float");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("float64");
    spec["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &spec).unwrap();
    let rows: Vec<_> = (0..257)
        .map(|i| {
            json!([
                (i * 79) % 72,
                if i % 11 == 0 {
                    Value::Null
                } else {
                    json!(i as f64 - 125.5)
                },
                if i % 7 == 0 { "a" } else { "b" }
            ])
        })
        .collect();
    append(&db, json!(rows));
    let mut q = json!({"table":"points","start":1,"end":69,"interval":9,"group_by":["state"],
        "aggregates":[["count_if","*",["watts","gte",0.0]],["sum_if","watts",["watts","gte",0.0]],
        ["percentile_if","watts",95,["watts","gte",0.0]]]});
    let live = call(&db, "aggregate", &q).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), live);
    q["aggregates"] = json!([["count", "*"], ["sum", "watts"], ["p95", "watts"]]);
    q["filters"] = json!([["watts", "gte", 0.0]]);
    let filtered = call(&db, "aggregate", &q).unwrap();
    let occupied: Vec<_> = live["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row[2] != 0)
        .collect();
    assert_eq!(json!(occupied), filtered["rows"]);
}

#[test]
fn conditional_aliases_cover_all_mask_bits_and_validate_before_reading() {
    let dir = Temp::new("conditional-bits");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0, 1, "a"], [0, 63, "b"], [1, null, "a"]]));
    let measures: Vec<_> = (0..64)
        .map(|i| {
            json!([
                "count_if",
                "*",
                ["watts", "gte", i],
                format!("threshold_{i}")
            ])
        })
        .collect();
    let mut q = json!({"table":"points","start":0,"end":2,"interval":2,"aggregates":measures});
    let live = call(&db, "aggregate", &q).unwrap();
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), live);
    assert_eq!(live["rows"][0][1], 2);
    assert_eq!(live["rows"][0][64], 1);
    for invalid in [json!("time"), json!(null), json!("threshold_1"), json!(42)] {
        q["aggregates"][0][3] = invalid;
        assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
    }
}

#[test]
fn filtered_keys_match_pending_rows_and_respect_all_conditions() {
    let dir = Temp::new("fixed-predicates");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"] = json!([
        ["time", "timestamp_s", false],
        ["site", "text", true],
        ["device", "text", true],
        ["watts", "int64", true],
        ["floor", "int32", true]
    ]);
    spec["settings"]["max_block_rows"] = json!(64);
    call(&db, "create", &spec).unwrap();
    let rows: Vec<_> = (0..257)
        .map(|i| {
            json!([
                i,
                if i % 3 == 0 { None } else { Some("west") },
                format!("d{}", i % 7),
                i % 13,
                i % 5
            ])
        })
        .collect();
    append(&db, json!(rows));
    let mut q = json!({"table":"points","start":5,"end":225,"interval":45,
        "group_by":["device","site"],"filters":[["site","eq","west"],["site","starts_with","w"],
        ["floor","gte",2],["floor","lt",4]],"aggregates":[["p95","watts"],["count","*"]]});
    let live = call(&db, "aggregate", &q).unwrap();
    assert!(live["rows"].as_array().unwrap().len() > 10);
    call(&db, "flush", &json!({})).unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap(), live);
    q["filters"][0] = json!(["site", "in", ["west"]]);
    assert_eq!(call(&db, "aggregate", &q).unwrap(), live);
    q["filters"][1] = json!(["site", "ne", "west"]);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], json!([]));
}

#[test]
fn shared_conditions_preserve_typed_targets_and_distinct_ranks() {
    let dir = Temp::new("share_conditions");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("float64");
    spec["tables"]["points"]
        .as_array_mut()
        .unwrap()
        .push(json!(["n", "uint64", true]));
    call(&db, "create", &spec).unwrap();
    let mut q = json!({"table":"points","start":0,"end":10,"interval":10,"group_by":["state"],"explain":true,
        "aggregates":[["count_if","*",["watts","gt",1]],["avg_if","watts",["watts","gt",1.0]],
        ["percentile_if","watts",50,["watts","gt",1.0],"a"],["percentile_if","watts",90,["watts","gt",1],"b"],
        ["percentile_if","n",90,["watts","gt",1]],["percentile_if","n",90,["watts","gt",3],"hot"],
        ["fraction_if","*",["watts","is_null"]]]});
    append(
        &db,
        json!([
            [0, null, "s", null],
            [1, 2.0, "s", u64::MAX],
            [2, 4.0, "s", 9],
            [3, null, "t", 7]
        ]),
    );
    let before = call(&db, "aggregate", &q).unwrap();
    assert_eq!(before["plan"]["conditional_predicates"], 3);
    assert_eq!(before["plan"]["conditional_distributions"], 3);
    assert_eq!(
        before["rows"],
        json!([
            [0, "s", 2, 3.0, 2.0, 4.0, u64::MAX, 9, 1. / 3.],
            [0, "t", 0, null, null, null, null, null, 1.0]
        ])
    );
    call(&db, "flush", &json!({})).unwrap();
    q["filters"] = json!([["state", "eq", "s"]]);
    let after = call(&db, "aggregate", &q).unwrap();
    assert_eq!(after["rows"], json!([before["rows"][0]]));
}

#[test]
fn prefer_rollups_uses_occupied_stream_and_keeps_budget_and_retention() {
    let dir = Temp::new("prefer");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][0][1] = json!("timestamp_ms");
    spec["settings"]["max_block_rows"] = json!(64);
    spec["aggregate_rollups"] = json!({"points":{"fields":["watts"],"intervals":[30,60]}});
    spec["grouped_rollups"] =
        json!({"points":{"dimensions":["state"],"fields":["watts"],"intervals":[30]}});
    call(&db, "create", &spec).unwrap();
    let mut q = json!({"table":"points","start":0,"end":120,"max_points":12,"prefer_rollups":true,"aggregates":[["avg","watts"]]});
    append(
        &db,
        json!((0..120).map(|t| json!([t, t, "a"])).collect::<Vec<_>>()),
    );
    let initial = call(&db, "aggregate", &q).unwrap();
    assert_eq!(initial["plan"]["bucket_interval"], 10);
    call(&db, "flush", &json!({})).unwrap();
    let got = call(&db, "aggregate", &q).unwrap();
    assert_eq!(got["plan"]["bucket_interval"], 30);
    assert_eq!(got["plan"]["raw_blocks"], 0);
    assert_eq!(got["plan"]["resolution"]["initial_interval"], 10);
    for budget in [1, 2, 3, 7, 12, 100] {
        let mut grouped = q.clone();
        grouped["group_by"] = json!(["state"]);
        grouped["filters"] = json!([["state", "eq", "a"]]);
        grouped["start"] = json!(1);
        grouped["max_points"] = json!(budget);
        let got = call(&db, "aggregate", &grouped).unwrap();
        assert!(got["rows"].as_array().unwrap().len() <= budget);
        if budget == 12 {
            assert_eq!(got["plan"]["interval"], 30);
        }
        for key in ["max_points", "prefer_rollups"] {
            grouped.as_object_mut().unwrap().remove(key);
        }
        grouped["interval"] = got["plan"]["bucket_interval"].clone();
        grouped["use_rollups"] = json!(false);
        assert_eq!(
            got["rows"],
            call(&db, "aggregate", &grouped).unwrap()["rows"]
        );
    }
    for (field, val) in [
        ("origin", json!(1)),
        ("filters", json!([["watts", "gt", 0]])),
        ("use_rollups", json!(false)),
        ("aggregates", json!([["count_if", "*", ["watts", "gt", 2]]])),
    ] {
        let mut raw = q.clone();
        raw[field] = val;
        assert_eq!(
            call(&db, "aggregate", &raw).unwrap()["plan"]["bucket_interval"],
            if field == "origin" { 20 } else { 10 }
        );
    }
    let del = call(
        &db,
        "delete",
        &json!({"dry_run":true,"tables":["points"],"end":120,"mode":"raw_only"}),
    )
    .unwrap();
    call(
        &db,
        "delete",
        &json!({"dry_run":false,"confirmation":del["confirmation"]}),
    )
    .unwrap();
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], got["rows"]);
    q["prefer_rollups"] = json!(false);
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("409"));
}

#[test]
fn automatic_resolution_validates_inputs_and_falls_back_without_coverage() {
    let dir = Temp::new("automatic-fallback");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0, 1, "a"], [3, 2, "b"]]));
    call(&db, "flush", &json!({})).unwrap();
    let mut q = json!({"table":"points","start":0,"end":i64::MAX,"max_points":1,
        "aggregates":[["max","watts"]],"prefer_rollups":true});
    let got = call(&db, "aggregate", &q).unwrap();
    assert_eq!(got["rows"], json!([[0, 2]]));
    assert_eq!(
        got["plan"]["resolution"]["reason"],
        "no_compatible_coverage"
    );
    q["end"] = json!(10);
    q["max_points"] = json!(3);
    q["fill"] = json!("null");
    let filled = call(&db, "aggregate", &q).unwrap();
    assert_eq!(filled["bucket_interval"], 5);
    assert_eq!(filled["resolution"]["max_points"], 3);
    assert_eq!(filled["rows"], json!([[0, 2], [5, null]]));
    q["prefer_rollups"] = json!("yes");
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
    q["prefer_rollups"] = json!(true);
    q.as_object_mut().unwrap().remove("max_points");
    q["interval"] = json!(5);
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("400"));
}

#[test]
#[ignore = "million-row conditional sample budget"]
fn four_conditional_ranks_fit_once_but_four_distinct_distributions_do_not() {
    let dir = Temp::new("conditional-budget");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["max_block_rows"] = json!(8192);
    call(&db, "create", &spec).unwrap();
    // 1,060,000 samples fit once. Four buffers would need 33,920,000 bytes.
    for block in 0..53 {
        append(
            &db,
            Value::Array(
                (0..20000)
                    .map(|i| {
                        let t = block * 20000 + i;
                        json!([t, t - 530000, null])
                    })
                    .collect(),
            ),
        );
        if block % 5 == 4 {
            call(&db, "flush", &json!({})).unwrap();
        }
    }
    call(&db, "flush", &json!({})).unwrap();
    let mut q = json!({"table":"points","start":0,"end":1060000,"interval":1060000,"aggregates":
        ([50,90,95,99]).map(|p|json!(["percentile_if","watts",p,["watts","gte",-530000]]))});
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, -1, 423999, 476999, 519399]])
    );
    for i in 0..4 {
        q["aggregates"][i][3][2] = json!(-530000 - i as i64);
    }
    assert!(
        call(&db, "aggregate", &q)
            .unwrap_err()
            .contains("narrow dataset aggregation")
    );
}

#[test]
fn historical_frequency_merge() {
    let dir = Temp::new("frequencies");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["grouped_rollups"] =
        json!({"points":{"dimensions":["state","watts"],"fields":["watts"],"intervals":[10]}});
    call(&db, "create", &spec).unwrap();
    let mut q = json!({"table":"points","start":0,"end":20,"interval":20,"group_by":["state"],"distribution":{"field":"watts","max_bins":3,"percentiles":[0,50,95,100],"histogram":true},"explain":true});
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], json!([]));
    append(
        &db,
        json!([[0, -5, "a"], [3, null, "a"], [11, 7, "a"], [14, null, "b"]]),
    );
    call(&db, "flush", &json!({})).unwrap();
    append(
        &db,
        json!([[1, -5, "a"], [10, 100, "a"], [5, 88, "delete"]]),
    );
    call(&db, "flush", &json!({})).unwrap();
    let delete = |body: Value| {
        let p = call(&db, "delete", &body).unwrap();
        call(
            &db,
            "delete",
            &json!({"dry_run":false,"confirmation":p["confirmation"]}),
        )
        .unwrap();
    };
    delete(json!({"tables":["points"],"dry_run":true,"filters":[["state","eq","delete"]]}));
    let expected = json!([
        [
            0,
            "a",
            4,
            1,
            3,
            12,
            -5,
            -5,
            100,
            100,
            [[-5, 2], [7, 1], [100, 1]]
        ],
        [0, "b", 0, 1, 0, null, null, null, null, null, []]
    ]);
    let r = call(&db, "aggregate", &q).unwrap();
    assert_eq!(r["rows"], expected);
    assert_eq!(r["plan"]["raw_blocks"], 0);
    assert!(r["plan"]["summary_blocks"].as_u64().unwrap() > 0);
    for start in 0..20 {
        let mut x = q.clone();
        x["start"] = json!(start);
        let got = call(&db, "aggregate", &x).unwrap();
        x["use_rollups"] = json!(false);
        assert_eq!(got["rows"], call(&db, "aggregate", &x).unwrap()["rows"]);
    }
    q["distribution"]["max_bins"] = json!(2);
    assert!(call(&db, "aggregate", &q).unwrap_err().contains("max_bins"));
    q["distribution"]["max_bins"] = json!(3);
    delete(json!({"dry_run":true,"tables":["points"],"end":20,"mode":"raw_only"}));
    drop(db);
    let db = dir.db(true);
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
    q["start"] = json!(1);
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("409"));
}
#[test]
fn frequency_extremes_and_limits() {
    let dir = Temp::new("freq_u64");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("uint64");
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!([[0, 0, null], [1, u64::MAX, null], [2, null, null]]),
    );
    let mut q = json!({"table":"points","start":0,"end":10,"interval":10,"distribution":{"field":"watts","max_bins":2,"percentiles":[25,75]}});
    for _ in 0..2 {
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([[0, 2, 1, 2, u64::MAX, 0, u64::MAX]])
        );
        call(&db, "flush", &json!({})).unwrap();
    }
    for bad in [json!([101]), json!([50, 50]), json!("50")] {
        q["distribution"]["percentiles"] = bad;
        assert!(call(&db, "aggregate", &q).is_err());
    }
}

#[test]
fn irregular_energy_and_sparse_derivatives() {
    let dir = Temp::new("weight");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][0][1] = json!("timestamp_ms");
    call(&db, "create", &spec).unwrap();
    append(
        &db,
        json!([
            [1500, 6, "a"],
            [0, 2, "a"],
            [500, 4, "a"],
            [500, 4, "a"],
            [1800, null, "a"],
            [1900, 10, "a"],
            [4000, 20, "a"],
            [5100, 3, "a"]
        ]),
    );
    let mut q = json!({"table":"points","start":0,"end":10000,"interval":5000,"aggregates":[["time_weighted_avg","watts",{"interpolation":"linear","max_gap":1000}],["integral","watts",{"interpolation":"linear","max_gap":1000}]]});
    for _ in 0..2 {
        assert_eq!(
            call(&db, "aggregate", &q).unwrap()["rows"],
            json!([[0, 6.5 / 1.5, 6.5], [5000, null, null]])
        );
        call(&db, "flush", &json!({})).unwrap();
    }
    q["aggregates"][1][2]["interpolation"] = json!("step");
    assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"][0][2], 5.);
    append(&db, json!([[500, 8, "a"]]));
    assert!(
        call(&db, "aggregate", &q)
            .unwrap_err()
            .contains("conflicting")
    );
    q["aggregates"] = json!([["max", "watts"]]);
    q["interval"] = json!(1000);
    q["calculate"] = json!([
        ["speed", "max_watts", "derivative", 1],
        ["positive", "max_watts", "non_negative_derivative", 1]
    ]);
    let r = call(&db, "aggregate", &q).unwrap();
    assert_eq!(r["rows"][2], json!([4000, 20, 10. / 3., 10. / 3.]));
    assert_eq!(r["rows"][3], json!([5000, 3, -17., null]));
}

#[test]
fn dashboard_views_match_independent_queries() {
    let dir = Temp::new("dashboard");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0, 1, "a"], [3, 3, "a"], [12, null, "b"]]));
    let mut q = json!({"table":"points","start":0,"end":20,"interval":10,"group_by":["state"],"panels":[[["avg","watts"],["max","watts"]],[["max","watts"],["p95","watts"]]]});
    let r = call(&db, "aggregate", &q).unwrap();
    assert_eq!(r["panels"], json!([[0, 1, 2, 3], [0, 1, 3, 4]]));
    for i in 0..2 {
        let mut base = q.clone();
        base.as_object_mut().unwrap().remove("panels");
        base["aggregates"] = q["panels"][i].clone();
        let single = call(&db, "aggregate", &base).unwrap();
        for (row, want) in r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .zip(single["rows"].as_array().unwrap())
        {
            let got: Vec<_> = r["panels"][i]
                .as_array()
                .unwrap()
                .iter()
                .map(|idx| row[idx.as_u64().unwrap() as usize].clone())
                .collect();
            assert_eq!(&json!(got), want);
        }
    }
    q["timeout_ms"] = json!(0);
    assert!(call(&db, "aggregate", &q).is_err());
    q["timeout_ms"] = json!(1000);
    q["panels"] = json!(vec![json!([["avg", "watts"]]); 9]);
    assert!(call(&db, "aggregate", &q).is_err());
}

#[test]
fn catalog_stream_counts_include_indexed_subtrees() {
    let dir = Temp::new("catalog_stats");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(
        &db,
        json!((0..40).map(|i| json!([i, i, "a"])).collect::<Vec<_>>()),
    );
    call(&db, "flush", &json!({})).unwrap();
    let plain = call(&db, "status", &json!({})).unwrap();
    assert!(plain.get("storage_stats").is_none());
    assert!(call(&db, "status", &json!({"storage_stats":1})).is_err());
    drop(db);
    let db = dir.db(true);
    let stats = db.storage_stats("test").unwrap().unwrap();
    assert_eq!(
        stats.committed_bytes,
        plain["container_bytes"].as_u64().unwrap()
    );
    assert!(!stats.truncated);
    let raw = stats
        .streams
        .iter()
        .find(|s| s.stream == "points/0")
        .unwrap();
    assert_eq!((raw.blocks, raw.first, raw.last), (20, Some(0), Some(39)));
    assert!(db.storage_stats("test/status").is_err());
}

#[test]
fn frequency_backfill_consolidation_matches_raw_order_statistics() {
    let dir = Temp::new("rebuild_frequency");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["partition"] = json!("month");
    spec["settings"]["max_block_rows"] = json!(64);
    spec["grouped_rollups"] =
        json!({"points":{"dimensions":["watts","state"],"fields":["watts"],"intervals":[60]}});
    call(&db, "create", &spec).unwrap();
    let mut seed = 741u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed >> 32
    };
    for _ in 0..3 {
        let rows = (0..400)
            .map(|_| {
                let value = (next() % 23) as i64 - 11;
                json!([
                    next() % 600,
                    (value != 0).then_some(value),
                    format!("s{}", next() % 5)
                ])
            })
            .collect::<Vec<_>>();
        append(&db, json!(rows));
        call(&db, "flush", &json!({})).unwrap();
    }
    let raw = json!({"table":"points","start":0,"end":600,"interval":120,"group_by":["state"],"aggregates":[["count","watts"],["p50","watts"],["p95","watts"]],"use_rollups":false});
    let verify = |db: &Embedded, start: u64, end: u64| {
        let mut q = raw.clone();
        q["start"] = json!(start);
        q["end"] = json!(end);
        let reference = call(db, "aggregate", &q).unwrap();
        q.as_object_mut().unwrap().remove("aggregates");
        q["use_rollups"] = json!(true);
        q["distribution"] = json!({"field":"watts","max_bins":23,"percentiles":[50,95]});
        let got = call(db, "aggregate", &q).unwrap();
        let projected: Vec<_> = got["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| json!([r[0], r[1], r[2], r[6], r[7]]))
            .collect();
        assert_eq!(json!(projected), reference["rows"]);
    };
    verify(&db, 0, 600);
    call(&db,"compact",&json!({"confirm":true,"consolidate_grouped":{"table":"points","period":197001,"interval":60}})).unwrap();
    drop(db);
    let db = dir.db(true);
    verify(&db, 0, 600);
    for _ in 0..16 {
        verify(&db, next() % 300, 300 + next() % 301);
    }
}

#[test]
fn shared_panels_observe_one_prefix_during_flushes() {
    let dir = Temp::new("panel_prefix");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0, 1, "a"]]));
    let q = json!({"table":"points","start":0,"end":1000,"interval":1000,"panels":[[["sum","watts"]],[["count","*"],["max","watts"]]]});
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 2..=40 {
                append(&db, json!([[i, i, "a"]]));
                if i % 10 == 0 {
                    call(&db, "flush", &json!({})).unwrap();
                }
            }
        });
        for _ in 0..60 {
            let r = call(&db, "aggregate", &q).unwrap();
            let row = &r["rows"][0];
            let n = row[2].as_u64().unwrap();
            assert_eq!(row[3], n);
            assert_eq!(row[1], n * (n + 1) / 2);
        }
    });
}

#[test]
fn weighted_options_edges_and_overflow() {
    let dir = Temp::new("weight_overflow");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["tables"]["points"][1][1] = json!("float64");
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[0, f64::MAX, "a"], [2, f64::MAX, "a"]]));
    let mut q = json!({"table":"points","start":0,"end":3,"interval":10,"aggregates":[["integral","watts",{"interpolation":"linear","max_gap":2}]]});
    assert!(call(&db, "aggregate", &q).unwrap_err().contains("overflow"));
    q["start"] = json!(1);
    assert_eq!(
        call(&db, "aggregate", &q).unwrap()["rows"],
        json!([[0, null]])
    );
    for options in [
        json!({"interpolation":"linear","max_gap":0}),
        json!({"interpolation":"step"}),
        json!({"interpolation":"nearest","max_gap":1}),
        json!({"interpolation":"step","max_gap":1,"ignore_nulls":true}),
    ] {
        q["aggregates"][0][2] = options;
        assert!(call(&db, "aggregate", &q).is_err());
    }
}

#[test]
fn amsterdam_days_use_civil_midnight_and_exact_counter_endpoints() {
    let dir = Temp::new("calendar");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["partition"] = json!("month");
    spec["aggregate_rollups"] = json!({"points":{"fields":["watts"],"intervals":[3600]}});
    call(&db, "create", &spec).unwrap();
    for (start, end) in [(1743289200i64, 1743372000i64), (1761429600, 1761519600)] {
        let duration = end - start;
        let base = 9007199254740993i64;
        append(
            &db,
            json!([
                [end, 12, "a"],
                [start, base, "a"],
                [start + 1, base + duration, "a"],
                [end - 1, base - 3, "a"],
                [start - 1, 99, "a"]
            ]),
        );
        let mut q = json!({"table":"points","calendar":"day","timezone":"Europe/Amsterdam","start":start-1,"end":end+1,"explain":true,
            "aggregates":[["counter_delta","watts"],["delta","watts"],["rate","watts"],["count","*"]]});
        for persisted in [false, true] {
            if persisted {
                call(&db, "flush", &json!({})).unwrap();
            }
            let result = call(&db, "aggregate", &q).unwrap();
            assert_eq!(
                result["rows"],
                json!([
                    [start - 86400, 0, 0, 0.0, 1],
                    [
                        start,
                        -3,
                        duration + 3,
                        (duration + 3) as f64 / duration as f64,
                        3
                    ],
                    [end, 0, 0, 0.0, 1]
                ])
            );
            assert_eq!(result["plan"]["interval"], 3600);
            let mut grouped = q.clone();
            grouped["group_by"] = json!(["state"]);
            grouped["format"] = json!("columnar");
            let result = call(&db, "aggregate", &grouped).unwrap();
            assert_eq!(result["times"], json!([start - 86400, start, end]));
            assert_eq!(result["values"][0], json!([0, -3, 0]));
        }
        q["interval"] = json!(86400);
        assert!(call(&db, "aggregate", &q).is_err());
        q.as_object_mut().unwrap().remove("interval");
        q["timezone"] = json!("bogus");
        assert!(call(&db, "aggregate", &q).is_err());
    }
}

#[test]
fn parallel_calendar_totals_cover_the_whole_local_day() {
    let dir = Temp::new("calendar-parallel");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["partition"] = json!("month");
    call(&db, "create", &spec).unwrap();
    // Two rows per block, enough blocks to share the scan between workers.
    // Each Amsterdam day includes the last one or two hours of a UTC day.
    for (start, hours) in [(1737759600i64, 24), (1743289200, 23), (1761429600, 25)] {
        let end = start + hours * 3600;
        let rows = (start..end)
            .step_by(60)
            .map(|t| json!([t, 1, if t % 120 == 0 { "a" } else { "b" }]))
            .collect::<Vec<_>>();
        let n = rows.len();
        append(&db, Value::Array(rows));
        call(&db, "flush", &json!({})).unwrap();
        for aggregates in [
            json!([["sum", "watts"], ["count", "*"]]),
            json!([["sum", "watts"], ["count", "*"], ["max", "watts"]]),
        ] {
            let mut q = json!({"table":"points","calendar":"day","timezone":"Europe/Amsterdam",
                "start":start,"end":end,"aggregates":aggregates,"explain":true});
            // Scan workers are shared with other tests and may all be busy.
            // Retry for a parallel scan, but every plan must be correct.
            for _ in 0..50 {
                let total = call(&db, "aggregate", &q).unwrap();
                assert_eq!(total["rows"].as_array().unwrap().len(), 1);
                assert_eq!(
                    total["rows"][0].as_array().unwrap()[..3],
                    [json!(start), json!(n), json!(n)]
                );
                if total["plan"]["scan_workers"].as_u64().unwrap() > 1 {
                    break;
                }
            }
            q["group_by"] = json!(["state"]);
            let groups = call(&db, "aggregate", &q).unwrap();
            let groups = groups["rows"].as_array().unwrap();
            assert_eq!(groups.len(), 2);
            for row in groups {
                assert_eq!(row.as_array().unwrap()[0], json!(start));
                assert_eq!(row.as_array().unwrap()[2..4], [json!(n / 2), json!(n / 2)]);
            }
        }
    }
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
        // A v0.6.1 dataset supports float membership and up to 65536 values.
        for (filter, count) in [
            (json!(["v","in",[9]]), 1),
            (json!(["n","in",vec![-1;65536]]), 3),
        ] {
            let mut q = base.clone();
            q["filters"] = json!([filter]);
            let rows = call(&db, "aggregate", &q).unwrap();
            assert_eq!(rows["rows"][0][1], count);
        }
        for filter in [
            json!(["n", "in", []]),
            json!(["n", "in", [null]]),
            json!(["uid", "not_in", [1.5]]),
            json!(["n", "in", ["1"]]),
            json!(["v", "in", ["invalid"]]),
            json!(["n", "in", vec![0; 65537]]),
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


#[cfg(feature="sql")]
#[test]
fn sql_reads_historical_widths_after_alter_and_reopen() {
    let dir = Temp::new("evolved-width");
    let db = dir.db(false);
    let mut spec = profile("continuous");
    spec["settings"]["partition"] = json!("month");
    call(&db, "create", &spec).unwrap();
    append(&db, json!([[1, 7, "old"]]));
    call(&db, "flush", &json!({})).unwrap();
    call(&db,"alter",&json!({"add_columns":{"points":[["label","text",true]]}})).unwrap();
    append(&db,json!([[2,8,"new","live"]]));
    call(&db, "flush", &json!({})).unwrap();
    let check = |db:&Embedded| {
        let q = json!({"sql":"SELECT time,label FROM points ORDER BY time"});
        assert_eq!(call(db,"sql",&q).unwrap()["rows"],json!([[1,null],[2,"live"]]));
    };
    check(&db);
    drop(db);
    check(&dir.db(true));
}

#[path = "aggregation/span_statistics.rs"]
mod span_statistics;

#[test]
fn repeated_series_positions_respect_visibility_nulls_and_partial_buckets() {
    let dir = Temp::new("series-postings");
    let db = dir.db(false);
    let mut profile = profile("continuous");
    profile["settings"]["max_block_rows"] = json!(1024);
    call(&db, "create", &profile).unwrap();
    let rows = (0..8192)
        .map(|i| {
            let value = (i % 19 != 0).then_some(i - 4096);
            json!([i, value, format!("host_{}", i % 512)])
        })
        .collect();
    append(&db, Value::Array(rows));
    let mut checks = vec![];
    let grouped = json!({"table":"points","start":100,"end":7700,"interval":4096,
        "group_by":["state"],"aggregates":[["avg","watts"],["count","*"]]});
    let expected = call(&db, "aggregate", &grouped).unwrap();
    checks.push(("aggregate", grouped, expected));
    for condition in [
        json!(["state","eq","host_17"]),
        json!(["state","in",["host_0","host_41","host_511"]]),
        json!(["state","eq","missing"]),
    ] {
        let q = json!({"table":"points","start":100,"end":7700,"interval":2048,
            "aggregates":[["max","watts"],["min","watts"],["sum","watts"],["avg","watts"],["count","watts"],["count","*"]],
            "filters":[condition]});
        let raw = json!({"table":"points","start":100,"end":7700,"columns":["time","state","watts"],
            "filters":[condition,["watts","gt",-3000]]});
        for (op, request) in [("query", raw), ("aggregate", q)] {
            let expected = call(&db, op, &request).unwrap();
            checks.push((op, request, expected));
        }
    }
    call(&db, "flush", &json!({})).unwrap();
    for (op, mut request, expected) in checks {
        assert_eq!(call(&db, op, &request).unwrap(), expected);
        if op == "aggregate" {
            // Diagnostics retain the analytical planner for text filters.
            request["profile"] = json!(true);
            let profiled = call(&db, op, &request).unwrap();
            assert_eq!(profiled["rows"], expected["rows"]);
            assert_eq!(profiled["columns"], expected["columns"]);
        }
    }
    // The optimized reader's 1024-entry limit is not the public JSON limit.
    let too_many = json!({"table":"points","start":0,"end":8192,"interval":1024,
        "aggregates":[["max","watts"]],"filters":[["state","in",vec!["x";65537]]]});
    assert!(call(&db, "aggregate", &too_many).is_err());
}
