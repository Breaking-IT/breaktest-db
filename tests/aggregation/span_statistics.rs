//! Exercise the cold and warm analytical paths through the public routes.
use super::*;

fn points() -> Value {
    let mut p = profile("continuous");
    p["settings"]["max_block_rows"] = json!(64);
    p["tables"]["points"] = json!([
        ["time", "timestamp_s", false],
        ["watts", "int64", false],
        ["state", "text", true],
        ["phase", "text", false],
        ["offset", "int32", false],
        ["extra", "int64", true]
    ]);
    p
}

fn rows() -> Value {
    Value::Array(
        (0..17408)
            .map(|i: i64| {
                json!([
                    i / 2 + (i % 5),
                    (i * 37) % 233,
                    ([None, Some("ab"), Some("aa"), Some("b")][(i % 4) as usize]),
                    (["a", "b", "c"][(i % 3) as usize]),
                    -i,
                    (i % 37 != 0).then_some(i)
                ])
            })
            .collect(),
    )
}

fn queries() -> Vec<Value> {
    let q = |extra: Value| {
        let mut v = json!({"table":"points","start":0,"end":10000,"interval":10000,"use_rollups":false,
                        "aggregates":[["count","*"],["count","watts"],["sum","watts"],["avg","watts"]]});
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        v
    };
    vec![
        q(json!({"group_by":["state"],"interval":400,"origin":151,
            "aggregates":[["count","*"],["sum","offset"],["avg","watts"],["sum","watts"]]})),
        q(json!({"filters":[["state","starts_with","a"]]})),
        q(json!({"filters":[["state","in",["b","ab"]]]})),
        q(json!({"filters":[["state","ne","ab"]],"format":"columnar"})),
        q(json!({"group_by":["state"],"interval":2000,"origin":151})),
        q(json!({"group_by":["state"],"interval":127,"origin":80})),
        q(json!({"group_by":["watts"],"aggregates":[["count","*"]]})),
        q(json!({"filters":[["watts","gt",59],["watts","lt",104]]})),
        q(json!({"filters":[["watts","gt",155]]})),
        q(json!({"filters":[["watts","gt",45],["phase","eq","b"],["state","in",["aa","ab"]]]})),
        q(json!({"filters":[["watts","gt",105],["phase","eq","b"],["state","in",["aa","ab"]]]})),
        q(json!({"filters":[["watts","gt",105],["phase","eq","a"],["state","in",["aa","ab"]]]})),
        q(json!({"filters":[["watts","gt",45],["phase","eq","a"],["state","not_in",["aa","ab"]]]})),
        q(json!({"filters":[["watts","gt",5000]]})),
        q(json!({"start":31,"end":8095,"interval":111,"group_by":["state"]})),
        q(json!({"group_by":["state"],"aggregates":[["sum","extra"],["count","extra"]]})),
        q(json!({"start":23,"end":8321,"filters":[["state","eq","b"]]})),
        q(json!({"start":23,"end":8321,"filters":[["watts","gt",50]]})),
        q(json!({"start":23,"end":8321,"filters":[["watts","gt",50],["state","eq","b"]]})),
        q(json!({"start":77,"end":8321,"filters":[["state","eq","b"],["watts","gt",63]]})),
        q(json!({"start":161,"end":8501,"interval":97,"origin":100,
            "aggregates":[["count","*"],["count","watts"],["avg","offset"]]})),
        q(json!({"start":161,"end":8501,"interval":194,"origin":100,
            "aggregates":[["sum","watts"],["sum","offset"]]})),
        q(json!({"start":161,"end":8501,"interval":91,"origin":29,
            "aggregates":[["sum","watts"],["avg","watts"]]})),
        q(json!({"interval":37,"origin":3,
            "aggregates":[["count","*"],["sum","extra"],["count","extra"]]})),
        q(json!({"interval":81,"origin":2,"aggregates":[["count","*"]]})),
        q(json!({"filters":[["watts","lt",19]], "aggregates":[["count","*"]]})),
        q(json!({"filters":[["state","eq","b"]],"group_by":["state"]})),
        q(json!({"filters":[["watts","ge",5]],"aggregates":[
            ["min","watts"],["max","watts"],["percentile","watts",0.5],["percentile","watts",0.99]]})),
        q(
            json!({"aggregates":[["count","*"],["count","extra"],["avg","extra"],
            ["percentile","extra",0.95],["percentile","extra",0.99]]}),
        ),
        q(
            json!({"start":8,"end":7701,"filters":[["state","eq","aa"]],"aggregates":[
            ["count","*"],["count","extra"],["median","extra"],["percentile","extra",0.999]]}),
        ),
    ]
}

#[test]
fn span_statistics_match_pending_partial_and_masked_reads() {
    let dir = Temp::new("span-statistics");
    let db = dir.db(false);
    call(&db, "create", &points()).unwrap();
    append(&db, rows());
    let queries = queries();
    let expected: Vec<_> = queries
        .iter()
        .map(|q| call(&db, "aggregate", q).unwrap())
        .collect();
    call(&db, "flush", &json!({})).unwrap();
    for _ in 0..2 {
        for (i, q) in queries.iter().enumerate() {
            assert_eq!(call(&db, "aggregate", q).unwrap(), expected[i], "{q}");
        }
    }
    #[cfg(feature = "sql")]
    {
        let q = json!({"sql":"SELECT count(*),sum(watts) FROM points WHERE state IN ('b','ab')"});
        let row = &expected[2]["rows"][0];
        assert_eq!(
            call(&db, "sql", &q).unwrap()["rows"],
            json!([[row[1], row[3]]])
        );
    }
    let preview = call(
        &db,
        "delete",
        &json!({"tables":["points"],"start":0,"end":5500,
                                            "filters":[["state","eq","ab"]],"dry_run":true}),
    )
    .unwrap();
    assert!(preview["total"].as_u64().unwrap() > 0);
    call(
        &db,
        "delete",
        &json!({"dry_run":false,"confirmation":preview["confirmation"]}),
    )
    .unwrap();
    append(
        &db,
        json!([[7, 83, "ab", "a", -123, null], [31, 49, "b", "b", -234, 8]]),
    );
    for q in &queries {
        let mut raw = q.clone();
        raw["use_block_stats"] = json!(false);
        assert_eq!(
            call(&db, "aggregate", q).unwrap(),
            call(&db, "aggregate", &raw).unwrap(),
            "{q}"
        );
    }
    call(&db, "flush", &json!({})).unwrap();
    drop(db);
    let ro = dir.db(true);
    for q in &queries {
        let mut raw = q.clone();
        raw["use_block_stats"] = json!(false);
        assert_eq!(
            call(&ro, "aggregate", q).unwrap(),
            call(&ro, "aggregate", &raw).unwrap(),
            "{q}"
        );
    }
}

#[test]
fn integer_ranks_merge_unflushed_outliers_and_preserve_interpolation() {
    let dir = Temp::new("rank-boundaries");
    let db = dir.db(false);
    call(&db, "create", &points()).unwrap();
    append(&db, rows());
    call(&db, "flush", &json!({})).unwrap();
    append(
        &db,
        json!([
            [801, 9, "aa", "a", -40, -1],
            [902, 6, "b", "b", 20, 0],
            [901, 5, "a", "b", 0, 65535],
            [903, 7, "aa", "a", 9, 65536],
            [904, 7, "aa", "a", 11, null],
            [905, 11, "aa", "a", 10, 9007199254740993i64]
        ]),
    );
    let q = json!({"table":"points","start":0,"end":10000,"interval":10000,
        "aggregates":[["count","*"],["count","extra"],["min","extra"],["max","extra"],
            ["sum","extra"],["percentile","extra",0.0],["percentile","extra",0.00002],
            ["median","extra"],["percentile","extra",0.95],
            ["percentile","extra",0.99997],["percentile","extra",1.0]]});
    let mut filtered = q.clone();
    filtered["filters"] = json!([["state", "eq", "aa"]]);
    let mut mixed = q.clone();
    mixed["aggregates"] = json!([
        ["percentile", "time", 0.3],
        ["percentile", "watts", 0.99],
        ["median", "extra"]
    ]);
    for flushed in [false, true] {
        if flushed {
            call(&db, "flush", &json!({})).unwrap();
        }
        for req in [&q, &filtered, &mixed] {
            let mut raw = req.clone();
            raw["use_block_stats"] = json!(false);
            assert_eq!(
                call(&db, "aggregate", req).unwrap(),
                call(&db, "aggregate", &raw).unwrap()
            );
        }
    }
}

#[test]
#[cfg(feature = "sql")]
fn tagged_sql_ranges_use_the_native_reducer_and_match_json() {
    let dir = Temp::new("tagged-range");
    let db = dir.db(false);
    call(&db, "create", &points()).unwrap();
    append(&db, rows());
    let native = queries().remove(9);
    let want = call(&db, "aggregate", &native).unwrap();
    let statement = "SELECT count(*), count(watts), sum(watts), avg(watts) FROM points \
                     WHERE watts > 45 AND phase = 'b' AND state IN ('aa','ab')";
    let plan = call(&db, "sql", &json!({"sql":format!("EXPLAIN {statement}")})).unwrap();
    assert_eq!(plan["operation"], "aggregate");
    assert_eq!(plan["request"]["filters"], native["filters"]);
    for flushed in [false, true] {
        if flushed {
            call(&db, "flush", &json!({})).unwrap();
        }
        for _ in 0..2 {
            let result = call(&db, "sql", &json!({"sql":statement})).unwrap();
            assert_eq!(
                result["rows"],
                json!([&want["rows"][0].as_array().unwrap()[1..]])
            );
            assert_eq!(call(&db, "aggregate", &native).unwrap(), want);
        }
    }
}

#[test]
fn filters_can_be_the_first_scan_of_a_span() {
    let dir = Temp::new("cold-filter");
    let db = dir.db(false);
    call(&db, "create", &points()).unwrap();
    let mut batch = rows();
    batch[15000][4] = json!(65536);
    append(&db, batch);
    let mut qs = queries();
    for (col, op, n) in [("offset", "lt", -100), ("offset", "gt", 65535)] {
        qs.push(
            json!({"table":"points","start":0,"end":10000,"interval":10000,
            "filters":[[col,op,n]], "aggregates":[["count","*"],["sum",col],["avg",col]]}),
        );
    }
    let expected: Vec<_> = qs
        .iter()
        .map(|q| call(&db, "aggregate", q).unwrap())
        .collect();
    call(&db, "flush", &json!({})).unwrap();
    for i in [3, 1, 2, 7, 8, 6, 9, 10, qs.len() - 2, qs.len() - 1] {
        assert_eq!(
            call(&db, "aggregate", &qs[i]).unwrap(),
            expected[i],
            "{}",
            qs[i]
        );
    }
}

#[test]
fn warmed_index_pages_still_require_the_original_checksum() {
    let dir = Temp::new("span-index-damage");
    let db = dir.db(false);
    call(&db, "create", &points()).unwrap();
    append(&db, rows());
    call(&db, "flush", &json!({})).unwrap();
    let q = queries().remove(0);
    call(&db, "aggregate", &q).unwrap();
    let file = fs::read_dir(dir.dataset())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let mut data = fs::read(&file).unwrap();
    let marker = br#""digest":""#;
    let pos = data
        .windows(marker.len())
        .position(|w| w == marker)
        .unwrap()
        + marker.len();
    data[pos] = if data[pos] == b'0' { b'1' } else { b'0' };
    fs::write(file, data).unwrap();
    assert!(call(&db, "aggregate", &q).unwrap_err().starts_with("503"));
}

#[test]
fn warmed_summaries_do_not_hide_modified_selected_columns() {
    let dir = Temp::new("span-damage");
    let db = dir.db(false);
    call(&db, "create", &points()).unwrap();
    append(&db, rows());
    call(&db, "flush", &json!({})).unwrap();
    let q = queries().remove(0);
    call(&db, "aggregate", &q).unwrap();
    drop(db);
    let file = fs::read_dir(dir.dataset())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let mut data = fs::read(&file).unwrap();
    let frame = data
        .windows(4)
        .position(|w| w == b"BTC4" || w == b"BTC3")
        .unwrap();
    let time_frame = u32::from_be_bytes(data[frame + 16..frame + 20].try_into().unwrap()) as usize;
    data[frame + 12 + 40 + time_frame + 40] ^= 1;
    fs::write(file, data).unwrap();
    assert!(
        call(&dir.db(true), "aggregate", &q)
            .unwrap_err()
            .starts_with("503")
    );
}

#[test]
fn numeric_equality_with_interpolated_percentiles_excludes_nulls() {
    let dir = Temp::new("percentile-equality");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0, -1, "x"], [1, null, "y"], [2, 4, "a"], [3, 10, "b"]]));
    for persisted in [false, true] {
        if persisted {
            call(&db, "flush", &json!({})).unwrap();
        }
        for (op, expected) in [
            ("eq", json!([[0, 1, -1.0]])),
            ("ne", json!([[0, 2, 7.0]])),
            ("lte", json!([[0, 1, -1.0]])),
            ("gte", json!([[0, 3, 4.0]])),
        ] {
            let q = json!({"table":"points","start":0,"end":10,"interval":10,
                "filters":[["watts",op,-1]],"aggregates":[["count","*"],["percentile","watts",0.5]]});
            assert_eq!(call(&db, "aggregate", &q).unwrap()["rows"], expected);
        }
    }
}

#[test]
fn legacy_json_statistics_do_not_change_with_the_filter_plan() {
    let dir = Temp::new("legacy-statistics");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0,45,"a"],[1,67,"b"],[2,32,"a"],[3,null,"b"]]));
    for flushed in [false, true] {
        if flushed {
            call(&db, "flush", &json!({})).unwrap();
        }
        for filters in [
            json!([]),
            json!([["watts","gt",0]]),
            json!([["state","in",["a","b"]]]),
        ] {
            for (name, pair, single) in [
                ("variance", json!(121.0), json!(0.0)),
                ("stddev", json!(11.0), json!(0.0)),
                ("variance_sample", json!(242.0), Value::Null),
                ("median", json!(45), json!(32)),
                ("p95", json!(67), json!(32)),
            ] {
                let mut q = json!({"table":"points","start":0,"end":4,"interval":2,
                    "aggregates":[["count","watts"],[name,"watts"]]});
                if filters != json!([]) {
                    q["filters"] = filters.clone();
                }
                assert_eq!(
                    call(&db, "aggregate", &q).unwrap()["rows"],
                    json!([[0,2,pair],[2,1,single]]),
                    "{name} {filters} flushed={flushed}"
                );
            }
        }
    }
}

#[test]
fn legacy_json_membership_preserves_types_nulls_and_list_limits() {
    let dir = Temp::new("legacy-membership");
    let db = dir.db(false);
    call(&db, "create", &profile("continuous")).unwrap();
    append(&db, json!([[0,1,"a"],[1,2,"b"],[2,null,"a"],[3,3,"a"]]));
    let numbers: Vec<i64> = (3..1028).collect();
    let names = vec!["a"; 1025];
    for flushed in [false, true] {
        if flushed {
            call(&db, "flush", &json!({})).unwrap();
        }
        for (filters, expected) in [
            (json!([["watts","in",[1,3]]]), json!([0,3])),
            (json!([["watts","not_in",[1,3]]]), json!([1])),
            (json!([["watts","in",numbers]]), json!([3])),
            (json!([["state","in",names]]), json!([0,2,3])),
            (json!([["state","in",["a"]],["watts","is_null"]]), json!([2])),
        ] {
            let mut q = json!({"table":"points","start":0,"end":4,"filters":filters});
            let rows = call(&db, "query", &q).unwrap();
            let times: Vec<_> = rows["rows"].as_array().unwrap().iter().map(|r| &r[0]).collect();
            assert_eq!(json!(times), expected);
            q["interval"] = json!(4);
            q["aggregates"] = json!([["count","*"]]);
            let counts = call(&db, "aggregate", &q).unwrap();
            assert_eq!(counts["rows"], json!([[0,expected.as_array().unwrap().len()]]));
        }
    }
}
