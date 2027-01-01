#![cfg(any(feature = "breaktest", not(feature = "generic")))]
use breaktest_db::Embedded;
use bt_ingest::{Batch, Request, Series};
use serde_json::{Value, json};
use std::collections::HashMap;

fn sample() -> Batch {
    Batch {
        tag_sets: vec![
            vec![("service".into(), "api".into())],
            vec![("service".into(), "store".into())],
        ],
        series: [(true, 1), (false, 1), (true, 2)]
            .into_iter()
            .map(|(success, tag_set)| Series {
                run_id: "demo".into(),
                location: "west".into(),
                transaction: Some("shop".into()),
                sampler: "POST".into(),
                success,
                code: if success { "200" } else { "503" }.into(),
                tag_set,
            })
            .collect(),
        requests: [100, 200, 300]
            .into_iter()
            .enumerate()
            .map(|(id, elapsed)| Request {
                time: id as i64 + 1,
                series: id as u32,
                elapsed,
                ..Default::default()
            })
            .collect(),
        tables: vec![(
            "tagged_transactions".into(),
            vec![vec![
                Some(2i64.to_be_bytes().to_vec()),
                Some(b"demo".to_vec()),
                Some(b"west".to_vec()),
                Some(b"shop".to_vec()),
                Some(vec![1]),
                Some(vec![0; 4]),
                Some(vec![0; 4]),
                Some(50i32.to_be_bytes().to_vec()),
                Some(br#"[["tier","premium"]]"#.to_vec()),
            ]],
        )],
        metadata: vec![(1, vec![("trace".into(), "secret".into())])],
        ..Default::default()
    }
}
const PATH: &str = "/runs/demo/ingest/batch";
fn query(db: &Embedded, q: Value) -> Value {
    db.admin("/runs/demo/query", &q).unwrap()
}
#[test]
fn shared_sets_survive_retries_mixed_status_seal_and_reopen() {
    let root = std::env::temp_dir().join(format!("bt-request-tags-{}", std::process::id()));
    let admin = "a".repeat(48);
    let db = Embedded::open(&root, admin.clone(), false).unwrap();
    let token = "b".repeat(48);
    let cfg=db.admin("/runs/create",&json!({"run_id":"demo","source_tokens":[token],"origin_us":0,"max_tag_sets":2,"max_tagged_series":3,"tag_rollups":true,"run_tags":{"env":"dev","service":"default"}})).unwrap();
    let mut h = HashMap::from([
        ("authorization".into(), format!("Bearer {token}")),
        (
            "x-incarnation".into(),
            cfg["incarnation"].as_str().unwrap().into(),
        ),
        ("x-sequence".into(), "1".into()),
        ("content-type".into(), bt_ingest::CONTENT_TYPE_V2.into()),
    ]);
    let b = sample();
    db.ingest_typed(PATH, &h, &b).unwrap();
    let tx = Batch {
        tables: b.tables.clone(),
        ..Batch::default()
    };
    assert_eq!(tx.content_type(), bt_ingest::CONTENT_TYPE_V2);
    assert_eq!(
        bt_ingest::decode(&bt_ingest::encode(&tx).unwrap()).unwrap(),
        tx
    );
    let wire = bt_ingest::encode(&b).unwrap();
    assert_eq!(db.dispatch(PATH, &h, &wire).unwrap()["duplicate"], true);
    let mut changed = b.clone();
    changed.tag_sets[0][0].1 = "new".into();
    assert!(
        db.ingest_typed(PATH, &h, &changed)
            .unwrap_err()
            .starts_with("409")
    );
    h.insert("x-sequence".into(), "2".into());
    assert!(
        db.ingest_typed(PATH, &h, &changed)
            .unwrap_err()
            .starts_with("413")
    );
    changed = b.clone();
    changed.series[0].sampler = "other".into();
    assert!(
        db.ingest_typed(PATH, &h, &changed)
            .unwrap_err()
            .starts_with("413")
    );
    h.insert("x-watermark-us".into(), "1000000".into());
    db.dispatch(PATH, &h, &wire).unwrap();
    let check = |db: &Embedded| {
        let tags = query(db, json!({"table":"tags"}));
        assert_eq!(tags["series"], 3);
        assert_eq!(tags["tag_sets"], 2);
        assert_eq!(tags["tags"]["service"], json!(["api", "store"]));
        assert!(!tags.to_string().contains("secret"));
        let mut q = json!({"table":"requests_by_tag","start_us":0,"end_us":1000000,"tag_filters":{"env":"dev","location":"west"},"group_by":["service"]});
        let rolled = query(db, q.clone());
        assert_eq!(rolled["rollup"], true);
        assert_eq!(
            rolled["rows"],
            json!([
                [0, "api", 4, 2, 150.0, 200.0, 200.0],
                [0, "store", 2, 0, 300.0, 300.0, 300.0]
            ])
        );
        q["end_us"] = json!(999999);
        let raw = query(db, q.clone());
        assert_eq!(raw["rollup"], false);
        assert_eq!(raw["rows"], rolled["rows"]);
        q["tag_filters"] = json!({"success":"false"});
        assert_eq!(query(db, q)["rows"][0][2], 2);
        let tx = query(
            db,
            json!({"table":"transactions_by_tag","start_us":0,"end_us":1000000,"tag_filters":{"tier":"premium"},"group_by":["transaction"]}),
        );
        assert_eq!(tx["rows"], json!([[0, "shop", 2, 0, 50.0, 50.0, 50.0]]));
        let meta = query(
            db,
            json!({"table":"request_metadata","start_us":0,"end_us":1000000}),
        );
        assert_eq!(meta["rows"].as_array().unwrap().len(), 2);
        assert_eq!(meta["rows"][0][4]["trace"], "secret");
    };
    check(&db);
    db.dispatch("/runs/demo/finish", &h, b"").unwrap();
    db.admin("/runs/demo/prepare-finalize", &json!({})).unwrap();
    db.admin("/runs/demo/finalize", &json!({})).unwrap();
    drop(db);
    let db = Embedded::open(&root, admin, false).unwrap();
    check(&db);
    db.admin(
        "/runs/demo/trim",
        &json!({"target_run_id":"trimmed","start_us":0,"end_us":3}),
    )
    .unwrap();
    for (table, n) in [("requests_by_tag", 4), ("transactions_by_tag", 2)] {
        let r = db
            .admin(
                "/runs/trimmed/query",
                &json!({"table":table,"start_us":0,"end_us":3,"group_by":["run_id"]}),
            )
            .unwrap();
        assert_eq!(r["rows"][0][1], "trimmed");
        assert_eq!(r["rows"][0][2], n);
    }
    let r = db
        .admin("/runs/trimmed/query", &json!({"table":"tags"}))
        .unwrap();
    assert_eq!(r["tags"]["service"], json!(["api"]));
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn projected_rollups_merge_series_and_fall_back_for_other_dimensions() {
    let root = std::env::temp_dir().join(format!("bt-rollup-tags-{}", std::process::id()));
    let db = Embedded::open(&root, "a".repeat(48), false).unwrap();
    let token = "b".repeat(48);
    let mut config = json!({"run_id":"demo","source_tokens":[token],"origin_us":0,"tag_rollups":true,"tag_rollup_by":["service"],"tag_rollup_us":0,"max_tag_values":2});
    assert!(db.admin("/runs/create", &config).is_err());
    config["tag_rollup_us"] = json!(5_000_000);
    let cfg = db.admin("/runs/create", &config).unwrap();
    let mut h = HashMap::from([
        ("authorization".into(), format!("Bearer {token}")),
        (
            "x-incarnation".into(),
            cfg["incarnation"].as_str().unwrap().into(),
        ),
        ("x-sequence".into(), "1".into()),
    ]);
    let mut b = sample();
    b.tag_sets[1][0].1 = "api".into();
    for (i, pairs) in b.tag_sets.iter_mut().enumerate() {
        pairs.push(("variant".into(), i.to_string()));
    }
    db.ingest_typed(PATH, &h, &b).unwrap();
    let mut q =
        json!({"table":"requests_by_tag","start_us":0,"end_us":5000000,"group_by":["service"]});
    let r = query(&db, q.clone());
    assert_eq!(r["rollup"], true);
    assert_eq!(r["rows"], json!([[0, "api", 3, 1, 200.0, 290.0, 298.0]]));
    q["tag_filters"] = json!({"variant":"1"});
    let r = query(&db, q);
    assert_eq!(r["rollup"], false);
    assert_eq!(r["rows"][0][2], 1);
    h.insert("x-sequence".into(), "2".into());
    b.tag_sets[1][1].1 = "new".into();
    assert!(
        db.ingest_typed(PATH, &h, &b)
            .unwrap_err()
            .starts_with("413 tag value")
    );
    let plain = Batch {
        series: vec![Series {
            run_id: "demo".into(),
            sampler: "POST".into(),
            success: true,
            ..Default::default()
        }],
        requests: vec![Request {
            time: 4,
            elapsed: 100,
            ..Default::default()
        }],
        ..Default::default()
    };
    db.ingest_typed(PATH, &h, &plain).unwrap();
    let mixed = query(
        &db,
        json!({"table":"requests_by_tag","start_us":0,"end_us":5000000,"group_by":["service"]}),
    );
    assert_eq!(mixed["rows"][0][1], Value::Null);
    assert_eq!(mixed["rows"][0][2], 1);
    assert_eq!(mixed["rows"][1][2], 3);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn permuted_wire_ids_retain_tags_and_dense_payloads_after_reopen() {
    let root = std::env::temp_dir().join(format!("bt-wire-tags-{}", std::process::id()));
    let admin = "a".repeat(48);
    let db = Embedded::open(&root, admin.clone(), false).unwrap();
    let token = "b".repeat(48);
    let mut config = json!({"run_id":"demo","source_tokens":[token],"origin_us":0,
        "max_tag_values":2,"tag_rollups":true,"tag_rollup_by":["service"],
        "compact_request_columns":1});
    assert!(db.admin("/runs/create", &config).is_err());
    config["compact_request_columns"] = json!(true);
    let cfg = db.admin("/runs/create", &config).unwrap();
    let mut h = HashMap::from([
        ("authorization".into(), format!("Bearer {token}")),
        (
            "x-incarnation".into(),
            cfg["incarnation"].as_str().unwrap().into(),
        ),
        ("x-sequence".into(), "1".into()),
        ("content-type".into(), bt_ingest::CONTENT_TYPE_V2.into()),
    ]);
    let mut b = sample();
    b.tables.clear();
    b.metadata.clear();
    b.tag_sets[0][0].1 = "api\"v1".into();
    for r in &mut b.requests {
        r.sent = r.elapsed + 5;
        r.received = 10000 - r.elapsed;
        r.latency = r.elapsed / 2;
    }
    db.dispatch(PATH, &h, &bt_ingest::encode(&b).unwrap())
        .unwrap();
    h.insert("x-sequence".into(), "2".into());
    b.tag_sets.reverse();
    b.series.reverse();
    for s in &mut b.series {
        s.tag_set = 3 - s.tag_set;
    }
    for r in &mut b.requests {
        r.series = 2 - r.series;
    }
    let mut encoder = bt_ingest::Encoder::default();
    let plain = encoder.encode_plain(&b).unwrap();
    db.dispatch(PATH, &h, plain).unwrap();
    assert_eq!(
        db.dispatch(PATH, &h, &bt_ingest::encode(&b).unwrap())
            .unwrap()["duplicate"],
        true
    );
    h.insert("x-sequence".into(), "3".into());
    let mut bad = b.clone();
    bad.tag_sets[0][0].1 = "unadmitted".into();
    for _ in 0..2 {
        assert!(
            db.dispatch(PATH, &h, &bt_ingest::encode(&bad).unwrap())
                .unwrap_err()
                .starts_with("413")
        );
    }
    h.insert("x-watermark-us".into(), "1000000".into());
    db.dispatch(PATH, &h, plain).unwrap();
    let check = |db: &Embedded| {
        for end in [999999, 1000000] {
            let stats = query(
                db,
                json!({"table":"requests_by_tag","group_by":["service"],"start_us":0,"end_us":end}),
            );
            assert_eq!(stats["rollup"], end == 1000000);
            assert_eq!(
                stats["rows"],
                json!([
                    [0, "api\"v1", 6, 3, 150.0, 200.0, 200.0],
                    [0, "store", 3, 0, 300.0, 300.0, 300.0]
                ])
            );
        }
        let raw = query(
            db,
            json!({"table":"requests_raw","start_us":0,"end_us":1000000,"limit":20}),
        );
        assert_eq!(raw["rows"].as_array().unwrap().len(), 9);
        for row in raw["rows"].as_array().unwrap() {
            let ms = row[11].as_i64().unwrap();
            assert_eq!(row[6], ms + 5);
            assert_eq!(row[7], 10000 - ms);
            assert_eq!(row[10], ms / 2);
        }
    };
    check(&db);
    db.dispatch("/runs/demo/finish", &h, b"").unwrap();
    db.admin("/runs/demo/prepare-finalize", &json!({})).unwrap();
    db.admin("/runs/demo/finalize", &json!({})).unwrap();
    drop(db);
    let db = Embedded::open(&root, admin, false).unwrap();
    check(&db);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn shared_wire_keys_stay_source_local_when_dictionary_slots_collide() {
    let root = std::env::temp_dir().join(format!("bt-source-tags-{}", std::process::id()));
    let db = Embedded::open(&root, "a".repeat(48), false).unwrap();
    let tokens: Vec<_> = (0..5)
        .map(|id| format!("producer-{id}").repeat(5))
        .collect();
    let cfg = db
        .admin(
            "/runs/create",
            &json!({
                "run_id":"demo","source_tokens":tokens,"origin_us":0,
                "tag_rollups":true,"tag_rollup_by":["service","source"]
            }),
        )
        .unwrap();
    // Sources 0 and 4 share a cache slot. All five send the same series
    // bytes, but observe different durations and rotate tags independently.
    for seq in 1..=12 {
        for (src, token) in tokens.iter().enumerate() {
            let h = HashMap::from([
                ("authorization".into(), format!("Bearer {token}")),
                (
                    "x-incarnation".into(),
                    cfg["incarnation"].as_str().unwrap().into(),
                ),
                ("x-sequence".into(), seq.to_string()),
                ("content-type".into(), bt_ingest::CONTENT_TYPE_V2.into()),
            ]);
            let mut b = sample();
            b.tables.clear();
            b.metadata.clear();
            for r in &mut b.requests {
                r.elapsed += 1000 * src as i32;
                r.time += seq * 10;
            }
            if (src + seq as usize) % 2 == 0 {
                b.tag_sets.reverse();
                for s in &mut b.series {
                    s.tag_set = 3 - s.tag_set;
                }
            }
            db.dispatch(PATH, &h, &bt_ingest::encode(&b).unwrap())
                .unwrap();
        }
    }
    for end in [999999, 1000000] {
        let q = query(
            &db,
            json!({"table":"requests_by_tag","tag_filters":{"service":"store"},
            "group_by":["source"],"start_us":0,"end_us":end}),
        );
        assert_eq!(q["rollup"], end == 1000000);
        let rows = q["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 5);
        for (id, row) in rows.iter().enumerate() {
            let ms = (300 + 1000 * id) as f64;
            assert_eq!(row, &json!([0, id.to_string(), 12, 0, ms, ms, ms]));
        }
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn whole_range_counters_match_bucketed_queries_at_dense_boundaries() {
    let root = std::env::temp_dir().join(format!("bt-dense-tags-{}", std::process::id()));
    let db = Embedded::open(&root, "a".repeat(48), false).unwrap();
    let token = "b".repeat(48);
    let cfg = db
        .admin(
            "/runs/create",
            &json!({
                "run_id":"demo","source_tokens":[token],"origin_us":0
            }),
        )
        .unwrap();
    let h = HashMap::from([
        ("authorization".into(), format!("Bearer {token}")),
        (
            "x-incarnation".into(),
            cfg["incarnation"].as_str().unwrap().into(),
        ),
        ("x-sequence".into(), "1".into()),
    ]);
    let mut b = sample();
    b.tables.clear();
    b.metadata.clear();
    b.requests.clear();
    let times = [0, 1, 255, 256, 511, 65535, 255, 255, 0, 50, 175, 1024];
    for i in 0..3000 {
        b.requests.push(Request {
            time: i,
            series: (i % 3) as u32,
            elapsed: times[(i / 3) as usize % times.len()],
            ..Default::default()
        });
    }
    db.ingest_typed(PATH, &h, &b).unwrap();
    for filter in [
        json!({}),
        json!({"service":"api"}),
        json!({"service":"missing"}),
    ] {
        let mut q = json!({"table":"requests_by_tag","group_by":["service"],"tag_filters":filter,
                         "start_us":0,"end_us":2000000});
        let single = query(&db, q.clone());
        q["bucket_us"] = json!(1000000);
        let bucketed = query(&db, q);
        assert_eq!(single["rows"], bucketed["rows"]);
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn discovery_predicates_ranked_buckets_and_source_preserving_format_copy() {
    let root = std::env::temp_dir().join(format!("bt-rich-tags-{}", std::process::id()));
    let admin = "a".repeat(48);
    let db = Embedded::open(&root, admin.clone(), false).unwrap();
    let tokens = ["b".repeat(48), "c".repeat(48)];
    let cfg = db
        .admin(
            "/runs/create",
            &json!({"run_id":"demo","source_tokens":tokens,"origin_us":0,
        "tag_rollups":true,"tag_rollup_by":["service","source"],"run_tags":{"stage":"test"}}),
        )
        .unwrap();
    for (i, token) in tokens.iter().enumerate() {
        let mut h = HashMap::from([
            ("authorization".into(), format!("Bearer {token}")),
            (
                "x-incarnation".into(),
                cfg["incarnation"].as_str().unwrap().into(),
            ),
        ]);
        for sec in 0..2 {
            let mut b = sample();
            for r in &mut b.requests {
                r.time += sec * 1_000_000;
                r.elapsed += 1000 * i as i32;
            }
            b.tables[0].1[0][0] = Some((sec * 1_000_000 + 2).to_be_bytes().to_vec());
            h.insert("x-sequence".into(), (sec + 1).to_string());
            db.ingest_typed(PATH, &h, &b).unwrap();
        }
        db.dispatch("/runs/demo/finish", &h, b"").unwrap();
    }
    db.admin("/runs/demo/prepare-finalize", &json!({})).unwrap();
    db.admin("/runs/demo/finalize", &json!({})).unwrap();
    let discovery = query(&db, json!({"table":"tags","tag_filters":{"source":["1"]}}));
    assert_eq!(discovery["matching_series"], 3);
    assert_eq!(discovery["cardinality"]["service"], 2);
    assert_eq!(discovery["recommended_tag_rollup_by"], json!(["service"]));
    assert_eq!(discovery["tags"]["source"], json!(["1"]));
    let mut q = json!({"table":"requests_by_tag","group_by":["service"],"top_n":1,"rank_by":"p95_ms",
        "start_us":0,"end_us":2000000,"bucket_us":1000000,
        "tag_filters":{"service":{"regex":"^(store|api)$"},"source":{"in":["1","0"]}}});
    let best = query(&db, q.clone());
    assert_eq!(best["rollup"], true);
    assert_eq!(best["rows"].as_array().unwrap().len(), 2);
    for row in best["rows"].as_array().unwrap() {
        assert_eq!(row[1], "store");
    }
    q.as_object_mut().unwrap().remove("top_n");
    q["bottom_n"] = json!(1);
    q["tag_filters"] =
        json!({"missing":{"exists":false},"stage":{"exists":true},"source":{"not_in":["0"]}});
    let low = query(&db, q.clone());
    assert_eq!(low["rollup"], false);
    assert_eq!(low["rows"][0][1], "api");
    assert_eq!(low["rows"][0][2], 2);
    assert_eq!(low["rows"][0][4], 1150.);
    for invalid in [
        json!({"regex":"("}),
        json!([]),
        json!({"exists":1}),
        json!({"in":["api"],"regex":"api"}),
    ] {
        q["tag_filters"] = json!({"service":invalid});
        assert!(
            db.admin("/runs/demo/query", &q)
                .unwrap_err()
                .starts_with("400")
        );
    }
    q["table"] = json!("transactions_by_tag");
    q["group_by"] = json!(["tier"]);
    q["tag_filters"] = json!({"tier":{"regex":"^prem"}});
    assert_eq!(query(&db, q)["rows"][0][2], 2);
    for request in [
        json!({"start_us":0,"end_us":1000000,"compact_request_columns":false}),
        json!({"start_us":0,"end_us":1000000,"target_run_id":"demo","compact_request_columns":true}),
        json!({"start_us":0,"end_us":1000000,"target_run_id":"legacy","compact_request_columns":null}),
    ] {
        assert!(db.admin("/runs/demo/trim", &request).unwrap_err().starts_with("400"));
    }
    let copy = json!({"target_run_id":"legacy","start_us":0,"end_us":2000000,"compact_request_columns":false});
    let result = db.admin("/runs/demo/trim", &copy).unwrap();
    assert_eq!(result["bundle"]["storage_format_version"], 2);
    assert!(db.admin("/runs/demo/trim", &copy).is_err());
    // Deprecated compact_request_columns=true is accepted as a no-op and writes canonical v2.
    let copy2 = db.admin("/runs/legacy/trim", &json!({"target_run_id":"dense","start_us":0,"end_us":2000000,"compact_request_columns":true})).unwrap();
    assert_eq!(copy2["bundle"]["storage_format_version"], 2);
    drop(db);
    let db = Embedded::open(&root, admin, false).unwrap();
    for table in ["requests_by_tag", "transactions_by_tag", "request_metadata"] {
        let q =
            json!({"table":table,"start_us":0,"end_us":2000000,"group_by":["source","service"]});
        let expected = query(&db, q.clone());
        for name in ["legacy", "dense"] {
            let actual = db.admin(&format!("/runs/{name}/query"), &q).unwrap();
            assert_eq!(expected["rows"], actual["rows"], "{table}");
        }
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
