use super::*;

fn monthly(s: &Server) {
    let spec = json!({"version":1,"lifecycle":"continuous",
        "settings":{"partition":"month","flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,"durable_writes":true},
        "tables":{"states":[["time","timestamp_s",false],["watts","int64",false]]}});
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
}

#[test]
fn additive_schema_preserves_history_and_wal() {
    let mut s = server();
    monthly(&s);
    let append = "/datasets/demo/append";
    let alter = "/datasets/demo/alter";
    let first = gzip(br#"{"table":"states","rows":[[1,10],[2,20]]}"#);
    s.post(append, "r", true, &first, 403);
    s.post(append, "a", true, &first[..first.len() - 1], 400);
    s.post(append, "a", true, &gzip(&vec![0; (8 << 20) + 1]), 413);
    s.post(append, "a", true, &first, 200);
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    let dir = s.root.join(".datasets/dataset-demo");
    let path = fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    let original = fs::read(&path).unwrap();
    let original_profile = fs::read(dir.join("profile.json")).unwrap();
    for invalid in [
        r#"{}"#,
        r#"{"drop_tables":["states"]}"#,
        r#"{"add_columns":{"states":[["watts","int64",true]]}}"#,
        r#"{"add_columns":{"states":[["k","int64",false]]}}"#,
        r#"{"add_columns":{"states":[["k","bad",true]]}}"#,
        r#"{"add_tables":{"new":[["time","text",true]]}}"#,
    ] {
        s.post(alter, "a", false, invalid.as_bytes(), 400);
    }
    let add=br#"{"add_columns":{"states":[["brightness","float64",true]]},"add_tables":{"weather":[["time","timestamp_s",false],["temp","int32",true]]}}"#;
    s.post(alter, "r", false, add, 403);
    s.post(alter, "a", false, add, 200);
    assert_eq!(fs::read(path).unwrap(), original);
    s.post(
        append,
        "a",
        false,
        br#"{"table":"states","rows":[[3,30,1.5]]}"#,
        200,
    );
    s.post(
        alter,
        "a",
        false,
        br#"{"add_columns":{"states":[["label","text",true]]}}"#,
        200,
    );
    s.post(
        append,
        "a",
        false,
        br#"{"table":"states","rows":[[4,40,null,"z"]]}"#,
        200,
    );
    s.post(
        append,
        "a",
        false,
        br#"{"table":"weather","rows":[[1,23]]}"#,
        200,
    );
    s.reboot();
    let q = br#"{"table":"states","start":0,"end":10}"#;
    let expected = json!([
        [1, 10, null, null],
        [2, 20, null, null],
        [3, 30, 1.5, null],
        [4, 40, null, "z"]
    ]);
    for _ in 0..2 {
        assert_eq!(
            s.post("/datasets/demo/query", "r", false, q, 200)["rows"],
            expected
        );
        assert_eq!(
            s.post(
                "/datasets/demo/query",
                "r",
                false,
                br#"{"table":"weather","start":0,"end":10}"#,
                200
            )["rows"],
            json!([[1, 23]])
        );
        assert_eq!(s.post("/datasets/demo/aggregate","r",false,br#"{"table":"states","start":0,"end":10,"interval":10,"aggregates":[["count","*"],["count","brightness"],["avg","brightness"],["last","label"]]}"#,200)["rows"],json!([[0,4,1,1.5,"z"]]));
        s.post("/datasets/demo/flush", "a", false, b"{}", 200);
        assert_eq!(
            s.post("/datasets/demo/upgrade", "a", false, b"{}", 200)["upgraded"],
            false
        );
        assert_eq!(
            fs::read(dir.join("profile.json")).unwrap(),
            original_profile
        );
        s.reboot_with_direct(true);
    }
}

#[test]
fn closed_month_repacked_and_reopened() {
    let mut s = server();
    monthly(&s);
    for i in 0..20 {
        let batch = json!({"table":"states","rows":[[i,i]]});
        s.post(
            "/datasets/demo/append",
            "a",
            false,
            batch.to_string().as_bytes(),
            200,
        );
        s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    }
    let status = || {
        s.post(
            "/datasets/demo/status",
            "a",
            false,
            br#"{"maintenance_plan":true}"#,
            200,
        )
    };
    let old = status();
    assert_eq!(old["maintenance_plan"]["period_publications"]["197001"], 20);
    fs::write(
        s.root.join("server.toml"),
        format!(
            "[server]\ndata_dir = {:?}\nlisten = {:?}\n[databases.demo]\nauto_compact_after = 5\n",
            s.root, s.addr
        ),
    )
    .unwrap();
    s.reboot();
    for _ in 0..100 {
        let after = s.post(
            "/datasets/demo/status",
            "a",
            false,
            br#"{"maintenance_plan":true}"#,
            200,
        );
        if after["maintenance_plan"]["period_publications"]["197001"] == 1 {
            assert!(
                after["container_bytes"].as_u64().unwrap()
                    < old["container_bytes"].as_u64().unwrap()
            );
            s.reboot();
            let rows = s.post(
                "/datasets/demo/query",
                "a",
                false,
                br#"{"table":"states","start":0,"end":20}"#,
                200,
            );
            assert_eq!(
                rows["rows"],
                json!((0..20).map(|i| [i, i]).collect::<Vec<_>>())
            );
            // The replacement shard must accept late writes in the same month.
            s.post(
                "/datasets/demo/append",
                "a",
                false,
                br#"{"table":"states","rows":[[5,500]]}"#,
                200,
            );
            s.post("/datasets/demo/flush", "a", false, b"{}", 200);
            s.reboot();
            let rows = s.post(
                "/datasets/demo/query",
                "a",
                false,
                br#"{"table":"states","start":0,"end":20}"#,
                200,
            );
            assert_eq!(rows["rows"].as_array().unwrap().len(), 21);
            assert!(rows["rows"].as_array().unwrap().contains(&json!([5, 500])));
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("compactor did not publish");
}

#[test]
fn evolved_projected_columns_preserve_nulls_and_integrity() {
    // Both writer switches are process-wide. Isolate from other tests.
    if std::env::var("BREAKTEST_DB_BLOCK_STATS").as_deref() != Ok("1")
        || std::env::var("BREAKTEST_DB_COLUMN_INTEGRITY").as_deref() != Ok("1")
    {
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .env("BREAKTEST_DB_BLOCK_STATS", "1")
                .env("BREAKTEST_DB_COLUMN_INTEGRITY", "1")
                .args([
                    "--exact",
                    "evolution::evolved_projected_columns_preserve_nulls_and_integrity"
                ])
                .status()
                .unwrap()
                .success()
        );
        return;
    }
    let mut s = server();
    let spec = json!({"version":1,"lifecycle":"continuous",
        "settings":{"partition":"month","flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,"max_block_rows":512},
        "tables":{"states":[["time","timestamp_s",false],["watts","int64",false]]}});
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
    let batch = json!({"table":"states","rows":(0..1024).map(|i| [i,i]).collect::<Vec<_>>()});
    s.post(
        "/datasets/demo/append",
        "a",
        false,
        batch.to_string().as_bytes(),
        200,
    );
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    let change = br#"{"add_columns":{"states":[["added","int32",true],["active","boolean",true],["label","text",true]]}}"#;
    s.post("/datasets/demo/alter", "r", false, change, 403);
    s.post("/datasets/demo/alter", "a", false, change, 200);
    s.post(
        "/datasets/demo/append",
        "a",
        false,
        br#"{"table":"states","rows":[[1024,1024,7,true,"new"],[1025,1025,9,false,"new"]]}"#,
        200,
    );
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    s.reboot();
    let mut q = json!({"table":"states","start":0,"end":2000,"interval":2000,"use_rollups":false,
        "aggregates":[["count","*"],["count","added"],["sum","added"],["sum","watts"]]});
    let aggregate = "/datasets/demo/aggregate";
    assert_eq!(
        s.post(aggregate, "r", false, q.to_string().as_bytes(), 200)["rows"],
        json!([[0, 1026, 2, 16, 525825]])
    );
    q["filters"] = json!([["active", "eq", true]]);
    assert_eq!(
        s.post(aggregate, "r", false, q.to_string().as_bytes(), 200)["rows"],
        json!([[0, 1, 1, 7, 1024]])
    );
    q.as_object_mut().unwrap().remove("filters");
    q["group_by"] = json!(["label"]);
    let output = s.post(aggregate, "r", false, q.to_string().as_bytes(), 200);
    let rows = output["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&json!([0, null, 1024, 0, null, 523776])));
    assert!(rows.contains(&json!([0, "new", 2, 2, 16, 2049])));
    q["group_by"] = json!(["added"]);
    q["aggregates"] = json!([["count", "*"]]);
    let output = s.post(aggregate, "r", false, q.to_string().as_bytes(), 200);
    let rows = output["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for expected in [json!([0, null, 1024]), json!([0, 7, 1]), json!([0, 9, 1])] {
        assert!(rows.contains(&expected), "{rows:?}");
    }
    q["group_by"] = json!(["active"]);
    let output = s.post(aggregate, "r", false, q.to_string().as_bytes(), 200);
    let rows = output["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for expected in [
        json!([0, null, 1024]),
        json!([0, true, 1]),
        json!([0, false, 1]),
    ] {
        assert!(rows.contains(&expected), "{rows:?}");
    }
}

#[test]
fn alter_replaces_existing_direct_delta_catalog() {
    if std::env::var("BREAKTEST_DB_DIRECT_DELTA").as_deref() != Ok("1") {
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .env("BREAKTEST_DB_DIRECT_DELTA", "1")
                .args([
                    "--exact",
                    "evolution::alter_replaces_existing_direct_delta_catalog"
                ])
                .status()
                .unwrap()
                .success()
        );
        return;
    }
    let mut s = server();
    monthly(&s);
    s.reboot_with_direct(true);
    let path = s.root.join(".datasets/dataset-demo/catalog.bt");
    let append = "/datasets/demo/append";
    s.post(
        append,
        "a",
        false,
        br#"{"table":"states","rows":[[1,10],[2,20]]}"#,
        200,
    );
    assert_eq!(&fs::read(&path).unwrap()[..8], b"BTCONT04");
    s.post(
        "/datasets/demo/alter",
        "a",
        false,
        br#"{"add_columns":{"states":[["extra","int64",true]]}}"#,
        200,
    );
    assert_eq!(&fs::read(&path).unwrap()[..8], b"BTCONT06");
    s.reboot_with_direct(true);
    s.post(
        append,
        "a",
        false,
        br#"{"table":"states","rows":[[3,30,7]]}"#,
        200,
    );
    assert_eq!(&fs::read(&path).unwrap()[..8], b"BTCONT06");
    s.reboot_with_direct(true);
    assert_eq!(
        s.post(
            "/datasets/demo/query",
            "a",
            false,
            br#"{"table":"states","start":0,"end":10}"#,
            200
        )["rows"],
        json!([[1, 10, null], [2, 20, null], [3, 30, 7]])
    );
}
