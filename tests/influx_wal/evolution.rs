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
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("compactor did not publish");
}
