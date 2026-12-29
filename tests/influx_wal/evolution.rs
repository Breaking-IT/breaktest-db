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

#[test]
fn compaction_keeps_block_statistics_across_added_columns() {
    let mut s = server();
    let restart = |s: &mut Server| {
        s.child.kill().unwrap();
        s.child.wait().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
        command.env("BREAKTEST_DB_BLOCK_STATS", "1");
        s.child = launch(&s.root, &s.addr, command);
    };
    let post = |s: &Server, op: &str, body: Value| {
        let path = format!("/datasets/demo/{op}");
        s.post(&path, "a", false, body.to_string().as_bytes(), 200)
    };
    restart(&mut s);
    let spec = json!({"version":1,"lifecycle":"continuous",
        "settings":{"partition":"month","flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,
            "durable_writes":true,"max_block_rows":1024},
        "tables":{"states":[["time","timestamp_s",false],["watts","int64",false]]}});
    post(&s, "create", spec);
    // One full block is copied. The fragments are too small for statistics
    // until compaction joins them, and span an added column.
    let mut at = 0i64;
    let mut write = |s: &Server, n: i64, wide: bool| {
        let rows: Vec<_> = (at..at + n)
            .map(|t| if wide { json!([t, t, 2]) } else { json!([t, t]) })
            .collect();
        at += n;
        post(s, "append", json!({"table":"states","rows":rows}));
        post(s, "flush", json!({}));
    };
    write(&s, 1024, false);
    for _ in 0..8 {
        write(&s, 128, false);
    }
    let added = json!({"add_columns":{"states":[["extra","int64",true]]}});
    post(&s, "alter", added);
    for _ in 0..8 {
        write(&s, 128, true);
    }
    let query = |s: &Server, column: &str, stats: bool| {
        post(
            s,
            "aggregate",
            json!({"table":"states","start":0,"end":3072,"interval":3072,"explain":true,
            "use_block_stats":stats,"aggregates":[["count","*"],["sum",column]]}),
        )
    };
    let total = json!([[0, 3072, 3071 * 3072 / 2]]);
    let before = query(&s, "watts", true);
    assert_eq!(before["rows"], total);
    assert_eq!(before["plan"]["stats_blocks"], 1);
    let config = format!(
        "[server]\ndata_dir = {:?}\nlisten = {:?}\n[databases.demo]\nauto_compact_after = 5\n",
        s.root, s.addr
    );
    fs::write(s.root.join("server.toml"), config).unwrap();
    restart(&mut s);
    let compacted = (0..100).any(|_| {
        std::thread::sleep(Duration::from_millis(50));
        let status = post(&s, "status", json!({"maintenance_plan":true}));
        status["maintenance_plan"]["period_publications"]["197001"] == 1
    });
    assert!(compacted, "compactor did not publish");
    for _ in 0..2 {
        let fast = query(&s, "watts", true);
        assert_eq!(fast["rows"], total);
        assert_eq!(fast["plan"]["stats_blocks"], 3, "{fast}");
        assert_eq!(fast["plan"]["raw_blocks"], 0, "{fast}");
        assert_eq!(query(&s, "watts", false)["rows"], total);
        // Rows that predate the column are null, so only the block written
        // entirely after it can answer from statistics.
        let extra = query(&s, "extra", true);
        assert_eq!(extra["rows"], json!([[0, 3072, 2048]]));
        assert_eq!(extra["plan"]["stats_blocks"], 1, "{extra}");
        assert_eq!(query(&s, "extra", false)["rows"], extra["rows"]);
        restart(&mut s);
    }
}
