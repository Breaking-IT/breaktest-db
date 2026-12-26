//! Durable direct commits with deferred grouped rollups and incremental catalogs.
//! All restarts deliberately kill the writer without a clean shutdown.
use super::{Command, Server, Value, Write, fs, json, launch, server};
use breaktest_db::Embedded;

fn restart(s: &mut Server, direct: bool) {
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    start(s, direct, direct);
}

fn start(s: &mut Server, direct: bool, delta: bool) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
    let enabled = if direct { "1" } else { "0" };
    cmd.env("BREAKTEST_DB_DIRECT_COMMIT", enabled)
        .env("BREAKTEST_DB_DIRECT_DELTA", if delta { "1" } else { "0" })
        .env("BREAKTEST_DB_DIRECT_ROLLUPS", enabled)
        .env("BREAKTEST_DB_WAL_GROUP", "0");
    s.child = launch(&s.root, &s.addr, cmd);
}

fn call(s: &Server, op: &str, data: Value) -> Value {
    s.post(
        &format!("/datasets/demo/{op}"),
        "a",
        false,
        data.to_string().as_bytes(),
        200,
    )
}

fn direct(grouped: bool) -> Server {
    let mut s = server();
    restart(&mut s, true);
    let mut spec = json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":120000,"flush_rows":100000,"flush_bytes":8388608,
                    "partition":"month","durable_writes":true},
        "tables":{"ports":[["time","timestamp_us",false],["site","text",true],
                    ["watts","float64",true],["rx","int64",false]]},
        "tags":{"ports":["site"]}
    });
    if grouped {
        spec["grouped_rollups"] = json!({"ports":{"dimensions":["site"],
             "fields":["watts","rx"],"intervals":[10,20]}});
    }
    call(&s, "create", spec);
    s
}

fn catalog(s: &Server) -> Vec<u8> {
    fs::read(s.root.join(".datasets/dataset-demo/catalog.bt")).unwrap()
}

fn flush(s: &Server) {
    assert_eq!(call(s, "flush", json!({}))["flushed"], true);
    assert_eq!(&catalog(s)[..8], b"BTCONT01");
}

#[test]
fn direct_catalog_replays_tree_carries_and_rotating_influx_retry_keys() {
    let mut s = direct(false);
    // Alternate between two calendar shards. Cross multiple 16-leaf index
    // carries and roll the 128-key retry window before crashing in delta mode.
    let point = |s: &Server, n: i64| {
        let t = n + (n % 2) * 31 * 86_400_000_000;
        let line = format!("ports,site=a rx={n}i {t}");
        s.post(
            "/write?db=demo&precision=us",
            "w",
            false,
            line.as_bytes(),
            204,
        );
    };
    let n = (1..=160)
        .find(|&n| {
            point(&s, n);
            n >= 130 && catalog(&s).starts_with(b"BTCONT04")
        })
        .expect("expected an incremental catalog after retry key rollover");
    let verify = |rows: &Value, hi: i64| {
        let mut ids: Vec<_> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[3].as_i64().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, (1..=hi).collect::<Vec<_>>());
    };
    let q = json!({"table":"ports","start":0,"end":32i64*86_400_000_000});
    // Files can have an unpublished suffix after a failed catalog swap.
    // Read-only opens must ignore it and leave recovery to the writer.
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    let dir = s.root.join(".datasets/dataset-demo");
    let shard = dir.join("period-197001-0000.breaktest-db");
    let len = shard.metadata().unwrap().len();
    fs::OpenOptions::new()
        .append(true)
        .open(&shard)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    fs::write(dir.join(".catalog.pending"), b"incomplete").unwrap();
    let before = catalog(&s);
    let reader = Embedded::open(&s.root, "a".repeat(48), true).unwrap();
    verify(
        &reader.admin("/datasets/demo/query", &q).unwrap()["rows"],
        n,
    );
    assert_eq!(catalog(&s), before);
    drop(reader);

    assert_eq!(shard.metadata().unwrap().len(), len + 4);
    start(&mut s, false, false);
    point(&s, n - 127);
    assert_eq!(shard.metadata().unwrap().len(), len);
    assert!(!dir.join(".catalog.pending").exists());
    point(&s, n);
    assert_eq!(call(&s, "status", json!({}))["pending_rows"], 0);
    point(&s, n + 1);
    let wal = s
        .root
        .join(format!(".datasets/dataset-demo/write-{:020}.wal", n + 1));
    assert!(wal.exists());
    restart(&mut s, true);
    point(&s, n + 1);
    verify(&call(&s, "query", q.clone())["rows"], n + 1);
    assert!(!wal.exists());
    point(&s, n + 2);
    flush(&s);
    restart(&mut s, false);
    point(&s, n + 2);
    verify(&call(&s, "query", q)["rows"], n + 2);
}

#[test]
fn deferred_rollups_preserve_exact_float_order_on_restart_flush_and_retention() {
    let mut s = direct(true);
    // Split each sum over two publications. Regrouping partial sums would
    // lose the final 1.0, and 70 separated ranges exceed the replay limit.
    let mut expected = Vec::new();
    for i in 0..35 {
        let t = 40 * i;
        for rows in [
            json!([
                [t, "a", 1e20, 1],
                [t + 20, "a", 1e20, 1],
                [t, null, null, 1]
            ]),
            json!([
                [t + 1, "a", -1e20, 2],
                [t + 2, "a", 1., 3],
                [t + 21, "a", -1e20, 2],
                [t + 22, "a", 1., 3]
            ]),
        ] {
            assert_eq!(
                call(&s, "append", json!({"table":"ports","rows":rows}))["durable"],
                true
            );
        }
        for start in [t, t + 20] {
            expected.push(json!([start, "a", 3, 1., 1. / 3., 6]));
        }
    }
    let q = json!({"table":"ports","start":0,"end":1400,"interval":10,
        "group_by":["tag.site"],"filters":[["tag.site","eq","a"]],"explain":true,
        "aggregates":[["count","*"],["sum","watts"],["avg","watts"],["sum","rx"]]});
    let mut raw = q.clone();
    raw["use_rollups"] = json!(false);
    assert_eq!(call(&s, "aggregate", raw.clone())["rows"], json!(expected));
    assert_eq!(call(&s, "aggregate", q.clone())["rows"], json!(expected));
    let before = catalog(&s);
    let reader = Embedded::open(&s.root, "a".repeat(48), true).unwrap();
    assert_eq!(
        reader.admin("/datasets/demo/aggregate", &q).unwrap()["rows"],
        json!(expected)
    );
    assert_eq!(catalog(&s), before);
    drop(reader);

    restart(&mut s, true);
    assert_eq!(call(&s, "aggregate", q.clone())["rows"], json!(expected));
    // Append beyond the recovered range and check partial window edges.
    for i in 0..8 {
        let t = 1400 + i * 20;
        call(
            &s,
            "append",
            json!({"table":"ports","rows":[[t,"a",-0.,5],[t+2,null,null,2]]}),
        );
    }
    flush(&s);
    for interval in [10, 20] {
        let mut full = q.clone();
        full["interval"] = json!(interval);
        let result = call(&s, "aggregate", full.clone());
        assert_eq!(result["rows"], json!(expected));
        assert_eq!(result["plan"]["interval"], interval);
        assert_eq!(result["plan"]["raw_blocks"], 0);
        assert!((1..10).contains(&result["plan"]["summary_blocks"].as_u64().unwrap()));
        full["start"] = json!(1);
        full["end"] = json!(1541);
        full.as_object_mut().unwrap().remove("filters");
        let answer = call(&s, "aggregate", full.clone());
        full["use_rollups"] = json!(false);
        assert_eq!(
            answer["rows"].to_string(),
            call(&s, "aggregate", full)["rows"].to_string()
        );
    }
    let preview = call(
        &s,
        "delete",
        json!({"tables":["ports"],"dry_run":true,"mode":"raw_only","end":20}),
    );
    assert_eq!(preview["total"], 4);
    call(
        &s,
        "delete",
        json!({"dry_run":false,"confirmation":preview["confirmation"]}),
    );
    call(&s, "compact", json!({"confirm":true}));
    restart(&mut s, false);
    assert_eq!(call(&s, "aggregate", q)["rows"], json!(expected));
    assert_eq!(call(&s, "aggregate", raw)["rows"], json!(expected[1..]));
}

#[test]
fn full_deferred_catalog_handles_late_rows_before_switching_to_wal() {
    let mut s = direct(true);
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[
            [0,"a",1.,1], [10,"a",1e20,2], [20,"a",2.,3]
        ]}),
    );
    flush(&s);
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    start(&mut s, true, false);
    // Appends move the deferred watermark back inside an already summarized
    // bucket. Keep the earlier bucket on summaries and scan the rest once.
    for row in [
        json!([30, "a", 3., 4]),
        json!([11, "a", -1e20, 5]),
        json!([12, "a", 1., 6]),
    ] {
        call(&s, "append", json!({"table":"ports","rows":[row]}));
    }
    assert!(catalog(&s).starts_with(b"BTCONT05"));
    let q = json!({"table":"ports","start":0,"end":40,"interval":10,
        "group_by":["tag.site"],"explain":true,
        "aggregates":[["count","*"],["sum","watts"],["sum","rx"]]});
    let expected = json!([
        [0, "a", 1, 1., 1],
        [10, "a", 3, 1., 13],
        [20, "a", 1, 2., 3],
        [30, "a", 1, 3., 4]
    ]);
    let mixed = call(&s, "aggregate", q.clone());
    assert_eq!(mixed["rows"], expected);
    assert!(mixed["plan"]["summary_blocks"].as_u64().unwrap() > 0);
    assert!(mixed["plan"]["raw_blocks"].as_u64().unwrap() > 0);
    restart(&mut s, false);
    assert_eq!(call(&s, "aggregate", q.clone())["rows"], expected);
    assert!(catalog(&s).starts_with(b"BTCONT01"));
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[[40,"b",7.,7]]}),
    );
    assert_eq!(call(&s, "status", json!({}))["pending_rows"], 1);
    restart(&mut s, true);
    assert_eq!(call(&s, "aggregate", q)["rows"], expected);
    let tail = json!({"table":"ports","start":40,"end":50});
    assert_eq!(call(&s, "query", tail)["rows"], json!([[40, "b", 7., 7]]));
}
