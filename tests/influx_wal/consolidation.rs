//! Durable direct commits with deferred grouped rollups and incremental catalogs.
//! All restarts deliberately kill the writer without a clean shutdown.
use super::{Command, Server, Value, Write, fs, json, launch, server};
use breaktest_db::Embedded;

enum Mode {
    Wal,
    FullDeferred,
    Deferred,
    Accumulated,
}

fn restart(s: &mut Server, mode: Mode) {
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    start(s, mode);
}

fn start(s: &mut Server, mode: Mode) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
    let direct = if matches!(mode, Mode::Wal) { "0" } else { "1" };
    let delta = if matches!(mode, Mode::Deferred | Mode::Accumulated) {
        "1"
    } else {
        "0"
    };
    let accumulate = if matches!(mode, Mode::Accumulated) {
        "1"
    } else {
        "0"
    };
    cmd.env("BREAKTEST_DB_DIRECT_COMMIT", direct)
        .env("BREAKTEST_DB_DIRECT_DELTA", delta)
        .env("BREAKTEST_DB_DIRECT_ROLLUPS", direct)
        .env("BREAKTEST_DB_DIRECT_ACCUMULATE", accumulate)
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

fn direct(mode: Mode, grouped: bool) -> Server {
    let mut s = server();
    restart(&mut s, mode);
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
    let mut s = direct(Mode::Deferred, false);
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
    start(&mut s, Mode::Wal);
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
    restart(&mut s, Mode::Deferred);
    point(&s, n + 1);
    verify(&call(&s, "query", q.clone())["rows"], n + 1);
    assert!(!wal.exists());
    point(&s, n + 2);
    flush(&s);
    restart(&mut s, Mode::Wal);
    point(&s, n + 2);
    verify(&call(&s, "query", q)["rows"], n + 2);
}

#[test]
fn deferred_rollups_preserve_exact_float_order_on_restart_flush_and_retention() {
    let mut s = direct(Mode::Deferred, true);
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
            expected.push(json!([start, "a", 3, 1., 1. / 3., 6, 1e20, 1., 1, 3]));
        }
    }
    let q = json!({"table":"ports","start":0,"end":1400,"interval":10,
        "group_by":["tag.site"],"filters":[["tag.site","eq","a"]],"explain":true,
        "aggregates":[["count","*"],["sum","watts"],["avg","watts"],["sum","rx"],
            ["first","watts"],["last","watts"],["first","rx"],["last","rx"]]});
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

    restart(&mut s, Mode::Deferred);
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
    restart(&mut s, Mode::Wal);
    assert_eq!(call(&s, "aggregate", q)["rows"], json!(expected));
    assert_eq!(call(&s, "aggregate", raw)["rows"], json!(expected[1..]));
}

#[test]
fn full_deferred_catalog_handles_late_rows_before_switching_to_wal() {
    let mut s = direct(Mode::Deferred, true);
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[
            [0,"a",1.,1], [10,"a",1e20,2], [20,"a",2.,3]
        ]}),
    );
    flush(&s);
    restart(&mut s, Mode::FullDeferred);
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
    restart(&mut s, Mode::Wal);
    assert_eq!(call(&s, "aggregate", q.clone())["rows"], expected);
    assert!(catalog(&s).starts_with(b"BTCONT01"));
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[[40,"b",7.,7]]}),
    );
    assert_eq!(call(&s, "status", json!({}))["pending_rows"], 1);
    restart(&mut s, Mode::Deferred);
    assert_eq!(call(&s, "aggregate", q)["rows"], expected);
    let tail = json!({"table":"ports","start":40,"end":50});
    assert_eq!(call(&s, "query", tail)["rows"], json!([[40, "b", 7., 7]]));
}

fn check_against_raw(s: &Server, mut query: Value) -> Value {
    let result = call(s, "aggregate", query.clone());
    query["use_rollups"] = json!(false);
    assert_eq!(result["rows"], call(s, "aggregate", query)["rows"]);
    result
}

#[test]
fn accumulated_groups_match_raw_across_publications_and_both_widths() {
    let s = direct(Mode::Accumulated, true);
    // Rotate the group order between publications. Null and empty dimensions
    // must stay distinct, even for an all-null field or a new, earlier bucket.
    for (batch, (time, value)) in [(18, 1e20), (12, -1e20), (17, 1.), (3, 2.), (13, 4.)]
        .into_iter()
        .enumerate()
    {
        let rows: Vec<_> = (0..1025)
            .map(|j| {
                let i = (j + batch * 257) % 1025;
                let site = match i {
                    0 => Value::Null,
                    1 => json!(""),
                    _ => json!(format!("port-{i}")),
                };
                let watts = (i % 7 != 0 && (i % 3 != 0 || batch != 1)).then_some(value);
                json!([time, site, watts, i])
            })
            .collect();
        assert_eq!(
            call(&s, "append", json!({"table":"ports","rows":rows}))["durable"],
            true
        );
    }
    assert!(catalog(&s).starts_with(b"BTCONT04"));
    let query = |interval| {
        json!({"table":"ports","start":0,"end":20,"interval":interval,
        "group_by":["tag.site"],"explain":true,
        "aggregates":[["count","*"],["count","watts"],["sum","watts"],["avg","watts"],
                      ["min","watts"],["max","watts"],["sum","rx"]]})
    };
    let live = check_against_raw(&s, query(10));
    assert_eq!(live["rows"].as_array().unwrap().len(), 2050);
    flush(&s);
    for (interval, count) in [(10, 2050), (20, 1025)] {
        let rolled = check_against_raw(&s, query(interval));
        assert_eq!(rolled["rows"].as_array().unwrap().len(), count);
        assert_eq!(rolled["plan"]["interval"], interval);
        assert_eq!(rolled["plan"]["raw_blocks"], 0);
        assert!(rolled["plan"]["summary_blocks"].as_u64().unwrap() > 0);
    }
}

#[test]
fn accumulated_late_rows_recover_in_deferred_mode_without_reordering_sums() {
    let mut s = direct(Mode::Accumulated, true);
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[[0,"a",7.,1],[18,"a",1e20,2]]}),
    );
    flush(&s);
    for row in [
        json!([22, "a", 5., 3]),
        json!([11, "a", -1e20, 4]),
        json!([15, "a", 1., 5]),
    ] {
        call(&s, "append", json!({"table":"ports","rows":[row]}));
    }
    let q = json!({"table":"ports","start":0,"end":30,"interval":10,
        "group_by":["tag.site"],"explain":true,
        "aggregates":[["count","*"],["sum","watts"],["sum","rx"]]});
    let expected = json!([
        [0, "a", 1, 7., 1],
        [10, "a", 3, 1., 11],
        [20, "a", 1, 5., 3]
    ]);
    let mixed = check_against_raw(&s, q.clone());
    assert_eq!(mixed["rows"], expected);
    assert!(mixed["plan"]["summary_blocks"].as_u64().unwrap() > 0);
    assert!(mixed["plan"]["raw_blocks"].as_u64().unwrap() > 0);
    let before = catalog(&s);
    assert!(before.starts_with(b"BTCONT04"));
    let reader = Embedded::open(&s.root, "a".repeat(48), true).unwrap();
    assert_eq!(
        reader.admin("/datasets/demo/aggregate", &q).unwrap()["rows"],
        expected
    );
    assert_eq!(catalog(&s), before);
    drop(reader);

    restart(&mut s, Mode::Deferred);
    assert_eq!(check_against_raw(&s, q.clone())["rows"], expected);
    assert!(catalog(&s).starts_with(b"BTCONT01"));
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[[12,"a",2.,6]]}),
    );
    flush(&s);
    assert_eq!(
        check_against_raw(&s, q)["rows"][1],
        json!([10, "a", 4, 3., 17])
    );
}

#[test]
fn failed_catalog_stage_does_not_accumulate_a_retried_write_twice() {
    let mut s = direct(Mode::Accumulated, true);
    let write = |s: &Server, line: &[u8], status| {
        s.post("/write?db=demo&precision=us", "w", false, line, status);
    };
    write(&s, b"ports,site=a watts=2,rx=3i 1", 204);
    let retry = b"ports,site=a watts=5,rx=7i 2";
    let q = json!({"table":"ports","start":0,"end":10,"interval":10,
        "group_by":["tag.site"],"explain":true,
        "aggregates":[["count","*"],["sum","watts"],["sum","rx"]]});
    let before = catalog(&s);
    let stage = s.root.join(".datasets/dataset-demo/.catalog.pending");
    fs::create_dir(&stage).unwrap();
    write(&s, retry, 503);
    assert_eq!(catalog(&s), before);
    assert_eq!(
        check_against_raw(&s, q.clone())["rows"],
        json!([[0, "a", 1, 2., 3]])
    );
    fs::remove_dir(stage).unwrap();
    flush(&s);
    write(&s, retry, 204);
    let rolled = check_against_raw(&s, q.clone());
    assert_eq!(rolled["rows"], json!([[0, "a", 2, 7., 10]]));
    assert_eq!(rolled["plan"]["raw_blocks"], 0);
    restart(&mut s, Mode::Wal);
    write(&s, retry, 204);
    assert_eq!(check_against_raw(&s, q)["rows"], rolled["rows"]);
}

#[test]
fn accumulated_overflow_preserves_the_full_suffix_and_later_writes() {
    let s = direct(Mode::Accumulated, true);
    // Cross both the cache budget and the 8,192-group block boundary in
    // the second publication. A later write revisits the very first group.
    for start in [0, 4500] {
        let rows: Vec<_> = (start..start + 4500)
            .map(|i| json!([1, format!("site-01/network-04/switch-22/port-{i}"), 1e20, i]))
            .collect();
        call(&s, "append", json!({"table":"ports","rows":rows}));
    }
    call(
        &s,
        "append",
        json!({"table":"ports","rows":[
            [2,"site-01/network-04/switch-22/port-0",-1e20,1], [3,"site-01/network-04/switch-22/port-0",1.,2]
        ]}),
    );
    flush(&s);
    let mut q = json!({"table":"ports","start":0,"end":10,"interval":10,
        "group_by":["tag.site"],"explain":true,
        "aggregates":[["count","*"],["sum","rx"]]});
    let rolled = check_against_raw(&s, q.clone());
    assert_eq!(rolled["rows"].as_array().unwrap().len(), 9000);
    assert_eq!(rolled["plan"]["raw_blocks"], 0);
    assert!(rolled["plan"]["summary_blocks"].as_u64().unwrap() >= 2);
    q["filters"] = json!([["tag.site", "eq", "site-01/network-04/switch-22/port-0"]]);
    q["aggregates"] = json!([["count", "*"], ["sum", "watts"], ["sum", "rx"]]);
    assert_eq!(
        check_against_raw(&s, q)["rows"],
        json!([[0, "site-01/network-04/switch-22/port-0", 3, 1., 3]])
    );
}
