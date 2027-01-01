//! Exercise mode switches in disposable processes. Never change the test
//! runner's environment, and always kill the writer without a clean shutdown.
use super::{Command, Server, Value, fs, json, launch, server};
use breaktest_db::Embedded;

enum Mode {
    Default,
    Wal,
    Grouped,
    Direct,
}

impl Server {
    fn switch(&mut self, mode: Mode) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
        cmd.env_remove("BREAKTEST_DB_DIRECT_COMMIT")
            .env_remove("BREAKTEST_DB_WAL_GROUP");
        let flags = match mode {
            Mode::Default => None,
            Mode::Wal => Some(("0", "0")),
            Mode::Grouped => Some(("0", "1")),
            Mode::Direct => Some(("1", "0")),
        };
        if let Some((direct, grouped)) = flags {
            cmd.env("BREAKTEST_DB_DIRECT_COMMIT", direct)
                .env("BREAKTEST_DB_WAL_GROUP", grouped);
        }
        self.child = launch(&self.root, &self.addr, cmd);
    }

    pub(super) fn call(&self, op: &str, data: Value) -> Value {
        self.post(
            &format!("/datasets/demo/{op}"),
            "a",
            false,
            data.to_string().as_bytes(),
            200,
        )
    }

    fn pending(&self, rows: u64) {
        assert_eq!(self.call("status", json!({}))["pending_rows"], rows);
    }

    fn readonly_rows(&self) -> Value {
        let reader = Embedded::open(&self.root, "a".repeat(48), true).unwrap();
        assert!(
            reader
                .admin("/datasets/demo/flush", &json!({}))
                .unwrap_err()
                .starts_with("403")
        );
        reader.admin("/datasets/demo/query", &window()).unwrap()["rows"].clone()
    }
}

fn window() -> Value {
    json!({"table":"ports","start":0,"end":30})
}

fn tagged() -> Server {
    let mut s = server();
    s.switch(Mode::Wal);
    s.call("create", tagged_profile());
    s
}

fn tagged_profile() -> Value {
    json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":120000,"flush_rows":500,"flush_bytes":65536,
                    "partition":"month","durable_writes":true},
        "tables":{"ports":[["time","timestamp_us",false],["site","text",true],
                           ["port","int32",false],["rx","int64",false]]},
        "tags":{"ports":["site","port"]},
        "grouped_rollups":{"ports":{"dimensions":["site","port"],"fields":["rx"],"intervals":[10]}}
    })
}

#[test]
fn tiny_tagged_writes_survive_wal_group_direct_and_runtime_buffered_transitions() {
    let mut s = tagged();
    let dir = s.root.join(".datasets/dataset-demo");
    let profile = fs::read(dir.join("profile.json")).unwrap();
    let wal = |seq: u64| dir.join(format!("write-{seq:020}.wal"));
    let point = b"ports,site=east port=2i,rx=7i 1";
    s.post("/write?db=demo&precision=us", "w", false, point, 204);
    s.pending(1);
    assert_eq!(s.readonly_rows(), json!([]));
    assert!(wal(1).exists());

    s.switch(Mode::Grouped);
    s.pending(1);
    let route = "/api/v2/write?bucket=demo&precision=us";
    s.post(route, "w", false, point, 204);
    let ack = s.call("append", json!({"table":"ports","rows":[[2,"east",2,3]]}));
    assert_eq!(ack["durable"], true);
    s.pending(2);
    assert!(wal(1).exists() && wal(2).exists());

    // Direct readers skip the active buffer. Inherited WAL must reach the
    // catalog before the first read, even when no new append has arrived.
    s.switch(Mode::Direct);
    s.pending(0);
    assert!(!wal(1).exists() && !wal(2).exists());
    assert_eq!(
        s.readonly_rows(),
        json!([[1, "east", 2, 7], [2, "east", 2, 3]])
    );
    s.post(route, "w", false, point, 204);
    let mut one = b"BTC\x01\x05ports\x01\0\0\0".to_vec();
    one.extend(3i64.to_le_bytes());
    one.extend(u32::MAX.to_le_bytes()); // null site
    one.extend(3i32.to_be_bytes());
    one.extend(9i64.to_be_bytes());
    let ack = s.post("/datasets/demo/append", "a", false, &one, 200);
    assert_eq!(ack["durable"], true);
    s.pending(0);
    assert!(!wal(3).exists());
    let committed = json!([[1, "east", 2, 7], [2, "east", 2, 3], [3, null, 3, 9]]);
    assert_eq!(s.readonly_rows(), committed);

    s.switch(Mode::Grouped);
    s.post(route, "w", false, point, 204);
    s.call("append", json!({"table":"ports","rows":[[11,"west",4,11]]}));
    s.pending(1);
    assert!(wal(4).exists());
    assert_eq!(s.readonly_rows(), committed);
    let expected = json!([
        [1, "east", 2, 7],
        [2, "east", 2, 3],
        [3, null, 3, 9],
        [11, "west", 4, 11]
    ]);
    s.write_config("[storage]\ndurability='buffered'\nflush_interval='2m'\n");
    s.switch(Mode::Direct);
    s.pending(0);
    assert!(!wal(4).exists());
    assert_eq!(s.readonly_rows(), expected);
    let ack = s.call(
        "append",
        json!({"table":"ports","rows":[[12,"unflushed",5,15]]}),
    );
    assert!(ack.get("durable").is_none());
    s.pending(1);

    // Reverting the override never recovers an unflushed buffered row.
    fs::remove_file(s.root.join("server.toml")).unwrap();
    s.switch(Mode::Default);
    s.post(route, "w", false, point, 204);
    s.pending(0);
    assert_eq!(s.call("query", window())["rows"], expected);
    assert_eq!(
        s.call(
            "tags",
            json!({"table":"ports","tag":"site","start":0,"end":30})
        )["values"],
        json!(["east", "west"])
    );
    assert_eq!(fs::read(dir.join("profile.json")).unwrap(), profile);
}

#[test]
fn raw_retention_and_compaction_preserve_direct_checkpoint_and_tagged_rollups() {
    let mut s = tagged();
    s.switch(Mode::Direct);
    let point = b"ports,site=east port=2i,rx=7i 1";
    let route = "/write?db=demo&precision=us";
    s.post(route, "w", false, point, 204);
    s.call("append", json!({"table":"ports","rows":[[2,"east",2,3]]}));
    let preview = s.call(
        "delete",
        json!({"tables":["ports"],"dry_run":true,"mode":"raw_only","end":10}),
    );
    assert_eq!(preview["total"], 2);
    s.call("append", json!({"table":"ports","rows":[[11,"east",2,4]]}));
    s.call(
        "delete",
        json!({"dry_run":false,"confirmation":preview["confirmation"]}),
    );
    s.call("compact", json!({"confirm":true}));
    let query = json!({"table":"ports","start":0,"end":20,"interval":10,
        "group_by":["tag.port"],"filters":[["tag.site","eq","east"]],
        "aggregates":[["count","*"],["sum","rx"]]});
    let check = |s: &Server| {
        assert_eq!(
            s.call("query", window())["rows"],
            json!([[11, "east", 2, 4]])
        );
        assert_eq!(
            s.call("aggregate", query.clone())["rows"],
            json!([[0, 2, 2, 10], [10, 2, 1, 4]])
        );
    };
    check(&s);
    s.switch(Mode::Wal);
    // Retrying the expired point must neither resurrect its raw row nor
    // increment its retained summary. The next WAL must follow sequence 3.
    s.post(route, "w", false, point, 204);
    s.pending(0);
    check(&s);
    s.call("append", json!({"table":"ports","rows":[[21,"east",2,8]]}));
    assert!(
        s.root
            .join(".datasets/dataset-demo/write-00000000000000000004.wal")
            .exists()
    );
    s.switch(Mode::Direct);
    s.pending(0);
    assert_eq!(
        s.readonly_rows(),
        json!([[11, "east", 2, 4], [21, "east", 2, 8]])
    );
    assert_eq!(
        s.call("aggregate", query)["rows"],
        json!([[0, 2, 2, 10], [10, 2, 1, 4]])
    );
}

#[test]
fn default_writes_are_buffered_and_sync_override_checks_layout_before_creation() {
    let mut s = server();
    let mut spec = tagged_profile();
    spec["settings"]
        .as_object_mut()
        .unwrap()
        .remove("durable_writes");
    s.switch(Mode::Default);
    s.call("create", spec.clone());
    let first = json!({"table":"ports","rows":[[1,"east",2,3]]});
    assert!(s.call("append", first.clone()).get("durable").is_none());
    s.pending(1);
    s.write_config("[storage]\ndurability='sync'\nflush_interval='2m'\n");
    s.switch(Mode::Default);
    assert_eq!(s.call("query", window())["rows"], json!([]));
    assert_eq!(s.call("append", first)["durable"], true);
    s.switch(Mode::Direct);
    assert_eq!(
        s.call("query", window())["rows"],
        json!([[1, "east", 2, 3]])
    );
    s.pending(0);
    // Both profiles are legal when buffered. A sync policy must reject
    // them before creating storage, even when direct is explicitly enabled.
    let mut bounded = spec.clone();
    bounded["lifecycle"] = json!("bounded");
    bounded["settings"]
        .as_object_mut()
        .unwrap()
        .remove("partition");
    bounded.as_object_mut().unwrap().remove("grouped_rollups");
    spec["settings"]["align_rollups"] = json!(true);
    for profile in [&bounded, &spec] {
        s.post(
            "/datasets/other/create",
            "a",
            false,
            profile.to_string().as_bytes(),
            400,
        );
        assert!(!s.root.join(".datasets/dataset-other").exists());
    }
    fs::remove_file(s.root.join("server.toml")).unwrap();
    s.switch(Mode::Direct);
    for (name, profile) in [("bounded", bounded), ("aligned", spec)] {
        s.post(
            &format!("/datasets/{name}/create"),
            "a",
            false,
            profile.to_string().as_bytes(),
            200,
        );
    }
}
