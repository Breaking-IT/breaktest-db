#![cfg(feature = "server")]
use breaktest_db::Database;
use serde_json::{Value, json};
use std::{fs, io::Write, path::PathBuf, process::Command};

struct Fixture(PathBuf);
impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("influx-cli-{}-{name}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn run(&self, args: &[&str], ok: bool) -> Value {
        let out = Command::new(env!("CARGO_BIN_EXE_btdb-cli"))
            .current_dir(&self.0)
            .env("BTDB_DATA_DIR", self.0.join("db"))
            .arg("influx")
            .args(args)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.success(), ok, "{err}");
        if ok {
            serde_json::from_slice(&out.stdout).unwrap()
        } else {
            json!(err)
        }
    }
    fn query(&self, table: &str, start: i64, end: i64) -> Value {
        let db = Database::open(&self.0.join("db"), "test".repeat(12), true).unwrap();
        db.admin(
            "/datasets/demo/query",
            &json!({"table":table,"start":start,"end":end}),
        )
        .unwrap()["rows"]
            .take()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn inspect_reports_both_namespaces_and_preserves_every_source_point() {
    let f = Fixture::new("inspect");
    let lp = "# DML\r\n\nchannels,channel=one,radio=ap channel=1i,radio=\"wifi0\",rx-rate=4u 11\r\nchannels,channel=two channel=2i 12\nports,device=port1 connected=t 10\nports,device=port1 connected=t 10";
    fs::write(f.0.join("a.lp"), lp).unwrap();
    let mut args = [
        "inspect",
        "a.lp",
        "--dataset",
        "demo",
        "--normalize-keys",
        "hyphen_to_underscore",
        "--precision",
        "ms",
    ];
    let result = f.run(&args, true);
    assert!(!f.0.join("db").exists());
    assert_eq!(result["points"], 4);
    let channels = &result["routes"]["demo"]["tables"]["channels"];
    assert_eq!(channels["tag_aliases"]["channel"], "channel_tag");
    assert_eq!(channels["field_aliases"]["channel"], "channel_field");
    assert_eq!(channels["field_aliases"]["rx-rate"], "rx_rate");
    assert_eq!(
        result["profile"]["tags"]["channels"],
        json!(["channel_tag", "radio_tag"])
    );
    assert_eq!(
        result["measurements"]["channels"]["keys"][0]["cardinality"],
        2
    );
    assert_eq!(result["measurements"]["channels"]["keys"][1]["missing"], 1);
    args[0] = "import";
    assert!(f.run(&args, false).as_str().unwrap().contains("--create"));
    let mut flags = args.to_vec();
    flags.push("--create");
    let imported = f.run(&flags, true);
    assert_eq!(imported["imported"], true);
    assert_eq!(imported["profile"], result["profile"]);
    assert_eq!(
        f.query("channels", 10, 13),
        json!([
            [11, "one", "ap", 1, "wifi0", 4],
            [12, "two", null, 2, null, null]
        ])
    );
    assert_eq!(
        f.query("ports", 0, 11),
        json!([[10, "port1", true], [10, "port1", true]])
    );
    assert!(
        f.run(&flags, false)
            .as_str()
            .unwrap()
            .contains("already exists")
    );
    assert_eq!(f.query("ports", 0, 11).as_array().unwrap().len(), 2);
}

#[test]
fn inspection_flags_incompatible_data_without_publishing() {
    let f = Fixture::new("bad");
    let inspect = ["inspect", "bad.lp"];
    let import = ["import", "bad.lp", "--dataset", "demo", "--create"];
    let path = f.0.join("bad.lp");
    fs::write(&path, "a n=3i 7\na n=2.3 8\n").unwrap();
    let report = f.run(&inspect, true);
    assert!(report["profile"].is_null());
    assert_eq!(
        report["type_conflicts"][0]["types"],
        json!(["float64", "int64"])
    );
    f.run(&import, false);
    fs::write(&path, "a n=3i\n").unwrap();
    assert_eq!(f.run(&inspect, true)["missing_timestamps"], 1);
    f.run(&import, false);
    for lp in [
        "a n=3i,n=4i 11",
        "a n=1i -1",
        "a n=3i 11\ninvalid",
        "a,host=b,host=c n=2i 10",
        "",
    ] {
        fs::write(&path, lp).unwrap();
        f.run(&import, false);
    }
    fs::write(&path, vec![b'a'; (1 << 20) + 1]).unwrap();
    assert!(f.run(&import, false).as_str().unwrap().contains("1 MiB"));
    assert!(!f.0.join("db").exists());
}

#[test]
fn inspection_avoids_existing_suffixes_and_normalization_collisions() {
    let f = Fixture::new("names");
    fs::write(
        f.0.join("names.lp"),
        "a,a=x,a_tag=y a=3i,RxBytes=4i,rx_bytes=2i,time=1i 3",
    )
    .unwrap();
    let v = f.run(
        &[
            "import",
            "names.lp",
            "--dataset",
            "demo",
            "--create",
            "--normalize-keys",
            "snake_case",
        ],
        true,
    );
    let a = &v["routes"]["demo"]["tables"]["a"];
    assert_eq!(a["tag_aliases"]["a_tag"], "a_tag");
    assert_eq!(a["tag_aliases"]["a"], "a_tag_2");
    assert_ne!(
        a["field_aliases"]["RxBytes"],
        a["field_aliases"]["rx_bytes"]
    );
    assert_ne!(a["field_aliases"]["time"], "time");
    assert_eq!(f.query("a", 0, 4), json!([[3, "x", "y", 4, 3, 2, 1]]));
}

#[test]
fn gzip_import_keeps_batch_boundary_duplicates_and_nanoseconds() {
    let f = Fixture::new("gzip");
    let out = fs::File::create(f.0.join("large.lp.gz")).unwrap();
    let mut writer = flate2::write::GzEncoder::new(out, flate2::Compression::fast());
    for i in 0..8193 {
        writeln!(&mut writer, "m,host={} n=2i 1000000001", i % 300).unwrap();
    }
    writer.finish().unwrap();
    let v = f.run(
        &["import", "large.lp.gz", "--dataset", "demo", "--create"],
        true,
    );
    assert_eq!(v["points"], 8193);
    assert_eq!(v["measurements"]["m"]["keys"][0]["estimated"], true);
    assert_eq!(
        f.query("m", 1000000001, 1000000002)
            .as_array()
            .unwrap()
            .len(),
        8193
    );
}

#[test]
fn import_honors_daemon_lock_and_never_appends() {
    let f = Fixture::new("lock");
    fs::write(f.0.join("a.lp"), "a x=1i 3\n").unwrap();
    let dir = f.0.join("db/.btdb");
    fs::create_dir_all(&dir).unwrap();
    let daemon = fs::File::create(dir.join("lock")).unwrap();
    daemon.try_lock().unwrap();
    let args = ["import", "a.lp", "--dataset", "demo", "--create"];
    assert!(
        f.run(&args, false)
            .as_str()
            .unwrap()
            .contains("already in use")
    );
    assert!(!f.0.join("db/.datasets").exists());
    drop(daemon);
    assert_eq!(f.run(&args, true)["points"], 1);
    assert_eq!(f.query("a", 0, 10), json!([[3, 1]]));
}
