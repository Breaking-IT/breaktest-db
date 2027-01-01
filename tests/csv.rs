#![cfg(feature = "csv")]
use breaktest_db::Embedded;
use serde_json::json;
use std::{fs, path::PathBuf};

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("bt-csv-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn open(&self, readonly: bool) -> Embedded {
        Embedded::open(&self.0, "test".repeat(12), readonly).unwrap()
    }
    #[cfg(feature = "sql-cli")]
    fn cmd(&self, args: &[&str], input: &str) -> std::process::Output {
        use std::{
            io::Write,
            process::{Command, Stdio},
        };
        let mut child = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
            .args(args)
            .args(["-d", "lab", "--local"])
            .arg(&self.0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn legacy_snapshot_handles_nulls_max_tick_and_reopen() {
    for mode in ["bounded", "continuous"] {
        let tmp = Temp::new(mode);
        let db = tmp.open(false);
        db.admin(
            "/datasets/lab/create",
            &json!({"version":1,"lifecycle":mode,
            "tables":{"a":[["time","timestamp_ns",false],["label","text",true]]},
            "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536}}),
        )
        .unwrap();
        let data = json!({"table":"a","rows":[[5,null],[5,""],[6,"\\N"],[i64::MAX,"x"]]});
        db.admin("/datasets/lab/import", &data).unwrap();
        let verify = |store: &Embedded| {
            let mut out = vec![];
            store.export_csv("lab", "a", &mut out).unwrap();
            assert_eq!(
                String::from_utf8(out).unwrap(),
                "time,label\n5,\\N\n5,\n6,\\\\N\n9223372036854775807,x\n"
            );
        };
        verify(&db);
        db.admin("/datasets/lab/flush", &json!({})).unwrap();
        verify(&db);
        drop(db);
        let db = tmp.open(true);
        verify(&db);
        assert!(
            db.admin("/datasets/lab/import", &data)
                .unwrap_err()
                .starts_with("403")
        );
        assert!(db.export_csv("lab", "../a", &mut vec![]).is_err());
    }
}

#[cfg(feature = "sql-cli")]
#[test]
fn infer_reorder_quote_and_protect_existing_files() {
    let tmp = Temp::new("infer");
    let run = |args: &[&str], input: &str| {
        let result = tmp.cmd(args, input);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    };
    run(&["create", "database", "lab"], "");
    run(
        &["import", "cpu", "--create", "--time-unit", "ms"],
        "host,time,v,onoff\r\n\"a,b\",1970-01-01T00:00:00.001Z,1,true\r\n\"x\n\"\"y\",2,3.5,false\r\n",
    );
    run(&["import", "cpu"], "time,onoff,host,v\n3,true,pi,\n");
    let csv = run(&["export", "cpu"], "");
    assert_eq!(
        csv,
        "time,host,v,onoff\n1,\"a,b\",1.0,true\n2,\"x\n\"\"y\",3.5,false\n3,pi,\\N,true\n"
    );
    assert_eq!(csv, run(&["query", "--csv", "SELECT * FROM cpu"], ""));
    let file = tmp.0.join("cpu.csv");
    let args = ["export", "cpu", "--file", file.to_str().unwrap()];
    run(&args, "");
    assert!(!tmp.cmd(&args, "").status.success());
    assert_eq!(fs::read_to_string(file).unwrap(), csv);
    let result = tmp.cmd(
        &["import", "cpu", "--batch-size", "1"],
        "time,host,v,onoff\n4,pi,5,true\n5,pi,oops,true\n",
    );
    let msg = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success()
            && msg.contains("1 rows acknowledged")
            && msg.contains("record 3, column v"),
        "{msg}"
    );
    assert!(
        !tmp.cmd(&["import", "cpu"], "time,host,host,v\n")
            .status
            .success()
    );
    assert!(
        !tmp.cmd(
            &["import", "bogus", "--create", "--time-unit", "s"],
            "time,v\n1970-01-01T00:00:00.123Z,1\n"
        )
        .status
        .success()
    );
    assert_eq!(run(&["tables"], ""), "table\ncpu\n");
}
