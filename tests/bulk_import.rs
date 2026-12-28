#![cfg(feature = "server")]
use breaktest_db::Embedded;
use serde_json::json;
use std::{
    fs,
    io::Write,
    process::{Command, Stdio},
};

fn frame(dst: &mut Vec<u8>, batch: &[u8]) {
    dst.extend((batch.len() as u32).to_le_bytes());
    dst.extend(batch);
}

#[test]
fn single_publication_mixed_frames_with_rollback_and_rollups() {
    let dir = std::env::temp_dir().join(format!("bulk-tx-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let db = || Embedded::open(&dir, "a".repeat(48), false).unwrap();
    db().admin(
        "/datasets/demo/create",
        &json!({
            "version":1,"lifecycle":"continuous",
            "settings":{"partition":"month","flush_ms":60000,"flush_rows":1,"flush_bytes":1024},
            "tables":{"x":[["time","timestamp_s",false],["watts","int64",false]]},
            "aggregate_rollups":{"x":{"fields":["watts"],"intervals":[100000]}}
        }),
    )
    .unwrap();
    let run = |data: &[u8]| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
            .arg("bulk-import")
            .arg(&dir)
            .args(["demo", "197001"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(data).unwrap();
        child.wait_with_output().unwrap().status.success()
    };
    let mut batch = b"\x01x".to_vec();
    batch.extend(65536u32.to_le_bytes());
    for _ in 0..65536 {
        batch.extend(1i64.to_le_bytes());
    }
    for _ in 0..65536 {
        batch.extend(2i64.to_be_bytes());
    }
    let mut input = vec![];
    let mut compressed = b"BTC\x02".to_vec();
    compressed.extend(zstd::bulk::compress(&batch, 1).unwrap());
    frame(&mut input, &compressed);
    assert!(!run(&input));
    let mut wrong = input.clone();
    frame(&mut wrong, br#"{"table":"x","rows":[[3000000,4]]}"#);
    wrong.extend([0; 4]);
    assert!(!run(&wrong));
    let status = || db().admin("/datasets/demo/status", &json!({})).unwrap();
    assert_eq!(status()["generations"], 0);
    frame(&mut input, br#"{"table":"x","rows":[[65537,4]]}"#);
    input.extend([0; 4]);
    assert!(run(&input));
    assert_eq!(status()["generations"], 1);
    let db = db();
    db.admin(
        "/datasets/demo/alter",
        &json!({"add_columns":{"x":[["temp","float64",true]]}}),
    )
    .unwrap();
    for rollups in [true, false] {
        let q = json!({"table":"x","start":0,"end":100000,"interval":100000,"use_rollups":rollups,
            "aggregates":[["count","*"],["sum","watts"]]});
        assert_eq!(
            db.admin("/datasets/demo/aggregate", &q).unwrap()["rows"],
            json!([[0, 65537, 131076]])
        );
    }
    let q = json!({"table":"x","start":65535,"end":65538,"columns":["time","temp"]});
    assert_eq!(
        db.admin("/datasets/demo/query", &q).unwrap()["rows"],
        json!([[65535, null], [65536, null], [65537, null]])
    );
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}
