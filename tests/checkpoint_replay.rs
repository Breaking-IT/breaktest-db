use breaktest_db::Embedded;
use bt_ingest::{Batch, Request, Series};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const PATH: &str = "/runs/demo/ingest/batch";
const HELLO: &str = "/runs/demo/hello";
const CHECKPOINT: &str = "/runs/demo/checkpoint-replay";

struct Store(std::path::PathBuf);

impl Store {
    fn new() -> Self {
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("bt-replay-{}-{nanos}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn batch(time: i64) -> Batch {
    Batch {
        tag_sets: vec![vec![("service".into(), "checkout".into())]],
        series: vec![Series {
            run_id: "demo".into(),
            location: "eu".into(),
            sampler: "GET".into(),
            success: true,
            code: "200".into(),
            tag_set: 1,
            ..Default::default()
        }],
        requests: vec![Request {
            time,
            elapsed: 3,
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn replay_prefix_survives_receipt_eviction_and_reopen() {
    let root = Store::new();
    let admin = "a".repeat(48);
    let open = || Embedded::open(&root.0, admin.clone(), false).unwrap();
    let db = open();
    let token = "b".repeat(48);
    db.admin(
        "/runs/create",
        &json!({"run_id":"demo","source_tokens":[token,"c".repeat(48)],"origin_us":0}),
    )
    .unwrap();
    let mut h = HashMap::from([("authorization".into(), format!("Bearer {token}"))]);
    let hello = |db: &Embedded, h: &HashMap<String, String>| {
        db.dispatch(HELLO,h,br#"{"checkpoint_replay":true,"clock_contract":"sample-end-monotonic-v1","source_clock_us":1000000}"#).unwrap()
    };
    let ordinary = db.dispatch(HELLO, &h, b"{}").unwrap();
    assert!(ordinary.get("replay_hash").is_none());
    assert!(
        db.dispatch(HELLO, &h, br#"{"checkpoint_replay":true}"#)
            .unwrap_err()
            .starts_with("409")
    );
    h.insert("x-checkpoint-replay".into(), "1".into());
    let first = hello(&db, &h);
    assert_eq!(first["checkpoint_replay"], true);
    assert_eq!(first["replay_hash"], "0".repeat(64));
    let generation = first["run_generation"].as_str().unwrap();
    h.insert(
        "x-incarnation".into(),
        first["incarnation"].as_str().unwrap().into(),
    );
    h.insert("content-type".into(), bt_ingest::CONTENT_TYPE_V2.into());
    let mut hash = [0u8; 32];
    for seq in 1u64..=40 {
        let wire = bt_ingest::encode(&batch(seq as i64)).unwrap();
        h.insert("x-sequence".into(), seq.to_string());
        hash = Sha256::new()
            .chain_update(hash)
            .chain_update(seq.to_le_bytes())
            .chain_update(Sha256::digest(&wire))
            .finalize()
            .into();
        let reply = db.dispatch(PATH, &h, &wire).unwrap();
        assert_eq!(reply["accepted"], seq);
        assert_eq!(reply["replay_request_rows"], seq);
        assert_eq!(reply["replay_hash"], hex::encode(hash));
        let retry = db.dispatch(PATH, &h, &wire).unwrap();
        assert_eq!(retry["duplicate"], true);
        assert_eq!(retry["replay_request_rows"], seq);
        assert_eq!(retry["replay_hash"], reply["replay_hash"]);
    }
    let reject = |result: Result<Value, String>| assert!(result.unwrap_err().starts_with("409"));
    reject(db.dispatch(PATH, &h, &bt_ingest::encode(&batch(41)).unwrap()));
    h.insert("x-sequence".into(), "42".into());
    reject(db.dispatch(PATH, &h, &bt_ingest::encode(&batch(42)).unwrap()));
    reject(db.dispatch(CHECKPOINT, &h, b"{}"));
    h.insert("x-sequence".into(), "40".into());
    let barrier = db.dispatch(CHECKPOINT, &h, b"{}").unwrap();
    assert_eq!(barrier["checkpoint_sequence"], 40);
    assert_eq!(barrier["replay_hash"], hex::encode(hash));
    drop(db);
    let db = open();
    reject(db.dispatch(CHECKPOINT, &h, b"{}"));
    let recovered = hello(&db, &h);
    assert_eq!(recovered["run_generation"], generation);
    assert_eq!(recovered["accepted_sequence"], 40);
    assert_eq!(recovered["replay_request_rows"], 40);
    assert_eq!(recovered["checkpoint_sequence"], 40);
    assert_eq!(recovered["replay_hash"], hex::encode(hash));
    h.insert(
        "x-incarnation".into(),
        recovered["incarnation"].as_str().unwrap().into(),
    );
    h.insert("x-sequence".into(), "41".into());
    let wire = bt_ingest::encode(&batch(41)).unwrap();
    let mut unprotected = h.clone();
    unprotected.remove("x-checkpoint-replay");
    reject(db.dispatch(PATH, &unprotected, &wire));
    let ack = db.dispatch(PATH, &h, &wire).unwrap();
    let finish = db.dispatch("/runs/demo/finish", &h, b"{}").unwrap();
    assert_eq!(finish["checkpoint_sequence"], 41);
    assert_eq!(finish["replay_hash"], ack["replay_hash"]);
    drop(db);
    let db = open();
    let end = hello(&db, &h);
    assert_eq!(end["finished"], true);
    assert_eq!(end["replay_request_rows"], 41);
    assert_eq!(end["replay_hash"], finish["replay_hash"]);
    h.insert("authorization".into(), format!("Bearer {}", "c".repeat(48)));
    let second = hello(&db, &h);
    assert_eq!(second["accepted_sequence"], 0);
    assert_eq!(second["replay_hash"], "0".repeat(64));
    drop(db);
}

#[test]
fn crash_rolls_back_receipt_count_and_watermark_together() {
    // Exit a child process with a live Embedded handle. Running its Drop
    // implementation would checkpoint the tail and hide the rollback.
    const CHILD: &str = "BT_TEST_REPLAY_CHILD_ROOT";
    let token = "b".repeat(48);
    let mut h = HashMap::from([
        ("authorization".into(), format!("Bearer {token}")),
        ("x-checkpoint-replay".into(), "1".into()),
        ("content-type".into(), bt_ingest::CONTENT_TYPE_V2.into()),
    ]);
    let hello = br#"{"checkpoint_replay":true,"clock_contract":"sample-end-monotonic-v1","source_clock_us":12000000}"#;
    let first = bt_ingest::encode(&batch(1)).unwrap();
    let tail = bt_ingest::encode(&batch(10_000_001)).unwrap();
    if let Some(root) = std::env::var_os(CHILD) {
        let db = Embedded::open(std::path::Path::new(&root), "a".repeat(48), false).unwrap();
        db.admin(
            "/runs/create",
            &json!({"run_id":"demo","source_tokens":[token],"origin_us":0,"block_seconds":10}),
        )
        .unwrap();
        let live = db.dispatch(HELLO, &h, hello).unwrap();
        h.insert(
            "x-incarnation".into(),
            live["incarnation"].as_str().unwrap().into(),
        );
        h.insert("x-sequence".into(), "1".into());
        // The aligned watermark requests an async checkpoint. Immediately
        // ask for a synchronous replay barrier covering that same cut.
        h.insert("x-watermark-us".into(), "10000000".into());
        let ack = db.dispatch(PATH, &h, &first).unwrap();
        assert_eq!(ack["watermark_us"], 10_000_000);
        let saved = db.dispatch(CHECKPOINT, &h, b"{}").unwrap();
        assert_eq!(saved["checkpoint_sequence"], 1);
        assert_eq!(saved["replay_hash"], ack["replay_hash"]);
        db.admin("/runs/demo/fault", &json!({"pause_checkpoint":true}))
            .unwrap();
        h.insert("x-sequence".into(), "2".into());
        h.insert("x-watermark-us".into(), "11000000".into());
        let ack = db.dispatch(PATH, &h, &tail).unwrap();
        assert_eq!(ack["accepted"], 2);
        assert_eq!(ack["watermark_us"], 11_000_000);
        assert_eq!(ack["checkpoint_sequence"], 1);
        assert_eq!(ack["replay_request_rows"], 2);
        std::process::exit(86);
    }
    let root = Store::new();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "crash_rolls_back_receipt_count_and_watermark_together",
        ])
        .env(CHILD, &root.0)
        .env("BT_LIVE_FAULTS", "1")
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));
    let db = Embedded::open(&root.0, "a".repeat(48), false).unwrap();
    let restored = db.dispatch(HELLO, &h, hello).unwrap();
    assert_eq!(restored["accepted_sequence"], 1);
    assert_eq!(restored["checkpoint_sequence"], 1);
    assert_eq!(restored["replay_request_rows"], 1);
    assert_eq!(restored["watermark_us"], 10_000_000);
    let hash = Sha256::new()
        .chain_update([0; 32])
        .chain_update(1u64.to_le_bytes())
        .chain_update(Sha256::digest(first))
        .finalize();
    assert_eq!(restored["replay_hash"], hex::encode(hash));
    h.insert(
        "x-incarnation".into(),
        restored["incarnation"].as_str().unwrap().into(),
    );
    h.insert("x-sequence".into(), "2".into());
    h.insert("x-watermark-us".into(), "11000000".into());
    assert_eq!(db.dispatch(PATH, &h, &tail).unwrap()["duplicate"], false);
    let retry = db.dispatch(PATH, &h, &tail).unwrap();
    assert_eq!(retry["duplicate"], true);
    assert_eq!(retry["watermark_us"], 11_000_000);
    assert_eq!(retry["replay_request_rows"], 2);
    assert_eq!(
        db.dispatch("/runs/demo/finish", &h, b"{}").unwrap()["checkpoint_sequence"],
        2
    );
}
