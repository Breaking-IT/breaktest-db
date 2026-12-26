use breaktest_db::Embedded;
use bt_ingest::{Batch, Request, Series};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const PATH: &str = "/runs/demo/ingest/batch";
const HELLO: &str = "/runs/demo/hello";
const CHECKPOINT: &str = "/runs/demo/checkpoint-replay";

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
    let root = std::env::temp_dir().join(format!("bt-replay-{}", std::process::id()));
    let admin = "a".repeat(48);
    let open = || Embedded::open(&root, admin.clone(), false).unwrap();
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
    std::fs::remove_dir_all(root).unwrap();
}
