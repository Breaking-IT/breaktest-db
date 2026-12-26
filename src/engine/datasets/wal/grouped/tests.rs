use super::*;
use std::thread;

fn open(label: &str, flush_rows: usize) -> (PathBuf, Dataset) {
    let dir = std::env::temp_dir().join(format!("wal-group-{label}-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":flush_rows,"flush_bytes":65536,"durable_writes":true},
        "tables":{"a":[["time","timestamp_us",false],["v","int64",false]]}});
    Store::default()
        .dispatch(
            &dir,
            "/datasets/test/create",
            &serde_json::to_vec(&profile).unwrap(),
            false,
            None,
        )
        .unwrap();
    let root = dir.join(".datasets/dataset-test");
    let mut dataset = Dataset::open_with_direct(root, false, false).unwrap();
    dataset.wal_queue.enabled = true;
    (dir, dataset)
}

fn row(t: usize) -> Batch {
    BTreeMap::from([("a".to_owned(), vec![vec![json!(t), json!(t)]])])
}

// Hold the queue at a known boundary so the test never relies on the OS
// scheduling all producers within the opportunistic gather interval.
fn together(
    d: &Dataset,
    n: usize,
    submit: impl Fn(usize) -> Result<Value> + Sync,
) -> Vec<Result<Value>> {
    let q = &d.wal_queue;
    q.pending.lock().unwrap().busy = true;
    thread::scope(|scope| {
        let submit = &submit;
        let handles: Vec<_> = (0..n).map(|i| scope.spawn(move || submit(i))).collect();
        let mut pending = q
            .changed
            .wait_timeout_while(q.pending.lock().unwrap(), Duration::from_secs(5), |p| {
                p.queue.len() < n
            })
            .unwrap()
            .0;
        let queued = pending.queue.len();
        let premature = handles.iter().any(|h| h.is_finished());
        pending.busy = false;
        q.changed.notify_all();
        drop(pending);
        assert_eq!(queued, n);
        assert!(!premature);
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

#[test]
fn mixed_group_reopens_without_option_and_preserves_retry_keys() {
    let (dir, d) = open("mixed", 500);
    let root = d.root.clone();
    d.durable_batch(row(1), true, None).unwrap();
    let answers = together(&d, 5, |i| match i {
        0 | 1 => d.durable_batch(row(2), true, None),
        2 => d.durable_batch(row(1), true, None),
        3 => d.durable_batch(row(3), false, None),
        _ => {
            let mut frame = b"BTC\x01\x01a\x01\0\0\0".to_vec();
            frame.extend(4i64.to_le_bytes());
            frame.extend(4i64.to_be_bytes());
            d.append_columns(&frame)
        }
    });
    let answers = answers.into_iter().collect::<Result<Vec<_>>>().unwrap();
    assert_eq!(answers.iter().filter(|a| a["duplicate"] == true).count(), 2);
    assert_eq!(answers.iter().filter(|a| a["durable"] == true).count(), 3);
    d.durable_batch(row(5), false, None).unwrap();
    assert!(!path(&root, 2).exists() && !path(&root, 3).exists());
    for seq in [1, 5] {
        let bytes = fs::read(path(&root, seq)).unwrap();
        assert_eq!(read_entry(&d.plans, &bytes).unwrap().seq, seq);
    }
    let bytes = fs::read(path(&root, 4)).unwrap();
    let group = records(&bytes).unwrap();
    assert_eq!(group.len(), 3);
    for (i, entry) in group.iter().enumerate() {
        assert_eq!(read_entry(&d.plans, entry).unwrap().seq, 2 + i as u64);
    }
    let valid =
        |b: &[u8]| records(b).is_ok_and(|r| r.iter().all(|e| read_entry(&d.plans, e).is_ok()));
    for i in 0..bytes.len() {
        assert!(!valid(&bytes[..i]));
        let mut damaged = bytes.clone();
        damaged[i] ^= 1;
        assert!(!valid(&damaged));
    }
    drop(d);
    let file = path(&root, 4);
    fs::write(&file, &bytes[..bytes.len() - 1]).unwrap();
    assert!(Dataset::open_with_direct(root.clone(), false, false).is_err());
    fs::write(&file, &bytes).unwrap();
    fs::rename(&file, path(&root, 3)).unwrap();
    assert!(Dataset::open_with_direct(root.clone(), false, false).is_err());
    fs::rename(path(&root, 3), &file).unwrap();
    let mut d = Dataset::open_with_direct(root.clone(), false, false).unwrap();
    d.wal_queue.enabled = false;
    assert_eq!(d.recovered_seq, 5);
    assert_eq!(
        d.durable_batch(row(2), true, None).unwrap()["duplicate"],
        true
    );
    assert_eq!(d.state.lock().unwrap().active.count, 5);
    drop(d);
    let d = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    assert_eq!(d.recovered_seq, 5);
    let q = json!({"table":"a","start":0,"end":10,"interval":10,"aggregates":[["count","*"],["sum","v"]]});
    assert_eq!(d.aggregate(&q, None).unwrap()["rows"], json!([[0, 5, 15]]));
    assert!((1..=5).all(|s| !path(&root, s).exists()));
    assert_eq!(
        d.durable_batch(row(2), true, None).unwrap()["duplicate"],
        true
    );
    drop(d);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn group_publication_failure_consumes_no_keys_and_backlog_is_checked_per_member() {
    let (dir, d) = open("admission", 1);
    let root = d.root.clone();
    let final_path = path(&root, 2);
    fs::create_dir(&final_path).unwrap();
    let submit = |i| d.durable_batch(row(i + 1), true, None);
    let failed = together(&d, 2, submit);
    assert!(failed.iter().all(Result::is_err));
    assert_eq!(d.state.lock().unwrap().active.count, 0);
    assert_eq!(Dataset::watermark(&d.state.lock().unwrap()).seq, 0);
    assert!(root.join(".write.pending").exists());
    fs::remove_dir(&final_path).unwrap();
    let answers = together(&d, 4, submit);
    assert_eq!(
        answers
            .iter()
            .filter(|r| r.as_ref().is_ok_and(|v| v["durable"] == true))
            .count(),
        2
    );
    assert_eq!(
        answers
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e.starts_with("429")))
            .count(),
        2
    );
    assert_eq!(Dataset::watermark(&d.state.lock().unwrap()).seq, 2);
    drop(d);
    let d = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(d.state.lock().unwrap().active.count, 2);
    d.persist(false).unwrap();
    for (i, answer) in answers.into_iter().enumerate() {
        let retry = d.durable_batch(row(i + 1), true, None).unwrap();
        assert_eq!(retry["duplicate"] == true, answer.is_ok());
    }
    drop(d);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn concurrent_flushes_never_split_a_group_or_drop_an_acknowledged_retry() {
    let (dir, d) = open("concurrent", 500);
    let root = d.root.clone();
    let start = std::sync::Barrier::new(5);
    thread::scope(|scope| {
        let start = &start;
        let dataset = &d;
        for producer in 0..4 {
            scope.spawn(move || {
                start.wait();
                for n in 0..12 {
                    let batch = row(12 * producer + n);
                    let accepted = dataset.durable_batch(batch.clone(), true, None).unwrap();
                    assert_eq!(accepted["durable"], true);
                    let retry = dataset.durable_batch(batch, true, None).unwrap();
                    assert_eq!(retry["duplicate"], true);
                }
            });
        }
        start.wait();
        for _ in 0..6 {
            thread::sleep(Duration::from_millis(1));
            d.persist(false).unwrap();
        }
    });
    drop(d);
    let d = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(d.recovered_seq, 48);
    let q = json!({"table":"a","start":0,"end":48,"interval":1,
        "aggregates":[["count","*"],["sum","v"]]});
    let expected = (0..48).map(|i| json!([i, 1, i])).collect::<Vec<_>>();
    assert_eq!(d.aggregate(&q, None).unwrap()["rows"], json!(expected));
    drop(d);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn full_queue_rejects_excess_before_reserving_sequence_or_retry_key() {
    let (dir, d) = open("capacity", 500);
    let q = &d.wal_queue;
    q.pending.lock().unwrap().busy = true;
    thread::scope(|scope| {
        let dataset = &d;
        let (tx, rx) = mpsc::channel();
        for i in 0..=MAX_GROUP {
            let tx = tx.clone();
            scope.spawn(move || {
                tx.send((i, dataset.durable_batch(row(i), true, None)))
                    .unwrap();
            });
        }
        // Release all workers even if a future regression removes the limit.
        let first = rx.recv_timeout(Duration::from_secs(5));
        let mut pending = q.pending.lock().unwrap();
        let queued = pending.queue.len();
        pending.busy = false;
        q.changed.notify_all();
        drop(pending);
        assert_eq!(queued, MAX_GROUP);
        let (rejected, response) = first.unwrap();
        assert!(response.unwrap_err().starts_with("429"));
        for _ in 0..MAX_GROUP {
            let (_, answer) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(answer.unwrap()["durable"], true);
        }
        let bytes = fs::read(path(&d.root, MAX_GROUP as u64)).unwrap();
        assert_eq!(records(&bytes).unwrap().len(), MAX_GROUP);
        assert_eq!(
            d.durable_batch(row(rejected), true, None).unwrap()["durable"],
            true
        );
    });
    let root = d.root.clone();
    drop(d);
    let reopened = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(reopened.recovered_seq, MAX_GROUP as u64 + 1);
    for i in 0..=MAX_GROUP {
        assert_eq!(
            reopened.durable_batch(row(i), true, None).unwrap()["duplicate"],
            true
        );
    }
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn panicking_leader_releases_group_and_fails_closed() {
    let (dir, d) = open("poisoned", 500);
    // Model an earlier internal panic that left state unusable. The leader
    // will panic on its first state lock. No caller may receive success or
    // remain stuck waiting for that leader.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _state = d.state.lock().unwrap();
        panic!("test poisoned state");
    }));
    let answers = together(&d, 3, |i| d.durable_batch(row(i), true, None));
    for answer in answers {
        assert!(answer.unwrap_err().contains("WAL publication failed"));
    }
    assert!(!d.wal_queue.pending.lock().unwrap().busy);
    assert!(!path(&d.root, 3).exists());
    drop(d);
    fs::remove_dir_all(dir).unwrap();
}
