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
    dataset.wal_queue.mode = Mode::Gather;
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
    d.wal_queue.mode = Mode::Single;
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

#[test]
fn readers_and_flushes_see_the_old_prefix_until_the_directory_barrier() {
    let (dir, d) = open("delayed-barrier", 500);
    d.durable_batch(row(1), true, None).unwrap();
    let mut jobs: Vec<_> = (2..=3)
        .map(|i| {
            let rows = row(i);
            let bytes = serde_json::to_vec(&rows).unwrap();
            Job {
                prepared: vec![(
                    "a".to_owned(),
                    buffer::prepare(&d.plans["a"], rows["a"].clone(), false).unwrap(),
                )],
                count: 1,
                logical: bytes.len(),
                key: Some(hex::encode(Sha256::digest(&bytes))),
                payload: Payload::Json(bytes),
                decision: Ok(None),
                reply: None,
            }
        })
        .collect();
    // Exercise the real rename, then force a checkpoint while the barrier
    // is outstanding. No scheduling or timing assumptions are needed.
    let mut flushed = false;
    let barrier = d.publish_group(&mut jobs, |root| {
        assert!(path(root, 3).exists());
        assert_eq!(d.state.try_lock().unwrap().active.count, 1);
        d.persist(false).unwrap();
        let state = d.state.try_lock().unwrap();
        assert_eq!(Dataset::watermark(&state).seq, 1);
        assert_eq!(state.active.count, 0);
        assert!(!path(root, 1).exists());
        assert!(path(root, 3).exists());
        flushed = true;
        Err(std::io::Error::other("simulated directory sync failure"))
    });
    assert!(flushed);
    for job in jobs {
        assert!(
            job.answer(barrier.clone())
                .unwrap_err()
                .contains("simulated")
        );
    }
    // A rename can survive a failed sync. Preserve its sequence, including
    // retries, without claiming that the failing operation succeeded.
    assert_eq!(d.state.lock().unwrap().active.count, 2);
    assert_eq!(
        d.durable_batch(row(2), true, None).unwrap()["duplicate"],
        true
    );
    d.durable_batch(row(4), true, None).unwrap();
    let root = d.root.clone();
    drop(d);
    let restored = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(restored.recovered_seq, 4);
    assert_eq!(restored.state.lock().unwrap().active.count, 3);
    for i in 1..=4 {
        assert_eq!(
            restored.durable_batch(row(i), true, None).unwrap()["duplicate"],
            true
        );
    }
    drop(restored);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn opportunistic_publication_uses_ordinary_singletons_and_reopens_in_single_mode() {
    let (dir, mut d) = open("opportunistic", 500);
    d.wal_queue.mode = Mode::Opportunistic;
    d.durable_batch(row(1), true, None).unwrap();
    assert_eq!(
        read_entry(&d.plans, &fs::read(path(&d.root, 1)).unwrap())
            .unwrap()
            .seq,
        1
    );
    let answers = together(&d, 4, |i| d.durable_batch(row(i + 2), true, None));
    for answer in answers {
        assert_eq!(answer.unwrap()["durable"], true);
    }
    assert_eq!(
        records(&fs::read(path(&d.root, 5)).unwrap()).unwrap().len(),
        4
    );
    // More writers than queue slots must be able to wait without a new
    // admission error. The dataset itself has plenty of flush headroom.
    thread::scope(|s| {
        let d = &d;
        for i in 6..=30 {
            s.spawn(move || {
                assert_eq!(
                    d.durable_batch(row(i), true, None).unwrap()["durable"],
                    true
                )
            });
        }
    });
    let root = d.root.clone();
    drop(d);
    let mut reopened = Dataset::open_with_direct(root, false, false).unwrap();
    reopened.wal_queue.mode = Mode::Single;
    assert_eq!(reopened.recovered_seq, 30);
    assert_eq!(reopened.state.lock().unwrap().active.count, 30);
    for i in 1..=30 {
        assert_eq!(
            reopened.durable_batch(row(i), true, None).unwrap()["duplicate"],
            true
        );
    }
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn same_request_concurrent_and_checkpointed() {
    let (dir, d) = open("request", 500);
    let root = d.root.clone();
    let answers = together(&d, 6, |_| d.request_batch(row(1), "job:1"))
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(answers.iter().all(|v| v["durable"] == true));
    assert_eq!(answers.iter().filter(|v| v["duplicate"] == true).count(), 5);
    assert!(
        d.request_batch(row(2), "job:1")
            .unwrap_err()
            .starts_with("409")
    );
    assert_eq!(d.request_batch(row(1), "job:2").unwrap()["durable"], true);
    d.persist(false).unwrap();
    drop(d);
    let d = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    assert_eq!(d.request_batch(row(1), "job:1").unwrap()["duplicate"], true);
    assert!(
        d.request_batch(row(2), "job:1")
            .unwrap_err()
            .starts_with("409")
    );
    d.request_batch(row(3), "direct").unwrap();
    drop(d);
    let d = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(
        d.request_batch(row(3), "direct").unwrap()["duplicate"],
        true
    );
    assert_eq!(Dataset::watermark(&d.state.lock().unwrap()).seq, 3);
    drop(d);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn power_loss_before_directory_sync_both_namespace_outcomes() {
    for retained in [false, true] {
        let (dir, d) = open(&format!("power-{retained}"), 500);
        let root = d.root.clone();
        d.request_batch(row(1), "prior").unwrap();
        let data = row(2);
        let prepared = buffer::prepare(&d.plans["a"], data["a"].clone(), true).unwrap();
        let key = request_key("uncertain", "a", &prepared, &d.plans["a"]).unwrap();
        let bytes = serde_json::to_vec(&data).unwrap();
        let mut job = Job {
            prepared: vec![("a".to_owned(), prepared)],
            count: 1,
            logical: bytes.len(),
            key: Some(key),
            payload: Payload::Json(bytes),
            decision: Ok(None),
            reply: None,
        };
        let barrier = d.publish_group(std::slice::from_mut(&mut job), |root| {
            assert!(path(root, 2).exists());
            Err(std::io::Error::other("simulated power loss"))
        });
        assert!(job.answer(barrier).is_err());
        drop(d);
        // Model the rename being lost or persisted when power failed before
        // directory sync. Never remove an acknowledged file.
        if !retained {
            fs::remove_file(path(&root, 2)).unwrap();
        }
        let d = Dataset::open_with_direct(root, false, false).unwrap();
        assert_eq!(d.request_batch(row(1), "prior").unwrap()["duplicate"], true);
        assert_eq!(
            d.request_batch(row(2), "uncertain").unwrap()["duplicate"] == true,
            retained
        );
        assert_eq!(
            d.request_batch(row(2), "uncertain").unwrap()["duplicate"],
            true
        );
        assert_eq!(d.state.lock().unwrap().active.count, 2);
        drop(d);
        fs::remove_dir_all(dir).unwrap();
    }
}
