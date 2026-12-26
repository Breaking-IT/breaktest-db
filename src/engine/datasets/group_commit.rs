//! Producers encode blocks while one caller publishes the shared buffer.
//! Only collect a group if another producer is already encoding a large batch.
use super::{Dataset, Result, State, storage};
use std::{sync::MutexGuard, time::Duration};

// Bound extra memory and CPU spent on speculative work before admission.
// Excess callers retain the ordinary in-buffer path and its backlog checks.
pub(super) const PREPARE_LIMIT: usize = 8;
static GATHER_BUDGET: std::sync::LazyLock<Duration> = std::sync::LazyLock::new(|| {
    let micros = std::env::var("BREAKTEST_DB_DIRECT_GATHER_US")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(250)
        .min(2000);
    Duration::from_micros(micros)
});
const SPACE_BUDGET: Duration = Duration::from_millis(16);

impl State {
    // A publisher plus another waiting/encoding append means the serial
    // writer is falling behind. Keep the pipeline warm for a short burst
    // across publication boundaries. Decay by arrivals, without a timer.
    pub(super) fn pipeline_busy(&mut self) -> bool {
        if self.frozen.is_some() && (self.active.count != 0 || self.preparing != 0)
            || self.preparing >= 2
        {
            self.pipeline_remaining = PREPARE_LIMIT;
        }
        if self.pipeline_remaining == 0 {
            return false;
        }
        self.pipeline_remaining -= 1;
        true
    }

    pub(super) fn published(&self, seq: u64) -> bool {
        self.index
            .as_ref()
            .and_then(|i| i.checkpoint.as_ref())
            .is_some_and(|mark| mark.seq >= seq)
    }
}

impl Dataset {
    // Let a short publication stall clear without resending the HTTP body or
    // repeating compression. Never wait for admission after assigning a sequence.
    // A bounded set of callers retains its existing input, with no pending queue.
    pub(super) fn admit_append<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
    ) -> Result<MutexGuard<'a, State>> {
        if let Err(error) = self.check_append(&state) {
            let draining =
                |s: &State| s.active.count > 0 && !s.sealing && !s.sealed && s.error.is_none();
            if !self.direct_commit || !draining(&state) || state.waiting_for_space >= PREPARE_LIMIT
            {
                return Err(error);
            }
            state.waiting_for_space += 1;
            (state, _) = self
                .space
                .wait_timeout_while(state, SPACE_BUDGET, |s| {
                    draining(s) && self.check_append(s).is_err()
                })
                .unwrap();
            state.waiting_for_space -= 1;
            self.check_append(&state)?;
        }
        Ok(state)
    }

    pub(super) fn group_commit(&self, seq: u64) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        loop {
            // Neither the active nor the frozen checkpoint proves durability.
            if state.published(seq) {
                return Ok(());
            }
            if let Some(error) = &state.error {
                return Err(error.clone());
            }
            if !state.committing {
                break;
            }
            state = self.committed.wait(state).unwrap();
        }
        state.committing = true;
        // A producer finishing its own encoding can join us without another
        // directory sync. Never delay a lone producer, a full group, or a batch
        // that already waited behind I/O. Spurious wakeups cannot reset the cap.
        let since = state.active.since;
        while state.preparing != 0
            && !state.published(seq)
            && state.active.count < self.effective.flush_rows
            && state.active.bytes < self.effective.flush_bytes
            && state.error.is_none()
        {
            let Some(left) = since.and_then(|t| GATHER_BUDGET.checked_sub(t.elapsed())) else {
                break;
            };
            let (next, timeout) = self.prepared.wait_timeout(state, left).unwrap();
            state = next;
            if timeout.timed_out() {
                break;
            }
        }
        drop(state);
        let result = self.publish_through(false, false, Some(seq));
        let mut state = self.state.lock().unwrap();
        state.committing = false;
        self.committed.notify_all();
        result?;
        if !state.published(seq) {
            return Err(storage("direct commit missing checkpoint"));
        }
        Ok(())
    }
}

#[test]
fn overlapping_producers_share_one_published_checkpoint() {
    use super::{Store, fs, json};
    use std::{
        thread,
        time::{Duration, Instant},
    };

    let dir = std::env::temp_dir().join(format!("dataset-group-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,"durable_writes":true},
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
    let dataset = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    let dataset = &dataset;
    dataset
        .append("a", vec![vec![json!(0), json!(0)]], 16)
        .unwrap();
    let query = json!({"table":"a","start":0,"end":10});
    thread::scope(|scope| {
        // Stall publication, but leave the state available to staging producers.
        let gate = dataset.flush.lock().unwrap();
        let jobs: Vec<_> = (1..=8)
            .map(|i| scope.spawn(move || dataset.append("a", vec![vec![json!(i), json!(i)]], 16)))
            .collect();
        let until = Instant::now() + Duration::from_secs(10);
        while dataset.state.lock().unwrap().active.count != jobs.len() {
            assert!(Instant::now() < until, "producers failed to stage");
            thread::yield_now();
        }
        assert!(jobs.iter().all(|job| !job.is_finished()));
        assert_eq!(dataset.query("a", &query).unwrap()["rows"], json!([[0, 0]]));
        drop(gate);
        for job in jobs {
            assert_eq!(job.join().unwrap().unwrap()["durable"], true);
        }
    });
    let readonly = Dataset::open(root, true, super::Policy::default()).unwrap();
    assert_eq!(
        readonly.query("a", &query).unwrap()["rows"]
            .as_array()
            .unwrap()
            .len(),
        9
    );
    let state = readonly.state.lock().unwrap();
    assert!(state.published(9));
    assert_eq!(state.index.as_ref().unwrap().commits, 2);
    drop(state);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn prepared_and_small_batches_publish_one_readable_prefix() {
    use super::{Store, fs, json};
    use std::{thread, time::Instant};

    let dir = std::env::temp_dir().join(format!("dataset-prepared-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":4194304,
                    "max_block_rows":4096,"durable_writes":true},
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
    let writer = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    let dataset = &writer;
    dataset.state.lock().unwrap().pipeline_remaining = 1;
    let query = json!({"table":"a","start":8192,"end":8194});
    thread::scope(|scope| {
        let gate = dataset.flush.lock().unwrap();
        let big = scope.spawn(|| {
            let rows = (0..8193).map(|i| vec![json!(i), json!(i)]).collect();
            dataset.append("a", rows, 100000)
        });
        let until = Instant::now() + Duration::from_secs(10);
        while dataset.state.lock().unwrap().active.count != 8193 {
            assert!(Instant::now() < until, "large producer failed to stage");
            thread::yield_now();
        }
        let small = scope.spawn(|| dataset.append("a", vec![vec![json!(8193), json!(8193)]], 16));
        while dataset.state.lock().unwrap().active.count != 8194 {
            assert!(Instant::now() < until, "small producer failed to stage");
            thread::yield_now();
        }
        assert!(!big.is_finished() && !small.is_finished());
        assert_eq!(dataset.query("a", &query).unwrap()["rows"], json!([]));
        drop(gate);
        for job in [big, small] {
            assert_eq!(job.join().unwrap().unwrap()["durable"], true);
        }
    });
    drop(writer);
    let reopened = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(
        reopened.query("a", &query).unwrap()["rows"],
        json!([[8192, 8192], [8193, 8193]])
    );
    let state = reopened.state.lock().unwrap();
    assert!(state.published(2));
    assert_eq!(state.index.as_ref().unwrap().commits, 1);
    drop(state);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn pipeline_requires_contention_and_expires() {
    let mut state = State::default();
    assert!(!state.pipeline_busy());
    state.frozen = Some(Default::default());
    assert!(!state.pipeline_busy());
    state.active.count = 1;
    assert!(state.pipeline_busy());
    state.frozen = None;
    state.active.count = 0;
    for _ in 1..PREPARE_LIMIT {
        assert!(state.pipeline_busy());
    }
    assert!(!state.pipeline_busy());
}

#[test]
fn full_direct_group_releases_admission_on_freeze_and_times_out_without_staging() {
    use super::{Store, fs, json};
    use std::{thread, time::Instant};

    let dir = std::env::temp_dir().join(format!("dataset-space-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":1,"flush_bytes":65536,"durable_writes":true},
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
    let writer = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    let dataset = &writer;
    thread::scope(|scope| {
        let gate = dataset.flush.lock().unwrap();
        let first = scope.spawn(|| {
            dataset.append(
                "a",
                vec![vec![json!(0), json!(0)], vec![json!(1), json!(1)]],
                32,
            )
        });
        let until = Instant::now() + Duration::from_secs(10);
        while !dataset.state.lock().unwrap().committing {
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        assert!(!dataset.due());
        let next = || dataset.append("a", vec![vec![json!(2), json!(2)]], 16);
        assert_eq!(next().unwrap_err(), "429 dataset flush backlog");
        {
            let state = dataset.state.lock().unwrap();
            assert_eq!(state.waiting_for_space, 0);
            assert_eq!(state.active.count, 2);
            assert_eq!(state.active.checkpoint.as_ref().unwrap().seq, 1);
        }
        let second = scope.spawn(next);
        while dataset.state.lock().unwrap().waiting_for_space == 0 {
            assert!(Instant::now() < until && !second.is_finished());
            thread::yield_now();
        }
        drop(gate);
        for job in [first, second] {
            assert_eq!(job.join().unwrap().unwrap()["durable"], true);
        }
    });
    let readonly = Dataset::open(root, true, super::Policy::default()).unwrap();
    let state = readonly.state.lock().unwrap();
    assert!(state.published(2));
    assert_eq!(state.index.as_ref().unwrap().commits, 2);
    drop(state);
    fs::remove_dir_all(dir).unwrap();
}
