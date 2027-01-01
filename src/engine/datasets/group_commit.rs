//! Producers encode blocks while one caller publishes the shared buffer.
//! An optional short wait also gathers concurrent small appends.
use super::{Dataset, Result, State, storage};
use std::{
    sync::MutexGuard,
    time::{Duration, Instant},
};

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

// An early arrival can otherwise alternate single-appender and larger
// publications forever. Learn the number of simultaneously uncommitted
// appends, including the frozen buffer, without retaining any producer IDs.
const RECENT: Duration = Duration::from_millis(100);
const MAX_TARGET: u64 = 32;

pub(super) struct Coalescer {
    budget: Duration,
    peak: Option<(Instant, u64)>,
    large_through: u64,
}

impl Default for Coalescer {
    fn default() -> Self {
        let micros = std::env::var("BREAKTEST_DB_DIRECT_COALESCE_US")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1000)
            .min(2000);
        Self {
            budget: Duration::from_micros(micros),
            peak: None,
            large_through: 0,
        }
    }
}

impl Coalescer {
    fn target(&self, now: Instant) -> u64 {
        self.peak
            .filter(|(at, _)| now.duration_since(*at) < RECENT)
            .map_or(1, |(_, n)| n)
    }

    fn observe(&mut self, published: u64, seq: u64, rows: usize, now: Instant) {
        if rows >= 8192 {
            self.large_through = seq;
            self.peak = None;
        } else if published >= self.large_through {
            let inflight = (seq - published).min(MAX_TARGET);
            if inflight > 1 && inflight >= self.target(now) {
                self.peak = Some((now, inflight));
            }
        }
    }

    fn reduce(&mut self, staged: u64, now: Instant) {
        // After contention ends, at most one speculative wait is charged.
        self.peak = (staged > 1).then_some((now, staged));
    }
}

impl State {
    fn published_seq(&self) -> u64 {
        self.index
            .as_ref()
            .and_then(|i| i.checkpoint.as_ref())
            .map_or(0, |m| m.seq)
    }

    fn staged_appends(&self) -> u64 {
        self.active
            .checkpoint
            .as_ref()
            .map_or(0, |m| m.seq.saturating_sub(self.published_seq()))
    }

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
        self.published_seq() >= seq
    }
}

impl Dataset {
    // Called under the sequence lock only for freshly staged direct appends.
    // Retry hits and inherited WAL records never inflate the estimate.
    pub(super) fn direct_arrival(&self, state: &mut State, seq: u64, rows: usize) {
        if !state.coalescer.budget.is_zero() {
            state
                .coalescer
                .observe(state.published_seq(), seq, rows, Instant::now());
            if state.committing && state.frozen.is_none() {
                self.prepared.notify_one();
            }
        }
    }

    fn gather_small<'a>(
        &self,
        mut state: MutexGuard<'a, State>,
        seq: u64,
    ) -> MutexGuard<'a, State> {
        let start = Instant::now();
        let target = state.coalescer.target(start);
        // The small group may have arrived while the previous group was
        // syncing. Its peers can only return after that group was published,
        // so start this single deadline at handoff, never at each arrival.
        while target > 1
            && state.coalescer.peak.is_some()
            && state.preparing == 0
            && state.frozen.is_none()
            && !state.published(seq)
            && state.active.count < self.effective.flush_rows
            && state.active.bytes < self.effective.flush_bytes
            && state.error.is_none()
        {
            let staged = state.staged_appends();
            if staged >= target {
                break;
            }
            let Some(left) = state.coalescer.budget.checked_sub(start.elapsed()) else {
                state.coalescer.reduce(staged, Instant::now());
                break;
            };
            (state, _) = self.prepared.wait_timeout(state, left).unwrap();
        }
        state
    }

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
            if (self.effective.durable_writes && !self.direct_commit)
                || !draining(&state)
                || state.waiting_for_space >= PREPARE_LIMIT
            {
                return Err(error);
            }
            state.waiting_for_space += 1;
            let budget = SPACE_BUDGET;
            #[cfg(test)]
            let budget = state.space_wait_for_test.unwrap_or(budget);
            (state, _) = self
                .space
                .wait_timeout_while(state, budget, |s| {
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
        // Small appends use the recent group size. Large encoders keep their
        // own deadline measured from the first staged row, including time
        // spent behind a preceding publication.
        let since = state.active.since;
        if state.preparing == 0 && !state.coalescer.budget.is_zero() {
            state = self.gather_small(state, seq);
        }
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
            let mut state = dataset.state.lock().unwrap();
            assert_eq!(state.waiting_for_space, 0);
            assert_eq!(state.active.count, 2);
            assert_eq!(state.active.checkpoint.as_ref().unwrap().seq, 1);
            // The first attempt tested the real 16 ms timeout. The second
            // tests notification on freeze. Let a busy runner schedule the
            // observer without racing that short production deadline.
            state.space_wait_for_test = Some(Duration::from_secs(10));
        }
        let until = Instant::now() + Duration::from_secs(5);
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

#[test]
fn small_cohorts_expire_and_large_batches_clear_the_estimate() {
    let now = Instant::now();
    let mut group = Coalescer::default();
    for seq in 1..=64 {
        group.observe(seq - 1, seq, 64, now);
        assert_eq!(group.target(now), 1);
    }
    for seq in 65..=128 {
        group.observe(64, seq, 4096, now);
    }
    assert_eq!(group.target(now), MAX_TARGET);
    assert_eq!(group.target(now + RECENT), 1);
    group.observe(128, 129, 128, now + RECENT);
    group.observe(128, 130, 128, now + RECENT);
    assert_eq!(group.target(now + RECENT), 2);
    group.observe(128, 131, 8192, now + RECENT);
    group.observe(128, 132, 64, now + RECENT);
    assert_eq!(group.target(now + RECENT), 1);
}

#[test]
fn small_wave_wakes_its_publisher_and_adapts_to_one_remaining_writer() {
    use super::{Store, fs, json};
    use std::thread;

    let dir = std::env::temp_dir().join(format!("dataset-coalesce-{}", std::process::id()));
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
    let writer = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    let dataset = &writer;
    let append = |i| dataset.append("a", vec![vec![json!(i), json!(i)]], 16);
    thread::scope(|scope| {
        let first = scope.spawn(|| {
            // Model a recent four-client burst. Give the test scheduler ample
            // time to start the other clients after checking staged visibility.
            let mut state = dataset.state.lock().unwrap();
            state.coalescer.budget = Duration::from_secs(5);
            state.coalescer.peak = Some((Instant::now(), 4));
            drop(state);
            append(1)
        });
        let until = Instant::now() + Duration::from_secs(10);
        while !dataset.state.lock().unwrap().committing {
            assert!(Instant::now() < until && !first.is_finished());
            thread::yield_now();
        }
        let query = json!({"table":"a","start":0,"end":10});
        assert_eq!(dataset.query("a", &query).unwrap()["rows"], json!([]));
        assert!(!first.is_finished());
        let next: Vec<_> = (2..=4).map(|i| scope.spawn(move || append(i))).collect();
        for job in std::iter::once(first).chain(next) {
            assert_eq!(job.join().unwrap().unwrap()["durable"], true);
        }
    });
    {
        let mut state = dataset.state.lock().unwrap();
        assert_eq!(state.index.as_ref().unwrap().commits, 1);
        assert!(state.published(4));
        state.coalescer.budget = Duration::from_micros(100);
        state.coalescer.peak = Some((Instant::now(), 4));
    }
    for i in 5..=8 {
        assert_eq!(append(i).unwrap()["durable"], true);
        assert!(dataset.state.lock().unwrap().coalescer.peak.is_none());
    }
    drop(writer);
    let reopened = Dataset::open_with_direct(root, false, false).unwrap();
    let state = reopened.state.lock().unwrap();
    assert!(state.published(8));
    assert_eq!(state.index.as_ref().unwrap().commits, 5);
    drop(state);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn buffered_backlog_waits_for_swap_and_rejects_flush_errors() {
    use super::{Store, fs, json};
    use std::{thread, time::Instant};

    let dir = std::env::temp_dir().join(format!("buffered-space-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":1,"flush_bytes":65536},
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
    let dataset = Dataset::open(root, false, super::Policy::default()).unwrap();
    dataset
        .append(
            "a",
            vec![vec![json!(0), json!(0)], vec![json!(1), json!(1)]],
            32,
        )
        .unwrap();
    let next = || dataset.append("a", vec![vec![json!(2), json!(2)]], 16);
    {
        let mut state = dataset.state.lock().unwrap();
        state.space_wait_for_test = Some(Duration::ZERO);
    }
    assert_eq!(next().unwrap_err(), "429 dataset flush backlog");
    {
        let mut state = dataset.state.lock().unwrap();
        state.space_wait_for_test = Some(Duration::from_secs(10));
        state.error = Some("disk error".into());
    }
    assert_eq!(next().unwrap_err(), "429 dataset flush backlog");
    dataset.state.lock().unwrap().error = None;
    thread::scope(|scope| {
        let job = scope.spawn(next);
        let until = Instant::now() + Duration::from_secs(5);
        while dataset.state.lock().unwrap().waiting_for_space == 0 {
            assert!(Instant::now() < until && !job.is_finished());
            thread::yield_now();
        }
        dataset.persist(false).unwrap();
        assert_eq!(job.join().unwrap().unwrap()["accepted"], 1);
    });
    let state = dataset.state.lock().unwrap();
    assert_eq!(state.active.count, 1);
    assert_eq!(state.waiting_for_space, 0);
    drop(state);
    drop(dataset);
    fs::remove_dir_all(dir).unwrap();
}
