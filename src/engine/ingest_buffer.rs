//! Soft targets for uncommitted input. Never postpone a configured flush,
//! change a checkpoint cut, or treat a memory estimate as reserved capacity.
use super::memory;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const MIB: usize = 1 << 20;
const START: usize = 16 * MIB;

// Leave room for another active buffer, the frozen input, concurrent
// producers and compressor scratch. Pressure can trigger an earlier flush.
// Even under pressure allow a small target so flushing still makes progress.
fn headroom(limit: u64, used: u64) -> usize {
    usize::try_from(limit.saturating_sub(used) / 8)
        .unwrap_or(usize::MAX)
        .max(MIB)
}

pub(super) fn dataset(cap: usize, since: Option<Instant>, bytes: usize) -> usize {
    if cap <= MIB || bytes < MIB {
        return cap;
    }
    dataset_target(
        cap,
        since.map_or(Duration::ZERO, |t| t.elapsed()),
        bytes,
        headroom(memory::limit(), memory::working()),
    )
}

fn dataset_target(cap: usize, age: Duration, bytes: usize, available: usize) -> usize {
    // At 16 MiB/s and above, let the producer build a full configured batch.
    // Avoid holding large, slowly growing batches through a long flush timer.
    let slow = age.as_millis() * START as u128 > bytes as u128 * 1000;
    cap.min(available).min(if slow { START } else { cap })
}

// Every lane of a bounded run appends to the same LiveFiles. Charge it
// once, including frozen input still visible to concurrent readers. Normal
// intake gets space for two full million-row blocks plus their summaries.
// Contending runs aim to flush sooner but must always be able to progress.
// A soft target is intentional: checkpoint work cannot wait on a producer
// while that producer owns the run lock.
static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);

fn shared_target(limit: u64, other: usize) -> usize {
    let budget = (limit / 8).min((192 * MIB) as u64) as usize;
    budget.saturating_sub(other).max(budget / 2).max(MIB)
}

struct Charge<'a> {
    total: &'a AtomicUsize,
    bytes: usize,
}

impl Default for Charge<'static> {
    fn default() -> Self {
        Self {
            total: &LIVE_BYTES,
            bytes: 0,
        }
    }
}

impl Charge<'_> {
    fn set(&mut self, bytes: usize) {
        if bytes > self.bytes {
            self.total.fetch_add(bytes - self.bytes, Ordering::Relaxed);
        } else if bytes < self.bytes {
            self.total.fetch_sub(self.bytes - bytes, Ordering::Relaxed);
        }
        self.bytes = bytes;
    }

    fn others(&self) -> usize {
        self.total
            .load(Ordering::Relaxed)
            .saturating_sub(self.bytes)
    }
}

impl Drop for Charge<'_> {
    fn drop(&mut self) {
        self.set(0);
    }
}

#[derive(Default)]
pub(super) struct Target {
    charge: Charge<'static>,
    last: Option<Instant>,
    threshold: usize,
    previous: usize,
    growth: usize,
}

impl Target {
    // Reconcile immediately on flush and job retirement, even if this run
    // receives no more rows. During insertion sample in MiB increments.
    pub(super) fn reconcile(&mut self, buffered: usize, inflight: usize) {
        self.charge.set(buffered.saturating_add(inflight));
        self.previous = buffered;
    }

    pub(super) fn update(&mut self, cap: usize, buffered: usize, inflight: usize) -> usize {
        if cap <= MIB {
            return cap;
        }
        // This path can be called per row. Sample at most once per MiB
        // added so clock and telemetry calls stay off the per-row path.
        self.growth = self
            .growth
            .saturating_add(buffered.saturating_sub(self.previous));
        self.previous = buffered;
        if self.threshold == 0 || self.growth >= MIB {
            self.growth = 0;
            self.reconcile(buffered, inflight);
            let limit = memory::limit();
            let occupied = self.charge.others().saturating_add(inflight);
            let available = headroom(limit, memory::working()).min(shared_target(limit, occupied));
            self.sample(cap, Instant::now(), available);
        }
        self.threshold
    }

    fn sample(&mut self, cap: usize, now: Instant, available: usize) {
        let target = match self.last.replace(now) {
            Some(t) if now.duration_since(t) <= Duration::from_millis(64) => {
                self.threshold.saturating_mul(2)
            }
            _ => START,
        };
        self.threshold = target.min(available).min(cap);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ramps_up_backs_off_and_respects_smaller_explicit_caps() {
        let mut b = Target::default();
        let now = Instant::now();
        for sample in 0..8 {
            b.sample(
                128 * MIB,
                now + Duration::from_millis(sample * 20),
                512 * MIB,
            );
            assert_eq!(b.threshold, (START << sample).min(128 * MIB));
        }
        b.sample(128 * MIB, now + Duration::from_millis(150), 3 * MIB);
        assert_eq!(b.threshold, 3 * MIB);
        b.sample(128 * MIB, now + Duration::from_secs(2), 512 * MIB);
        assert_eq!(b.threshold, START);
        assert_eq!(b.update(2048, 1024, 0), 2048);
    }

    #[test]
    fn runs_share_the_budget_and_return_it_on_drop() {
        let total = AtomicUsize::new(0);
        let mut a = Charge {
            total: &total,
            bytes: 0,
        };
        let limit = 8_u64 << 30;
        a.set(100 * MIB);
        {
            let mut b = Charge {
                total: &total,
                bytes: 0,
            };
            b.set(120 * MIB);
            assert_eq!(shared_target(limit, a.others()), 96 * MIB);
            assert_eq!(shared_target(limit, b.others()), 96 * MIB);
            b.set(250 * MIB);
            assert_eq!(shared_target(limit, a.others()), 96 * MIB);
            b.set(20 * MIB);
            assert_eq!(shared_target(limit, a.others()), 172 * MIB);
        }
        assert_eq!(shared_target(limit, a.others()), 192 * MIB);
        assert_eq!(shared_target(256 << 20, a.others()), 32 * MIB);
        drop(a);
        assert_eq!(total.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn dataset_growth_depends_on_both_load_and_memory() {
        let hot = Duration::from_millis(100);
        assert_eq!(dataset_target(60 * MIB, hot, 8 * MIB, 100 * MIB), 60 * MIB);
        assert_eq!(dataset_target(60 * MIB, hot, 8 * MIB, 4 * MIB), 4 * MIB);
        assert_eq!(
            dataset_target(60 * MIB, Duration::from_secs(2), 17 * MIB, 100 * MIB),
            START
        );
        assert_eq!(headroom(256 << 20, 128 << 20), 16 * MIB);
        assert_eq!(headroom(0, 100), MIB);
    }
}
