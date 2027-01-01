//! Bound native producer decode scratch across all stores in this process.
//! Release the slot before waiting for a run lock. Queries and barriers bypass this gate.
use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};

const SCRATCH: u64 = 64 << 20;
const WAITERS: usize = 128;

fn capacity(cores: usize, working: u64, budget: u64) -> usize {
    let headroom = budget.saturating_sub(working);
    cores.min((headroom / SCRATCH) as usize).max(1)
}

#[derive(Default)]
struct Pool {
    active: usize,
    runs: HashMap<usize, usize>,
    pending: VecDeque<(usize, mpsc::SyncSender<()>)>,
}

impl Pool {
    fn start(&mut self, run: usize) {
        self.active += 1;
        *self.runs.entry(run).or_default() += 1;
    }

    fn release(&mut self, run: usize) {
        let n = self.runs.get_mut(&run).unwrap();
        *n -= 1;
        if *n == 0 {
            self.runs.remove(&run);
        }
        self.active -= 1;
    }

    fn schedule(&mut self, limit: usize) {
        while self.active < limit && !self.pending.is_empty() {
            // Give the next slot to a run with the fewest active batches.
            // FIFO breaks ties. Idle runs do not reserve any capacity.
            let (index, _) = self
                .pending
                .iter()
                .enumerate()
                .min_by_key(|(_, (run, _))| self.runs.get(run).copied().unwrap_or(0))
                .unwrap();
            let (run, wake) = self.pending.remove(index).unwrap();
            if wake.try_send(()).is_ok() {
                self.start(run);
            }
        }
    }
}

#[cfg(all(test, feature = "server"))]
thread_local! {
    pub(super) static TEST_SLOTS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn slots() -> usize {
    #[cfg(all(test, feature = "server"))]
    if let Some(limit) = TEST_SLOTS.get() {
        return limit;
    }
    use crate::engine::memory;
    static CORES: OnceLock<usize> = OnceLock::new();
    let cores = *CORES.get_or_init(|| std::thread::available_parallelism().map_or(1, usize::from));
    capacity(cores, memory::working(), memory::limit())
}

static POOL: OnceLock<Mutex<Pool>> = OnceLock::new();
fn pool() -> std::sync::MutexGuard<'static, Pool> {
    POOL.get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

pub(super) struct Permit {
    run: usize,
    wait: Duration,
}

pub(super) fn acquire(run: usize) -> Result<Permit, String> {
    let start = Instant::now();
    let limit = slots();
    let mut p = pool();
    if p.active < limit && p.pending.is_empty() {
        p.start(run);
    } else {
        if p.pending.len() >= WAITERS {
            return Err("429 native ingestion busy".into());
        }
        let (wake, ready) = mpsc::sync_channel(1);
        p.pending.push_back((run, wake));
        p.schedule(limit);
        drop(p);
        ready.recv().map_err(|_| "503 ingestion queue closed")?;
    }
    Ok(Permit {
        run,
        wait: start.elapsed(),
    })
}

impl Drop for Permit {
    fn drop(&mut self) {
        let limit = slots();
        let mut p = pool();
        p.release(self.run);
        p.schedule(limit);
    }
}

impl Permit {
    pub(super) fn release(self) -> Duration {
        self.wait
    }
}

pub(super) fn feedback(wait: Duration) -> serde_json::Value {
    use crate::engine::memory;
    let pct = memory::working().saturating_mul(100) / memory::limit().max(1);
    serde_json::json!({"wait_us":wait.as_micros() as u64, "memory_pct":pct})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fair_native_admission() {
        let mut p = Pool::default();
        p.start(1);
        p.start(1);
        let mut receivers = vec![];
        for id in [1, 2, 2, 3] {
            let (tx, rx) = mpsc::sync_channel(1);
            receivers.push(rx);
            p.pending.push_back((id, tx));
        }
        p.release(1);
        p.schedule(2);
        assert!(receivers[1].try_recv().is_ok());
        assert_eq!(p.active, 2);
        p.schedule(3);
        assert!(receivers[3].try_recv().is_ok());
        p.schedule(4);
        assert!(receivers[0].try_recv().is_ok());
        assert!(receivers[2].try_recv().is_err());
        p.release(2);
        p.schedule(4);
        assert!(receivers[2].try_recv().is_ok());
        for id in [1, 1, 2, 3] {
            p.release(id);
        }
        assert!(p.runs.is_empty() && p.pending.is_empty());
    }
    #[test]
    fn native_capacity_shrinks_with_headroom() {
        assert_eq!(capacity(14, 0, 20 * SCRATCH), 14);
        assert_eq!(capacity(14, 18 * SCRATCH, 20 * SCRATCH), 2);
        assert_eq!(capacity(14, 22 * SCRATCH, 20 * SCRATCH), 1);
    }
}
