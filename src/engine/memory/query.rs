//! Shared, nonblocking limit for parallel scans. Existing serial readers and
//! finalizers always retain their own execution thread. Count those too when
//! sizing the next scan. Keep a short contention history so successive scans
//! share the cores instead of repeatedly giving all workers to the first one.
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MIB: u64 = 1 << 20;
const WINDOW: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Pool {
    scans: usize,
    lanes: usize,
    scratch: u64,
    demand: usize,
    window: Option<Instant>,
}
static POOL: Mutex<Pool> = Mutex::new(Pool {
    scans: 0,
    lanes: 0,
    scratch: 0,
    demand: 0,
    window: None,
});

pub(crate) struct Grant<'a> {
    pool: &'a Mutex<Pool>,
    pub(crate) width: usize,
    scratch: u64,
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        let mut p = self.pool.lock().unwrap();
        p.scans -= 1;
        p.lanes -= self.width;
        p.scratch -= self.scratch;
    }
}

fn acquire(
    pool: &Mutex<Pool>,
    now: Instant,
    cores: usize,
    free: u64,
    wanted: usize,
    per_lane: u64,
) -> Grant<'_> {
    let mut p = pool.lock().unwrap();
    p.scans += 1;
    if p.window
        .is_none_or(|t| now.saturating_duration_since(t) >= WINDOW)
    {
        p.demand = 0;
        p.window = Some(now);
    }
    p.demand = p.demand.max(p.scans);
    // Reserve conservatively even when the last memory sample already
    // includes some worker allocations. Telemetry may be up to 50 ms old.
    let width = wanted
        .min(8)
        .min(cores.div_ceil(p.demand))
        .min(cores.saturating_sub(p.lanes))
        .min((free.saturating_sub(p.scratch) / per_lane) as usize)
        .max(1);
    let scratch = width as u64 * per_lane;
    p.lanes += width;
    p.scratch += scratch;
    Grant {
        pool,
        width,
        scratch,
    }
}

// Host telemetry uses KiB on all platforms. Process limits and worker
// reservations are in bytes.
fn host_headroom_bytes(total_kib: u64, available_kib: u64) -> u64 {
    available_kib.saturating_sub(total_kib / 10).saturating_mul(1024)
}

#[test]
fn kib_telemetry_matches_byte_reservations() {
    assert_eq!(host_headroom_bytes(10 * 1024 * 1024, 2 * 1024 * 1024), 1024 * MIB);
    assert_eq!(host_headroom_bytes(10 * 1024 * 1024, 512 * 1024), 0);
}

pub(crate) fn workers(wanted: usize, scratch_mib: u64) -> Grant<'static> {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let free = (super::limit() / 100 * super::QUERY_SHARE).saturating_sub(super::working());
    let free = super::host_memory().map_or(free, |(total, available)| {
        free.min(host_headroom_bytes(total, available))
    });
    acquire(
        &POOL,
        Instant::now(),
        cores,
        free,
        wanted,
        scratch_mib * MIB,
    )
}

#[test]
fn workers_follow_headroom_load_and_recover() {
    let p = Mutex::new(Pool::default());
    let now = Instant::now();
    let take = |at, free| acquire(&p, at, 8, free, 8, 32 * MIB);
    let full = take(now, 1024 * MIB);
    assert_eq!(full.width, 8);
    let serial = take(now, 1024 * MIB);
    assert_eq!(serial.width, 1);
    drop(full);
    drop(serial);
    let a = take(now, 1024 * MIB);
    let b = take(now, 192 * MIB);
    assert_eq!((a.width, b.width), (4, 2));
    drop(a);
    drop(b);
    assert_eq!(take(now + WINDOW, 1024 * MIB).width, 8);
    assert_eq!(take(now + WINDOW, 0).width, 1);
    assert_eq!(take(now + WINDOW, 96 * MIB).width, 3);
    assert_eq!(p.lock().unwrap().lanes, 0);
}
