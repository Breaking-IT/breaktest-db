//! Memory telemetry plus last-resort backpressure from measured working memory.
//! There are no per-run, cardinality or result-size caps: new requests wait
//! (HTTP 429) only while the process is at its budget, so producers back off
//! instead of the OOM killer ending the store or a neighbouring database.
use std::{fs, sync::{OnceLock,atomic::{AtomicU64,Ordering}}, time::Instant};
const MIB:u64=1024*1024;
static REJECTED:AtomicU64=AtomicU64::new(0);

// Set only during standalone startup, before workers or admission checks.
#[cfg(feature="server")]
pub(crate) static SERVER_BUDGET:OnceLock<u64>=OnceLock::new();

pub(crate) const PRESSURE: &str = "process memory pressure";

#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(crate) fn release_allocator_pages() {
    #[cfg(target_os = "macos")]
    {
        unsafe extern "C" {
            fn malloc_zone_pressure_relief(zone: *mut libc::c_void, goal: libc::size_t) -> libc::size_t;
        }
        unsafe {
            malloc_zone_pressure_relief(std::ptr::null_mut(), 0);
        }
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: libc::size_t) -> libc::c_int;
        }
        unsafe {
            malloc_trim(0);
        }
    }
}

pub(crate) fn limit()->u64 {
    static LIMIT:OnceLock<u64>=OnceLock::new();
    *LIMIT.get_or_init(|| {
        let configured=std::env::var("BT_MEMORY_LIMIT_BYTES").ok().and_then(|v|v.parse().ok());
        #[cfg(feature="server")]
        let configured=configured.into_iter().chain(SERVER_BUDGET.get().copied()).min();
        let container=number("/sys/fs/cgroup/memory.max").filter(|n|*n<1u64<<60);
        if let Some(limit)=configured.into_iter().chain(container).min() {return limit/100*95;}
        // Use physical capacity rather than a fixed share reserved for this service.
        // Host availability below provides backpressure when neighbours need RAM.
        #[cfg(target_os="macos")]
        let host=mac::physical_bytes().map(|n|n/1024);
        #[cfg(windows)]
        let host=crate::host_memory_bytes().map(|(total,_)|total/1024);
        #[cfg(all(unix, not(target_os="macos")))]
        let host=fs::read_to_string("/proc/meminfo").ok().and_then(|s|s.lines().find(|l|l.starts_with("MemTotal:")).and_then(|l|l.split_whitespace().nth(1)).and_then(|n|n.parse::<u64>().ok()));
        host.map_or(1024*MIB*95/100,|kib|kib*1024/100*95)
    })
}
// Queries yield first so incoming test data keeps headroom. Control, barriers
// and finalize are never refused: they are how pressure drains.
const QUERY_SHARE:u64=95;
fn admits(path:&str,working:u64,limit:u64)->bool {
    let query=path.ends_with("/query") || path.ends_with("/verify");
    let work=path.ends_with("/ingest/batch") || path.ends_with("/create");
    if query {working<=limit/100*QUERY_SHARE} else if work {working<=limit} else {true}
}
fn admission_path(path: &str) -> &str {
    if path.starts_with("/api/v2/write?") || path.starts_with("/write?") {
        "/ingest/batch"
    } else if path.starts_with("/datasets/") {
        match path.rsplit('/').next() {
            Some("aggregate" | "query" | "tags") => "/query",
            Some("append") => "/ingest/batch",
            _ => path,
        }
    } else if path.starts_with("/monitoring/") {
        match path.rsplit('/').next() {
            Some("trend" | "streams" | "records" | "aggregate" | "dimensions" | "scenario-trend" | "screenshot") => "/query",
            Some("complete") => path,
            _ => "/ingest/batch",
        }
    } else if path.starts_with("/upsert/") || matches!(path, "/host-metrics/append" | "/host-metrics/custom/append" | "/host-metrics/register") {
        "/ingest/batch"
    } else if path.starts_with("/host-metrics/") {
        "/query"
    } else {
        path
    }
}
pub(crate) fn admit(path:&str)->Result<(),String> {
    let path = admission_path(path);
    if admits(path,working(),limit()) && host_admits(path,host_memory()) {return Ok(());}
    crate::engine::codec::cache::clear();
    crate::engine::datasets::text_skip::clear();
    crate::engine::datasets::latest_skip::clear();
    crate::engine::datasets::bucket_runs::clear();
    crate::engine::datasets::scan_stats::clear();

    REJECTED.fetch_add(1,Ordering::Relaxed);
    Err("429 process memory pressure; retry after pressure subsides".into())
}
/// Whether a request that was admitted may keep growing. Long reads, folds
/// and decodes call this as they retain memory, so pressure that builds after
/// admission ends the request with a retryable failure instead of the process.
pub(crate) fn sustain(path:&str)->bool {
    #[cfg(test)]
    if let Some(left)=SUSTAIN_CHECKS.with(|c|c.get()) {
        SUSTAIN_CHECKS.with(|c|c.set(Some(left.saturating_sub(1))));
        return left>0;
    }
    let path=admission_path(path);
    admits(path,fresh_working(),limit()) && host_admits(path,host_memory())
}
#[cfg(test)]
thread_local!{static SUSTAIN_CHECKS:std::cell::Cell<Option<u32>>=const{std::cell::Cell::new(None)};}
/// Simulates pressure that builds after admission: this thread's next
/// `checks` calls to `sustain` succeed and later ones fail.
#[cfg(test)]
pub(crate) fn pressure_after(checks:Option<u32>) {SUSTAIN_CHECKS.with(|c|c.set(checks));}

fn fresh_working()->u64 {
    let value=read_working();
    WORKING.store(value,Ordering::Relaxed);
    value
}
// Keep cache hits lock-free and let only one caller sample the OS when
// simultaneous producer requests cross the 50 ms refresh boundary.
struct Refresh {
    at: AtomicU64,
    writer: std::sync::Mutex<()>,
}

impl Refresh {
    const fn new() -> Self {
        Self { at: AtomicU64::new(u64::MAX), writer: std::sync::Mutex::new(()) }
    }

    fn update(&self, sample: impl FnOnce()) {
        static START: OnceLock<Instant> = OnceLock::new();
        let now = START.get_or_init(Instant::now).elapsed().as_millis() as u64;
        self.update_at(now, sample);
    }

    fn update_at(&self, now: u64, sample: impl FnOnce()) {
        let fresh = || {
            let at = self.at.load(Ordering::Acquire);
            at != u64::MAX && now.saturating_sub(at) < 50
        };
        if fresh() { return; }
        let _guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        if !fresh() {
            sample();
            self.at.store(now, Ordering::Release);
        }
    }
}

fn host_memory() -> Option<(u64, u64)> {
    static REFRESH: Refresh = Refresh::new();
    static TOTAL: AtomicU64 = AtomicU64::new(0);
    static AVAILABLE: AtomicU64 = AtomicU64::new(0);
    REFRESH.update(|| {
        let (total, available) = read_host_memory().unwrap_or((0, 0));
        TOTAL.store(total, Ordering::Relaxed);
        AVAILABLE.store(available, Ordering::Relaxed);
    });
    let total = TOTAL.load(Ordering::Relaxed);
    (total > 0).then(|| (total, AVAILABLE.load(Ordering::Relaxed)))
}
#[cfg(windows)]
fn read_host_memory()->Option<(u64,u64)> {crate::host_memory_bytes().map(|(total,free)|(total/1024,free/1024))}
#[cfg(all(unix, not(target_os="macos")))]
fn read_host_memory()->Option<(u64,u64)> {
    let info=fs::read_to_string("/proc/meminfo").ok()?;
    let field=|key:&str|info.lines().find(|l|l.starts_with(key)).and_then(|l|l.split_whitespace().nth(1)).and_then(|v|v.parse::<u64>().ok());
    Some((field("MemTotal:")?,field("MemAvailable:")?))
}
#[cfg(target_os="macos")]
mod mac {
    pub(super) fn physical_bytes() -> Option<u64> {
        let mut total=0u64;
        let mut len=size_of::<u64>();
        let code=unsafe { libc::sysctlbyname(c"hw.memsize".as_ptr(), (&raw mut total).cast(), &mut len, std::ptr::null_mut(), 0) };
        (code==0 && len==size_of::<u64>()).then_some(total)
    }
    // Free plus inactive pages leaves out purgeable, file-backed and compressible
    // memory, so a busy Mac reads under 10% while the kernel sees no shortage.
    // kern.memorystatus_level is the kernel's own available percentage: the figure
    // `memory_pressure` prints and the one jetsam acts on.
    pub(super) fn available_bytes() -> Option<u64> {
        let mut level=0u32;
        let mut len=size_of::<u32>();
        let code=unsafe { libc::sysctlbyname(c"kern.memorystatus_level".as_ptr(), (&raw mut level).cast(), &mut len, std::ptr::null_mut(), 0) };
        (code==0 && len==size_of::<u32>() && level<=100).then(||physical_bytes().map(|total|total/100*u64::from(level))).flatten()
    }
}
#[cfg(target_os="macos")]
fn read_host_memory()->Option<(u64,u64)> {Some((mac::physical_bytes()?/1024,mac::available_bytes()?/1024))}
#[cfg(target_os="macos")]
pub(crate) fn rss()->u64 {
    let mut info=std::mem::MaybeUninit::<libc::mach_task_basic_info>::zeroed();
    let mut count=libc::MACH_TASK_BASIC_INFO_COUNT;
    // libc still exposes the Mach task port used by task_info.
    #[allow(deprecated)]
    let code=unsafe {libc::task_info(libc::mach_task_self(),libc::MACH_TASK_BASIC_INFO,info.as_mut_ptr().cast(),&mut count)};
    if code==0 {unsafe {info.assume_init().resident_size}} else {0}
}
fn host_admits(path:&str,memory:Option<(u64,u64)>)->bool {
    let reserve=if path.ends_with("/query") || path.ends_with("/verify") {10}
        else if path.ends_with("/ingest/batch") || path.ends_with("/create") {5}
        else {return true;};
    memory.is_none_or(|(total,available)|available>=total/100*reserve)
}
fn number(path:&str)->Option<u64>{fs::read_to_string(path).ok()?.trim().parse().ok()}
#[cfg(windows)]
pub(crate) fn rss()->u64 {crate::platform::windows::process_memory().WorkingSetSize as u64}
#[cfg(all(unix, not(target_os="macos")))]
pub(crate) fn rss()->u64 {
    fs::read_to_string("/proc/self/status").ok().and_then(|s|s.lines().find(|l|l.starts_with("VmRSS:")).and_then(|l|l.split_whitespace().nth(1)).and_then(|n|n.parse::<u64>().ok())).unwrap_or(0)*1024
}
/// Cache telemetry briefly to avoid repeated procfs/cgroup reads during polling.
pub(crate) fn working() -> u64 {
    static REFRESH: Refresh = Refresh::new();
    REFRESH.update(|| { fresh_working(); });
    WORKING.load(Ordering::Relaxed)
}
static WORKING:AtomicU64=AtomicU64::new(0);
#[cfg(any(windows,target_os="macos"))]
fn read_working()->u64 {rss()}
#[cfg(all(unix, not(target_os="macos")))]
fn read_working()->u64 {
    let reclaimable = fs::read_to_string("/sys/fs/cgroup/memory.stat")
        .map_or(0, |stat| reclaimable_file(&stat));
    rss().max(number("/sys/fs/cgroup/memory.current").unwrap_or(0).saturating_sub(reclaimable))
}

// Repeated scans promote clean pages to active_file. Linux can reclaim them
// too. Keep charging shared, mapped, dirty and in-flight pages, and retain
// the RSS floor above. Fall back to inactive_file on incomplete telemetry.
#[cfg(any(test, all(unix, not(target_os="macos"))))]
fn reclaimable_file(stat: &str) -> u64 {
    let mut inactive = 0;
    let mut active = 0;
    let mut file = None;
    let mut reserved = 0u64;
    let mut fields = 0;
    for line in stat.lines() {
        let Some((key, raw)) = line.split_once(' ') else { continue };
        let Ok(value) = raw.parse::<u64>() else { continue };
        match key {
            "inactive_file" => inactive = value,
            "active_file" => active = value,
            "file" => file = Some(value),
            "shmem" | "file_mapped" | "file_dirty" | "file_writeback" => {
                reserved = reserved.saturating_add(value);
                fields += 1;
            }
            _ => {}
        }
    }
    match file {
        Some(total) if fields == 4 => inactive.saturating_add(active).min(total.saturating_sub(reserved)),
        _ => inactive,
    }
}

// Reservations cover cold opens that passed request admission but have not
// allocated their restore state yet. Resident queries never enter this queue.
#[derive(Default)]
struct RestoreBudget {
    reserved: std::sync::Mutex<u64>,
    released: std::sync::Condvar,
}

pub(crate) struct RestoreReservation<'a> {
    budget: &'a RestoreBudget,
    bytes: u64,
}

impl RestoreBudget {
    fn acquire(&self, bytes: u64, headroom: impl Fn() -> u64) -> RestoreReservation<'_> {
        let mut reserved = self.reserved.lock().unwrap();
        // A single restore can always make progress, including legacy runs whose
        // estimated footprint exceeds the budget. Serialize it with other opens.
        while *reserved != 0 && bytes > headroom().saturating_sub(*reserved) {
            reserved = self.released.wait(reserved).unwrap();
        }
        *reserved += bytes;
        RestoreReservation { budget: self, bytes }
    }
}

impl Drop for RestoreReservation<'_> {
    fn drop(&mut self) {
        *self.budget.reserved.lock().unwrap() -= self.bytes;
        self.budget.released.notify_all();
    }
}

fn restore_headroom() -> u64 {
    let process = (limit() / 100 * QUERY_SHARE).saturating_sub(read_working());
    read_host_memory().map_or(process, |(total, available)| {
        process.min(available.saturating_sub(total / 10))
    })
}

pub(crate) fn reserve_restore(directory: &std::path::Path, sealed: bool) -> RestoreReservation<'static> {
    static BUDGET: OnceLock<RestoreBudget> = OnceLock::new();
    // Sealed runs restore their checkpoint indexes and dictionaries. Sample
    // segments are read on demand. Writable recovery can also replay samples.
    // Charge extra space for decompression, JSON trees and rebuilt indexes.
    let estimate = (|| -> std::io::Result<u64> {
        let mut bytes = if sealed {
            0
        } else {
            directory.with_file_name("config.json").metadata()?.len()
        };
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if sealed && !(name == "sealed-manifest.bin" || name.starts_with("delta-")
                || name == "manifest.json" || name == "bundle.json") {
                continue;
            }
            bytes = bytes.saturating_add(entry.metadata()?.len());
        }
        Ok((16 * MIB).saturating_add(bytes.saturating_mul(64)))
    })().unwrap_or(u64::MAX);
    BUDGET.get_or_init(RestoreBudget::default).acquire(estimate, restore_headroom)
}

#[inline] pub(crate) fn allocation(_bytes:usize) {}
#[inline] pub(crate) fn row() {}
pub(crate) fn status()->serde_json::Value {serde_json::json!({"working_bytes":working(),"rss_bytes":rss(),"admission_limit_bytes":limit(),"rejections":REJECTED.load(Ordering::Relaxed)})}
pub(crate) fn encode(value:&serde_json::Value)->Result<Vec<u8>,String> {serde_json::to_vec(value).map_err(|_|"500 response encoding".into())}
#[cfg(test)] mod tests {
 use super::*;
 #[test]
 fn clean_active_cache_does_not_starve_scans() {
     let stat = "file 495\ninactive_file 46\nactive_file 449\nshmem 0\nfile_mapped 0\nfile_dirty 0\nfile_writeback 0";
     assert_eq!(reclaimable_file(stat), 495);
     assert!(admits("/query", 510 - reclaimable_file(stat), 486));
     let busy = "file 500\ninactive_file 10\nactive_file 460\nshmem 200\nfile_mapped 100\nfile_dirty 150\nfile_writeback 10";
     assert_eq!(reclaimable_file(busy), 40);
     assert!(!admits("/query", 510 - reclaimable_file(busy), 486));
     assert_eq!(reclaimable_file("inactive_file 5\nactive_file 450"), 5);
     assert_eq!(reclaimable_file(""), 0);
 }

 #[test]
 fn synchronized_requests_share_one_sample_until_expiry() {
     let refresh = Refresh::new();
     let calls = AtomicU64::new(0);
     std::thread::scope(|scope| {
         for _ in 0..8 {
             scope.spawn(|| refresh.update_at(100, || {
                 calls.fetch_add(1, Ordering::Relaxed);
             }));
         }
     });
     assert_eq!(calls.load(Ordering::Relaxed), 1);
     refresh.update_at(99, || panic!("older waiter triggered another read"));
     refresh.update_at(149, || panic!("cache expired early"));
     refresh.update_at(150, || { calls.fetch_add(1, Ordering::Relaxed); });
     assert_eq!(calls.load(Ordering::Relaxed), 2);
 }

 #[test]
 fn concurrent_restores_reserve_headroom_and_wake_after_release() {
    use std::sync::mpsc;
    use std::time::Duration;

    let budget = RestoreBudget::default();
    let large = budget.acquire(70, || 100);
    let small = budget.acquire(25, || 100);
    std::thread::scope(|scope| {
        let (checked, waiting) = mpsc::channel();
        let (opened, result) = mpsc::channel();
        let budget = &budget;
        scope.spawn(move || {
            let _permit = budget.acquire(70, || {
                checked.send(()).unwrap();
                100
            });
            opened.send(()).unwrap();
        });
        waiting.recv_timeout(Duration::from_secs(3)).unwrap();
        // The sender signalled from inside the budget mutex. Taking it here
        // confirms the contender released it to wait without reserving bytes.
        assert_eq!(*budget.reserved.lock().unwrap(), 95);
        assert!(matches!(result.try_recv(), Err(mpsc::TryRecvError::Empty)));
        drop(large);
        result.recv_timeout(Duration::from_secs(3)).unwrap();
    });
    drop(small);
    // An oversized estimate can still open alone, and releases its full charge.
    drop(budget.acquire(u64::MAX, || 100));
    assert_eq!(*budget.reserved.lock().unwrap(), 0);
 }
 #[test]
 fn monitoring_uses_query_and_ingestion_memory_thresholds() {
    for action in ["aggregate","records","dimensions","streams","trend","scenario-trend","screenshot"] {
        assert_eq!(admission_path(&format!("/monitoring/customer/{action}")), "/query");
    }
    for action in ["start", "retention", "initialize"] {
        assert_eq!(admission_path(&format!("/monitoring/customer/{action}")), "/ingest/batch");
    }
    let complete = admission_path("/monitoring/customer/complete");
    assert!(admits(complete, u64::MAX, 800));
    assert!(host_admits(complete, Some((1000, 0))));
    assert_eq!(admission_path("/upsert/example"), "/ingest/batch");
    // Host telemetry and its history copy yield to memory pressure like any ingest.
    assert_eq!(admission_path("/host-metrics/append"), "/ingest/batch");
    assert_eq!(admission_path("/host-metrics/query"), "/query");
    assert_eq!(admission_path("/host-metrics/first"), "/query");
 }
 #[test] fn pressure_refuses_new_work_but_never_control() {
  assert!(admits("/runs/r/ingest/batch",800,800));assert!(!admits("/runs/r/ingest/batch",801,800));
  assert!(!admits("/runs/r/query",770,800));assert!(admits("/runs/r/query",600,800));
  for path in ["/runs/r/watermark","/runs/r/finish","/runs/r/finalize","/runs/r/hello","/health"] {assert!(admits(path,u64::MAX,800));}
  assert!(host_admits("/runs/r/ingest/batch",Some((1000,50))));
  assert!(!host_admits("/runs/r/ingest/batch",Some((1000,49))));
  assert!(!host_admits("/runs/r/query",Some((1000,99))));
  assert!(host_admits("/runs/r/finish",Some((1000,0))));
  allocation(usize::MAX);
 }
}

pub(crate) mod query;
