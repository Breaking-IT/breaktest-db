//! Bounded authenticated operational status; no scans or payload decoding.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::{
    io::{BufRead, BufReader},
    net::TcpStream,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
pub(super) static STOP: AtomicBool = AtomicBool::new(false);
pub(super) static ACTIVE: AtomicUsize = AtomicUsize::new(0);
static REQUESTS: AtomicU64 = AtomicU64::new(0);
static REJECTED: AtomicU64 = AtomicU64::new(0);
static FAILED: AtomicU64 = AtomicU64::new(0);
extern "C" fn stop(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}
#[cfg(unix)]
pub(super) fn install() {
    unsafe {
        libc::signal(libc::SIGTERM, stop as *const () as libc::sighandler_t);
        libc::signal(libc::SIGINT, stop as *const () as libc::sighandler_t);
    }
}
pub(super) fn response(code: u16) {
    REQUESTS.fetch_add(1, Ordering::Relaxed);
    if code == 429 {
        REJECTED.fetch_add(1, Ordering::Relaxed);
    }
    if code >= 500 {
        FAILED.fetch_add(1, Ordering::Relaxed);
    }
}
pub(super) fn counters() -> Value {
    json!({"http_responses_total":REQUESTS.load(Ordering::Relaxed),"http_429_total":REJECTED.load(Ordering::Relaxed),"http_5xx_total":FAILED.load(Ordering::Relaxed),"active_requests":ACTIVE.load(Ordering::SeqCst)})
}
#[cfg(windows)]
pub(super) use crate::platform::windows::disk;
#[cfg(unix)]
pub(super) fn disk(root: &Path) -> Value {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(root.as_os_str().as_bytes()) else {
        return Value::Null;
    };
    let mut s = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(path.as_ptr(), s.as_mut_ptr()) } != 0 {
        return Value::Null;
    }
    let s = unsafe { s.assume_init() };
    json!({"available_bytes":(s.f_bavail as u64).saturating_mul(s.f_frsize as u64),"total_bytes":(s.f_blocks as u64).saturating_mul(s.f_frsize as u64),"available_inodes":s.f_favail})
}
pub(super) fn probe() {
    let result = (|| -> std::io::Result<bool> {
        let token = std::env::var("BREAKTEST_DB_ADMIN_TOKEN").map_err(std::io::Error::other)?;
        let mut s =
            TcpStream::connect_timeout(&"127.0.0.1:8099".parse().unwrap(), Duration::from_secs(2))?;
        s.set_read_timeout(Some(Duration::from_secs(2)))?;
        s.set_write_timeout(Some(Duration::from_secs(2)))?;
        write!(
            s,
            "POST /health HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
        )?;
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line)?;
        Ok(line.starts_with("HTTP/1.1 200 "))
    })();
    if !matches!(result, Ok(true)) {
        eprintln!("storage health probe failed; inspect authenticated /status");
        std::process::exit(1);
    }
}
