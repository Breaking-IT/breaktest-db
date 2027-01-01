#![cfg(any(feature = "breaktest", not(feature = "generic")))]
//! The store can refuse a high-cardinality native read and resume ingestion within its memory budget.
#![cfg(target_os = "linux")]

use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const ADMIN: &str = "monitoring-memory-test-admin-token-0123456789abcdef";
const CUSTOMER: &str = "0123456789abcdef01234567";
const RUN: &str = "00000000-0000-4000-8000-000000000001";
const MIB: u64 = 1024 * 1024;

struct Store {
    child: Child,
    address: String,
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Store {
    fn start(root: &Path, limit: Option<u64>) -> Store {
        let address = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
        let mut command = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
        command
            .args(["serve", root.to_str().unwrap(), &address])
            .env("BREAKTEST_DB_ADMIN_TOKEN", ADMIN)
            .env_remove("BT_MEMORY_LIMIT_BYTES")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Some(limit) = limit {
            command.env("BT_MEMORY_LIMIT_BYTES", limit.to_string());
        }
        let store = Store { child: command.spawn().unwrap(), address };
        let started = Instant::now();
        while TcpStream::connect(&store.address).is_err() {
            assert!(started.elapsed() < Duration::from_secs(30), "store did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        store
    }
    /// Resident memory, or the cgroup's non-reclaimable memory where larger,
    /// as the store's admission control measures itself.
    fn working(&self) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.child.id())).unwrap();
        let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
        let resident = line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() * 1024;
        let number = |text: &str| text.trim().parse::<u64>().ok();
        let current = std::fs::read_to_string("/sys/fs/cgroup/memory.current").ok().and_then(|t| number(&t));
        let inactive = std::fs::read_to_string("/sys/fs/cgroup/memory.stat").ok().and_then(|stat| {
            stat.lines().find_map(|l| l.strip_prefix("inactive_file ").and_then(number))
        });
        resident.max(current.unwrap_or(0).saturating_sub(inactive.unwrap_or(0)))
    }
    fn post(&self, path: &str, token: &str, content_type: &str, body: &[u8]) -> (u16, Value) {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(300))).unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n\
             Content-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let state = || std::fs::read_to_string(format!("/proc/{}/stat", self.child.id())).unwrap_or_default();
        stream.write_all(head.as_bytes()).unwrap_or_else(|e| panic!("{path}: head {e}; store {}", state()));
        stream.write_all(body).unwrap_or_else(|e| panic!("{path}: body of {} bytes {e}; store {}", body.len(), state()));
        let mut response = Vec::new();
        if let Err(error) = stream.read_to_end(&mut response) {
            let state = std::fs::read_to_string(format!("/proc/{}/stat", self.child.id())).unwrap_or_default();
            panic!("{path}: {error}; received {:?}; store {state}", String::from_utf8_lossy(&response));
        }
        let text = String::from_utf8_lossy(&response);
        let status = text[9..12].parse().unwrap();
        let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        (status, serde_json::from_str(body).unwrap_or(Value::Null))
    }
    fn call(&self, action: &str, payload: Value) -> (u16, Value) {
        let body = serde_json::to_vec(&payload).unwrap();
        self.post(&format!("/monitoring/{CUSTOMER}/{action}"), ADMIN, "application/json", &body)
    }
    fn count(&self, stream:&str)->(u16,Value){
        self.call("records",json!({"stream":stream,"columns":["run_id"],"limit":0}))
    }
    fn locations(&self)->(u16,Value){
        self.call("dimensions",json!({"stream":"requests_raw_sm","columns":["location"],"start_us":0}))
    }
    fn ingest(&self, body: &[u8]) -> (u16, Value) {
        self.post("/ingest/batch", &producer_token(), "multipart/mixed; boundary=p", body)
    }
}
fn producer_token() -> String {
    let scope = format!("smdb.{CUSTOMER}.{RUN}");
    let mut mac = Hmac::<Sha256>::new_from_slice(ADMIN.as_bytes()).unwrap();
    mac.update(scope.as_bytes());
    format!("{scope}.{}", hex::encode(mac.finalize().into_bytes()))
}

/// `rows` samples spread over 40 days, each carrying about 1 KiB of text.
fn batch(first: usize, rows: usize) -> Vec<u8> {
    let day = 86_400;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
    let base = now / day * day - 41 * day;
    let mut body = String::from("--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n");
    for n in first..first + rows {
        let time = base + (n as i64 % 40) * day + (n as i64 / 40) % 80_000;
        let (y, m, d) = civil(time.div_euclid(day));
        let secs = time.rem_euclid(day);
        let location = format!("{n:08}-{}", "x".repeat(1024));
        body += &format!(
            "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z,Probe,{location},node,group,tx,GET /,true,1,2,200,1,2,{},{RUN}\n",
            secs / 3600, secs / 60 % 60, secs % 60, n % 400
        );
    }
    (body + "\r\n--p--\r\n").into_bytes()
}
/// Days since 1970-01-01 to a proleptic Gregorian date.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (era * 400 + yoe + i64::from(m <= 2), m, d)
}

/// Retries while the store refuses for memory pressure; any other reply returns.
fn until_admitted_with_status(what: &str, mut attempt: impl FnMut() -> (u16, Value)) -> (u16, Value) {
    let started = Instant::now();
    loop {
        let (status, body) = attempt();
        if status != 429 {
            return (status, body);
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{what} still refused for memory pressure");
        std::thread::sleep(Duration::from_millis(100));
    }
}
fn until_admitted(what: &str, attempt: impl FnMut() -> (u16, Value)) -> Value {
    let (status, body) = until_admitted_with_status(what, attempt);
    assert_eq!(status, 200, "{what}: {body}");
    body
}

#[test]
fn reads_and_ingestion_recover_after_a_large_read_at_the_memory_budget() {
    let root: PathBuf = std::env::temp_dir().join(format!("bt-monitoring-memory-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let rows = 120_000;
    {
        // Write about 120 MiB of samples without a budget, and read them once
        // so their files are in the page cache before the baseline is taken.
        let store = Store::start(&root, None);
        assert_eq!(store.call("initialize", json!({})).0, 200);
        let frame = json!({"run": RUN, "scenario_id": "probe", "scenario_name": "Probe", "node": "node",
            "token": producer_token(), "expires": 4102444800u64});
        assert_eq!(store.call("start", frame).0, 200);
        for first in (0..rows).step_by(5_000) {
            let (status, body) = store.ingest(&batch(first, 5_000));
            assert_eq!(status, 200, "{body}");
        }
        assert_eq!(store.locations().0, 200);
    }
    // The working memory an idle store is charged with, measured as the store
    // measures it (its cgroup includes this test and the page cache), then a
    // budget that leaves well under what the read decodes on top of it.
    let idle = {
        let store = Store::start(&root, None);
        assert_eq!(store.count("sm_runs").0, 200);
        store.working()
    };
    let store = Store::start(&root, Some(idle / 9 * 10 + 64 * MIB));
    // The read is admitted, then ends with a retryable failure once what it
    // decodes brings the process to its budget, instead of growing past it.
    let (status, refusal) = until_admitted_with_status("large query", || store.locations());
    assert_eq!(status, 503, "{refusal}");
    // Keep a small concurrent allocation in the same cgroup. The rejected
    // read must release its scratch space before the next request can fit.
    let concurrent = vec![42u8; 12 * MIB as usize];
    // The same store answers again and accepts samples, without a restart.
    let runs = until_admitted("query", || store.count("sm_runs"));
    assert_eq!(runs["total"], 1);
    until_admitted("ingest", || store.ingest(&batch(rows, 10)));
    let after = until_admitted("query", || store.count("requests_raw_sm"));
    assert_eq!(after["total"], rows + 10);
    std::hint::black_box(&concurrent);
    drop(store);
    std::fs::remove_dir_all(&root).unwrap();
}
