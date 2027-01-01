#![cfg(any(feature = "breaktest", not(feature = "generic")))]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const ADMIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PRODUCER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Store {
    child: Child,
    root: PathBuf,
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn post(address: SocketAddr, path: &str, token: &str, body: &[u8], extra: &str) -> (u16, Value) {
    let mut socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(8)))
        .unwrap();
    write!(socket,"POST {path} HTTP/1.1\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n",body.len()).unwrap();
    socket.write_all(body).unwrap();
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let status = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
    }
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[test]
fn stopped_reader_leaves_other_cold_reads_and_live_ingestion_available() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let root = std::env::temp_dir().join(format!(
        "bt-isolation-{}-{}",
        std::process::id(),
        address.port()
    ));
    let child = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .arg("serve")
        .arg(&root)
        .arg(address.to_string())
        .env("BREAKTEST_DB_ADMIN_TOKEN", ADMIN)
        .env_remove("BREAKTEST_DB_ROLE")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let _store = Store { child, root };
    let until = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(address).is_err() {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ok = |path: &str, body: Value| {
        let (code, v) = post(
            address,
            path,
            ADMIN,
            &serde_json::to_vec(&body).unwrap(),
            "",
        );
        assert_eq!(code, 200, "{path} {v}");
        v
    };
    let create = |id: &str| {
        ok(
            "/runs/create",
            json!({"run_id":id,"source_tokens":[PRODUCER],"origin_us":0}),
        )
    };
    for id in ["large", "independent"] {
        create(id);
        ok(
            &format!("/runs/{id}/finalize"),
            json!({"allow_incomplete":true}),
        );
    }
    let live = create("writing");
    let original = ok("/runs/large/snapshot", json!({}));
    // A bad query cannot poison the next request or leak its response to a
    // concurrent reader using the same sealed process.
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                for _ in 0..4 {
                    assert_eq!(post(address, "/runs/large/query", ADMIN, b"{}", "").0, 400);
                    assert_eq!(ok("/runs/large/snapshot", json!({}))["sealed"], true);
                }
            });
        }
    });
    let readers = || {
        ok("/status", json!({}))["sealed_readers"]
            .as_array()
            .unwrap()
            .clone()
    };
    let pid = readers()[0]["pid"].as_i64().unwrap() as libc::pid_t;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    // Always kill a stopped child on test unwind (its orphan watchdog is stopped too).
    struct Kill(libc::pid_t);
    impl Drop for Kill {
        fn drop(&mut self) {
            if self.0 > 0 {
                unsafe {
                    libc::kill(self.0, libc::SIGKILL);
                }
            }
        }
    }
    let mut kill = Kill(pid);
    let waiting =
        std::thread::spawn(move || post(address, "/runs/large/snapshot", ADMIN, b"{}", ""));
    let until = Instant::now() + Duration::from_secs(3);
    while !readers()
        .iter()
        .any(|r| r["run_id"] == "large" && r["active_requests"] == 1)
    {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(10));
    }
    ok("/runs/independent/query", json!({"table":"summary_bounds"}));
    assert_eq!(ok("/runs/independent/snapshot", json!({}))["sealed"], true);
    let wire=b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\xff\xff\r\n--b--\r\n";
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
    encoder.window_log(18).unwrap();
    encoder.write_all(wire).unwrap();
    let batch = encoder.finish().unwrap();
    let headers = format!(
        "Content-Type: multipart/mixed; boundary=b\r\nX-Incarnation: {}\r\nX-Sequence: 1\r\nX-Watermark-Us: 1000000\r\n",
        live["incarnation"].as_str().unwrap()
    );
    let (code, accepted) = post(
        address,
        "/runs/writing/ingest/batch",
        PRODUCER,
        &batch,
        &headers,
    );
    assert_eq!(code, 200, "{accepted}");
    assert_eq!(accepted["watermark_us"], 1_000_000);
    assert!(!waiting.is_finished());
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    kill.0 = 0;
    assert_eq!(waiting.join().unwrap().0, 503);
    assert_eq!(
        ok("/runs/large/snapshot", json!({}))["sealed"],
        original["sealed"]
    );
    assert!(
        readers()
            .iter()
            .any(|r| r["run_id"] == "large" && r["pid"] != pid)
    );
    ok("/runs/independent/snapshot", json!({}));
}


#[test]
fn stalled_reader_times_out_and_next_read_reopens_run() {
    stopped_reader(true);
}


fn stopped_reader(timeout: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let root = std::env::temp_dir().join(format!(
        "bt-isolation-{}-{}",
        std::process::id(),
        address.port()
    ));
    let child = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .arg("serve")
        .arg(&root)
        .arg(address.to_string())
        .env("BREAKTEST_DB_ADMIN_TOKEN", ADMIN)
        .env("BT_SEALED_READER_TIMEOUT_SECONDS", if timeout { "2" } else { "0" })
        .env_remove("BREAKTEST_DB_ROLE")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let _store = Store { child, root };
    let until = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(address).is_err() {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ok = |path: &str, body: Value| {
        let (code, v) = post(
            address,
            path,
            ADMIN,
            &serde_json::to_vec(&body).unwrap(),
            "",
        );
        assert_eq!(code, 200, "{path} {v}");
        v
    };
    let create = |id: &str| {
        ok(
            "/runs/create",
            json!({"run_id":id,"source_tokens":[PRODUCER],"origin_us":0}),
        )
    };
    for id in ["large", "independent"] {
        create(id);
        ok(
            &format!("/runs/{id}/finalize"),
            json!({"allow_incomplete":true}),
        );
    }
    let live = create("writing");
    let original = ok("/runs/large/snapshot", json!({}));
    let readers = || {
        ok("/status", json!({}))["sealed_readers"]
            .as_array()
            .unwrap()
            .clone()
    };
    let pid = readers()[0]["pid"].as_i64().unwrap() as libc::pid_t;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    // Always kill a stopped child on test unwind (its orphan watchdog is stopped too).
    struct Kill(libc::pid_t);
    impl Drop for Kill {
        fn drop(&mut self) {
            if self.0 > 0 {
                unsafe {
                    libc::kill(self.0, libc::SIGKILL);
                }
            }
        }
    }
    let mut kill = Kill(pid);
    let waiting =
        std::thread::spawn(move || post(address, "/runs/large/snapshot", ADMIN, b"{}", ""));
    let until = Instant::now() + Duration::from_secs(3);
    while !readers()
        .iter()
        .any(|r| r["run_id"] == "large" && r["active_requests"] == 1)
    {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(10));
    }
    ok("/runs/independent/query", json!({"table":"summary_bounds"}));
    assert_eq!(ok("/runs/independent/snapshot", json!({}))["sealed"], true);
    let wire=b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\xff\xff\r\n--b--\r\n";
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
    encoder.window_log(18).unwrap();
    encoder.write_all(wire).unwrap();
    let batch = encoder.finish().unwrap();
    let headers = format!(
        "Content-Type: multipart/mixed; boundary=b\r\nX-Incarnation: {}\r\nX-Sequence: 1\r\nX-Watermark-Us: 1000000\r\n",
        live["incarnation"].as_str().unwrap()
    );
    let (code, accepted) = post(
        address,
        "/runs/writing/ingest/batch",
        PRODUCER,
        &batch,
        &headers,
    );
    assert_eq!(code, 200, "{accepted}");
    assert_eq!(accepted["watermark_us"], 1_000_000);
    assert!(!waiting.is_finished());
    if !timeout {
        assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
        kill.0 = 0;
    }
    let (status, response) = waiting.join().unwrap();
    assert_eq!(status, 503);
    if timeout {
        kill.0 = 0;
        assert_eq!(response["error"], "503 sealed reader timed out");
        assert!(!readers().iter().any(|r| r["pid"] == pid));
    }
    assert_eq!(
        ok("/runs/large/snapshot", json!({}))["sealed"],
        original["sealed"]
    );
    assert!(
        readers()
            .iter()
            .any(|r| r["run_id"] == "large" && r["pid"] != pid)
    );
    ok("/runs/independent/snapshot", json!({}));
}
