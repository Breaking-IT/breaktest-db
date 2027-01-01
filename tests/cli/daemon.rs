use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

struct Store(PathBuf);

impl Store {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("btdb-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_btdb"));
        cmd.env_remove("BREAKTEST_DB_ADMIN_TOKEN")
            .env_remove("BREAKTEST_DB_ROLE")
            .env("BTDB_DATA_DIR", &self.0);
        cmd
    }

    fn run(&self, args: &[&str]) -> String {
        success(self.cli().args(args).output().unwrap())
    }
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.cli().arg("stop").output();
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn success(out: Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

fn address(output: &str) -> &str {
    output
        .split_whitespace()
        .find_map(|s| s.strip_prefix("listen="))
        .unwrap()
}

fn post(addr: &str, token: &str, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(s,"POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len()).unwrap();
    let mut response = String::new();
    s.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    response
}

#[test]
fn lifecycle_preserves_address_credentials_and_pending_rows() {
    let store = Store::new("lifecycle");
    assert!(!store.cli().arg("status").output().unwrap().status.success());
    let start = store.run(&["start", "--port", "0"]);
    let addr = address(&start);
    assert!(addr.starts_with("127.0.0.1:"));
    let file = store.0.join(".btdb/admin.token");
    assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let secret = fs::read_to_string(&file).unwrap();
    let token = secret.trim();
    assert_eq!(token.len(), 64);
    let status = store.run(&["status"]);
    assert!(status.contains("ready=true") && !status.contains(token) && !start.contains(token));
    assert!(
        !store
            .cli()
            .args(["start", "--port", "0"])
            .output()
            .unwrap()
            .status
            .success()
    );
    post(
        addr,
        token,
        "/datasets/demo/create",
        r#"{"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_bytes":65536,"flush_rows":500},"tables":{"queue":[["time","timestamp_us",false],["depth","int64",false]]}}"#,
    );
    post(
        addr,
        token,
        "/datasets/demo/append",
        r#"{"table":"queue","rows":[[1000,7]]}"#,
    );
    assert_eq!(address(&store.run(&["restart"])), addr);
    assert_eq!(fs::read_to_string(file).unwrap(), secret);
    let query = post(
        addr,
        token,
        "/datasets/demo/query",
        r#"{"table":"queue","start":0,"end":2000}"#,
    );
    assert!(query.contains("[1000,7]"), "{query}");
    let archive = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .arg("backup")
        .arg(&store.0)
        .output()
        .unwrap();
    // The full build provides the run/monitoring archive command. A generic
    // build must reject it rather than silently produce an incomplete archive.
    if cfg!(any(feature = "breaktest", not(feature = "generic"))) {
        assert!(archive.status.success());
    } else {
        assert_eq!(archive.status.code(), Some(2));
        assert!(archive.stdout.is_empty());
    }
    assert!(
        !archive
            .stdout
            .windows(token.len())
            .any(|x| x == token.as_bytes())
    );
    store.run(&["stop"]);
    assert!(store.run(&["logs"]).contains("storage_shutdown_complete"));
    assert!(!store.cli().arg("status").output().unwrap().status.success());
    store.run(&["stop"]);
}

#[test]
fn failed_bind_and_conflicting_ports_leave_no_daemon() {
    let store = Store::new("ports");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    for args in [
        vec!["start", "--listen", &addr],
        vec!["start", "--listen", &addr, "--port", "0"],
        vec!["start", "--port", "65536"],
    ] {
        assert!(!store.cli().args(args).output().unwrap().status.success());
    }
    assert!(!store.cli().arg("status").output().unwrap().status.success());
    let token = "abcdef0123456789".repeat(3);
    let out = success(
        store
            .cli()
            .env("BREAKTEST_DB_ADMIN_TOKEN", &token)
            .args(["start", "--listen", "127.0.0.1", "--port", "0"])
            .output()
            .unwrap(),
    );
    assert!(!store.0.join(".btdb/admin.token").exists());
    assert!(
        !store
            .cli()
            .arg("restart")
            .output()
            .unwrap()
            .status
            .success()
    );
    post(address(&out), &token, "/ready", "{}");
}

#[test]
fn foreground_handles_termination_and_stale_control_socket() {
    let store = Store::new("foreground");
    let state = store.0.join(".btdb");
    fs::create_dir(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    // A previous process may have crashed without unlinking its socket.
    fs::write(state.join("control.sock"), b"stale").unwrap();
    let mut child = store
        .cli()
        .args(["--port", "0"])
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..200 {
        if store.cli().arg("status").output().unwrap().status.success() {
            assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
            assert!(child.wait().unwrap().success());
            assert!(!state.join("control.sock").exists());
            return;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("foreground server did not start");
}
