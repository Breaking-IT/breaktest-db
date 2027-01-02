use std::process::Command;

#[test]
fn product_command_line_is_unversioned() {
    let output = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .arg("--help").output().unwrap();
    assert!(output.status.success(), "status={:?} stdout={} stderr={}", output.status, String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("BreakTest DB"));
    assert!(help.contains("serve ROOT ADDRESS"));
    assert!(!help.contains("v3"));
    assert!(!help.contains("PoC"));
}

#[cfg(not(feature = "experiments"))]
#[test]
fn production_binary_rejects_experiment_dispatch() {
    for generation in ["v2", "v3"] {
        let output = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
            .args([generation, "offline"]).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "stdout={} stderr={}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
    }
}

#[test]
fn keep_alive_preserves_more_than_256_independent_clients() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::Duration;
    struct Store(std::process::Child, std::path::PathBuf);
    impl Drop for Store {
        fn drop(&mut self) { let _=self.0.kill(); let _=self.0.wait(); let _=std::fs::remove_dir_all(&self.1); }
    }
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();
    let address=listener.local_addr().unwrap();
    drop(listener);
    let root=std::env::temp_dir().join(format!("bt-http-fanout-{}-{}",std::process::id(),address.port()));
    let token="a".repeat(48);
    let child=Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .args(["serve",root.to_str().unwrap(),&address.to_string()])
        .env("BREAKTEST_DB_ADMIN_TOKEN",&token).stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null()).spawn().unwrap();
    let _store=Store(child,root);
    // The first start of a freshly linked binary can take seconds on macOS.
    for attempt in 0..1500 {
        if TcpStream::connect(address).is_ok() {break;}
        assert!(attempt<1499,"server did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    let request=format!("POST /health HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Length: 2\r\n\r\n{{}}");
    let query=|reader:&mut BufReader<TcpStream>| {
        reader.get_mut().write_all(request.as_bytes()).unwrap();
        let mut line=String::new();reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("HTTP/1.1 200"),"{line}");
        let mut length=None;
        loop {
            line.clear();assert!(reader.read_line(&mut line).unwrap()>0);
            if line=="\r\n" {break;}
            if let Some(value)=line.strip_prefix("Content-Length: ") {length=Some(value.trim().parse::<usize>().unwrap());}
        }
        let mut body=vec![0;length.unwrap()];reader.read_exact(&mut body).unwrap();
    };
    let mut clients=Vec::new();
    for _ in 0..300 {
        let socket=TcpStream::connect(address).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut reader=BufReader::new(socket);query(&mut reader);clients.push(reader);
    }
    for reader in &mut clients {query(reader);}

    // Saturate the worker slots with incomplete headers. The next complete
    // request must survive longer than the idle keep-alive timeout in the queue.
    let mut blockers=Vec::new();
    for _ in 0..32 {
        let mut socket=TcpStream::connect(address).unwrap();
        socket.write_all(b"POST /health HTTP/1.1\r\nHost: localhost\r\n").unwrap();
        blockers.push(socket);
    }
    std::thread::sleep(Duration::from_millis(200));
    let health=TcpStream::connect(address).unwrap();
    health.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    query(&mut BufReader::new(health)); // Healthy even while all data slots are blocked.
    let mut queued=TcpStream::connect(address).unwrap();
    queued.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    queued.write_all(request.replace("/health", "/ready").as_bytes()).unwrap();
    std::thread::sleep(Duration::from_secs(6));
    for socket in &mut blockers {
        socket.write_all(format!("Authorization: Bearer {token}\r\nContent-Length: 2\r\n\r\n{{}}").as_bytes()).unwrap();
    }
    let mut line=String::new();
    BufReader::new(queued).read_line(&mut line).unwrap();
    assert!(line.starts_with("HTTP/1.1 200"),"queued request was discarded: {line}");
}

#[cfg(unix)]
#[path = "cli/daemon.rs"]
mod daemon;

#[test]
#[cfg(not(feature = "experiments"))]
fn server_and_client_have_distinct_commands() {
    let server = env!("CARGO_BIN_EXE_btdb");
    let client = env!("CARGO_BIN_EXE_btdb-cli");
    for (binary, usage, wrong) in [
        (server, "Usage: btdb ", "sql"),
        (client, "Usage: btdb-cli ", "serve"),
    ] {
        let help = Command::new(binary).arg("--help").output().unwrap();
        assert!(help.status.success());
        assert!(String::from_utf8_lossy(&help.stdout).contains(usage));
        let result = Command::new(binary).args([wrong, "--help"]).output().unwrap();
        assert_eq!(result.status.code(), Some(2));
    }
}
