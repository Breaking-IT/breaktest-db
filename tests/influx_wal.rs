#![cfg(feature = "server")]
#[path = "influx_wal/consolidation.rs"]
mod consolidation;
#[path = "influx_wal/latest.rs"]
mod latest;
#[path = "influx_wal/home_assistant.rs"]
mod home_assistant;
#[path = "influx_wal/mapping.rs"]
mod mapping;
#[path = "influx_wal/modes.rs"]
mod modes;
#[path = "influx_wal/routes.rs"]
mod routes;
#[path = "influx_wal/readers.rs"]
mod readers;

use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command},
    time::Duration,
};
struct Server {
    child: Child,
    root: PathBuf,
    addr: String,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.root);
    }
}
fn start(root: &Path, addr: &str) -> Child {
    start_with_direct(root, addr, false)
}
fn start_with_direct(root: &Path, addr: &str, direct: bool) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
    command.env("BREAKTEST_DB_DIRECT_COMMIT", if direct { "1" } else { "0" });
    launch(root, addr, command)
}
fn launch(root: &Path, addr: &str, command: Command) -> Child {
    launch_mode(root,addr,command,false)
}
fn launch_mode(root:&Path,addr:&str,mut command:Command,generic:bool)->Child {
    let routes = root.join("routes.json");
    command.env_remove("BREAKTEST_DB_INFLUX_ROUTES");
    if routes.exists() {
        command.env("BREAKTEST_DB_INFLUX_ROUTES", routes);
    }
    let config = root.join("server.toml");
    if config.exists() {
        command
            .args(["serve", "--config", config.to_str().unwrap()])
            .env("SECOND_WRITER", "s".repeat(48));
    } else {
        command.args(["serve", root.to_str().unwrap(), addr]);
    }
    if generic {command.arg("--generic");}
    let child = command
        .env_remove("BREAKTEST_DB_ROLE")
        .env("BREAKTEST_DB_ADMIN_TOKEN", "a".repeat(48))
        .env("BREAKTEST_DB_INFLUX_TOKEN", "w".repeat(48))
        .env("BREAKTEST_DB_INFLUX_BUCKET", "demo")
        .env("BREAKTEST_DB_DATASET_READ_TOKEN", "r".repeat(48))
        .spawn()
        .unwrap();
    for _ in 0..1000 {
        if TcpStream::connect(addr).is_ok() {
            return child;
        };
        std::thread::sleep(Duration::from_millis(20))
    }
    panic!("startup timeout")
}
impl Server {
    fn reboot(&mut self) {
        self.reboot_with_direct(false);
    }
    fn reboot_with_direct(&mut self, direct: bool) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.child = start_with_direct(&self.root, &self.addr, direct);
    }
    fn post(&self, path: &str, token: &str, gzip: bool, data: &[u8], status: u16) -> Value {
        let mut socket = TcpStream::connect(&self.addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(8)))
            .unwrap();
        let scheme = if token == "w" && !path.starts_with("/datasets/") {
            "Token"
        } else {
            "Bearer"
        };
        let encoding = if gzip { "gzip" } else { "identity" };
        write!(socket,"POST {path} HTTP/1.1\r\nAuthorization: {scheme} {}\r\nContent-Encoding: {encoding}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",token.repeat(48),data.len()).unwrap();
        socket.write_all(data).unwrap();
        let mut raw = String::new();
        socket.read_to_string(&mut raw).unwrap();
        assert!(raw.starts_with(&format!("HTTP/1.1 {status} ")), "{raw}");
        let body = raw.split_once("\r\n\r\n").unwrap().1;
        if status == 204 {
            assert_eq!(body, "");
            Value::Null
        } else {
            serde_json::from_str(body).unwrap()
        }
    }
}
fn server() -> Server {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    let root = std::env::temp_dir().join(format!(
        "bt-wal-{}-{}",
        std::process::id(),
        socket.local_addr().unwrap().port()
    ));
    drop(socket);
    Server {
        child: start(&root, &addr),
        root,
        addr,
    }
}
fn dataset(durable: bool) -> Server {
    let s = server();
    let spec = json!({"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,"durable_writes":durable},
 "tables":{"cpu":[["time","timestamp_us",false],["host","text",false],["idle","float64",false],["influx_extra","json",true]],
 "means":[["time","timestamp_us",false],["average","decimal",false]],
 "net":[["time","timestamp_us",false],["bytes","uint64",false]]}});
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
    s
}

#[test]
fn buffered_batches_are_atomic_and_only_flushed_data_survives() {
    let mut s = dataset(false);
    let route = "/write?db=demo&precision=ms";
    let status = "/datasets/demo/status";
    let points = b"cpu,host=a idle=1.5 1000\nnet bytes=7u 1010";
    s.post(
        route,
        "w",
        false,
        b"cpu,host=a idle=1.5 1000\nnet bytes=-1i 1010",
        400,
    );
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 0);
    s.post(route, "w", false, points, 204);
    s.post(
        "/api/v2/write?bucket=demo&precision=ms",
        "w",
        false,
        points,
        204,
    );
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 2);
    let dir = s.root.join(".datasets/dataset-demo");
    assert!(!dir.join(".write.pending").exists());
    assert!(
        !fs::read_dir(dir).unwrap().any(|e| e
            .unwrap()
            .path()
            .extension()
            .is_some_and(|x| x == "wal"))
    );
    let query = "/datasets/demo/query";
    let net = br#"{"table":"net","start":0,"end":2000000}"#;
    assert_eq!(
        s.post(query, "r", false, net, 200)["rows"],
        json!([[1010000, 7]])
    );
    s.reboot();
    assert_eq!(s.post(query, "r", false, net, 200)["rows"], json!([]));
    s.post(route, "w", false, points, 204);
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    s.post(route, "w", false, points, 204);
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 0);
    s.reboot();
    assert_eq!(
        s.post(query, "r", false, net, 200)["rows"],
        json!([[1010000, 7]])
    );
}

#[test]
fn crash_replay_checkpoint_retries_and_permissions() {
    let mut s = dataset(true);
    let route = "/api/v2/write?org=local&bucket=demo&precision=ms";
    let point=b"cpu,host=a\\ b idle=1.5,note=\"hi, world\",ok=true 1000\nnet bytes=18446744073709551615u 1010\n";
    let mut compress = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
    compress.write_all(point).unwrap();
    let bytes = compress.finish().unwrap();
    s.post(route, "w", true, &bytes, 204);
    s.post(route, "r", true, &bytes, 403);
    s.post("/api/v2/write?bucket=other", "w", false, point, 403);
    s.post(
        route,
        "w",
        false,
        b"net bytes=3u 1020\ncpu,host=a idle=\"bad\" 1010",
        400,
    );
    s.post(route, "w", true, b"not gzip", 400);
    s.post("/datasets/demo/status", "w", false, b"{}", 403);
    s.post("/datasets/demo/flush", "r", false, b"{}", 403);
    s.post(
        "/datasets/demo/append",
        "a",
        false,
        br#"{"table":"net","rows":[[1500000,4]]}"#,
        200,
    );
    let status = "/datasets/demo/status";
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 3);
    s.reboot();
    s.post(route, "w", false, point, 204);
    let path = s
        .root
        .join(".datasets/dataset-demo/write-00000000000000000001.wal");
    let stale = fs::read(&path).unwrap();
    let query = "/datasets/demo/query";
    let net = br#"{"table":"net","start":0,"end":2000000}"#;
    assert_eq!(
        s.post(query, "r", false, net, 200)["rows"],
        json!([[1010000, u64::MAX], [1500000, 4]])
    );
    let cpu = br#"{"table":"cpu","start":0,"end":2000000}"#;
    assert_eq!(
        s.post(query, "r", false, cpu, 200)["rows"],
        json!([[1000000,"a b",1.5,{"note":"hi, world","ok":true}]])
    );
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    assert!(!path.exists());
    fs::write(&path, stale).unwrap();
    s.reboot();
    s.post(route, "w", false, point, 204);
    assert!(!path.exists());
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 0);
    assert_eq!(
        s.post(query, "r", false, net, 200)["rows"],
        json!([[1010000, u64::MAX], [1500000, 4]])
    );
    s.post(
        "/write?db=demo&precision=s",
        "w",
        false,
        b"net bytes=7i 2",
        204,
    );
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    fs::write(
        s.root
            .join(".datasets/dataset-demo/write-00000000000000000003.wal"),
        b"corrupt",
    )
    .unwrap();
    s.child = start(&s.root, &s.addr);
    s.post(status, "r", false, b"{}", 503);
}

#[test]
fn routed_points_and_materialized_windows_survive_retries() {
    let mut s = dataset(false);
    let dir = s.root.join(".datasets/dataset-demo");
    let routes = json!({"alias":{"token":"b".repeat(48),"allow":{"host":["a"]},
        "tables":{"cpu":{"aliases":{"percent":"idle"}}}}});
    fs::write(s.root.join("routes.json"), routes.to_string()).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    let start = (now / 10_000_000 - 1) * 10_000_000;
    let cfg = json!({"start_us":start,"width_us":10_000_000,"delay_us":0,
        "rules":[{"source":"cpu","target":"net","metrics":[["delta","idle"]]},
                 {"source":"cpu","target":"means","metrics":[["avg","idle"]]}]});
    fs::write(dir.join("windows.json"), cfg.to_string()).unwrap();
    fs::write(dir.join("windows.paused"), "").unwrap();
    s.reboot();
    let path = "/api/v2/write?bucket=alias&precision=us";
    let a = format!("cpu,host=a percent=10 {start}");
    let b = format!("cpu,host=a percent=15 {start}");
    s.post(path, "w", false, a.as_bytes(), 403);
    s.post(path, "b", false, b"cpu,host=x percent=2 1", 403);
    s.post(path, "b", false, format!("{a}\n{b}\n{a}").as_bytes(), 204);
    s.post(path, "b", false, b.as_bytes(), 204);
    assert_eq!(
        s.post("/datasets/demo/status", "r", false, b"{}", 200)["pending_rows"],
        2
    );
    fs::remove_file(dir.join("windows.paused")).unwrap();
    for _ in 0..100 {
        if dir.join("windows-through.json").exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    assert!(dir.join("windows-through.json").exists());
    s.reboot();
    s.post(path, "b", false, a.as_bytes(), 204);
    assert_eq!(
        s.post("/datasets/demo/status", "r", false, b"{}", 200)["pending_rows"],
        0
    );
    let query = json!({"table":"net","start":start,"end":start+10_000_000});
    assert_eq!(
        s.post(
            "/datasets/demo/query",
            "r",
            false,
            query.to_string().as_bytes(),
            200
        )["rows"],
        json!([[start, 5]])
    );
    let means = json!({"table":"means","start":start,"end":start+10_000_000});
    assert_eq!(
        s.post(
            "/datasets/demo/query",
            "r",
            false,
            means.to_string().as_bytes(),
            200
        )["rows"],
        json!([[start, "12.5"]])
    );
}

#[test]
fn routed_projections_are_atomic_and_preserve_integer_precision() {
    let mut s = server();
    let spec = json!({"version":1,"lifecycle":"continuous",
    "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
    "tables":{
        "disk":[["time","timestamp_us",false],["site","text",false],["used","decimal",false],["metadata","json",true]],
        "selected":[["time","timestamp_us",false],["used","int64",false]]
    }});
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
    let routes = json!({"west":{"token":"w".repeat(48),"allow":{"site":["a","b"]},
        "tables":{"disk":{"extra":"metadata"}},
        "projections":[{"source":"disk","target":"selected","matches":{"site":"a"},"fields":["used"]}]},
        "east":{"token":"e".repeat(48),"allow":{"site":["c"]},"tables":{"disk":{}}}});
    fs::write(s.root.join("routes.json"), routes.to_string()).unwrap();
    s.reboot();
    let path = "/write?db=west&precision=us";
    s.post(path, "e", false, b"disk,site=a used=1i 1", 403);
    s.post(path, "w", false, b"disk,site=c used=1i 1", 403);
    s.post(path, "w", false, b"disk used=1i 1", 403);
    s.post(path, "w", false, b"selected used=1i 1", 403);
    s.post(
        path,
        "w",
        false,
        b"disk,site=a used=1i 1\ndisk,site=a used=18446744073709551615u 2",
        400,
    );
    s.post(
        path,
        "w",
        false,
        b"disk,site=a used=9007199254740993u,extra=2i 3\ndisk,site=b used=4i 4",
        204,
    );
    let read = |table: &str| {
        s.post(
            "/datasets/demo/query",
            "r",
            false,
            json!({"table":table,"start":0,"end":10})
                .to_string()
                .as_bytes(),
            200,
        )["rows"]
            .clone()
    };
    assert_eq!(read("selected"), json!([[3, 9007199254740993i64]]));
    assert_eq!(
        read("disk"),
        json!([[3,"a","9007199254740993",{"extra":2}],[4,"b","4",{}]])
    );
}

#[test]
fn routed_writer_can_send_untagged_points_without_a_host_column() {
    let mut s = dataset(false);
    let path = "/api/v2/write?bucket=metrics&precision=us";
    let config = s.root.join("routes.json");
    let mut routes = json!({"metrics":{"token":"b".repeat(48),"tables":{"net":{}}}});
    fs::write(&config, routes.to_string()).unwrap();
    s.reboot();
    s.post(path, "b", false, b"net bytes=42u 100", 204);
    routes["metrics"]["token"] = json!("c".repeat(48));
    fs::write(&config, routes.to_string()).unwrap();
    s.post(path, "b", false, b"net bytes=43u 101", 403);
    s.post(path, "c", false, b"net bytes=42u 100", 204);
    routes["metrics"]["unexpected"] = json!(true);
    fs::write(&config, routes.to_string()).unwrap();
    s.post(path, "c", false, b"net bytes=43u 101", 503);
    fs::remove_file(&config).unwrap();
    s.post(path, "c", false, b"net bytes=43u 101", 503);
    assert_eq!(
        s.post("/datasets/demo/status", "r", false, b"{}", 200)["pending_rows"],
        1
    );
}

impl Server {
    fn configure(&mut self, policy: &str) {
        self.write_config(policy);
        self.reboot();
    }
    fn write_config(&self, policy: &str) {
        let toml = format!(
            "[server]\nlisten = {:?}\ndata_dir = {:?}\n{}",
            self.addr, self.root, policy
        );
        fs::write(self.root.join("server.toml"), toml).unwrap();
    }
}

#[test]
fn config_overlays_preserve_catalog_and_recover_pending_wal() {
    let mut s = dataset(false);
    let status = "/datasets/demo/status";
    let dir = s.root.join(".datasets/dataset-demo");
    let original = fs::read(dir.join("profile.json")).unwrap();
    let catalog = fs::read(dir.join("catalog.bt")).unwrap();
    s.configure(
        r#"
memory_limit = "512MiB"
max_connections = 128
[storage]
durability = "buffered"
flush_interval = "2m"
flush_rows = 100
flush_bytes = "2MiB"
[databases.demo]
durability = "sync"
flush_rows = 10
[ingestion.influxdb]
enabled = true
max_request_size = "1KiB"
[databases.demo.ingestion.influxdb]
enabled = true
bucket = "west"
token_env = "BREAKTEST_DB_INFLUX_TOKEN"
[databases.other.ingestion.influxdb]
enabled = true
token_env = "SECOND_WRITER"
"#,
    );
    let process = s.post("/status", "a", false, b"{}", 200);
    assert!(
        process["memory"]["admission_limit_bytes"].as_u64().unwrap() <= (512u64 << 20) / 100 * 95
    );
    let info = s.post(status, "a", false, b"{}", 200);
    assert_eq!(
        info["effective_settings"],
        json!({"flush_ms":120000,"flush_rows":10,"flush_bytes":2097152,"durable_writes":true})
    );
    assert_eq!(info["profile"]["settings"]["flush_rows"], 500);
    assert_eq!(fs::read(dir.join("catalog.bt")).unwrap(), catalog);
    let schema = json!({"version":1,"lifecycle":"continuous","tables":{"net":[["time","timestamp_us",false],["bytes","uint64",false]]}});
    s.post(
        "/datasets/other/create",
        "a",
        false,
        schema.to_string().as_bytes(),
        200,
    );
    let other = s.post("/datasets/other/status", "a", false, b"{}", 200);
    assert_eq!(other["effective_settings"]["flush_rows"], 100);
    assert_eq!(other["effective_settings"]["durable_writes"], false);
    let point = b"net bytes=42u 1000";
    s.post("/write?db=demo", "w", false, point, 403);
    s.post("/write?db=other", "w", false, point, 403);
    s.post("/write?db=other", "s", false, point, 204);
    s.post("/write?db=other", "s", false, &[b'x'; 1025], 413);
    s.post(
        "/api/v2/write?bucket=west&precision=us",
        "w",
        false,
        point,
        204,
    );
    // TOML writers still suppress exact batch retries before WAL recovery.
    s.post(
        "/api/v2/write?bucket=west&precision=us",
        "w",
        false,
        point,
        204,
    );
    let wal = dir.join("write-00000000000000000001.wal");
    assert!(wal.exists());
    s.configure("[storage]\ndurability='buffered'\nflush_interval='100ms'\n[ingestion.influxdb]\nenabled=false");
    s.post("/write?db=demo", "w", false, point, 403);
    let info = s.post(status, "a", false, b"{}", 200);
    assert_eq!(info["effective_settings"]["durable_writes"], false);
    assert_eq!(info["pending_rows"], 0);
    assert!(!wal.exists());
    s.post(
        "/datasets/demo/append",
        "a",
        false,
        br#"{"table":"net","rows":[[2000,43]]}"#,
        200,
    );
    for _ in 0..50 {
        std::thread::sleep(Duration::from_millis(30));
        if s.post(status, "a", false, b"{}", 200)["pending_rows"] == 0 {
            break;
        }
    }
    fs::remove_file(s.root.join("server.toml")).unwrap();
    s.reboot();
    let info = s.post(status, "a", false, b"{}", 200);
    assert!(info.get("effective_settings").is_none());
    assert_eq!(fs::read(dir.join("profile.json")).unwrap(), original);
    let query = br#"{"table":"net","start":0,"end":3000}"#;
    assert_eq!(
        s.post("/datasets/demo/query", "a", false, query, 200)["rows"],
        json!([[1000, 42], [2000, 43]])
    );
}

#[test]
fn invalid_config_fails_before_creating_data_directory() {
    let s = server();
    let data = s.root.join("unused");
    let config = s.root.join("invalid.toml");
    for bad in [
        "memory_limit='0GiB'",
        "[storage]\ndurability='async'",
        "[storage]\nflush_ms=99",
        "[databases.demo]\nflush_byte=1",
        "[databases.example]\nflush_rows=0",
        "[storage]\nflush_bytes='100MiB'",
        "[storage]\nflush_interval='18446744073709551615d'",
        "[databases.demo.ingestion.influxdb]\nenabled=true",
        "[server_extra]\nfoo=true",
    ] {
        fs::write(
            &config,
            format!("[server]\nlisten='127.0.0.1:0'\ndata_dir={data:?}\n{bad}"),
        )
        .unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
            .args(["serve", "--config"])
            .arg(&config)
            .env_remove("BREAKTEST_DB_ADMIN_TOKEN")
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{bad}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(!data.exists());
    }
}

#[test]
fn delete_recomputes_partial_materialized_window_and_survives_kill() {
    let mut s = dataset(true);
    let dir = s.root.join(".datasets/dataset-demo");
    let cfg = json!({"start_us":0,"width_us":300000000,"delay_us":0,"rules":[{"source":"cpu","target":"means","metrics":[["avg","idle"]]}]});
    fs::write(dir.join("windows.json"), cfg.to_string()).unwrap();
    fs::write(dir.join("windows-through.json"), "300000000").unwrap();
    fs::write(dir.join("windows.paused"), "").unwrap();
    s.reboot();
    let send = |s: &Server, op: &str, q: Value| {
        s.post(
            &format!("/datasets/demo/{op}"),
            "a",
            false,
            q.to_string().as_bytes(),
            200,
        )
    };
    send(
        &s,
        "append",
        json!({"table":"cpu","rows":[[1,"a",1,null],[2,"a",5,null],[3,"b",9,null]]}),
    );
    send(&s, "append", json!({"table":"means","rows":[[0,"5"]]}));
    let preview = json!({"dry_run":true,"include_rollups":true,"tables":["cpu"],"filters":[["host","eq","a"]],"end":2});
    s.post(
        "/datasets/demo/delete",
        "r",
        false,
        preview.to_string().as_bytes(),
        403,
    );
    let p = send(&s, "delete", preview);
    assert_eq!(p["matched_rows"], json!({"cpu":1,"means":1}));
    let execute = json!({"dry_run":false,"confirmation":p["confirmation"]});
    send(&s, "delete", execute.clone());
    s.reboot();
    assert_eq!(send(&s, "delete", execute)["total"], 2);
    assert_eq!(
        send(
            &s,
            "query",
            json!({"table":"means","start":0,"end":300000000})
        )["rows"],
        json!([[0, "7"]])
    );
    assert_eq!(
        send(
            &s,
            "query",
            json!({"table":"cpu","start":0,"end":300000000})
        )["rows"],
        json!([[2, "a", 5.0, null], [3, "b", 9.0, null]])
    );

    let p = send(
        &s,
        "delete",
        json!({"tables":["cpu"],"end":300000000,"dry_run":true,"include_rollups":true}),
    );
    assert_eq!(p["matched_rows"], json!({"cpu":2,"means":1}));
    assert_eq!(p["replacement_rows"], 0);
    send(
        &s,
        "delete",
        json!({"dry_run":false,"confirmation":p["confirmation"]}),
    );
    s.reboot();
    assert_eq!(
        send(
            &s,
            "query",
            json!({"table":"means","start":0,"end":300000000})
        )["rows"],
        json!([])
    );
}

#[test]
fn failed_window_checkpoint_invalidates_pending_source_delete() {
    let mut s = dataset(true);
    let dir = s.root.join(".datasets/dataset-demo");
    let cfg = json!({"start_us":0,"width_us":300000000,"delay_us":0,"rules":[{"source":"cpu","target":"means","metrics":[["avg","idle"]]}]});
    fs::write(dir.join("windows.json"), cfg.to_string()).unwrap();
    fs::write(dir.join("windows.paused"), "").unwrap();
    fs::create_dir(dir.join(".windows-through.tmp")).unwrap();
    s.reboot();
    let append = json!({"table":"cpu","rows":[[1,"a",1,null],[2,"a",5,null]]});
    s.post(
        "/datasets/demo/append",
        "a",
        false,
        append.to_string().as_bytes(),
        200,
    );
    let preview = json!({"dry_run":true,"include_rollups":true,"tables":["cpu"],"end":2});
    let path = "/datasets/demo/delete";
    let p = s.post(path, "a", false, preview.to_string().as_bytes(), 200);
    fs::remove_file(dir.join("windows.paused")).unwrap();
    for _ in 0..150 {
        let status = s.post("/datasets/demo/status", "r", false, b"{}", 200);
        if status["windows"]["error"].is_string() {
            assert_eq!(status["windows"]["through_us"], 0);
            let execute = json!({"dry_run":false,"confirmation":p["confirmation"]});
            s.post(path, "a", false, execute.to_string().as_bytes(), 409);
            s.post(path, "a", false, preview.to_string().as_bytes(), 409);
            return;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    panic!("expected window checkpoint failure");
}

#[test]
fn mixed_json_and_compressed_wal_replay_and_retry() {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    let root = std::env::temp_dir().join(format!(
        "bt-wal-compressed-{}-{}",
        std::process::id(),
        socket.local_addr().unwrap().port()
    ));
    drop(socket);
    let mut s = Server {
        child: start(&root, &addr),
        root,
        addr,
    };
    let spec = json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":5000,"flush_bytes":1048576,"durable_writes":true},
        "tables":{"net":[["time","timestamp_us",false],["bytes","uint64",false]]}
    });
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
    let route = "/write?db=demo&precision=ms";
    s.post(route, "w", false, b"net bytes=42u 1", 204);
    let points: String = (2..=1001)
        .map(|ms| format!("net bytes=18446744073709551615u {ms}\n"))
        .collect();
    s.post(route, "w", false, points.as_bytes(), 204);

    let dir = s.root.join(".datasets/dataset-demo");
    let small = dir.join("write-00000000000000000001.wal");
    let large = dir.join("write-00000000000000000002.wal");
    assert_eq!(fs::read(&small).unwrap()[32], b'{');
    let mut bytes = fs::read(&large).unwrap();
    assert_eq!(&bytes[32..36], b"BTW\x02");
    assert!(bytes.len() < points.len() / 2);

    s.reboot();
    let status = "/datasets/demo/status";
    let query = "/datasets/demo/query";
    let window = br#"{"table":"net","start":0,"end":2000000}"#;
    let mut expected = vec![json!([1000, 42])];
    expected.extend((2..=1001).map(|ms| json!([ms * 1000, u64::MAX])));
    s.post(route, "w", false, points.as_bytes(), 204);
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 1001);
    assert_eq!(
        s.post(query, "r", false, window, 200)["rows"],
        json!(expected)
    );

    s.child.kill().unwrap();
    s.child.wait().unwrap();
    bytes[45] ^= 1;
    fs::write(&large, &bytes).unwrap();
    s.child = start(&s.root, &s.addr);
    s.post(status, "r", false, b"{}", 503);

    s.child.kill().unwrap();
    s.child.wait().unwrap();
    bytes[45] ^= 1;
    fs::write(&large, bytes).unwrap();
    s.child = start(&s.root, &s.addr);
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    assert!(!small.exists() && !large.exists());
    s.reboot();
    s.post(route, "w", false, points.as_bytes(), 204);
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 0);
    assert_eq!(
        s.post(query, "r", false, window, 200)["rows"],
        json!(expected)
    );
}

#[test]
fn durable_dataset_replays_all_types_and_v1_fallback() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    let root = std::env::temp_dir().join(format!(
        "bt-wal-types-{}-{}",
        std::process::id(),
        socket.local_addr().unwrap().port()
    ));
    drop(socket);
    let mut s = Server {
        child: start(&root, &addr),
        root,
        addr,
    };
    let spec = json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":5000,"flush_bytes":8388608,"durable_writes":true},
        "tables":{"events":[
            ["time","timestamp_us",false], ["n","int64",false], ["text","text",true],
            ["small","int16",true], ["int","int32",true], ["u","uint32",true],
            ["unsigned","uint64",true], ["price","decimal",true], ["data","binary",true],
            ["event","uuid_v7",true], ["metadata","json",true], ["ok","boolean",true],
            ["f","float32",true], ["g","float64",true]
        ],"large":[["time","timestamp_us",false],["text","text",false]]}
    });
    let send = |op: &str, data: Value| {
        s.post(
            &format!("/datasets/demo/{op}"),
            "a",
            false,
            data.to_string().as_bytes(),
            200,
        )
    };
    send("create", spec);
    let points = json!([
        [3,i64::MIN,"abc\t\n\"ä",i16::MIN,i32::MIN,u32::MAX,u64::MAX,"-123.0",STANDARD.encode([85u8;65536]),"017f22e2-79b0-7cc3-98c4-dc0c0c07398f",{"features":[true,null]},false,-0.0,-0.0],
        [2,0,null,null,null,null,null,null,null,null,null,null,null,null],
        [3,i64::MAX,"",0,-1,0,0,"0","",null,true,true,-0.125,f64::MIN]
    ]);
    send("append", json!({"table":"events","rows":points}));
    let large: Vec<_> = (1..=44).map(|t| json!([t, "x".repeat(65536)])).collect();
    send("append", json!({"table":"large","rows":large}));
    let dir = s.root.join(".datasets/dataset-demo");
    for (seq, version) in [(1, 2), (2, 1)] {
        let data = fs::read(dir.join(format!("write-{seq:020}.wal"))).unwrap();
        assert_eq!(&data[32..36], &[b'B', b'T', b'W', version]);
    }
    let read = |s: &Server, table: &str| {
        s.post(
            "/datasets/demo/query",
            "r",
            false,
            json!({"table":table,"start":0,"end":50})
                .to_string()
                .as_bytes(),
            200,
        )["rows"]
            .to_string()
    };
    let initial = read(&s, "events");
    s.reboot();
    assert_eq!(initial, read(&s, "events"));
    assert_eq!(read(&s, "large"), json!(large).to_string());
}

#[test]
fn direct_commit_honors_runtime_policy_and_checkpoints_inherited_wal() {
    let mut s = dataset(false);
    let status = "/datasets/demo/status";
    let route = "/write?db=demo&precision=us";
    let query = br#"{"table":"net","start":0,"end":3000}"#;
    let first = b"net bytes=42u 1000";
    let second = b"net bytes=43u 2000";
    let dir = s.root.join(".datasets/dataset-demo");
    s.configure("[storage]\ndurability='sync'\nflush_interval='2m'\n");
    s.post(route, "w", false, first, 204);
    let wal = dir.join("write-00000000000000000001.wal");
    assert!(wal.exists());
    s.reboot_with_direct(true);
    assert_eq!(s.post(status, "a", false, b"{}", 200)["pending_rows"], 0);
    assert!(!wal.exists());
    s.post(route, "w", false, first, 204);
    s.post(route, "w", false, second, 204);
    assert!(!dir.join("write-00000000000000000002.wal").exists());
    s.reboot();
    s.post(route, "w", false, second, 204);
    assert_eq!(
        s.post("/datasets/demo/query", "a", false, query, 200)["rows"],
        json!([[1000, 42], [2000, 43]])
    );
    fs::remove_file(s.root.join("server.toml")).unwrap();
    s.reboot_with_direct(true);
    s.post(route, "w", false, b"net bytes=44u 2100", 204);
    assert_eq!(s.post(status, "a", false, b"{}", 200)["pending_rows"], 1);
    s.reboot();
    assert_eq!(
        s.post("/datasets/demo/query", "a", false, query, 200)["rows"],
        json!([[1000, 42], [2000, 43]])
    );
}

#[test]
fn generic_server_skips_run_maintenance_and_exposes_only_datasets() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let root = std::env::temp_dir().join(format!("generic-http-{}", std::process::id()));
    let staging = root.join(".trim-preserve");
    fs::create_dir_all(&staging).unwrap();
    drop(listener);
    let server = Server {
        child: launch_mode(&root, &addr, Command::new(env!("CARGO_BIN_EXE_breaktest-db")), true),
        root,
        addr,
    };
    assert_eq!(
        server.post("/health", "a", false, b"{}", 200)["engines"],
        json!(["datasets"])
    );
    server.post("/runs/list", "a", false, b"{}", 404);
    server.post("/datasets/demo/create","a",false,br#"{"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},"tables":{"p":[["time","timestamp_us",false],["x","float64",false]]}}"#,200);
    server.post(
        "/datasets/demo/append",
        "a",
        false,
        br#"{"table":"p","rows":[[1,3.0]]}"#,
        200,
    );
    assert_eq!(
        server.post(
            "/datasets/demo/query",
            "r",
            false,
            br#"{"table":"p","start_us":0,"end_us":2}"#,
            200
        )["rows"],
        json!([[1, 3.0]])
    );
    assert!(staging.is_dir());
    assert!(!server.root.join(".trim-maintenance.lock").exists());
}

#[test]
fn reload_changes_readers_and_policy_preserving_buffers_and_metrics() {
    let mut s = dataset(false);
    let initial = r#"
[[readers]]
token_env="BREAKTEST_DB_DATASET_READ_TOKEN"
datasets=["other"]
[databases.demo]
flush_rows=200
"#;
    s.configure(initial);
    let status = "/datasets/demo/status";
    let reload = "/admin/reload";
    s.post(status, "r", false, b"{}", 403);
    s.post(reload, "r", false, b"{}", 403);
    s.post("/metrics", "r", false, b"{}", 403);
    let write = "/write?db=demo&precision=us";
    s.post(write, "w", false, b"net bytes=42u 100", 204);
    let before = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(before["datasets"]["demo"]["pending_rows"], 1);
    s.write_config(&initial.replace("other", "demo").replace("200", "0"));
    s.post(reload, "a", false, b"{}", 400);
    s.post(status, "r", false, b"{}", 403);
    s.write_config(&initial.replace("other", "demo"));
    s.post(reload, "a", false, b"{}", 200);
    assert_eq!(s.post(status, "r", false, b"{}", 200)["pending_rows"], 1);
    s.write_config(&initial.replace("other", "demo").replace("200", "50"));
    s.post(reload, "a", false, b"{}", 200);
    assert_eq!(
        s.post(status, "r", false, b"{}", 200)["effective_settings"]["flush_rows"],
        50
    );
    s.post(write, "w", false, b"net bytes=43u 101", 204);
    let v = s.post("/metrics", "a", false, b"{}", 200);
    let d = &v["datasets"]["demo"];
    assert_eq!(d["committed_rows"], 1);
    assert_eq!(d["pending_rows"], 1);
    assert_eq!(d["rows"], 2);
    assert!(d["bytes"].as_u64().unwrap() > 0);
    assert_eq!(v["influx_routes"]["demo"]["accepted_points"], 2);
    s.post("/datasets/demo/flush", "a", false, b"{}", 200);
    s.reboot();
    let v = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(v["datasets"]["demo"]["committed_rows"], 2);
}

#[test]
fn query_password_requires_explicit_v1_opt_in_and_one_credential() {
    let mut s = dataset(false);
    let request = |path: &str, auth: &str| {
        format!(
            "POST {path} HTTP/1.1\r\n{auth}Connection: close\r\nContent-Length: 15\r\n\r\nnet bytes=9u 12"
        )
    };
    let path = format!("/write?db=demo&u=poller&p=%77{}", "w".repeat(47));
    readers::raw(&s, &request(&path, ""), 401);
    s.configure(
        r#"
[ingestion.influxdb]
enabled=true
allow_query_password=true
[databases.demo.ingestion.influxdb]
enabled=true
token_env="BREAKTEST_DB_INFLUX_TOKEN"
"#,
    );
    readers::raw(&s, &request(&path, ""), 204);
    readers::raw(&s, &request(&path, "Authorization: Token foo\r\n"), 400);
    readers::raw(&s, &request(&format!("{path}&p=wrong"), ""), 400);
    readers::raw(&s, &request("/write?db=demo&p=wrong", ""), 403);
    readers::raw(&s, &request("/api/v2/write?bucket=demo&p=wrong", ""), 401);
    readers::raw(
        &s,
        &format!(
            "GET /metrics HTTP/1.1\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
            "a".repeat(48)
        ),
        200,
    );
}

#[test]
fn reader_reload_does_not_interrupt_live_writes() {
    let mut s = dataset(false);
    let config = r#"
[[readers]]
token_env="BREAKTEST_DB_DATASET_READ_TOKEN"
datasets=["demo"]
[ingestion.influxdb]
enabled=true
[databases.demo.ingestion.influxdb]
enabled=true
token_env="BREAKTEST_DB_INFLUX_TOKEN"
"#;
    s.configure(config);
    let next = config.replace("[\"demo\"]", "[\"demo\",\"solar\"]")
        + "\n[databases.solar]\nflush_rows=123\n";
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 1..=64 {
                s.post(
                    "/write?db=demo&precision=us",
                    "w",
                    false,
                    format!("net bytes=9u {i}").as_bytes(),
                    204,
                );
            }
        });
        for _ in 0..4 {
            s.write_config(&next);
            s.post("/admin/reload", "a", false, b"{}", 200);
        }
    });
    let metrics = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(metrics["datasets"]["demo"]["rows"], 64);
    assert_eq!(metrics["influx_routes"]["demo"]["accepted_points"], 64);
    s.post("/datasets/solar/create","a",false,br#"{"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_bytes":65536},"tables":{"pv":[["time","timestamp_s",false],["watts","int32",true]]}}"#,200);
    assert_eq!(
        s.post("/datasets/solar/status", "r", false, b"{}", 200)["effective_settings"]["flush_rows"],
        123
    );
}

#[test]
fn reload_rechecks_cached_json_route_credentials_and_preserves_counts() {
    let mut s = dataset(false);
    let routes = json!({"metrics":{"token":"s".repeat(48),"tables":{"net":{}}}});
    fs::write(s.root.join("routes.json"), routes.to_string()).unwrap();
    s.configure("");
    let path = "/api/v2/write?bucket=metrics&precision=us";
    s.post(path, "s", false, b"net bytes=42u 100", 204);
    s.write_config("[[readers]]\ntoken_env='SECOND_WRITER'\ndatasets=['demo']");
    s.post("/admin/reload", "a", false, b"{}", 400);
    s.post("/datasets/demo/status", "s", false, b"{}", 403);
    s.write_config("");
    s.post("/admin/reload", "a", false, b"{}", 200);
    s.post(path, "s", false, b"net bytes=43u 101", 204);
    let m = s.post("/metrics", "a", false, b"{}", 200);
    assert_eq!(m["influx_routes"]["metrics"]["accepted_points"], 2);
}
