#![cfg(feature = "server")]
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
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
fn start(root: &PathBuf, addr: &str) -> Child {
    let child = Command::new(env!("CARGO_BIN_EXE_breaktest-db"))
        .args(["serve", root.to_str().unwrap(), addr])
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
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.child = start(&self.root, &self.addr);
    }
    fn post(&self, path: &str, token: &str, gzip: bool, data: &[u8], status: u16) -> Value {
        let mut socket = TcpStream::connect(&self.addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(8)))
            .unwrap();
        let scheme = if token == "w" && !path.starts_with("/datasets/") { "Token" } else { "Bearer" };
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
#[test]
fn crash_replay_checkpoint_retries_and_permissions() {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    let root = std::env::temp_dir().join(format!(
        "bt-wal-{}-{}",
        std::process::id(),
        socket.local_addr().unwrap().port()
    ));
    drop(socket);
    let mut s = Server {
        child: start(&root, &addr),
        root,
        addr,
    };
    let spec = json!({"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,"durable_writes":true},
 "tables":{"cpu":[["time","timestamp_us",false],["host","text",false],["idle","float64",false],["influx_extra","json",true]],
 "net":[["time","timestamp_us",false],["bytes","uint64",false]]}});
    s.post(
        "/datasets/demo/create",
        "a",
        false,
        spec.to_string().as_bytes(),
        200,
    );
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
