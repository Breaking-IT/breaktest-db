use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};

pub(super) fn raw(s: &Server, request: &str, code: u16) {
    let mut conn = TcpStream::connect(&s.addr).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    conn.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    conn.read_to_string(&mut response).unwrap();
    assert!(
        response.starts_with(&format!("HTTP/1.1 {code} ")),
        "{response}"
    );
}

#[test]
fn poller_v1_startup_and_write_with_empty_options() {
    let s = dataset(false);
    raw(
        &s,
        "GET /ping?wait_for_leader=2s HTTP/1.1\r\nHost: local\r\n\r\n",
        204,
    );
    raw(
        &s,
        "GET /ping?wait_for_leader=2s HTTP/1.1\r\nContent-Length: 1\r\n\r\n",
        400,
    );
    raw(&s, "GET /status HTTP/1.1\r\n\r\n", 400);
    let point = "net bytes=9u 123456";
    let send = |path: &str, credential: &str, code| {
        let auth = STANDARD.encode(credential);
        raw(
            &s,
            &format!(
                "POST {path} HTTP/1.1\r\nAuthorization: Basic {auth}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{point}",
                point.len()
            ),
            code,
        )
    };
    let path = "/write?consistency=&db=demo&precision=n&rp=";
    let key = format!("poller:{}", "w".repeat(48));
    send(path, &key, 204);
    send("/write?db=demo&precision=", &key, 204);
    send(path, "poller:wrong", 403);
    send(path, "missing-colon", 401);
    send(&format!("{path}&rp="), &key, 400);
    send("/write?db=demo&rp=other", &key, 400);
    send("/api/v2/write?bucket=demo", &key, 401);
    send(
        "/datasets/demo/status",
        &format!("admin:{}", "a".repeat(48)),
        401,
    );
    assert_eq!(
        s.post("/datasets/demo/status", "r", false, b"{}", 200)["pending_rows"],
        1
    );
}

#[test]
fn read_grants_isolate_operations_and_replace_legacy_reader() {
    let mut s = dataset(false);
    s.post("/datasets/other/create", "a",false,json!({"version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_bytes":65536,"flush_rows":500},"tables":{"net":[["time","timestamp_us",false],["bytes","uint64",false]]}}).to_string().as_bytes(),200);
    s.write_config(
        r#"
[[readers]]
token_env="R_DEMO"
datasets=["demo"]
[[readers]]
token_env="R_BOTH"
datasets=["other","demo"]
"#,
    );
    s.child.kill().unwrap();
    s.child.wait().unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_breaktest-db"));
    cmd.env("R_DEMO", "d".repeat(48))
        .env("R_BOTH", "b".repeat(48));
    s.child = launch_mode(&s.root, &s.addr, cmd, true);
    for id in ["demo", "other"] {
        let path = format!("/datasets/{id}/status");
        s.post(
            &path,
            "d",
            false,
            b"{}",
            if id == "demo" { 200 } else { 403 },
        );
        s.post(&path, "b", false, b"{}", 200);
        s.post(&path, "r", false, b"{}", 403);
    }
    for op in [
        "flush",
        "append",
        "delete",
        "create",
        "upgrade",
        "status/extra",
        "../other/status",
    ] {
        s.post(&format!("/datasets/demo/{op}"), "d", false, b"{}", 403);
    }
    s.post(
        "/datasets/demo/query",
        "d",
        false,
        br#"{"table":"net","start":0,"end":10}"#,
        200,
    );
    s.post("/datasets/demo/tags", "d", false, b"{}", 200);
    s.post("/status", "d", false, b"{}", 403);
    s.post("/write?db=demo", "b", false, b"net bytes=42u 100", 403);
    let file = s.root.join("server.toml");
    s.write_config("");
    fs::write(
        &file,
        format!("readers=[]\n{}", fs::read_to_string(&file).unwrap()),
    )
    .unwrap();
    s.reboot();
    s.post("/datasets/demo/status", "r", false, b"{}", 403);
}
