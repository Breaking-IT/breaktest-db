//! Bounded HTTP transport for the live storage probe.
use super::*;
use std::os::fd::AsRawFd;

fn reply(socket: &mut TcpStream, code: u16, value: Value) {
    let body = serde_json::to_vec(&value).unwrap();
    let _ = write!(
        socket,
        "HTTP/1.1 {code} Result\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = socket.write_all(&body);
}
// Drain a bounded small request before rejecting an excess connection. Closing
// with unread request bytes can send TCP RST and truncate the HTTP error body.
fn reject_busy(socket: &mut TcpStream) {
    let _ = socket.set_read_timeout(Some(Duration::from_millis(10)));
    let deadline = Instant::now() + Duration::from_millis(50);
    let mut bytes = Vec::new();
    let mut buf = [0u8; 4096];
    while bytes.len() < WIRE + 8192 && Instant::now() < deadline {
        match socket.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => bytes.extend_from_slice(&buf[..n]),
            Err(_) => break,
        }
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..end]);
            let length = headers
                .lines()
                .filter_map(|l| l.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if length > WIRE || bytes.len() >= end + 4 + length {
                break;
            }
        }
    }
    reply(
        socket,
        503,
        json!({
"error":"connection admission budget"}),
    );
    let _ = socket.shutdown(std::net::Shutdown::Write);
}
fn connection(mut socket: TcpStream, state: Arc<Mutex<State>>) {
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let parsed = (|| -> Result<(String, HashMap<String, String>, Vec<u8>)> {
        let mut r = BufReader::new(&mut socket);
        let mut line = String::new();
        r.by_ref()
            .take(8193)
            .read_line(&mut line)
            .map_err(|_| "400 request")?;
        let words: Vec<_> = line.split_whitespace().collect();
        if words.len() != 3 || words[0] != "POST" {
            return Err("400 POST required".into());
        }
        let path = words[1].to_string();
        let mut headers = HashMap::new();
        let mut used = line.len();
        loop {
            line.clear();
            let n = r
                .by_ref()
                .take(8193)
                .read_line(&mut line)
                .map_err(|_| "400 header")?;
            used += n;
            if n == 0 || used > 8192 {
                return Err("400 headers".into());
            }
            if line == "\r\n" {
                break;
            }
            let (k, v) = line.split_once(':').ok_or("400 header")?;
            headers.insert(k.to_lowercase(), v.trim().to_string());
        }
        let n = headers
            .get("content-length")
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or("400 content length")?;
        if n > WIRE {
            return Err("413 wire budget".into());
        }
        let mut body = vec![0; n];
        r.read_exact(&mut body).map_err(|_| "400 body")?;
        Ok((path, headers, body))
    })();
    let result = match parsed {
        Err(e) => Err(e),
        Ok((path, h, body)) => {
            let mut s = state.lock().unwrap();
            let attempted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if path == "/batch" {
                    if s.halted {
                        return Err("503 halted".into());
                    }
                    if s.sealed {
                        return Err("409 sealed".into());
                    }
                    if h.get("x-incarnation") != Some(&s.inc) {
                        return Err("409 stale incarnation".into());
                    }
                    let n = |key: &str| {
                        h.get(key)
                            .and_then(|v| v.parse::<u64>().ok())
                            .ok_or_else(|| format!("400 {key}"))
                    };
                    s.accept(
                        n("x-source")? as usize,
                        n("x-epoch")?,
                        n("x-sequence")?,
                        &body,
                    )
                } else {
                    let v = serde_json::from_slice(&body).map_err(|_| "400 JSON".to_string())?;
                    s.control(&path, v)
                }
            }));
            match attempted {
                Ok(Ok(v)) => Ok(v),
                Ok(Err(e)) => {
                    if !e.starts_with("400")
                        && !e.starts_with("409")
                        && !e.starts_with("413")
                        && !e.starts_with("429")
                        && !e.starts_with("404")
                    {
                        s.halted = true;
                    }
                    Err(e)
                }
                Err(_) => {
                    s.halted = true;
                    Err("503 internal storage failure; no further acceptance".into())
                }
            }
        }
    };
    match result {
        Ok(v) => reply(&mut socket, 200, v),
        Err(e) => {
            let code = e.get(..3).and_then(|v| v.parse().ok()).unwrap_or(503);
            reply(
                &mut socket,
                code,
                json!({
"error":e}),
            );
        }
    }
}
pub(super) fn main(a: &[String]) {
    assert_eq!(
        a.len(),
        4,
        "live-serve DIRECTORY 127.0.0.1:PORT CONFIG_JSON"
    );
    assert!(
        a[2].starts_with("127.0.0.1:")
            || (std::env::var("BT_ISOLATED_BENCH").as_deref() == Ok("1")
                && a[2].starts_with("0.0.0.0:"))
    );
    let root = Path::new(&a[1]);
    fs::create_dir_all(root).unwrap();
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("writer.lock"))
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0,
        "writer already owns directory"
    );
    let config: Value = serde_json::from_slice(&fs::read(&a[3]).unwrap()).unwrap();
    let state = Arc::new(Mutex::new(State::restore(root, config).unwrap()));
    let timer = state.clone();
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(Duration::from_millis(25));
            let mut s = timer.lock().unwrap();
            if !matches!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| s.tick())),
                Ok(Ok(()))
            ) {
                s.halted = true;
            }
        }
    });
    let listener = TcpListener::bind(&a[2]).unwrap();
    println!("listening {}", listener.local_addr().unwrap());
    std::io::stdout().flush().unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    for socket in listener.incoming() {
        let mut socket = socket.unwrap();
        if active.fetch_add(1, Ordering::SeqCst) >= 8 {
            active.fetch_sub(1, Ordering::SeqCst);
            reject_busy(&mut socket);
            continue;
        }
        let state = state.clone();
        let active = active.clone();
        std::thread::spawn(move || {
            connection(socket, state);
            active.fetch_sub(1, Ordering::SeqCst);
        });
    }
    drop(lock);
}
