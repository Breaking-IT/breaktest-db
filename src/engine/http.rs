//! Shared HTTP transport. Backends are selected once at startup.
use super::*;
use database::{equal, scoped_token};
use std::{
    io::{self, BufRead, BufReader},
    net::{TcpListener, TcpStream},
    os::{fd::AsRawFd, unix::net::UnixStream},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
#[cfg(feature = "csv")]
mod csv_http;
mod influx_http;
#[cfg(feature = "influx-query")]
mod influx_query;
type Result<T> = std::result::Result<T, String>;
const RELAY_CHUNK: usize = 1 << 20;
pub(super) enum Body {
    Bytes(Vec<u8>),
    Stream {
        socket: UnixStream,
        length: u64,
        _reader: Arc<dyn Send + Sync>,
    },
}

// A TCP_NODELAY socket otherwise sends even small acknowledgements in
// separate header and body writes. Keep streamed results out of this path.
pub(super) fn write_response(out: &mut impl Write, header: &[u8], body: &[u8]) -> io::Result<()> {
    let mut parts = &mut [io::IoSlice::new(header), io::IoSlice::new(body)][..];
    while !parts.is_empty() {
        match out.write_vectored(parts) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => io::IoSlice::advance_slices(&mut parts, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

impl Body {
    pub(super) fn len(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::Stream { length, .. } => *length,
        }
    }

    pub(super) fn send(self, destination: &mut TcpStream) -> io::Result<()> {
        match self {
            Self::Bytes(bytes) => destination.write_all(&bytes),
            Self::Stream {
                socket,
                length,
                _reader,
            } => {
                // io::copy moves 8 KiB per syscall pair on macOS. Large
                // chart answers are megabytes, so relay in bigger chunks
                // reusing a per-thread buffer to avoid zero-filling 1 MiB per response.
                thread_local! {
                    static RELAY_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
                }
                let mut source = socket.take(length);
                let want = (256 * 1024).min(RELAY_CHUNK).min(length as usize);
                let sent = RELAY_BUF.with(|cell| -> io::Result<u64> {
                    let mut buf = cell.borrow_mut();
                    if buf.len() < want {
                        buf.resize(want, 0);
                    }
                    let chunk = &mut buf[..want];
                    let mut sent = 0u64;
                    loop {
                        let n = match source.read(chunk) {
                            Ok(0) => break,
                            Ok(n) => n,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(e) => return Err(e),
                        };
                        destination.write_all(&chunk[..n])?;
                        sent += n as u64;
                    }
                    Ok(sent)
                })?;
                if sent != length {
                    return Err(io::Error::other("incomplete reader response"));
                }
                Ok(())
            }
        }
    }
}

pub(super) trait Backend: Send + Sync + 'static {
    fn database(&self) -> &Database;
    fn response_body(
        &self,
        path: &str,
        headers: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<Body>;
    fn reserved_read(_path: &str) -> bool {
        false
    }
}
impl Backend for Database {
    fn database(&self) -> &Database {
        self
    }
    fn response_body(
        &self,
        path: &str,
        headers: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<Body> {
        let mut bytes = Vec::new();
        let value = self.dispatch_into(path, headers, body, Some(&mut bytes))?;
        if bytes.is_empty() {
            bytes = memory::encode(&value)?;
        }
        Ok(Body::Bytes(bytes))
    }
}
pub(super) fn accepts_gzip(header: &str) -> bool {
    header.split(',').any(|entry| {
        let mut parts = entry.trim().split(';');
        parts.next().unwrap().trim().eq_ignore_ascii_case("gzip")
            && parts.all(|parameter| {
                parameter.trim().split_once('=').is_some_and(|(k, v)| {
                    k.trim().eq_ignore_ascii_case("q")
                        && v.trim().parse::<f32>().is_ok_and(|q| q > 0. && q <= 1.)
                })
            })
    })
}

pub(super) fn gzip_if_smaller(bytes: &[u8]) -> Option<Vec<u8>> {
    if bytes.len() < 1024 {
        return None;
    }
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(bytes).ok()?;
    let encoded = encoder.finish().ok()?;
    (encoded.len() < bytes.len()).then_some(encoded)
}

pub(super) fn connection<B: Backend>(
    r: &mut BufReader<TcpStream>,
    service: &B,
    remaining: u32,
) -> bool {
    #[cfg(feature = "csv")]
    let mut csv_started = false;
    let mut keep_alive = false;
    let mut dataset_read = false;
    let mut influx = false;
    let mut gzip = false;
    #[cfg(feature = "influx-query")]
    let mut csv = false;
    let _ = r.get_mut().set_read_timeout(Some(Duration::from_secs(10)));
    let _ = r.get_mut().set_write_timeout(Some(Duration::from_secs(30)));
    let result = (|| -> Result<Body> {
        let mut line = String::new();
        r.by_ref()
            .take(8193)
            .read_line(&mut line)
            .map_err(|_| "400 request")?;
        let words: Vec<_> = line.split_whitespace().collect();
        let health = words.len() == 3 && words[0] == "GET" && words[1] == "/health";
        let ping = health
            || (words.len() == 3
                && matches!(words[0], "GET" | "HEAD")
                && influx_http::ping(words[1]));
        #[cfg(feature = "influx-query")]
        let query = words.len() == 3 && influx_query::route(words[0], words[1]);
        #[cfg(not(feature = "influx-query"))]
        let query = false;
        if words.len() != 3
            || (!ping
                && !query
                && words[0] != "POST"
                && !(words[0] == "GET" && words[1] == "/metrics"))
            || !["HTTP/1.1", "HTTP/1.0"].contains(&words[2])
        {
            return Err("400 POST required".into());
        }
        let path = words[1].to_string();
        #[cfg(feature = "influx-query")]
        let query_get = query && words[0] == "GET";
        let metrics_get = path == "/metrics" && words[0] == "GET";
        let http11 = words[2] == "HTTP/1.1";
        influx = path.starts_with("/api/v2/write?") || path.starts_with("/write?");
        let mut headers = HashMap::new();
        let mut size = line.len();
        loop {
            line.clear();
            let n = r
                .by_ref()
                .take(8193)
                .read_line(&mut line)
                .map_err(|_| "400 headers")?;
            size += n;
            if size > 8192 || n == 0 {
                return Err("400 headers budget".into());
            }
            if line == "\r\n" {
                break;
            }
            let (k, v) = line.split_once(':').ok_or("400 header")?;
            let k = k.to_lowercase();
            if k.trim() != k
                || (matches!(
                    k.as_str(),
                    "content-length" | "transfer-encoding" | "authorization" | "content-encoding"
                ) && headers.contains_key(&k))
                || (k == "transfer-encoding"
                    && !(influx && http11 && v.trim().eq_ignore_ascii_case("chunked")))
            {
                return Err("400 ambiguous body framing".into());
            }
            headers.insert(k, v.trim().into());
        }
        let chunked = headers.contains_key("transfer-encoding");
        if chunked && headers.contains_key("content-length") {
            return Err("400 ambiguous body framing".into());
        }
        if ping {
            // A liveness response only. Do not serve data or reuse this connection.
            if headers
                .get("content-length")
                .is_some_and(|n: &String| n != "0")
            {
                return Err("400 unexpected ping body".into());
            }
            let db = service.database();
            if db.readonly || !db.store().influx_enabled() {
                return Err("404 write endpoint disabled".into());
            }
            if operations::STOP.load(Ordering::SeqCst) {
                return Err("503 draining".into());
            }
            if health {
                return Ok(Body::Bytes(serde_json::to_vec(&json!({"name":"breaktest-db","status":"pass","version":env!("CARGO_PKG_VERSION")})).unwrap()));
            }
            influx = true;
            return Ok(Body::Bytes(Vec::new()));
        }
        #[cfg(feature = "influx-query")]
        if query_get {
            if headers.get("content-length").is_some_and(|s| s != "0") {
                return Err("400 unexpected query body".into());
            }
            headers.insert("content-length".into(), "0".into());
        }
        if metrics_get && headers.get("content-length").is_some_and(|s| s != "0") {
            return Err("400 unexpected metrics body".into());
        }
        let len = if metrics_get || chunked {
            0
        } else {
            headers
                .get("content-length")
                .and_then(|n: &String| n.parse::<usize>().ok())
                .ok_or("400 content length")?
        };
        // Bodies are read before authorization: never size an allocation from
        // an unchecked client header. Producers split work into many batches.
        let limit = service
            .database()
            .datasets
            .get()
            .map_or(MAX_REQUEST_BYTES, |s| s.read().unwrap().write_limit());
        if influx && len > limit {
            return Err("413 write budget".into());
        }
        #[cfg(feature = "influx-query")]
        if query && len > 65536 {
            return Err("413 query budget".into());
        }
        #[cfg(feature = "sql")]
        if (path == "/sql" || path.ends_with("/sql")) && len > 65536 {
            return Err("413 SQL query budget".into());
        }
        if len > MAX_REQUEST_BYTES {
            return Err("413 body budget".into());
        }
        if let Err(error) = crate::engine::memory::admit(&path) {
            let _ = r
                .get_mut()
                .set_read_timeout(Some(Duration::from_millis(100)));
            let _ = std::io::copy(&mut r.by_ref().take(len as u64), &mut std::io::sink());
            return Err(error);
        }
        let body = if chunked {
            influx_http::chunks(r, limit)?
        } else {
            let mut body = vec![0; len];
            r.read_exact(&mut body).map_err(|_| "400 body")?;
            body
        };
        keep_alive = http11
            && remaining > 1
            && !headers.get("connection").is_some_and(|v: &String| {
                v.split(',').any(|x| x.trim().eq_ignore_ascii_case("close"))
            });
        if influx {
            if service.database().readonly {
                return Err("403 read-only".into());
            }
            let store = service.database().store();
            let (path, supplied) = influx_http::write_credentials(
                &path,
                headers.get("authorization").map(String::as_str),
                store.query_password(),
            )?;
            // The managed daemon can load its admin token from a private file.
            if equal(&service.database().admin, &supplied) {
                return Err("403 write token required".into());
            }
            let encoding = headers
                .get("content-encoding")
                .map(String::as_str)
                .unwrap_or("");
            store.influx_write(&service.database().root, &path, encoding, &body, |token| {
                match token {
                    Some(key) => key.len() >= 32 && equal(key, &supplied),
                    None => scoped_token("BREAKTEST_DB_INFLUX_TOKEN", &supplied),
                }
            })?;
            return Ok(Body::Bytes(Vec::new()));
        }
        #[cfg(feature = "influx-query")]
        if query {
            csv = path.starts_with("/api/v2/query");
            return influx_query::respond(service.database(), &path, &headers, &body, csv)
                .map(Body::Bytes);
        }
        dataset_read = path.starts_with("/datasets/")
            && (path.ends_with("/query")
                || path.ends_with("/aggregate")
                || path.ends_with("/tags"));
        gzip = dataset_read
            && headers
                .get("accept-encoding")
                .is_some_and(|v| accepts_gzip(v));
        let body = if path.starts_with("/datasets/")
            && path.ends_with("/append")
            && let Some(encoding) = headers.get("content-encoding")
            && !encoding.eq_ignore_ascii_case("identity")
        {
            if !service.database().authorize(&headers)?.1 {
                return Err("403 admin required".into());
            }
            if !encoding.eq_ignore_ascii_case("gzip") {
                return Err("415 unsupported encoding".into());
            }
            let mut decoded = Vec::new();
            flate2::read::MultiGzDecoder::new(body.as_slice())
                .take(MAX_REQUEST_BYTES as u64 + 1)
                .read_to_end(&mut decoded)
                .map_err(|_| "400 invalid gzip")?;
            if decoded.len() > MAX_REQUEST_BYTES {
                return Err("413 expanded batch too large".into());
            }
            decoded
        } else {
            body
        };
        #[cfg(feature = "csv")]
        if path.starts_with("/datasets/") && path.ends_with("/export") {
            csv_http::export(
                service.database(),
                &path,
                &headers,
                &body,
                r.get_mut(),
                &mut csv_started,
            )?;
            return Ok(Body::Bytes(Vec::new()));
        }
        service.response_body(&path, &headers, &body)
    })();
    #[cfg(feature = "csv")]
    if csv_started {
        operations::response(if result.is_ok() { 200 } else { 503 });
        return false;
    }
    let (code, mut bytes) = match result {
        Ok(v) => (if influx {204} else {200}, v),
        Err(e) => (
            e.get(..3).and_then(|c| c.parse().ok()).unwrap_or(503),
            Body::Bytes(serde_json::to_vec(&if influx{
                json!({"code":if e.starts_with('5'){"internal error"}else{"invalid"},"message":e})
            }else{json!({"error":e})}).unwrap()),
        ),
    };
    operations::response(code);
    // Protocol errors close the connection; a complete application response can be reused.
    if code == 204 {
        return write!(
            r.get_mut(),
            "HTTP/1.1 204 No Content\r\nConnection: {}\r\n\r\n",
            if keep_alive { "keep-alive" } else { "close" }
        )
        .is_ok()
            && keep_alive;
    }
    keep_alive &= code == 200;
    let mut encoding = "";
    if code == 200
        && gzip
        && let Body::Bytes(raw) = &bytes
        && let Some(encoded) = gzip_if_smaller(raw)
    {
        bytes = Body::Bytes(encoded);
        encoding = "Content-Encoding: gzip\r\n";
    }
    let vary = if dataset_read {
        "Vary: Accept-Encoding\r\n"
    } else {
        ""
    };
    let socket = r.get_mut();
    // Format once. Writing each format fragment to TCP separately adds syscalls
    // and can split a small response across several packets.
    let header = format!(
        "HTTP/1.1 {code} Result\r\n{vary}{encoding}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: {}\r\n\r\n",
        bytes.len(),
        if keep_alive { "keep-alive" } else { "close" }
    );
    #[cfg(feature = "influx-query")]
    let header = if csv && code == 200 {
        header.replacen("application/json", "text/csv; charset=utf-8", 1)
    } else {
        header
    };
    let sent = match bytes {
        Body::Bytes(body) => write_response(socket, header.as_bytes(), &body),
        stream => socket
            .write_all(header.as_bytes())
            .and_then(|_| stream.send(socket)),
    };
    if code == 413 && sent.is_ok() {
        // Send FIN before closing. On Linux, closing with queued request bytes
        // can reset the connection and discard the client's 413 response.
        // Never block on an absent body or drain an unbounded upload.
        let _ = socket.shutdown(std::net::Shutdown::Write);
        if socket.set_nonblocking(true).is_ok() {
            let _ = std::io::copy(&mut socket.take(64 * 1024), &mut std::io::sink());
        }
    }
    keep_alive && sent.is_ok()
}

// Only a complete loopback health request may use the reserved worker. It
// still passes normal authentication. Ingestion cannot consume this worker.
fn local_health_ready(reader: &BufReader<TcpStream>, loopback: bool) -> bool {
    if !loopback {
        return false;
    }
    let mut bytes = [0u8; 4096];
    let data = if !reader.buffer().is_empty() {
        reader.buffer()
    } else {
        let n = unsafe {
            libc::recv(
                reader.get_ref().as_raw_fd(),
                bytes.as_mut_ptr() as *mut libc::c_void,
                bytes.len(),
                libc::MSG_PEEK | libc::MSG_DONTWAIT,
            )
        };
        if n <= 0 {
            return false;
        }
        &bytes[..n as usize]
    };
    data.starts_with(b"POST /health HTTP/1.1\r\n")
        && data
            .windows(4)
            .position(|b| b == b"\r\n\r\n")
            .is_some_and(|p| data.len() >= p + 6)
}

// Producer requests may all be waiting on the same writer gate. Reserve a
// bounded four workers for authenticated reads so readers can reach Run's lock
// fairness policy. This is admission only; dispatch still checks authorization.
pub(super) fn reserved_read_headers<B: Backend>(data: &[u8], admin: &str) -> bool {
    let Some(end) = data.windows(4).position(|b| b == b"\r\n\r\n") else {
        return false;
    };
    let Ok(text) = std::str::from_utf8(&data[..end]) else {
        return false;
    };
    let mut lines = text.split("\r\n");
    let parts = lines
        .next()
        .unwrap_or("")
        .split_whitespace()
        .collect::<Vec<_>>();
    if parts.len() != 3 || parts[0] != "POST" || !["HTTP/1.1", "HTTP/1.0"].contains(&parts[2]) {
        return false;
    }
    if !B::reserved_read(parts[1]) {
        return false;
    }
    let mut auth = None;
    for line in lines {
        let Some((key, value)) = line.split_once(':') else {
            return false;
        };
        if key.eq_ignore_ascii_case("authorization") {
            if auth.is_some() {
                return false;
            }
            auth = Some(value.trim());
        }
    }
    auth.and_then(|v| v.strip_prefix("Bearer ")) == Some(admin)
}
fn reserved_read_ready<B: Backend>(reader: &BufReader<TcpStream>, admin: &str) -> bool {
    let mut bytes = [0u8; 8192];
    let buffered = reader.buffer().len().min(bytes.len());
    bytes[..buffered].copy_from_slice(&reader.buffer()[..buffered]);
    let n = unsafe {
        libc::recv(
            reader.get_ref().as_raw_fd(),
            bytes[buffered..].as_mut_ptr() as *mut libc::c_void,
            bytes.len() - buffered,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    reserved_read_headers::<B>(&bytes[..buffered + n.max(0) as usize], admin)
}

// Keep a small number of hot workers for steady traffic. A zero-capacity
// handoff can only succeed when a worker is waiting. Never enqueue behind
// a slow upload, or change the independent read and health admission limits.
#[derive(Default)]
pub(super) struct Workers(Vec<std::sync::mpsc::SyncSender<Box<dyn FnOnce() + Send>>>);

impl Workers {
    pub(super) fn dispatch(&mut self, work: impl FnOnce() + Send + 'static) {
        let mut job: Box<dyn FnOnce() + Send> = Box::new(work);
        for worker in &self.0 {
            match worker.try_send(job) {
                Ok(()) => return,
                Err(
                    std::sync::mpsc::TrySendError::Full(work)
                    | std::sync::mpsc::TrySendError::Disconnected(work),
                ) => job = work,
            }
        }
        if self.0.len() < 4 {
            let (send, receive) = std::sync::mpsc::sync_channel::<Box<dyn FnOnce() + Send>>(0);
            self.0.push(send);
            std::thread::spawn(move || {
                job();
                for next in receive {
                    next();
                }
            });
        } else {
            std::thread::spawn(job);
        }
    }
}

// Idle sockets occupy neither a request slot nor a worker thread. A wake socket
// makes completed responses immediately eligible for reuse without a polling delay.
pub(super) fn serve<B: Backend>(
    listener: TcpListener,
    service: Arc<B>,
    timeout: Duration,
) -> Duration {
    use std::os::unix::net::UnixStream;
    let (mut wake_read, wake_write) = UnixStream::pair().unwrap();
    wake_read.set_nonblocking(true).unwrap();
    wake_write.set_nonblocking(true).unwrap();
    let wake_write = Arc::new(wake_write);
    listener.set_nonblocking(true).unwrap();
    let (returned_tx, returned_rx) = std::sync::mpsc::channel();
    let mut idle: std::collections::VecDeque<(BufReader<TcpStream>, Instant, u32, bool)> =
        Default::default();
    // Bound connection buffers independently of generator count. Reserve 16 KiB
    // per connection (8 KiB reader plus bookkeeping); kernel socket buffers are
    // additional. At capacity leave new connections in the listen backlog rather
    // than accepting and silently resetting them, or dropping reusable sockets.
    let connection_budget = std::env::var("BREAKTEST_DB_CONNECTION_BUFFER_BYTES")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(64 * 1024 * 1024);
    let connection_slots = service
        .database()
        .datasets
        .get()
        .and_then(|store| store.read().unwrap().max_connections())
        .unwrap_or_else(|| (connection_budget / (16 * 1024)).max(37));
    // accept() failing for another reason (EMFILE/ENFILE) leaves the listener
    // readable; pause it briefly instead of spinning on poll.
    let mut accept_paused_until: Option<Instant> = None;
    let active = &operations::ACTIVE;
    let health_active = Arc::new(AtomicUsize::new(0));
    let read_active = Arc::new(AtomicUsize::new(0));
    let normal_active = Arc::new(AtomicUsize::new(0));
    let mut workers = Workers::default();
    let mut draining = None;
    loop {
        if operations::STOP.load(Ordering::SeqCst) {
            let since = *draining.get_or_insert_with(Instant::now);
            idle.clear();
            if active.load(Ordering::SeqCst) == 0 {
                return timeout.saturating_sub(since.elapsed());
            }
            if since.elapsed() >= timeout {
                eprintln!("storage_shutdown_failed: active requests exceeded deadline");
                std::process::exit(1);
            }
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        idle.extend(returned_rx.try_iter());
        idle.retain(|(reader, since, _, _)| {
            if since.elapsed() < Duration::from_secs(5) || !reader.buffer().is_empty() {
                return true;
            }
            // A queued request is not an idle keep-alive connection. Inspect
            // without blocking even while every request worker is occupied.
            let mut byte = 0u8;
            unsafe {
                libc::recv(
                    reader.get_ref().as_raw_fd(),
                    &mut byte as *mut u8 as *mut libc::c_void,
                    1,
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                ) > 0
            }
        });
        if accept_paused_until.is_some_and(|t| Instant::now() >= t) {
            accept_paused_until = None;
        }
        // The quantum dispatches existing work between accept batches so a
        // connection flood cannot starve readers.
        for _ in 0..256 {
            if accept_paused_until.is_some()
                || idle.len() + active.load(Ordering::SeqCst) >= connection_slots
            {
                break;
            }
            let (socket, peer) = match listener.accept() {
                Ok(accepted) => accepted,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => {
                    accept_paused_until = Some(Instant::now() + Duration::from_millis(100));
                    break;
                }
            };
            {
                // BSD/macOS can inherit the listener's O_NONBLOCK flag. Request
                // workers use blocking read_exact/write_all with timeouts.
                if socket.set_nonblocking(false).is_err() {
                    continue;
                }
                let _ = socket.set_nodelay(true);
                idle.push_back((
                    BufReader::new(socket),
                    Instant::now(),
                    0,
                    peer.ip().is_loopback(),
                ));
            }
        }
        let accepting = accept_paused_until.is_none()
            && idle.len() + active.load(Ordering::SeqCst) < connection_slots;
        let mut polls = vec![
            libc::pollfd {
                fd: listener.as_raw_fd(),
                events: if accepting { libc::POLLIN } else { 0 },
                revents: 0,
            },
            libc::pollfd {
                fd: wake_read.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let normal_available = || normal_active.load(Ordering::SeqCst) < 32;
        let eligible = |r: &BufReader<TcpStream>, local: bool| {
            if local_health_ready(r, local) {
                health_active.load(Ordering::SeqCst) < 1
            } else {
                normal_available()
                    || (read_active.load(Ordering::SeqCst) < 4
                        && reserved_read_ready::<B>(r, &service.database().admin))
            }
        };
        polls.extend(idle.iter().map(|(r, _, _, local)| libc::pollfd {
            fd: r.get_ref().as_raw_fd(),
            events: if eligible(r, *local) { libc::POLLIN } else { 0 },
            revents: 0,
        }));
        let timeout = if idle
            .iter()
            .any(|(r, _, _, local)| !r.buffer().is_empty() && eligible(r, *local))
        {
            0
        } else {
            100
        };
        unsafe {
            libc::poll(polls.as_mut_ptr(), polls.len() as libc::nfds_t, timeout);
        }
        let mut drain = [0u8; 128];
        while wake_read.read(&mut drain).is_ok_and(|n| n > 0) {}
        // FIFO: freshly returned producer sockets cannot jump ahead of queued
        // monitoring/query requests. The poll indexes describe this exact batch.
        for i in 0..idle.len() {
            let item = idle.pop_front().unwrap();
            if (polls[i + 2].revents == 0 && item.0.buffer().is_empty())
                || !eligible(&item.0, item.3)
            {
                idle.push_back(item);
                continue;
            }
            let (mut reader, _, count, local) = item;
            if reader.buffer().is_empty() {
                let mut byte = [0];
                if reader.get_ref().peek(&mut byte).is_ok_and(|n| n == 0) {
                    continue;
                }
            }
            let health = local_health_ready(&reader, local);
            let reserved_read = !health && !normal_available();
            if reserved_read {
                read_active.fetch_add(1, Ordering::SeqCst);
            }
            if !health && !reserved_read {
                normal_active.fetch_add(1, Ordering::SeqCst);
            }
            if health {
                health_active.fetch_add(1, Ordering::SeqCst);
            }
            active.fetch_add(1, Ordering::SeqCst);
            let health_active = health_active.clone();
            let read_active = read_active.clone();
            let normal_active = normal_active.clone();
            let service = service.clone();
            let done = returned_tx.clone();
            let wake = wake_write.clone();
            workers.dispatch(move || {
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    connection(&mut reader, service.as_ref(), 100 - count)
                }))
                .unwrap_or(false)
                {
                    let _ = done.send((reader, Instant::now(), count + 1, local));
                }
                if !health && !reserved_read {
                    normal_active.fetch_sub(1, Ordering::SeqCst);
                }
                if reserved_read {
                    read_active.fetch_sub(1, Ordering::SeqCst);
                }
                active.fetch_sub(1, Ordering::SeqCst);
                if health {
                    health_active.fetch_sub(1, Ordering::SeqCst);
                }
                let mut notification = &*wake;
                let _ = notification.write(&[1]);
            });
        }
    }
}

pub(super) fn open(a: &[String]) -> (Database, TcpListener, Option<u64>) {
    let datasets = std::sync::OnceLock::new();
    let (root, address, shutdown) = match a {
        [_, flag, path] if flag == "--config" => {
            let (server, store) =
                crate::engine::datasets::Store::configured(path).unwrap_or_else(|e| {
                    eprintln!("BreakTest DB configuration error: {e}");
                    std::process::exit(2)
                });
            if let Some(bytes) = server.memory_limit {
                crate::engine::memory::SERVER_BUDGET
                    .set(bytes)
                    .expect("one server per process");
            }
            datasets.get_or_init(|| std::sync::RwLock::new(store));
            (
                server.data_dir,
                server.listen,
                server.shutdown_timeout_seconds,
            )
        }
        [_, root, address] if root != "--config" => (PathBuf::from(root), address.clone(), None),
        _ => {
            eprintln!("Usage: breaktest-db serve ROOT ADDRESS | serve --config FILE");
            std::process::exit(2)
        }
    };
    fs::create_dir_all(&root).unwrap();
    let token = std::env::var("BREAKTEST_DB_ADMIN_TOKEN").expect("admin token required");
    assert!(token.len() >= 32);
    let listener = TcpListener::bind(&address).unwrap();
    (
        Database {
            root,
            admin: token,
            datasets,
            readonly: std::env::var("BREAKTEST_DB_ROLE").is_ok_and(|r| r == "main"),
        },
        listener,
        shutdown,
    )
}
pub(super) fn generic(args: &[String]) {
    let (db, listener, shutdown) = open(args);
    run_server(db, listener, shutdown, |_| {});
}

#[cfg(all(feature = "generic", not(feature = "breaktest")))]
type Service = Database;
#[cfg(all(feature = "generic", not(feature = "breaktest")))]
#[path = "live/service/daemon.rs"]
mod daemon;
#[cfg(all(feature = "generic", not(feature = "breaktest")))]
pub(crate) use daemon::btdb;

fn run_server(
    db: Database,
    listener: TcpListener,
    shutdown: Option<u64>,
    started: impl FnOnce(&Arc<Database>),
) {
    operations::install();
    run(listener, Arc::new(db), shutdown, started, |db| {
        if let Some(datasets) = db.datasets.get() {
            datasets.read().unwrap().close()?;
        }
        Ok(String::new())
    });
}

pub(super) fn run<B: Backend>(
    listener: TcpListener,
    service: Arc<B>,
    shutdown: Option<u64>,
    started: impl FnOnce(&Arc<B>),
    close: impl FnOnce(&B) -> Result<String> + Send + 'static,
) {
    let timeout = Duration::from_secs(
        shutdown
            .or_else(|| {
                std::env::var("BT_SHUTDOWN_TIMEOUT_SECONDS")
                    .ok()?
                    .parse()
                    .ok()
            })
            .unwrap_or(30)
            .clamp(1, 300),
    );
    started(&service);
    let remaining = serve(listener, service.clone(), timeout);
    let (done, wait) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| close(&service)))
            .unwrap_or_else(|_| Err("checkpoint failed".into()));
        let _ = done.send(result);
    });
    match wait.recv_timeout(remaining) {
        Ok(Ok(details)) => eprintln!("storage_shutdown_complete{details}"),
        other => {
            eprintln!("storage_shutdown_failed: {other:?}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod response_tests {
    use super::*;

    #[derive(Default)]
    struct ShortWriter {
        bytes: Vec<u8>,
        limit: usize,
        calls: usize,
    }

    impl Write for ShortWriter {
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }

        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.write_vectored(&[io::IoSlice::new(buf)])
        }

        fn write_vectored(&mut self, parts: &[io::IoSlice<'_>]) -> io::Result<usize> {
            self.calls += 1;
            if self.calls == 1 {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let start = self.bytes.len();
            self.bytes
                .extend(parts.iter().flat_map(|p| p.iter()).take(self.limit));
            Ok(self.bytes.len() - start)
        }
    }

    #[test]
    fn response_retries_short_writes_across_the_header_boundary() {
        for limit in [1, 5, 6, 7, 64] {
            for body in [b"body".as_slice(), b""] {
                let mut out = ShortWriter {
                    limit,
                    ..Default::default()
                };
                write_response(&mut out, b"header", body).unwrap();
                assert_eq!(out.bytes, [b"header".as_slice(), body].concat());
                assert_eq!(out.calls, 1 + out.bytes.len().div_ceil(limit));
            }
        }
        let err = write_response(&mut ShortWriter::default(), b"header", b"body").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }
}
