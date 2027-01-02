//! Small fixed-route HTTP/1.1 listener. Bound the number of open clients,
//! request size and output, and close every connection after one request.
use super::*;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Session {
    host: String,
    key: String,
    app: Arc<Studio>,
    opened: Mutex<Option<(String, Arc<Studio>)>>,
    picker: Mutex<()>,
}

pub(super) fn serve(app: Studio, port: u16) -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", port)).map_err(|e| format!("Studio: {e}"))?;
    let host = listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .to_string();
    let mut secret = [0; 32];
    getrandom::fill(&mut secret).map_err(|e| e.to_string())?;
    let key = hex::encode(secret);
    let session = Arc::new(Session {
        host,
        key,
        app: Arc::new(app),
        opened: Mutex::default(),
        picker: Mutex::default(),
    });
    // Workers inherit the signal mask. Waiting on the main thread lets the
    // CLI drop the temporary demo store on Ctrl-C without an idle poll loop.
    #[cfg(unix)]
    let stop = {
        use nix::sys::signal::{SigSet, Signal};
        let mut set = SigSet::empty();
        set.add(Signal::SIGINT);
        set.add(Signal::SIGTERM);
        set.thread_block().map_err(|e| e.to_string())?;
        set
    };
    println!(
        "BreakTest DB Studio · {}\nOpen this private link in your browser:\nhttp://{}/#{}\nPress Ctrl-C to stop Studio.",
        if session.app.writable {
            "create and import enabled"
        } else {
            "read only"
        },
        session.host,
        session.key
    );
    let listener = Arc::new(listener);
    for _ in 0..3 {
        let session = Arc::clone(&session);
        let listener = Arc::clone(&listener);
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(mut conn) = conn else {
                    break;
                };
                let _ = conn.set_read_timeout(Some(Duration::from_secs(8)));
                let _ = conn.set_write_timeout(Some(Duration::from_secs(30)));
                if let Err((status, msg)) = handle(&mut conn, &session) {
                    let _ = reply(
                        &mut conn,
                        status,
                        "application/json",
                        json!({"error":msg}).to_string().as_bytes(),
                    );
                }
            }
        });
    }
    #[cfg(unix)]
    return stop.wait().map(|_| ()).map_err(|e| e.to_string());
    #[cfg(not(unix))]
    loop {
        std::thread::park();
    }
}

fn reply(socket: &mut TcpStream, status: u16, kind: &str, body: &[u8]) -> std::io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status} Result\r\nContent-Type: {kind}; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'\r\n\r\n",
        body.len()
    );
    socket.write_all(header.as_bytes())?;
    socket.write_all(body)
}

type Failure = (u16, String);

// An interrupted upload must not turn a partial final record into a row.
struct Upload<R>(std::io::Take<R>);
impl<R: Read> Read for Upload<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read(buf)?;
        if n == 0 && !buf.is_empty() && self.0.limit() != 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        Ok(n)
    }
}

// Delay the headers until the first bytes so schema and access errors can
// still return JSON. A failure mid-stream leaves the chunked body incomplete.
struct Download<'a> {
    socket: &'a mut TcpStream,
    table: &'a str,
    started: bool,
}
impl Write for Download<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if !self.started {
            self.started = true;
            write!(
                self.socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/csv; charset=utf-8\r\nContent-Disposition: attachment; filename=\"{}.csv\"\r\nTransfer-Encoding: chunked\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n",
                self.table
            )?;
        }
        write!(self.socket, "{:x}\r\n", buf.len())?;
        self.socket.write_all(buf)?;
        self.socket.write_all(b"\r\n")?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.socket.flush()
    }
}

fn handle(socket: &mut TcpStream, session: &Session) -> std::result::Result<(), Failure> {
    let bad = || (400, "invalid Studio request".to_owned());
    let mut input = BufReader::new(&mut *socket);
    let mut buf = Vec::new();
    loop {
        let n = input
            .by_ref()
            .take((8192 - buf.len()) as u64)
            .read_until(b'\n', &mut buf)
            .map_err(|_| bad())?;
        if n == 0 || buf.len() >= 8192 {
            return Err(bad());
        }
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let mut headers = [httparse::EMPTY_HEADER; 48];
    let mut request = httparse::Request::new(&mut headers);
    if !request.parse(&buf).map_err(|_| bad())?.is_complete() {
        return Err(bad());
    }
    let header = |key: &str| -> std::result::Result<Option<&str>, Failure> {
        let mut found = request
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(key));
        let v = found
            .next()
            .map(|h| std::str::from_utf8(h.value))
            .transpose()
            .map_err(|_| bad())?;
        if found.next().is_some() {
            return Err(bad());
        }
        Ok(v)
    };
    if header("Host")? != Some(session.host.as_str()) || header("Transfer-Encoding")?.is_some() {
        return Err(bad());
    }
    let output;
    let (kind, bytes): (&str, &[u8]) = match (request.method, request.path) {
        (Some("GET"), Some("/")) => ("text/html", include_bytes!("index.html")),
        (Some("GET"), Some("/breaktest.svg")) => ("image/svg+xml", include_bytes!("breaktest.svg")),
        (Some("GET"), Some("/studio.css")) => ("text/css", include_bytes!("studio.css")),
        (Some("GET"), Some("/builder.mjs")) => ("text/javascript", include_bytes!("builder.mjs")),
        (Some("GET"), Some("/editor.mjs")) => ("text/javascript", include_bytes!("editor.mjs")),
        (Some("GET"), Some("/timestamps.mjs")) => {
            ("text/javascript", include_bytes!("timestamps.mjs"))
        }
        (Some("GET"), Some("/studio.js")) => ("text/javascript", include_bytes!("studio.js")),
        (Some("GET"), Some("/manage.mjs")) => ("text/javascript", include_bytes!("manage.mjs")),
        (Some("POST"), Some(path @ ("/api" | "/import" | "/export"))) => {
            if header("Origin")? != Some(format!("http://{}", session.host).as_str()) {
                return Err((403, "Open the private link printed by Studio.".into()));
            }
            let key = header("X-Studio-Session")?.unwrap_or_default();
            // Pin every request (including CSV streams) to its original client.
            let app = if key == session.key {
                session.app.clone()
            } else {
                session
                    .opened
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|(k, _)| k == key)
                    .map(|(_, a)| a.clone())
                    .ok_or((403, "Open the private link printed by Studio.".into()))?
            };
            if path != "/api" {
                let db = header("X-Database")?.ok_or_else(bad)?;
                app.database(db).map_err(|e| (400, e))?;
                let table = name(header("X-Table")?.ok_or_else(bad)?).map_err(|e| (400, e))?;
                if path == "/export" {
                    let mut stream = Download {
                        socket: input.into_inner(),
                        table,
                        started: false,
                    };
                    match super::super::transfer::export_to(&app.client, db, table, &mut stream) {
                        Ok(()) => {
                            let _ = stream.socket.write_all(b"0\r\n\r\n");
                        }
                        Err(e) if !stream.started => return Err((400, e)),
                        Err(_) => {}
                    }
                    return Ok(());
                }
                let len = header("Content-Length")?
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(bad)?;
                if let Err(e) = app.allow_write() {
                    // A close with unread request bytes can reset the socket
                    // before the browser receives the read-only error.
                    if len <= 65536 {
                        let _ = std::io::copy(&mut input.by_ref().take(len), &mut std::io::sink());
                    }
                    return Err((403, e));
                }
                let unit = header("X-Create-Unit")?;
                let mut upload = Upload(input.by_ref().take(len));
                let result = super::super::transfer::import_from(
                    &app.client,
                    db,
                    table,
                    &mut upload,
                    4096,
                    unit,
                );
                // Finish receiving the body before replying to a rejected file.
                if result.is_err() {
                    let _ = std::io::copy(&mut upload, &mut std::io::sink());
                }
                let imported = result.map_err(|e| (400, e))?;
                let _ = reply(
                    input.into_inner(),
                    200,
                    "application/json",
                    json!({"imported":imported}).to_string().as_bytes(),
                );
                return Ok(());
            }
            let len = header("Content-Length")?
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|v| *v <= 65536)
                .ok_or_else(bad)?;
            let mut data = vec![0; len];
            input.read_exact(&mut data).map_err(|_| bad())?;
            let payload: Request = serde_json::from_slice(&data).map_err(|_| bad())?;
            let desktop = matches!(session.app.client, Client::Local(_));
            let result = match payload.action.as_str() {
                "chooseFolder" if desktop => {
                    let _guard = session
                        .picker
                        .try_lock()
                        .map_err(|_| (400, "Folder picker already open.".into()))?;
                    connection::choose().map_err(|e| (400, e))?
                }
                "open" if desktop => {
                    let next = payload
                        .connection
                        .ok_or_else(bad)?
                        .open()
                        .map_err(|e| (400, e))?;
                    let mut random = [0; 32];
                    getrandom::fill(&mut random).map_err(|_| bad())?;
                    let key = hex::encode(random);
                    // Bound retained clients and invalidate old tabs instead of
                    // silently directing their SQL to another database.
                    *session.opened.lock().unwrap() = Some((key.clone(), Arc::new(next)));
                    json!({"session":key})
                }
                "catalog" | "catalogWithRuns" => {
                    let mut catalog = app.handle(payload).map_err(|e| (400, e))?;
                    catalog["desktop"] = json!(desktop);
                    catalog
                }
                _ => app.handle(payload).map_err(|e| (400, e))?,
            };
            output = serde_json::to_vec(&result).map_err(|_| bad())?;
            if output.len() > 16 << 20 {
                return Err((
                    413,
                    "Result exceeds 16 MiB. Narrow the query or add LIMIT.".into(),
                ));
            }
            ("application/json", &output)
        }
        _ => return Err((404, "unknown route".into())),
    };
    let _ = reply(input.into_inner(), 200, kind, bytes);
    Ok(())
}
