//! A published run owns one disposable reader. The private socket accepts
//! concurrent requests; only the first restore of *that run* takes its open gate.
use super::*;
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Child, Command, Stdio};

const IDLE: Duration = Duration::from_secs(60);
#[cfg(feature = "run-sql")]
pub(super) const OPS: [&str; 5] = ["query", "verify", "snapshot", "bundle", "sql"];
#[cfg(not(feature = "run-sql"))]
pub(super) const OPS: [&str; 4] = ["query", "verify", "snapshot", "bundle"];

struct SocketDirectory(PathBuf);

impl SocketDirectory {
    fn create() -> io::Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        loop {
            let path = PathBuf::from(format!(
                "/tmp/bt-reader-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
    }

    fn socket(&self) -> PathBuf {
        self.0.join("socket")
    }
}

impl Drop for SocketDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.socket());
        let _ = fs::remove_dir(&self.0);
    }
}

const RELAY_CHUNK: usize = 1 << 20;

/// Platform defaults for local stream sockets can be as small as 8 KiB
/// (macOS), which turns a multi-megabyte answer into thousands of
/// blocking handoffs between the reader and the supervisor.
fn widen(socket: &UnixStream, option: libc::c_int) {
    use std::os::fd::AsRawFd;
    let size: libc::c_int = RELAY_CHUNK as libc::c_int;
    unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            option,
            (&size as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

pub(super) struct Reader {
    identity: (u64, u64),
    directory: SocketDirectory,
    child: Mutex<Child>,
    last_used: Mutex<Instant>,
    io_timeout: Option<Duration>,
}

pub(super) use crate::engine::http::Body;

impl Reader {
    fn start(root: &Path, id: &str, identity: (u64, u64)) -> io::Result<Self> {
        let directory = SocketDirectory::create()?;
        let listener = UnixListener::bind(directory.socket())?;
        // Connections can queue as soon as spawn returns, without waiting
        // for the process to initialize or opening the bundle under a pool lock.
        let child = Command::new(std::env::current_exe()?)
            .arg("sealed-reader")
            .arg(root)
            .arg(id)
            .arg(std::process::id().to_string())
            .arg(&directory.0)
            .stdin(Stdio::from(OwnedFd::from(listener)))
            .env_remove("BREAKTEST_DB_ADMIN_TOKEN")
            .spawn()?;
        Ok(Self {
            identity,
            directory,
            child: Mutex::new(child),
            last_used: Mutex::new(Instant::now()),
            // Long analytical queries historically have no deadline. Operators
            // can choose an IPC inactivity bound below their HTTP client timeout.
            io_timeout: std::env::var("BT_SEALED_READER_TIMEOUT_SECONDS")
                .ok()
                .and_then(|v| v.parse::<u32>().ok())
                .filter(|&n| n > 0)
                .map(|n| Duration::from_secs(u64::from(n))),
        })
    }

    fn request(self: &Arc<Self>, op: &str, body: &[u8]) -> io::Result<Result<Body>> {
        let mut socket = UnixStream::connect(self.directory.socket())?;
        if let Some(timeout) = self.io_timeout {
            socket.set_write_timeout(Some(timeout))?;
            socket.set_read_timeout(Some(timeout))?;
        }
        widen(&socket, libc::SO_RCVBUF);
        let opcode = OPS
            .iter()
            .position(|name| *name == op)
            .expect("reader operation") as u8;
        // The child must not wait for EOF while we wait for its response.
        // Both endpoints are spawned from this executable.
        if body.len() > full::FULL_WIRE {
            return Ok(Err("413 body budget".into()));
        }
        let mut frame = [opcode; 5];
        frame[1..].copy_from_slice(&(body.len() as u32).to_be_bytes());
        crate::engine::http::write_response(&mut socket, &frame, body)?;
        let mut header = [0; 9];
        socket.read_exact(&mut header)?;
        let length = u64::from_be_bytes(header[1..].try_into().unwrap());
        if header[0] == 0 && length > 256 * 1024 {
            return Ok(Ok(Body::Stream {
                socket,
                length,
                _reader: self.clone(),
            }));
        }
        let mut bytes = Vec::with_capacity(length.min(256 * 1024) as usize);
        socket.take(length).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != length {
            return Err(io::Error::other("incomplete reader response"));
        }
        Ok(if header[0] == 0 {
            Ok(Body::Bytes(bytes))
        } else {
            Err(String::from_utf8_lossy(&bytes).into_owned())
        })
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let child = self.child.get_mut().unwrap();
        let _ = child.kill();
        let _ = child.wait();
    }
}

#[derive(Default)]
pub(super) struct Pool(Mutex<HashMap<String, Arc<Reader>>>);

impl Pool {
    pub(super) fn read(
        &self,
        root: &Path,
        id: &str,
        identity: (u64, u64),
        op: &str,
        body: &[u8],
    ) -> Result<Body> {
        let unavailable = |e: io::Error| format!("503 sealed reader unavailable: {e}");
        let mut readers = self.0.lock().unwrap();
        let stale = match readers.get(id) {
            Some(reader) => {
                reader.identity != identity
                    || reader
                        .child
                        .lock()
                        .unwrap()
                        .try_wait()
                        .map_err(unavailable)?
                        .is_some()
            }
            None => false,
        };
        let retired = if stale { readers.remove(id) } else { None };
        let reader = match readers.entry(id.to_owned()) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
            std::collections::hash_map::Entry::Vacant(entry) => entry
                .insert(Arc::new(
                    Reader::start(root, id, identity).map_err(unavailable)?,
                ))
                .clone(),
        };
        // Leave HTTP workers for writers and other runs, even if this child stalls.
        // The map and this call each own one reference.
        if Arc::strong_count(&reader) - 1 > 24 {
            return Err("429 too many concurrent reads for this run".into());
        }
        drop(readers);
        drop(retired);
        let result = reader.request(op, body);
        *reader.last_used.lock().unwrap() = Instant::now();
        if result.as_ref().is_err_and(|e| {
            matches!(
                e.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            )
        }) {
            // Unpublish only this reader. Other active queries retain their
            // Arc until they finish. Never reap a replacement or wait for
            // child exit while holding the pool lock.
            let mut readers = self.0.lock().unwrap();
            if readers.get(id).is_some_and(|r| Arc::ptr_eq(r, &reader)) {
                readers.remove(id);
            }
            drop(readers);
            eprintln!("sealed_reader_timeout run={id} operation={op}");
            return Err("503 sealed reader timed out".into());
        }
        result.map_err(unavailable)?
    }

    pub(super) fn status(&self) -> Vec<Value> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(id, reader)| {
                json!({"run_id":id, "pid":reader.child.lock().unwrap().id(),
                   "active_requests":Arc::strong_count(reader)-1})
            })
            .collect()
    }

    pub(super) fn reap_idle(&self) {
        let mut readers = self.0.lock().unwrap();
        let idle = readers
            .extract_if(|_, reader| {
                Arc::strong_count(reader) == 1
                    && (reader.last_used.lock().unwrap().elapsed() >= IDLE
                        || reader
                            .child
                            .lock()
                            .unwrap()
                            .try_wait()
                            .ok()
                            .flatten()
                            .is_some())
            })
            .collect::<Vec<_>>();
        drop(readers);
        drop(idle);
    }
}

pub(super) fn serve(args: &[String]) -> io::Result<()> {
    let [_, root, id, parent, directory] = args else {
        return Err(io::Error::other("reader arguments"));
    };
    let parent: libc::pid_t = parent.parse().map_err(io::Error::other)?;
    let directory = PathBuf::from(directory);
    #[cfg(target_os = "linux")]
    let _ = fs::write("/proc/self/oom_score_adj", "500");
    std::thread::spawn(move || {
        loop {
            // Also release the socket after an unclean supervisor exit.
            if unsafe { libc::getppid() } != parent {
                drop(SocketDirectory(directory));
                std::process::exit(0);
            }
            #[cfg(target_os = "linux")]
            if crate::engine::memory::rss() > crate::engine::memory::limit() {
                eprintln!("sealed reader exceeded measured RSS budget");
                std::process::exit(1);
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    });
    let listener = UnixListener::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    let service = Arc::new(Service {
        db: Database::open(Path::new(root), "internal".into(), true).map_err(io::Error::other)?,
        readers: None,
        runs: Default::default(),
        open_gates: Default::default(),
        sealed_answers: Default::default(),
    });
    // Each run already has an isolated reader process. Reuse its idle
    // threads across chart windows. Zero-capacity handoff keeps a slow
    // response from blocking a new request on a busy worker.
    let mut workers = crate::engine::http::Workers::default();
    for socket in listener.incoming() {
        let socket = socket?;
        widen(&socket, libc::SO_SNDBUF);
        let service = service.clone();
        let id = id.clone();
        workers.dispatch(move || {
            // A disconnected supervisor only invalidates this socket.
            let _ = respond(socket, &service, &id);
        });
    }
    Ok(())
}

fn read_request(socket: &mut impl Read) -> io::Result<(&'static str, Vec<u8>)> {
    let mut frame = [0; 5];
    socket.read_exact(&mut frame)?;
    let op = *OPS
        .get(frame[0] as usize)
        .ok_or_else(|| io::Error::other("reader opcode"))?;
    let length = u32::from_be_bytes(frame[1..].try_into().unwrap()) as usize;
    if length > full::FULL_WIRE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "reader body budget",
        ));
    }
    let mut body = vec![0; length];
    socket.read_exact(&mut body)?;
    Ok((op, body))
}

fn respond(mut socket: UnixStream, service: &Service, id: &str) -> io::Result<()> {
    let (op, body) = read_request(&mut socket)?;
    let mut wire = Vec::new();
    let result = if body.len() > full::FULL_WIRE {
        Err("413 body budget".into())
    } else {
        let headers = HashMap::from([("authorization".into(), "Bearer internal".into())]);
        service.dispatch_into(
            &format!("/runs/{id}/{op}"),
            &headers,
            &body,
            Some(&mut wire),
        )
    };
    let (flag, bytes) = match result {
        Ok(_) if !wire.is_empty() => (0, wire),
        Ok(value) => (0, serde_json::to_vec(&value)?),
        Err(message) => (1, message.into_bytes()),
    };
    let mut header = [flag; 9];
    header[1..].copy_from_slice(&(bytes.len() as u64).to_be_bytes());
    socket.write_all(&header)?;
    socket.write_all(&bytes)
}

#[cfg(test)]
#[test]
fn request_finishes_without_peer_shutdown() {
    let (mut client, mut reader) = UnixStream::pair().unwrap();
    reader
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    // Keep the write side open and leave the following frame untouched.
    client
        .write_all(&[0, 0, 0, 0, 2, b'{', b'}', 1, 0, 0, 0, 0])
        .unwrap();
    assert_eq!(
        read_request(&mut reader).unwrap(),
        ("query", b"{}".to_vec())
    );
    assert_eq!(read_request(&mut reader).unwrap(), ("verify", vec![]));
    for bad in [[255, 0, 0, 0, 0], [0, 255, 255, 255, 255], [0, 0, 0, 0, 1]] {
        assert!(read_request(&mut bad.as_slice()).is_err());
    }
}
