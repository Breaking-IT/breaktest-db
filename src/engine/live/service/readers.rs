//! A published run owns one disposable reader. The private socket accepts
//! concurrent requests; only the first restore of *that run* takes its open gate.
use super::*;
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Child, Command, Stdio};

const IDLE: Duration = Duration::from_secs(60);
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
}

pub(super) enum Body {
    Bytes(Vec<u8>),
    Stream {
        socket: UnixStream,
        length: u64,
        _reader: Arc<Reader>,
    },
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
        })
    }

    fn request(self: &Arc<Self>, op: &str, body: &[u8]) -> io::Result<Result<Body>> {
        let mut socket = UnixStream::connect(self.directory.socket())?;
        widen(&socket, libc::SO_RCVBUF);
        let opcode = OPS
            .iter()
            .position(|name| *name == op)
            .expect("reader operation") as u8;
        socket.write_all(&[opcode])?;
        socket.write_all(body)?;
        socket.shutdown(std::net::Shutdown::Write)?;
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
        let mut bytes = Vec::new();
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
        datasets: Default::default(),
        readers: None,
        readonly: true,
        root: root.into(),
        admin: "internal".into(),
        runs: Default::default(),
        open_gates: Default::default(),
        sealed_answers: Default::default(),
    });
    for socket in listener.incoming() {
        let mut socket = socket?;
        widen(&socket, libc::SO_SNDBUF);
        let service = service.clone();
        let id = id.clone();
        std::thread::spawn(move || -> io::Result<()> {
            let mut opcode = [0];
            socket.read_exact(&mut opcode)?;
            let op = OPS
                .get(opcode[0] as usize)
                .ok_or_else(|| io::Error::other("reader opcode"))?;
            let mut body = Vec::new();
            (&mut socket)
                .take(full::FULL_WIRE as u64 + 1)
                .read_to_end(&mut body)?;
            let mut wire = Vec::new();
            let result = if body.len() > full::FULL_WIRE {
                Err("413 body budget".into())
            } else {
                let headers = HashMap::from([("authorization".into(), "Bearer internal".into())]);
                service.dispatch_into(&format!("/runs/{id}/{op}"), &headers, &body, Some(&mut wire))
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
        });
    }
    Ok(())
}
