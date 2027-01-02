//! Local control for btdb. The owner-only Unix socket controls one data directory.
//! Only the process holding the directory lock can replace a stale socket.
use super::{Service, operations, run_server};
use serde_json::{Value, json};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{self, Command, Stdio};
use std::sync::{Arc, atomic::Ordering, mpsc};
use std::time::{Duration, Instant};

const ADMIN: &str = "BREAKTEST_DB_ADMIN_TOKEN";
const CONTROL: &str = "control.sock";
const LOG: &str = "btdb.log";
const TOKEN: &str = "admin.token";
const HELP: &str = "BreakTest DB
Usage: btdb [start|stop|restart|status|logs|version|serve|healthcheck] [options]

  btdb          Run in the foreground
  start         Start a background server
  stop          Drain requests, checkpoint and stop
  restart       Restart on the current address unless overridden
  status        Show readiness, PID, uptime, memory and free disk
  logs          Print the daemon log
  serve         Serve ROOT ADDRESS or --config FILE
  healthcheck   Probe server readiness

  --data-dir PATH       Data directory (BTDB_DATA_DIR or ~/.local/share/btdb)
  --listen IP[:PORT]    Bind address (default 127.0.0.1:8099)
  --port PORT           Override the port when --listen has no port

Set BREAKTEST_DB_ADMIN_TOKEN or use the generated .btdb/admin.token.
Use btdb-cli for SQL and data management, or btdb-studio for the browser UI.";

#[derive(Default)]
struct Options {
    root: Option<PathBuf>,
    ip: Option<IpAddr>,
    port: Option<u16>,
}

impl Options {
    fn parse(args: &[String], bind: bool) -> io::Result<Self> {
        let mut opts = Self::default();
        for pair in args.chunks(2) {
            let [flag, value] = pair else {
                return Err(io::Error::other(format!("missing value for {}", pair[0])));
            };
            match flag.as_str() {
                "--data-dir" if opts.root.is_none() && !value.is_empty() => {
                    opts.root = Some(value.into())
                }
                "--listen" if bind && opts.ip.is_none() => {
                    if let Ok(addr) = value.parse::<SocketAddr>() {
                        if opts.port.is_some() {
                            return Err(io::Error::other("port specified twice"));
                        }
                        opts.ip = Some(addr.ip());
                        opts.port = Some(addr.port());
                    } else {
                        opts.ip = Some(
                            value
                                .parse()
                                .map_err(|_| io::Error::other("expected IP or IP:PORT"))?,
                        );
                    }
                }
                "--port" if bind && opts.port.is_none() => {
                    opts.port = Some(
                        value
                            .parse()
                            .map_err(|_| io::Error::other("invalid port"))?,
                    );
                }
                _ => {
                    return Err(io::Error::other(format!(
                        "unexpected or duplicate option {flag}"
                    )));
                }
            }
        }
        Ok(opts)
    }
}

// Return false to delegate legacy commands and internal sealed readers.
pub(crate) fn btdb(args: &[String]) -> bool {
    let (action, flags) = match args.split_first() {
        Some((arg, rest)) => match arg.as_str() {
            "--help" | "-h" | "help" => {
                println!("{HELP}");
                return true;
            }
            "version" | "--version" | "-V" => {
                println!("BreakTest DB {}", env!("CARGO_PKG_VERSION"));
                return true;
            }
            "start" | "restart" | "stop" | "status" | "logs" | "__daemon" => (arg.as_str(), rest),
            s if s.starts_with('-') => ("foreground", args),
            _ => return false,
        },
        None => ("foreground", args),
    };
    if let Err(e) = execute(action, flags) {
        if action == "__daemon" {
            println!("{e}");
        } else {
            eprintln!("btdb: {e}");
        }
        process::exit(1);
    }
    true
}

fn execute(action: &str, flags: &[String]) -> io::Result<()> {
    let launch = matches!(action, "start" | "restart" | "foreground" | "__daemon");
    let opts = Options::parse(flags, launch)?;
    let root = opts
        .root
        .or_else(|| env::var_os("BTDB_DATA_DIR").map(PathBuf::from))
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share/btdb")))
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| io::Error::other("set --data-dir or HOME"))?;
    let dir = root.join(".btdb");
    if launch {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)?;
    }
    let metadata = match dir.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound && action == "stop" => return Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(io::Error::other("not running"));
        }
        other => other?,
    };
    if !metadata.is_dir()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
    {
        return Err(io::Error::other(format!(
            "expected a private directory owned by this user: {}",
            dir.display()
        )));
    }
    let root = root.canonicalize()?;
    // The CLI is still single-threaded. Relative socket names also work with
    // data directories longer than the platform's sockaddr_un path limit.
    env::set_current_dir(&dir)?;
    if action == "logs" {
        io::copy(&mut private_file().read(true).open(LOG)?, &mut io::stdout())?;
        return Ok(());
    }
    let mut address = SocketAddr::from(([127, 0, 0, 1], 8099));
    if matches!(action, "status" | "stop" | "restart") {
        let mut stream = match UnixStream::connect(CONTROL) {
            Ok(s) => s,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) =>
            {
                if action == "stop" {
                    return Ok(());
                }
                return Err(io::Error::other(format!(
                    "not running in {}",
                    root.display()
                )));
            }
            Err(e) => return Err(e),
        };
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let info: Value = serde_json::from_str(&read_line(&stream)?)?;
        if action == "status" {
            println!(
                "btdb running  pid={}  listen={}  ready={}  uptime={}s  rss={} MiB  free={} MiB\ndata={}",
                info["pid"],
                info["address"]
                    .as_str()
                    .ok_or_else(|| io::Error::other("invalid daemon response"))?,
                info["ready"],
                info["uptime"],
                info["rss"].as_u64().unwrap_or(0) >> 20,
                info["free"].as_u64().unwrap_or(0) >> 20,
                root.display()
            );
            return Ok(());
        }
        if action == "restart" {
            address = serde_json::from_value(info["address"].clone())?;
            if info["external_token"] == true && env::var_os(ADMIN).is_none() {
                return Err(io::Error::other(
                    "set BREAKTEST_DB_ADMIN_TOKEN before restarting this server",
                ));
            }
            check_env_token()?;
            // Fail before interrupting the current server on an occupied new port.
            if let Some(port) = opts.port.filter(|p| *p != address.port()) {
                let next = SocketAddr::new(opts.ip.unwrap_or(address.ip()), port);
                TcpListener::bind(next)
                    .map_err(|e| io::Error::other(format!("cannot listen on {next}: {e}")))?;
            }
        }
        stream.set_read_timeout(Some(Duration::from_secs(310)))?;
        stream.write_all(b"Q")?;
        if read_line(&stream)? != "stopped" {
            return Err(io::Error::other("shutdown failed, check the server log"));
        }
        println!("btdb stopped");
        if action == "stop" {
            return Ok(());
        }
    }
    if let Some(ip) = opts.ip {
        address.set_ip(ip);
    }
    if let Some(port) = opts.port {
        address.set_port(port);
    }
    check_env_token()?;
    if matches!(action, "start" | "restart") {
        return start(&root, address);
    }
    serve_managed(root, address, action == "__daemon")
}

fn read_line(socket: &UnixStream) -> io::Result<String> {
    let mut line = String::new();
    BufReader::new(socket.take(4096)).read_line(&mut line)?;
    Ok(line.trim_end().into())
}

fn check_env_token() -> io::Result<()> {
    if let Some(t) = env::var_os(ADMIN) {
        if !t
            .to_str()
            .is_some_and(|s| s.len() >= 32 && !s.contains(['\n', '\r']))
        {
            return Err(io::Error::other(
                "BREAKTEST_DB_ADMIN_TOKEN must be at least 32 bytes and single-line",
            ));
        }
    }
    Ok(())
}

fn private_file() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    options
}

fn token() -> io::Result<String> {
    if let Ok(value) = env::var(ADMIN) {
        return Ok(value);
    }
    match private_file().read(true).open(TOKEN) {
        Ok(mut f) => {
            let meta = f.metadata()?;
            if !meta.is_file()
                || meta.mode() & 0o077 != 0
                || meta.uid() != unsafe { libc::geteuid() }
            {
                return Err(io::Error::other(
                    "admin.token must be private and owned by this user",
                ));
            }
            let mut s = String::new();
            f.read_to_string(&mut s)?;
            let s = s.trim_end();
            if s.len() < 32 || s.contains(['\r', '\n']) {
                return Err(io::Error::other("invalid admin.token"));
            }
            Ok(s.into())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let mut bytes = [0; 32];
            File::open("/dev/urandom")?.read_exact(&mut bytes)?;
            let value = hex::encode(bytes);
            let mut f = private_file().write(true).create_new(true).open(TOKEN)?;
            writeln!(f, "{value}")?;
            f.sync_all()?;
            Ok(value)
        }
        Err(e) => Err(e),
    }
}

fn exclusive() -> io::Result<File> {
    let file = private_file().create(true).append(true).open("lock")?;
    file.try_lock()
        .map_err(|e| io::Error::other(format!("data directory already in use: {e}")))?;
    Ok(file)
}

fn start(root: &Path, address: SocketAddr) -> io::Result<()> {
    // The child acquires its own lifetime lock before binding either socket.
    let guard = exclusive()?;
    if fs::symlink_metadata(LOG).is_ok_and(|m| m.is_file() && m.len() >= 10 << 20) {
        fs::rename(LOG, "btdb.log.1")?;
    }
    let log = private_file().append(true).create(true).open(LOG)?;
    let (receiver, sender) = UnixStream::pair()?;
    receiver.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut command = Command::new(env::current_exe()?);
    command
        .arg0("btdb")
        .arg("__daemon")
        .arg("--data-dir")
        .arg(root)
        .arg("--listen")
        .arg(address.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(OwnedFd::from(sender)))
        .stderr(log);
    // SAFETY: setsid is async-signal-safe and the callback touches no shared state.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    drop(guard);
    let mut child = command.spawn()?;
    drop(command);
    match read_line(&receiver) {
        Ok(line) if line.starts_with("btdb running ") => {
            println!("{line}");
            Ok(())
        }
        result => {
            let _ = child.kill();
            let _ = child.wait();
            let message = result?;
            Err(io::Error::other(if message.is_empty() {
                format!(
                    "startup failed, see {}",
                    root.join(".btdb").join(LOG).display()
                )
            } else {
                message
            }))
        }
    }
}

fn serve_managed(root: PathBuf, address: SocketAddr, daemon: bool) -> io::Result<()> {
    let lock = exclusive()?;
    let listener = TcpListener::bind(address)
        .map_err(|e| io::Error::other(format!("cannot listen on {address}: {e}")))?;
    let address = listener.local_addr()?;
    let admin = token()?;
    if env::var("BREAKTEST_DB_DATASET_READ_TOKEN").as_ref() == Ok(&admin) {
        return Err(io::Error::other("reader token must differ from administrator token"));
    }
    match fs::remove_file(CONTROL) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let control = UnixListener::bind(CONTROL)?;
    let (stopping, stopped) = mpsc::channel();
    let pid = process::id();
    let external = env::var_os(ADMIN).is_some();
    let credentials = if external {
        ADMIN.to_string()
    } else {
        root.join(".btdb").join(TOKEN).display().to_string()
    };
    let message = format!("btdb running pid={pid} listen={address} token={credentials}");
    run_server(
        crate::Database::open(&root,admin,env::var("BREAKTEST_DB_ROLE").is_ok_and(|r| r == "main")).map_err(io::Error::other)?,
        listener,
        None,
        move |service| {
            control_loop(
                Arc::clone(service),
                control,
                address,
                external,
                daemon,
                stopping,
            );
            if daemon {
                println!("{message}");
            } else {
                eprintln!("{message}");
            }
        },
    );
    let _ = fs::remove_file(CONTROL);
    drop(lock);
    // run_server has released the listener and every writer lock, so the client
    // may start a successor now, even though this process has yet to exit.
    if let Ok(mut client) = stopped.try_recv() {
        writeln!(client, "stopped")?;
    }
    Ok(())
}

fn control_loop(
    server: Arc<Service>,
    control: UnixListener,
    address: SocketAddr,
    external: bool,
    daemon: bool,
    stopping: mpsc::Sender<UnixStream>,
) {
    let pid = process::id();
    let started = Instant::now();

    let auth = std::collections::HashMap::from([(
        "authorization".to_owned(),
        format!("Bearer {}", server.admin),
    )]);
    if daemon && server.dispatch("/ready", &auth, b"{}").is_err() {
        eprintln!("database unavailable at startup");
        println!("insufficient disk or memory for startup");
        process::exit(1);
    }
    std::thread::spawn(move || {
        for connection in control.incoming() {
            let Ok(mut stream) = connection else {
                std::thread::sleep(Duration::from_millis(100));
                continue;
            };
            let timeout = Some(Duration::from_secs(3));
            if stream.set_read_timeout(timeout).is_err()
                || stream.set_write_timeout(timeout).is_err()
            {
                continue;
            }
            let Ok(status) = server.dispatch("/status", &auth, b"{}") else {
                continue;
            };
            let info = json!({"pid":pid,"address":address,"uptime":started.elapsed().as_secs(),
                    "external_token":external,"ready":status["ready"],"rss":status["memory"]["rss_bytes"],
                    "free":status["disk"]["available_bytes"]});
            if writeln!(stream, "{info}").is_err() {
                continue;
            }
            let mut op = [0];
            if stream.read_exact(&mut op).is_ok() && op == *b"Q" {
                let _ = stopping.send(stream);
                operations::STOP.store(true, Ordering::SeqCst);
                break;
            }
        }
    });
}
