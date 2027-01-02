//! Offline migration from a line-protocol export. Nothing appears in the
//! destination until both passes agree and the entire dataset has flushed.
use super::datasets::{Store, influx::NormalizeKeys, valid};
use crate::platform::sync_directory;
use flate2::read::MultiGzDecoder;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
};
mod schema;

type Result<T> = std::result::Result<T, String>;
const USAGE: &str = "Usage: btdb-cli influx inspect FILE [options]
       btdb-cli influx import FILE --dataset ID --create [options]

  FILE                    Line protocol, one point per line (optionally .gz)
  --precision UNIT        ns (default), us, ms or s
  --normalize-keys MODE   none (default), hyphen_to_underscore or snake_case
  --dataset ID            Destination name (inspect defaults to metrics)
  --token-env NAME        Write token variable in generated JSON routes
  --data-dir DIR          Offline destination root (import only)
  --create                Create a new dataset. Never append to an existing one.

Inspection prints a JSON report. Import requires explicit timestamps and an
offline destination. The input file is read twice.";

struct Options {
    file: PathBuf,
    dataset: String,
    token_env: String,
    mode: NormalizeKeys,
    unit: String,
    precision: i64,
    destination: Option<PathBuf>,
}

impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let [action, file, flags @ ..] = args else {
            return Err(USAGE.into());
        };
        let import = match action.as_str() {
            "inspect" => false,
            "import" => true,
            _ => return Err(USAGE.into()),
        };
        let mut create = false;
        let mut dir = None;
        let mut dataset = None;
        let mut unit = "ns";
        let mut mode = NormalizeKeys::None;
        let mut token_env = "INFLUX_WRITE_TOKEN";
        let mut iter = flags.iter();
        let mut seen = std::collections::BTreeSet::new();
        while let Some(flag) = iter.next() {
            if !seen.insert(flag) {
                return Err(format!("duplicate option {flag}"));
            }
            if flag == "--create" && import {
                create = true;
                continue;
            }
            let arg = iter
                .next()
                .filter(|s| !s.is_empty() && !s.starts_with("--"))
                .ok_or_else(|| format!("missing value for {flag}"))?;
            match flag.as_str() {
                "--dataset" if valid(arg) => dataset = Some(arg.clone()),
                "--precision" => unit = arg,
                "--normalize-keys" => {
                    mode = serde_json::from_value(json!(arg))
                        .map_err(|_| "invalid --normalize-keys mode")?
                }
                "--data-dir" if import => dir = Some(PathBuf::from(arg)),
                "--token-env" if arg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') => {
                    token_env = arg
                }
                _ => return Err(format!("invalid option or value for {flag}")),
            }
        }
        let precision = match unit {
            "ns" => 1_000_000_000,
            "us" => 1_000_000,
            "ms" => 1000,
            "s" => 1,
            _ => return Err("expected --precision ns, us, ms or s".into()),
        };
        let destination = if import {
            if !create || dataset.is_none() {
                return Err("import requires --dataset ID and --create".into());
            }
            Some(
                dir.or_else(|| env::var_os("BTDB_DATA_DIR").map(PathBuf::from))
                    .or_else(|| {
                        env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share/btdb"))
                    })
                    .filter(|p| !p.as_os_str().is_empty())
                    .ok_or("set --data-dir")?,
            )
        } else {
            None
        };
        Ok(Self {
            file: file.into(),
            dataset: dataset.unwrap_or_else(|| "metrics".into()),
            token_env: token_env.into(),
            mode,
            unit: unit.into(),
            precision,
            destination,
        })
    }
}

fn io_err(e: std::io::Error) -> String {
    e.to_string()
}

// Bound a physical line before allocating its entire length, including
// decompressed input. The digest covers comments and line endings too.
fn scan(path: &Path, mut point: impl FnMut(&str) -> Result<()>) -> Result<[u8; 32]> {
    const MAX_LINE: u64 = 1 << 20;
    let file = fs::File::open(path).map_err(io_err)?;
    if !file.metadata().map_err(io_err)?.is_file() {
        return Err("expected a regular file".into());
    }
    let input: Box<dyn Read> = if path.extension().is_some_and(|s| s == "gz") {
        Box::new(MultiGzDecoder::new(file))
    } else {
        Box::new(file)
    };
    let mut reader = BufReader::new(input);
    let mut digest = Sha256::new();
    let mut bytes = Vec::new();
    for n in 1u64.. {
        bytes.clear();
        let size = reader
            .by_ref()
            .take(MAX_LINE + 1)
            .read_until(b'\n', &mut bytes)
            .map_err(io_err)?;
        if size == 0 {
            break;
        }
        if size as u64 > MAX_LINE {
            return Err(format!("line {n} exceeds 1 MiB"));
        }
        digest.update(&bytes);
        let line = std::str::from_utf8(&bytes)
            .map_err(|_| format!("line {n} is not UTF-8"))?
            .trim_end_matches(['\n', '\r']);
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        point(line).map_err(|e| format!("line {n}: {e}"))?;
    }
    Ok(digest.finalize().into())
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    if args.is_empty() || args.iter().any(|a| matches!(a.as_str(), "-h" | "--help")) {
        println!("{USAGE}");
        return Ok(());
    }
    let opts = Options::parse(args)?;
    let mut schema = schema::Schema::default();
    let digest = scan(&opts.file, |line| schema.add(line, opts.precision))?;
    let mut report = schema.report(&opts)?;
    if let Some(root) = &opts.destination {
        import(root, &opts, &report, digest)?;
        report["imported"] = json!(true);
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
    );
    Ok(())
}

struct Stage(PathBuf);
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// Coordinate with btdb start/restart. Standalone serve and embedded
// users are responsible for keeping the destination offline.
fn lock_root(root: &Path) -> Result<fs::File> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    let control = root.join(".btdb");
    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&control)
        .map_err(io_err)?;
    let guard = crate::platform::private_options()
        .custom_flags(libc::O_NOFOLLOW)
        .append(true)
        .create(true)
        .open(control.join("lock"))
        .map_err(io_err)?;
    guard
        .try_lock()
        .map_err(|e| format!("data directory already in use: {e}"))?;
    Ok(guard)
}

fn import(root: &Path, opts: &Options, report: &Value, digest: [u8; 32]) -> Result<()> {
    if report["profile"].is_null() {
        return Err("incompatible field types, run influx inspect to see type_conflicts".into());
    }
    if report["missing_timestamps"] != 0 {
        return Err("historical import requires an explicit timestamp on every point".into());
    }
    let parent = root.join(".datasets");
    let name = format!("dataset-{}", opts.dataset);
    let target = parent.join(&name);
    let check_new = || match target.symlink_metadata() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err(e)),
        Ok(_) => Err("dataset already exists, refusing to overwrite or append".into()),
    };
    check_new()?;
    let _lock = lock_root(root)?;
    fs::create_dir_all(&parent).map_err(io_err)?;
    sync_directory(root).map_err(io_err)?;
    let staging = parent.join(format!(
        ".influx-import-{}-{}",
        opts.dataset,
        std::process::id()
    ));
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&staging)
        .map_err(io_err)?;
    let stage = Stage(staging);
    let store = Store::default();
    let request = |action: &str, body: &[u8]| {
        store.dispatch(
            &stage.0,
            &format!("/datasets/{}/{action}", opts.dataset),
            body,
            false,
            None,
        )
    };
    request("create", report["profile"].to_string().as_bytes())?;
    let route = &report["routes"][&opts.dataset];
    let write = |bytes: &[u8]| {
        let send = || store.influx_import(&stage.0, &opts.dataset, bytes, opts.precision, route);
        match send() {
            Err(e) if e == "429 dataset flush backlog" => {
                request("flush", b"{}")?;
                send()
            }
            other => other,
        }
    };
    let mut imported = 0u64;
    let mut batch = Vec::new();
    let mut count = 0;
    let second = scan(&opts.file, |line| {
        if count == 8192 || (count > 0 && batch.len() + line.len() + 1 > (1 << 20)) {
            imported += write(&batch)? as u64;
            batch.clear();
            count = 0;
        }
        batch.extend_from_slice(line.as_bytes());
        batch.push(b'\n');
        count += 1;
        Ok(())
    })?;
    if second != digest {
        return Err("input changed during import".into());
    }
    if !batch.is_empty() {
        imported += write(&batch)? as u64;
    }
    if report["points"] != imported {
        return Err("point count changed during import".into());
    }
    request("flush", b"{}")?;
    store.close()?;
    drop(store);
    check_new()?;
    publish_new(&stage.0.join(".datasets").join(name), &target).map_err(io_err)?;
    sync_directory(&parent).map_err(|e| format!("dataset published but directory sync failed: {e}"))
}

// An ordinary POSIX rename can replace an empty directory created between
// the last existence check and publication by another process.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish_new(source: &Path, target: &Path) -> std::io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let from = CString::new(source.as_os_str().as_bytes())?;
    let to = CString::new(target.as_os_str().as_bytes())?;
    // SAFETY: both paths are NUL-terminated and live throughout the call.
    #[cfg(target_os = "linux")]
    let code = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let code = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    if code == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn publish_new(source: &Path, target: &Path) -> std::io::Result<()> {
    fs::rename(source, target)
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publication_respects_a_concurrently_created_empty_directory() {
    let dir = env::temp_dir().join(format!("bt-influx-publish-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let root = Stage(dir);
    let from = root.0.join("source");
    let to = root.0.join("target");
    fs::create_dir(&from).unwrap();
    fs::create_dir(&to).unwrap();
    fs::write(from.join("profile.json"), b"new").unwrap();
    assert!(publish_new(&from, &to).is_err());
    assert!(from.join("profile.json").is_file());
    assert!(to.read_dir().unwrap().next().is_none());
}
