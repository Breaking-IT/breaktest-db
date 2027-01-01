//! `breaktest-db backup ROOT`: the store as an uncompressed tar on standard output.
//!
//! Sealed bundles are immutable; a live run is copied from its last checkpoint
//! files and reopens with the store's normal restart recovery. A monitoring
//! dataset is copied as one generation: its catalog and exactly the segments
//! that catalog lists, pinned while writers may publish newer catalogs.
use super::monitor_store as store;
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::fd::AsRawFd,
    path::Path,
};

/// Counts what was read, so a file that shrank while it was copied is noticed.
struct Counted<R>(R, u64);
impl<R: Read> Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1 += n as u64;
        Ok(n)
    }
}

fn add<W: Write>(archive: &mut tar::Builder<W>, path: &Path, name: &str) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    let mut header = tar::Header::new_gnu();
    header.set_metadata(&meta);
    // The mode field holds permissions; the entry type has its own field.
    header.set_mode(std::os::unix::fs::MetadataExt::mode(&meta) & 0o7777);
    if meta.is_dir() {
        archive.append_data(&mut header, name, io::empty())?;
        let mut entries = fs::read_dir(path)?.collect::<io::Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let child = entry.file_name();
            let child = child.to_str().ok_or_else(|| io::Error::other("file name is not UTF-8"))?;
            add(archive, &entry.path(), &format!("{name}/{child}"))?;
        }
    } else if meta.is_symlink() {
        archive.append_link(&mut header, name, fs::read_link(path)?)?;
    } else if meta.is_file() {
        // The size was fixed when the header was read: a file that grows while
        // the store runs is copied up to that size.
        let mut data = Counted(File::open(path)?.take(meta.len()), 0);
        archive.append_data(&mut header, name, &mut data)?;
        if data.1 != meta.len() {
            return Err(io::Error::other(format!("{name} changed while it was copied")));
        }
    }
    Ok(())
}

fn monitoring<W: Write>(archive: &mut tar::Builder<W>, tenant: &Path) -> io::Result<()> {
    let customer = tenant.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let prefix = format!(".monitoring/{customer}");
    // Pin immutable extents while writers may publish newer catalogs.
    let lock = File::open(tenant.join(".sweep.lock"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_SH) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let data = fs::read(tenant.join("native.json"))?;
    let invalid = || io::Error::other("invalid monitoring catalog");
    let catalog: Value = serde_json::from_slice(&data).map_err(|_| invalid())?;
    // Archive only what a restore accepts: a whole catalog and, for every
    // segment it lists, a seal, index and payload extents that can be read.
    let catalog = store::checked(customer, catalog).map_err(|_| invalid())?;
    let ids: std::collections::BTreeSet<&str> =
        store::listed(&catalog).map_err(|_| io::Error::other("invalid monitoring segment"))?.into_iter().collect();
    for id in &ids {
        super::monitor_segments::readable(&tenant.join("segments").join(id))
            .map_err(|e| io::Error::other(format!("monitoring segment {id}: {e}")))?;
    }
    let mut marker = tar::Header::new_gnu();
    marker.set_size(data.len() as u64);
    marker.set_mode(0o644);
    marker.set_entry_type(tar::EntryType::Regular);
    archive.append_data(&mut marker, format!("{prefix}/native.json"), &data[..])?;
    for id in ids {
        add(archive, &tenant.join("segments").join(id), &format!("{prefix}/segments/{id}"))?;
    }
    Ok(())
}

/// Host metrics are telemetry whose segments are merged while the store runs.
/// The results copy's private work files are temporary and change while it runs.
fn excluded(name: &str) -> bool {
    matches!(name, ".btdb" | ".monitoring" | ".host-metrics" | ".datasets" | ".results-migration")
        || name.starts_with(".incoming-")
        || name.starts_with(".deleted-")
}

fn write_archive(root: &Path, out: impl Write, offline_hosts: bool) -> io::Result<()> {
    let mut archive = tar::Builder::new(out);
    archive.follow_symlinks(false);
    let mut entries = fs::read_dir(root)?.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name();
        let name = name.to_str().ok_or_else(|| io::Error::other("file name is not UTF-8"))?;
        if !excluded(name) || (offline_hosts && matches!(name, ".host-metrics" | ".datasets")) {
            add(&mut archive, &entry.path(), name)?;
        }
    }
    match fs::read_dir(root.join(".monitoring")) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        tenants => {
            let mut tenants = tenants?.collect::<io::Result<Vec<_>>>()?;
            tenants.sort_by_key(|entry| entry.file_name());
            for tenant in tenants {
                if tenant.path().join("native.json").is_file() {
                    monitoring(&mut archive, &tenant.path())?;
                }
            }
        }
    }
    archive.into_inner()?.flush()
}

pub(crate) fn run(args: &[String]) -> Result<(), String> {
    let (root, offline_hosts) = match args {
        [root] => (root, false),
        [root, flag] if flag == "--offline-include-host-metrics" => (root, true),
        _ => return Err("expected backup ROOT [--offline-include-host-metrics]".into()),
    };
    write_archive(Path::new(root), io::BufWriter::new(io::stdout().lock()), offline_hosts)
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn write(root: &Path, out: impl Write) -> io::Result<()> {
        write_archive(root, out, false)
    }

    #[test]
    fn offline_archive_adds_only_host_history() {
        let root = std::env::temp_dir().join(format!("bt-offline-{}", std::process::id()));
        for name in [".host-metrics", ".results-migration", ".btdb"] {
            fs::create_dir_all(root.join(name)).unwrap();
            fs::write(root.join(name).join("sample"), b"sample").unwrap();
        }
        let mut out = Vec::new();
        write_archive(&root, &mut out, true).unwrap();
        let names = tar::Archive::new(&out[..]).entries().unwrap()
            .map(|entry| entry.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert_eq!(names, [".host-metrics", ".host-metrics/sample"]);
        fs::remove_dir_all(root).unwrap();
    }

    /// A store tenant whose catalog lists one segment the store wrote.
    fn tenant(root: &Path, customer: &str) -> (std::path::PathBuf, String) {
        let meta = json!({"customer": customer, "action": "initialize"});
        super::super::monitor_native::handle(root, &meta, b"{}").unwrap();
        let tenant = root.join(".monitoring").join(customer);
        fs::write(tenant.join(".sweep.lock"), b"").unwrap();
        let mut state = store::catalog(&tenant).unwrap();
        let mut row = vec![Value::Null; store::columns("sm_runs").unwrap().len()];
        row[0] = json!(0);
        store::write_part(&tenant, &mut state, "sm_runs", "0", &[row]).unwrap();
        store::publish(&tenant.join("native.json"), &state).unwrap();
        let listed = state["parts"]["sm_runs"]["0"][0].as_str().unwrap().to_owned();
        (tenant, listed)
    }

    #[test]
    fn archive_holds_one_monitoring_generation_and_skips_transient_data() {
        let root = std::env::temp_dir().join(format!("bt-backup-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let customer = "b".repeat(24);
        let (tenant, listed) = tenant(&root, &customer);
        let superseded = "1".repeat(32);
        for dir in [
            root.join("runs/one"),
            root.join(".host-metrics"),
            root.join(".results-migration"),
            root.join(".incoming-x"),
            root.join(".deleted-y"),
            tenant.join("segments").join(&superseded),
            root.join(".monitoring").join("c".repeat(24)),
        ] {
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("file"), b"data").unwrap();
        }
        let bytes = fs::read(tenant.join("native.json")).unwrap();
        let mut out = Vec::new();
        write(&root, &mut out).unwrap();
        let mut found = std::collections::BTreeMap::new();
        for entry in tar::Archive::new(&out[..]).entries().unwrap() {
            let mut entry = entry.unwrap();
            assert_eq!(entry.header().mode().unwrap() & !0o7777, 0);
            assert!(matches!(entry.header().entry_type(), tar::EntryType::Regular | tar::EntryType::Directory));
            let name = entry.path().unwrap().to_string_lossy().into_owned();
            let mut data = Vec::new();
            entry.read_to_end(&mut data).unwrap();
            found.insert(name, data);
        }
        // Member names are relative to the store root, without a leading "./".
        let prefix = format!(".monitoring/{customer}");
        let monitoring: Vec<&str> =
            found.keys().map(String::as_str).filter(|name| name.starts_with(".monitoring")).collect();
        let mut segment: Vec<String> = fs::read_dir(tenant.join("segments").join(&listed))
            .unwrap()
            .map(|entry| format!("{prefix}/segments/{listed}/{}", entry.unwrap().file_name().to_string_lossy()))
            .collect();
        segment.sort();
        let mut expected = vec![format!("{prefix}/native.json"), format!("{prefix}/segments/{listed}")];
        expected.extend(segment);
        assert_eq!(monitoring, expected);
        let rest: Vec<&str> =
            found.keys().map(String::as_str).filter(|name| !name.starts_with(".monitoring")).collect();
        assert_eq!(rest, ["runs", "runs/one", "runs/one/file"]);
        assert_eq!(found[&format!("{prefix}/native.json")], bytes);
        assert_eq!(found["runs/one/file"], b"data");
        // The archived segment reads back as the store wrote it.
        let copy = root.join("copy");
        tar::Archive::new(&out[..]).unpack(&copy).unwrap();
        let copied = copy.join(&prefix);
        assert_eq!(store::catalog(&copied).unwrap(), store::catalog(&tenant).unwrap());
        super::super::monitor_segments::readable(&copied.join("segments").join(&listed)).unwrap();
        assert_eq!(super::super::monitor_segments::row_count(&copied.join("segments").join(&listed)), Ok(1));
        fs::write(tenant.join("native.json"), br#"{"version":2,"customer_id":"other","parts":{}}"#).unwrap();
        assert!(write(&root, io::sink()).is_err());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_malformed_segment_inventory_fails_the_backup() {
        let root = std::env::temp_dir().join(format!("bt-backup-inventory-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let customer = "d".repeat(24);
        let (tenant, listed) = tenant(&root, &customer);
        let catalog = store::catalog(&tenant).unwrap();
        let inventory = |period: Value| {
            let mut catalog = catalog.clone();
            catalog["parts"]["sm_runs"]["1"] = period;
            fs::write(tenant.join("native.json"), serde_json::to_vec(&catalog).unwrap()).unwrap();
            write(&root, io::sink())
        };
        inventory(json!([])).unwrap();
        for malformed in [json!(null), json!({}), json!(listed), json!([listed, 7]), json!([listed, null]), json!(["../x"])] {
            assert!(inventory(malformed.clone()).is_err(), "{malformed}");
        }
        // A catalog without a section a restore requires is not archived.
        let mut partial = catalog.clone();
        partial.as_object_mut().unwrap().remove("assignments");
        fs::write(tenant.join("native.json"), serde_json::to_vec(&partial).unwrap()).unwrap();
        assert!(write(&root, io::sink()).is_err());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_listed_segment_that_cannot_be_read_fails_the_backup() {
        let root = std::env::temp_dir().join(format!("bt-backup-segment-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let (tenant, listed) = tenant(&root, &"e".repeat(24));
        let segment = tenant.join("segments").join(&listed);
        write(&root, io::sink()).unwrap();
        let payload = fs::read_dir(&segment)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "breaktest-db"))
            .unwrap();
        let data = fs::read(&payload).unwrap();
        // A payload shorter than its index, then one that is gone.
        fs::write(&payload, &data[..data.len() - 1]).unwrap();
        let error = write(&root, io::sink()).unwrap_err().to_string();
        assert!(error.contains("shorter than its index"), "{error}");
        fs::remove_file(&payload).unwrap();
        assert!(write(&root, io::sink()).is_err());
        fs::write(&payload, &data).unwrap();
        // A link to an intact payload is not a file a restore copies.
        let elsewhere = root.join("elsewhere");
        fs::write(&elsewhere, &data).unwrap();
        fs::remove_file(&payload).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &payload).unwrap();
        let error = write(&root, io::sink()).unwrap_err().to_string();
        assert!(error.contains("not a regular file"), "{error}");
        fs::remove_file(&payload).unwrap();
        fs::write(&payload, &data).unwrap();
        write(&root, io::sink()).unwrap();
        // The seal must name its index and size as a restore checks them.
        let seal_path = segment.join("seal.json");
        let seal: Value = serde_json::from_slice(&fs::read(&seal_path).unwrap()).unwrap();
        for (field, value) in [("file", json!("other.zstd")), ("bytes", json!(1))] {
            let mut changed = seal.clone();
            changed["index"]["streams"]["rows"][field] = value;
            fs::write(&seal_path, serde_json::to_vec(&changed).unwrap()).unwrap();
            assert!(write(&root, io::sink()).is_err(), "{field}");
        }
        fs::write(&seal_path, serde_json::to_vec(&seal).unwrap()).unwrap();
        write(&root, io::sink()).unwrap();
        // A changed index no longer matches its seal.
        fs::write(segment.join("index-rows.json.zstd"), b"index").unwrap();
        let error = write(&root, io::sink()).unwrap_err().to_string();
        assert!(error.contains("checksum"), "{error}");
        fs::remove_file(segment.join("seal.json")).unwrap();
        assert!(write(&root, io::sink()).is_err());
        fs::remove_dir_all(&root).unwrap();
    }
}
