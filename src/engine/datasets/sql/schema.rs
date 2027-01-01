//! An ADD COLUMN migrates one SQL table at a time. Never modify a profile
//! under existing blocks: their catalog and WAL are bound to its fingerprint.
use super::*;

impl Store {
    pub(super) fn add_column(
        &self,
        root: &Path,
        id: &str,
        table: &str,
        field: (String, String, bool),
    ) -> Result<Value> {
        if !cfg!(any(target_os = "macos", target_os = "linux")) {
            return Err("409 ADD COLUMN requires atomic directory exchange".into());
        }
        let db = namespace(root, id)?;
        if !field.2 {
            return Err("400 ADD COLUMN requires a nullable field".into());
        }
        let dir = directory(&db, table);
        let parent = dir.parent().ok_or("400 invalid table path")?;
        let key = format!("{id}/{table}");
        // Detach the exclusive writer. Concurrent opens of this table fail
        // its writer lock; other tables remain available during the copy.
        let old = {
            let _guard = self.catalog.maintenance.lock().unwrap();
            let mut catalog = self.catalog.datasets.lock().unwrap();
            if catalog.get(&key).is_some_and(|d| Arc::strong_count(d) != 1) {
                return Err("409 table busy, retry ALTER TABLE".into());
            }
            match catalog.remove(&key) {
                Some(d) => d,
                None => Arc::new(Dataset::open(dir.clone(), false, self.policy(&key))?),
            }
        };
        // Preserve accepted WAL writes even if validation or staging fails.
        old.persist(false)?;
        let mut profile: Profile =
            serde_json::from_slice(&serde_json::to_vec(&old.profile).map_err(storage)?)
                .map_err(storage)?;
        if profile.tables.len() != 1 || !profile.settings.durable_writes {
            return Err("409 expected SQL-created table".into());
        }
        let name = field.0.clone();
        profile
            .tables
            .get_mut(table)
            .ok_or("400 unknown table")?
            .push(field);
        profile.compile()?;
        let stage = parent.join(format!(".alter-{table}"));
        // A leftover staging directory from an interrupted operation may
        // hold the previous table. Do not overwrite or delete it on retry.
        fs::create_dir(&stage).map_err(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                format!("409 inspect existing .alter-{table} directory before retrying")
            } else {
                storage(e)
            }
        })?;
        let build = || -> Result<(Dataset, usize)> {
            write_json(&stage.join("profile.json"), &profile)?;
            Index::init(&stage, &profile)?;
            let target = Dataset::open(stage.clone(), false, self.policy(&key))?;
            let mut rows = Vec::new();
            let mut bytes = 0;
            let mut count = 0;
            let flush = |rows: &mut Vec<Row>, bytes: &mut usize| -> Result<()> {
                if !rows.is_empty() {
                    memory::admit("/ingest/batch")?;
                    target.append(table, std::mem::take(rows), std::mem::take(bytes))?;
                    target.persist(false)?;
                }
                Ok(())
            };
            old.scan_snapshot(table, &old.plans[table], 0, None, None, |row, _| {
                let mut padded = row.clone();
                padded.push(Value::Null);
                let size = serde_json::to_vec(&padded).map_err(storage)?.len();
                if rows.len() == 8192 || bytes + size > 1 << 20 {
                    flush(&mut rows, &mut bytes)?;
                }
                rows.push(padded);
                bytes += size;
                count += 1;
                Ok(())
            })?;
            flush(&mut rows, &mut bytes)?;
            sync_directory(&stage).map_err(storage)?;
            sync_directory(parent).map_err(storage)?;
            swap(&dir, &stage)?;
            Ok((target, count))
        };
        let (target, count) = match build() {
            Ok(done) => done,
            Err(e) => {
                let _ = fs::remove_dir_all(&stage);
                return Err(e);
            }
        };
        // Keep both locks through publication. Never discard the previous
        // version unless the directory exchange has reached stable storage.
        sync_directory(parent).map_err(storage)?;
        drop(old);
        let cleanup = fs::remove_dir_all(&stage).and_then(|_| sync_directory(parent));
        drop(target);
        let mut result = json!({"table":table,"added":name,"rows":count});
        if let Err(e) = cleanup {
            result["warning"] = json!(format!("column added, unable to clean .alter-{table}: {e}"))
        }
        Ok(result)
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn swap(a: &Path, b: &Path) -> Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let a = CString::new(a.as_os_str().as_bytes()).map_err(storage)?;
    let b = CString::new(b.as_os_str().as_bytes()).map_err(storage)?;
    // SAFETY: both NUL-terminated paths live through the synchronous syscall.
    #[cfg(target_os = "macos")]
    let status = unsafe { libc::renamex_np(a.as_ptr(), b.as_ptr(), libc::RENAME_SWAP) };
    #[cfg(target_os = "linux")]
    let status = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            a.as_ptr(),
            libc::AT_FDCWD,
            b.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err(storage(std::io::Error::last_os_error()))
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn swap(_a: &Path, _b: &Path) -> Result<()> {
    Err("409 ADD COLUMN requires atomic directory exchange".into())
}
