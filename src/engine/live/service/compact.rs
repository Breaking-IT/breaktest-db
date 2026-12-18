//! Offline maintenance for published runs. Never open a linked file for writing.
use super::*;
use storage::checkpoints;

impl Embedded {
    /// Compact a sealed run with the database stopped. The returned sizes cover
    /// checkpoint metadata only. An already compact bundle is left in place.
    pub fn compact(root: &Path, id: &str) -> Result<Value> {
        if !valid_id(id) {
            return Err("Invalid run ID".into());
        }
        let _maintenance = trim::maintenance_lock(root, true)?;
        let publication = crate::platform::private_options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(format!(".publish-{id}.lock")))
            .map_err(|e| e.to_string())?;
        publication
            .try_lock()
            .map_err(|_| "Run publication in progress")?;
        let source = bundle::locate(&root.join(id)).ok_or("Expected a published, sealed run")?;
        std::panic::catch_unwind(|| compact(root, &source, id))
            .map_err(|_| "Checkpoint compaction failed".to_string())?
    }
}

fn compact(root: &Path, source: &Path, id: &str) -> Result<Value> {
    let identity = directory_identity(source).ok_or("Missing source directory")?;
    let mut marker = bundle::inspect(source, id)?;
    let generation = marker["generation"].as_u64().unwrap();
    let legacy = checkpoints::bundle_version(&marker) == Some(1);
    let mut old = std::collections::BTreeSet::new();
    if legacy {
        for i in 0..generation {
            let path = storage::live::delta_path(source, i);
            old.insert(path.file_name().unwrap().to_str().unwrap().to_owned());
        }
        if source.join(checkpoints::NAME).exists() {
            return Err("Unexpected packed manifest in legacy bundle".into());
        }
    } else {
        old.insert(checkpoints::NAME.to_owned());
    }
    let mut before = 0;
    let files = marker["files"].as_array_mut().unwrap();
    for file in files.iter() {
        let name = file["name"].as_str().unwrap();
        let size = file["bytes"].as_u64().unwrap();
        if old.contains(name) {
            before += size;
        }
        // inspect already verified metadata. Check all payloads before publication.
        if file["metadata"] != true
            && storage::live::range_hash(&source.join(name), 0, size) != file["sha256"]
        {
            return Err(format!("Invalid payload checksum for {name}"));
        }
    }
    let old_len = files.len();
    files.retain(|file| !old.contains(file["name"].as_str().unwrap()));
    if old_len - files.len() != old.len() {
        return Err("Incomplete checkpoint inventory".into());
    }

    // Use the maintenance namespace so crash cleanup can reclaim either side
    // of an interrupted exchange. Only claim cleanup ownership after mkdir.
    let path = root.join(format!(".trim-compact-{}", now_inc()));
    fs::create_dir(&path).map_err(|e| e.to_string())?;
    let staging = trim::Temporary(path);
    let dest = &staging.0;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dest, fs::Permissions::from_mode(0o700)).map_err(|e| e.to_string())?;
    }
    for entry in fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().map_err(|e| e.to_string())?.is_file() {
            return Err("Unexpected non-file in sealed run".into());
        }
        let name = entry.file_name();
        if name != "bundle.json" && !old.contains(name.to_str().unwrap_or("")) {
            fs::hard_link(entry.path(), dest.join(name)).map_err(|e| e.to_string())?;
        }
    }
    let pack = dest.join(checkpoints::NAME);
    checkpoints::compact(source, &pack, generation);
    let after = fs::metadata(&pack).map_err(|e| e.to_string())?.len();
    let digest = storage::live::range_hash(&pack, 0, after);
    files.push(json!({"name":checkpoints::NAME,"bytes":after,"sha256":digest,"metadata":true}));
    if legacy {
        marker["format"] = json!("breaktest-run-bundle-v2");
        marker["storage_format_version"] = json!(2);
    }
    let mut f = File::options()
        .write(true)
        .create_new(true)
        .open(dest.join("bundle.json"))
        .map_err(|e| e.to_string())?;
    serde_json::to_writer(&mut f, &marker).map_err(|e| e.to_string())?;
    f.sync_all().map_err(|e| e.to_string())?;
    drop(f);
    Embedded::validate_import(dest, id)?;
    let config = storage::live::sealed_config(dest);
    if config["run_id"] != id {
        return Err("Checkpoint run identity mismatch".into());
    }
    let reopened = State::restore_mode(dest, config, false)?;
    if reopened.generation != generation {
        return Err("Checkpoint generation mismatch".into());
    }
    drop(reopened);
    if after >= before {
        return Ok(json!({"run_id":id,"changed":false,"before_bytes":before,"after_bytes":before}));
    }
    #[cfg(unix)]
    {
        // Keep access to the replacement no broader than the existing bundle.
        for (new, old) in [
            (dest.to_owned(), source.to_owned()),
            (dest.join("bundle.json"), source.join("bundle.json")),
            (
                pack,
                if legacy {
                    storage::live::delta_path(source, 0)
                } else {
                    source.join(checkpoints::NAME)
                },
            ),
        ] {
            let mode = fs::metadata(old).map_err(|e| e.to_string())?.permissions();
            fs::set_permissions(new, mode).map_err(|e| e.to_string())?;
        }
    }
    crate::platform::sync_directory(dest).map_err(|e| e.to_string())?;
    if directory_identity(source) != Some(identity) {
        return Err("Run changed during compaction".into());
    }
    trim::exchange(dest, source)?;
    crate::platform::sync_directory(source.parent().unwrap()).map_err(|e| e.to_string())?;
    crate::platform::sync_directory(root).map_err(|e| e.to_string())?;
    Ok(json!({"run_id":id,"changed":true,"before_bytes":before,"after_bytes":after}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_compaction_verifies_and_replaces_only_the_sealed_bundle() {
        let root = std::env::temp_dir().join(format!("bt-compact-{}", now_inc()));
        let db = Embedded::open(&root, "admin".repeat(8), false).unwrap();
        db.admin(
            "/runs/create",
            &json!({"run_id":"old","source_tokens":["token".repeat(8)],"origin_us":0}),
        )
        .unwrap();
        assert!(Embedded::compact(&root, "old").is_err());
        let data = root.join("old/data");
        for _ in 0..4 {
            db.admin("/runs/old/checkpoint", &json!({})).unwrap();
        }
        let before = db
            .admin(
                "/runs/old/finalize",
                &json!({"allow_incomplete":true,"coverage_only":true}),
            )
            .unwrap();
        drop(db);
        let mut marker = bundle::inspect(&data, "old").unwrap();
        let n = marker["generation"].as_u64().unwrap();
        let final_state = storage::live::read_delta(&data, n - 1);
        assert!(final_state["state"]["sealed"] == true);
        assert!(storage::live::read_delta(&data, 0).get("state").is_none());

        // Recreate a legacy bundle with separate cumulative snapshots.
        let mut files = marker["files"].as_array().unwrap().clone();
        files.retain(|f| f["name"] != checkpoints::NAME);
        for i in 0..n {
            let mut delta = storage::live::read_delta(&data, i);
            if i + 1 < n {
                delta["state"] = final_state["state"].clone();
                delta["state"]["sealed"] = json!(false);
            }
            let bytes = storage::live::encode_delta(delta);
            let path = storage::live::delta_path(&data, i);
            fs::write(&path, &bytes).unwrap();
            files.push(json!({"name":path.file_name().unwrap().to_str().unwrap(),"metadata":true,"bytes":bytes.len(),"sha256":hex::encode(Sha256::digest(&bytes))}));
        }
        fs::remove_file(data.join(checkpoints::NAME)).unwrap();
        marker["files"] = json!(files);
        marker["format"] = json!("breaktest-run-bundle-v1");
        marker["storage_format_version"] = json!(1);
        marker["trim_operation_id"] = json!("keep-me");
        fs::write(
            data.join("bundle.json"),
            serde_json::to_vec(&marker).unwrap(),
        )
        .unwrap();
        let first = storage::live::delta_path(&data, 0);
        let original = fs::read(&first).unwrap();
        fs::write(&first, vec![0; original.len()]).unwrap();
        assert!(Embedded::compact(&root, "old").is_err());
        assert!(!data.join(checkpoints::NAME).exists());
        fs::write(&first, original).unwrap();
        let report = Embedded::compact(&root, "old").unwrap();
        assert_eq!(report["changed"], true);
        assert_eq!(
            bundle::inspect(&data, "old").unwrap()["trim_operation_id"],
            "keep-me"
        );
        assert_eq!(storage::live::read_delta(&data, n - 1), final_state);
        assert_eq!(Embedded::compact(&root, "old").unwrap()["changed"], false);
        let db = Embedded::open(&root, "admin".repeat(8), true).unwrap();
        let after = db
            .admin("/runs/old/snapshot", &json!({"coverage_only":true}))
            .unwrap();
        for field in [
            "sealed",
            "unknown_coverage",
            "gaps",
            "frontier",
            "run_complete",
        ] {
            assert_eq!(before[field], after[field]);
        }
        drop(db);
        fs::remove_dir_all(root).unwrap();
    }
}
