//! One immutable log record per accepted request. The container catalog
//! checkpoints a complete prefix, including the recent timestamped retry keys.
use super::*;
use sha2::{Digest, Sha256};
use std::io::Write;

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Checkpoint {
    pub seq: u64,
    recent: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct Entry {
    seq: u64,
    retry: bool,
    rows: Batch,
}

fn path(root: &Path, seq: u64) -> PathBuf {
    root.join(format!("write-{seq:020}.wal"))
}

impl Dataset {
    fn watermark(state: &State) -> Checkpoint {
        state
            .active
            .checkpoint
            .as_ref()
            .or_else(|| state.frozen.as_ref()?.checkpoint.as_ref())
            .or_else(|| state.index.as_ref()?.checkpoint.as_ref())
            .cloned()
            .unwrap_or_default()
    }

    pub(super) fn durable_batch(
        &self,
        mut rows: Batch,
        retry: bool,
        recovery: Option<u64>,
    ) -> Result<Value> {
        if recovery.is_none() && !self.effective.durable_writes {
            return Err("409 durable_writes required".into());
        }
        let mut count = 0;
        for (table, batch) in &mut rows {
            count += batch.len();
            if batch.is_empty() || count > 65536 {
                return Err("400 invalid batch size".into());
            }
            self.validate(table, batch)?;
        }
        if count == 0 {
            return Err("400 empty batch".into());
        }
        let data = serde_json::to_vec(&rows).map_err(storage)?;
        if data.len() > 16 << 20 {
            return Err("413 expanded batch too large".into());
        }
        let key = retry.then(|| hex::encode(Sha256::digest(&data)));
        let mut prepared = Vec::new();
        let monthly = self.profile.settings.partition.as_deref() == Some("month");
        for (table, batch) in rows {
            prepared.push((
                table.clone(),
                buffer::prepare(&self.plans[&table], batch, monthly)?,
            ));
        }
        let mut state = self.state.lock().unwrap();
        let mut mark = Self::watermark(&state);
        if let Some(key) = key {
            if mark.recent.contains(&key) {
                if recovery.is_some() {
                    return Err(storage("duplicate WAL record"));
                }
                sync_directory(&self.root).map_err(storage)?;
                return Ok(json!({"accepted":count,"duplicate":true}));
            }
            if mark.recent.len() >= 128 {
                mark.recent.remove(0);
            }
            mark.recent.push(key);
        }
        mark.seq = mark.seq.checked_add(1).ok_or("503 WAL sequence overflow")?;
        if let Some(seq) = recovery {
            if seq != mark.seq {
                return Err(storage("missing WAL record"));
            }
        } else {
            self.check_append(&state)?;
            let tmp = self.root.join(".write.pending");
            let mut f = crate::platform::private_options()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp)
                .map_err(storage)?;
            // Hash the metadata and the payload. Reuse the already serialized
            // rows so the retry key and durable representation agree.
            let prefix = format!("{{\"seq\":{},\"retry\":{},\"rows\":", mark.seq, retry);
            let digest = Sha256::new()
                .chain_update(prefix.as_bytes())
                .chain_update(&data)
                .chain_update(b"}")
                .finalize();
            f.write_all(&digest)
                .and_then(|_| f.write_all(prefix.as_bytes()))
                .and_then(|_| f.write_all(&data))
                .and_then(|_| f.write_all(b"}"))
                .and_then(|_| f.sync_all())
                .map_err(storage)?;
            drop(f);
            publish(tmp, path(&self.root, mark.seq)).map_err(storage)?;
        }
        // Advance in-memory sequence even if the directory barrier fails.
        // Never overwrite a record that may have reached disk.
        let a = &mut state.active;
        a.since.get_or_insert_with(Instant::now);
        a.bytes += data.len();
        a.count += count;
        a.checkpoint = Some(mark);
        for (name, batch) in prepared {
            buffer::append(
                a.chunks.entry(name).or_default(),
                batch,
                self.profile.settings.max_block_rows,
            );
        }
        if recovery.is_none() {
            sync_directory(&self.root).map_err(storage)?;
        }
        Ok(json!({"accepted":count,"durable":true}))
    }

    pub(super) fn recover_wal(&self) -> Result<()> {
        sync_directory(&self.root).map_err(storage)?;
        let checkpoint = Self::watermark(&self.state.lock().unwrap()).seq;
        let mut pending = BTreeSet::new();
        for entry in fs::read_dir(&self.root).map_err(storage)? {
            let file = entry.map_err(storage)?;
            let name = file.file_name();
            let text = name.to_string_lossy();
            if let Some(id) = text
                .strip_prefix("write-")
                .and_then(|s| s.strip_suffix(".wal"))
            {
                let seq = id.parse::<u64>().map_err(storage)?;
                if file.path() != path(&self.root, seq) {
                    return Err(storage("invalid WAL filename"));
                }
                if seq <= checkpoint {
                    fs::remove_file(file.path()).map_err(storage)?;
                } else {
                    pending.insert(seq);
                }
            }
        }
        for seq in pending {
            let bytes = fs::read(path(&self.root, seq)).map_err(storage)?;
            if bytes.len() < 32 || Sha256::digest(&bytes[32..]).as_slice() != &bytes[..32] {
                return Err(storage("WAL checksum mismatch"));
            }
            let entry: Entry = serde_json::from_slice(&bytes[32..]).map_err(storage)?;
            if entry.seq != seq {
                return Err(storage("WAL sequence mismatch"));
            }
            self.durable_batch(entry.rows, entry.retry, Some(seq))?;
        }
        Ok(())
    }

    pub(super) fn retire_wal(&self, previous: u64, next: u64) {
        for seq in previous + 1..=next {
            if let Err(e) = fs::remove_file(path(&self.root, seq)) {
                eprintln!("WAL cleanup deferred until reopen: {e}");
            }
        }
    }
}
