//! Durability via immutable WAL records or direct container commits.
//! Both checkpoint a complete prefix, including recent timestamped retry keys.
mod binary;
mod grouped;
use super::*;
pub(super) use grouped::Queue;
use sha2::{Digest, Sha256};
use std::io::Write;

// Sample once per dataset open. Changing mode with pending direct appends
// could leave a gap between the durable checkpoint and the first WAL record.
pub(super) fn direct_enabled() -> bool {
    std::env::var_os("BREAKTEST_DB_DIRECT_COMMIT").as_deref() == Some("1".as_ref())
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Checkpoint {
    pub seq: u64,
    pub(super) recent: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct Entry {
    #[serde(skip)]
    request: Option<String>,
    seq: u64,
    retry: bool,
    rows: Batch,
}

const MAX_ROWS_BYTES: usize = 16 << 20;
const MAGIC: &[u8; 4] = b"BTW\x01";
const HEADER_BYTES: usize = MAGIC.len() + 8 + 1;

// Keep legacy tiny records and exceptionally large inputs as JSON. Each
// binary cell takes at most six times its compact JSON size including
// length markers, so the binary path stays below the 16 MiB replay cap.
const BINARY_LIMIT: usize = MAX_ROWS_BYTES / 6;
enum Payload {
    Json(Vec<u8>),
    Compressed(&'static [u8; 4], Vec<u8>),
}

// Only keyed records use the BTR envelope. The outer digest binds the
// request key and the ordinary WAL body in the same durability barrier.
const REQUEST: &[u8; 4] = b"BTR\x01";
const KEY_LEN: usize = 129;

pub(super) fn request_id<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

fn request_key(id: &str, table: &str, data: &buffer::Prepared, plan: &Plan) -> Result<String> {
    if id.is_empty() || id.len() > 128 || !id.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("400 invalid request_id".into());
    }
    // Hash typed cells, including null markers and boundaries. The dense
    // and generic decoders agree even when object order or escaping changes.
    let mut hash = Sha256::new();
    hash.update((table.len() as u64).to_le_bytes());
    hash.update(table.as_bytes());
    hash.update((data.ticks().len() as u64).to_le_bytes());
    for tick in data.ticks() {
        hash.update(tick.to_le_bytes());
    }
    for i in 1..plan.columns.len() {
        let mut lengths = [0u8; 1024];
        let mut used = 0;
        for size in data.lengths(i) {
            lengths[used..used + 4].copy_from_slice(&size.unwrap_or(u32::MAX).to_le_bytes());
            used += 4;
            if used == lengths.len() {
                hash.update(&lengths[..]);
                used = 0;
            }
        }
        hash.update(&lengths[..used]);
        hash.update(data.column_bytes(i));
    }
    Ok(format!(
        "r{}{}",
        hex::encode(Sha256::digest(id.as_bytes())),
        hex::encode(hash.finalize())
    ))
}

fn duplicate(mark: &Checkpoint, key: &str) -> Result<bool> {
    if key.starts_with('r') {
        if let Some(old) = mark.recent.iter().find(|old| old.starts_with(&key[..65])) {
            if old != key {
                return Err("409 request_id already used for different data".into());
            }
            return Ok(true);
        }
        return Ok(false);
    }
    Ok(mark.recent.iter().any(|old| old == key))
}

fn write_entry(
    out: &mut impl Write,
    seq: u64,
    key: Option<&str>,
    payload: &Payload,
) -> std::io::Result<()> {
    let retry = key.is_some();
    let request = key.filter(|k| k.starts_with('r'));
    let mut header = [0; HEADER_BYTES];
    let prefix;
    let (before, payload, after): (&[u8], &[u8], &[u8]) = match payload {
        Payload::Compressed(magic, frame) => {
            header[..4].copy_from_slice(*magic);
            header[4..12].copy_from_slice(&seq.to_le_bytes());
            header[12] = u8::from(retry);
            (&header, frame, b"")
        }
        Payload::Json(rows) => {
            prefix = format!("{{\"seq\":{seq},\"retry\":{retry},\"rows\":");
            (prefix.as_bytes(), rows, b"}")
        }
    };
    let mut digest = Sha256::new();
    if let Some(id) = request {
        digest.update(REQUEST);
        digest.update(id.as_bytes());
    }
    let digest = digest
        .chain_update(before)
        .chain_update(payload)
        .chain_update(after)
        .finalize();
    out.write_all(&digest)?;
    if let Some(id) = request {
        out.write_all(REQUEST)?;
        out.write_all(id.as_bytes())?;
    }
    out.write_all(before)?;
    out.write_all(payload)?;
    out.write_all(after)
}

fn read_entry(plans: &BTreeMap<String, Plan>, bytes: &[u8]) -> Result<Entry> {
    if bytes.len() < 32 || Sha256::digest(&bytes[32..]).as_slice() != &bytes[..32] {
        return Err(storage("WAL checksum mismatch"));
    }
    let mut body = &bytes[32..];
    let request = if let Some(rest) = body.strip_prefix(REQUEST) {
        let (key, payload) = rest
            .split_at_checked(KEY_LEN)
            .ok_or_else(|| storage("short request key"))?;
        if key[0] != b'r' || !key[1..].iter().all(u8::is_ascii_hexdigit) {
            return Err(storage("invalid request key"));
        }
        body = payload;
        Some(String::from_utf8(key.to_vec()).map_err(storage)?)
    } else {
        None
    };
    if !body.starts_with(MAGIC) && !body.starts_with(binary::MAGIC) {
        let mut entry: Entry = serde_json::from_slice(body).map_err(storage)?;
        entry.request = request;
        return Ok(entry);
    }
    if body.len() <= HEADER_BYTES || body[12] > 1 {
        return Err(storage("invalid WAL header"));
    }
    let seq = u64::from_le_bytes(body[4..12].try_into().unwrap());
    let data = zstd::bulk::decompress(&body[HEADER_BYTES..], MAX_ROWS_BYTES).map_err(storage)?;
    Ok(Entry {
        request,
        seq,
        retry: body[12] == 1,
        rows: if body.starts_with(MAGIC) {
            serde_json::from_slice(&data).map_err(storage)?
        } else {
            binary::decode(plans, &data)?
        },
    })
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
        rows: Batch,
        retry: bool,
        recovery: Option<u64>,
    ) -> Result<Value> {
        self.batch_with_id(rows, retry, recovery, None, None)
    }

    pub(super) fn request_batch(&self, rows: Batch, id: &str) -> Result<Value> {
        self.batch_with_id(rows, false, None, Some(id), None)
    }

    fn batch_with_id(
        &self,
        mut rows: Batch,
        retry: bool,
        recovery: Option<u64>,
        id: Option<&str>,
        replay_key: Option<String>,
    ) -> Result<Value> {
        if recovery.is_none() && !self.effective.durable_writes {
            return Err("409 durable_writes required".into());
        }
        let _producer = self
            .wal_queue
            .producer(!self.direct_commit && recovery.is_none());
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
        let mut canonical = if retry {
            Some(serde_json::to_vec(&rows).map_err(storage)?)
        } else {
            None
        };
        let logical = if let Some(data) = &canonical {
            data.len()
        } else {
            binary::json_size(&rows)?
        };
        if logical > MAX_ROWS_BYTES {
            return Err("413 expanded batch too large".into());
        }
        let key = canonical
            .as_ref()
            .map(|data| hex::encode(Sha256::digest(data)));
        let use_binary = (4096..=BINARY_LIMIT).contains(&logical);
        let log = !self.direct_commit && recovery.is_none();
        if log && !use_binary && canonical.is_none() {
            canonical = Some(serde_json::to_vec(&rows).map_err(storage)?);
        }
        let mut prepared = Vec::new();
        let monthly = self.profile.settings.partition.as_deref() == Some("month");
        for (table, batch) in rows {
            prepared.push((
                table.clone(),
                buffer::prepare(&self.plans[&table], batch, monthly)?,
            ));
        }
        let key = if let Some(id) = id {
            let (name, batch) = &prepared[0];
            Some(request_key(id, name, batch, &self.plans[name])?)
        } else {
            replay_key.or(key)
        };
        // Compression runs concurrently across producers before the sequence lock.
        let payload = if !log {
            None
        } else if use_binary {
            Some(Payload::Compressed(
                binary::MAGIC,
                binary::encode(&self.plans, &prepared, logical)?,
            ))
        } else {
            let data = canonical.unwrap();
            if logical > BINARY_LIMIT {
                let frame = zstd::bulk::compress(&data, 1).map_err(storage)?;
                if frame.len() < logical {
                    Some(Payload::Compressed(MAGIC, frame))
                } else {
                    Some(Payload::Json(data))
                }
            } else {
                Some(Payload::Json(data))
            }
        };
        self.commit_batch(prepared, count, logical, key, recovery, payload)
    }

    // The fallback is only for decoding. A failed WAL write must never
    // cause a second append, even if the directory barrier failed.
    pub(super) fn append_dense_json(&self, bytes: &[u8]) -> Option<Result<Value>> {
        if !self.effective.durable_writes || !(4096..=2 * BINARY_LIMIT).contains(&bytes.len()) {
            return None;
        }
        let _producer = self.wal_queue.producer(!self.direct_commit);
        let monthly = self.profile.settings.partition.as_deref() == Some("month");
        let (table, data, logical, id) = buffer::dense_json(&self.plans, bytes, monthly)?;
        if !(4096..=BINARY_LIMIT).contains(&logical) {
            return None;
        }
        let key = match id
            .map(|id| request_key(&id, &table, &data, &self.plans[&table]))
            .transpose()
        {
            Ok(key) => key,
            Err(error) => return Some(Err(error)),
        };
        let count = data.ticks().len();
        let prepared = vec![(table, data)];
        let payload = if self.direct_commit {
            None
        } else {
            match binary::encode(&self.plans, &prepared, logical) {
                Ok(bytes) => Some(Payload::Compressed(binary::MAGIC, bytes)),
                Err(error) => return Some(Err(error)),
            }
        };
        Some(self.commit_batch(prepared, count, logical, key, None, payload))
    }

    pub(super) fn parse_columns(
        &self,
        body: &[u8],
    ) -> Result<((String, buffer::Prepared, usize), bool)> {
        let settings = &self.profile.settings;
        let partition = settings
            .partition
            .as_deref()
            .ok_or("400 calendar storage required")?;
        let parse = |frame: &[u8]| buffer::columns(&self.plans, frame, partition == "month");
        let ((table, data, logical), encoded) = if let Some(frame) = body.strip_prefix(b"BTC\x01") {
            (parse(frame)?, false)
        } else if let Some(bytes) = body.strip_prefix(b"BTC\x02") {
            (buffer::decode_frame(bytes, parse)?, true)
        } else {
            return Err("400 unsupported column format".into());
        };
        if logical > MAX_ROWS_BYTES {
            return Err("413 expanded batch too large".into());
        }
        Ok(((table, data, logical), encoded))
    }

    // A validated column batch has the binary WAL layout, including nullable
    // cell lengths, so durable writes can reuse its compressed bytes.
    pub(super) fn append_columns(&self, body: &[u8]) -> Result<Value> {
        let _producer = self
            .wal_queue
            .producer(!self.direct_commit && self.effective.durable_writes);
        let ((table, data, logical), encoded) = self.parse_columns(body)?;
        let count = data.ticks().len();
        if !self.effective.durable_writes {
            return self.accept(&table, Vec::new(), Some(data), count, logical);
        }
        if self.direct_commit {
            return self.commit_batch(vec![(table, data)], count, logical, None, None, None);
        }
        let compressed = if encoded {
            body[4..].to_vec()
        } else {
            zstd::bulk::compress(&body[4..], 1).map_err(storage)?
        };
        self.commit_batch(
            vec![(table, data)],
            count,
            logical,
            None,
            None,
            Some(Payload::Compressed(binary::MAGIC, compressed)),
        )
    }

    fn commit_batch(
        &self,
        mut prepared: Vec<(String, buffer::Prepared)>,
        count: usize,
        logical: usize,
        key: Option<String>,
        recovery: Option<u64>,
        payload: Option<Payload>,
    ) -> Result<Value> {
        if recovery.is_none() && !self.direct_commit {
            let payload = payload.ok_or_else(|| storage("missing WAL payload"))?;
            return self
                .wal_queue
                .submit(self, prepared, count, logical, key, payload);
        }
        // Only direct publication and replay reach this point.
        let retry = key.is_some();
        let mut state = self.state.lock().unwrap();
        // Large direct appends build immutable blocks on the caller's thread.
        // No sequence or retry key is reserved until all encoding succeeds.
        // Admission must still recheck the watermark and backlog after relocking.
        let mut ready = Vec::new();
        let admit_direct = recovery.is_none() && !retry;
        if admit_direct {
            // Waiting can release the lock, so count preparers only afterwards.
            state = self.admit_append(state)?;
        }
        if recovery.is_none()
            && count >= 8192
            && self.profile.settings.max_block_rows >= 512
            && prepared.len() <= 8
            && state.preparing < group_commit::PREPARE_LIMIT
            && state.pipeline_busy()
        {
            state.preparing += 1;
            drop(state);
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> Result<()> {
                    for (name, batch) in prepared.drain(..) {
                        let mut chunks = Vec::new();
                        buffer::append(&mut chunks, batch, self.profile.settings.max_block_rows);
                        container::prepare_blocks(&chunks, &self.plans[&name].columns)?;
                        ready.push((name, chunks));
                    }
                    Ok(())
                }));
            state = self.state.lock().unwrap();
            state.preparing -= 1;
            self.prepared.notify_one();
            result.map_err(|_| storage("block preparation failed"))??;
        }
        // Waiting releases the state lock. Compute the sequence and retry
        // watermark only after admission, while holding it through staging.
        if admit_direct && !ready.is_empty() {
            state = self.admit_append(state)?;
        }
        let mut mark = Self::watermark(&state);
        if let Some(key) = key {
            if duplicate(&mark, &key)? {
                if recovery.is_some() {
                    return Err(storage("duplicate WAL record"));
                }
                // A concurrent retry can find the original key in a
                // frozen or active batch before publication.
                drop(state);
                self.group_commit(mark.seq)?;
                return Ok(if key.starts_with('r') {
                    json!({"accepted":count,"duplicate":true,"durable":true})
                } else {
                    json!({"accepted":count,"duplicate":true})
                });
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
        } else if retry {
            self.check_append(&state)?;
        }
        let a = &mut state.active;
        a.since.get_or_insert_with(Instant::now);
        a.bytes += logical;
        a.count += count;
        let seq = mark.seq;
        a.checkpoint = Some(mark);
        for (name, chunks) in ready {
            a.chunks.entry(name).or_default().extend(chunks);
        }
        for (name, batch) in prepared {
            buffer::append(
                a.chunks.entry(name).or_default(),
                batch,
                self.profile.settings.max_block_rows,
            );
        }
        // Recovery stages the previous writer's WAL prefix before admitting
        // new appends. Its records already protect that prefix until flush.
        if recovery.is_none() {
            self.direct_arrival(&mut state, seq, count);
            drop(state);
            self.group_commit(seq)?;
        }
        Ok(json!({"accepted":count,"durable":true}))
    }

    pub(super) fn recover_wal(&self) -> Result<u64> {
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
        let last = pending.last().copied().unwrap_or(checkpoint);
        for seq in pending {
            let file = path(&self.root, seq);
            if file.metadata().map_err(storage)?.len() > grouped::FILE_LIMIT as u64 {
                return Err(storage("oversized WAL file"));
            }
            let bytes = fs::read(file).map_err(storage)?;
            // A group is named by its final sequence. Only a fully verified
            // prefix may leave Dataset::open; no flush runs during recovery.
            let records = grouped::records(&bytes)?;
            let first = seq
                .checked_sub((records.len() - 1) as u64)
                .ok_or_else(|| storage("invalid WAL sequence"))?;
            for (i, record) in records.into_iter().enumerate() {
                let entry = read_entry(&self.plans, record)?;
                if entry.seq != first + i as u64 {
                    return Err(storage("WAL sequence mismatch"));
                }
                self.batch_with_id(
                    entry.rows,
                    entry.retry && entry.request.is_none(),
                    Some(entry.seq),
                    None,
                    entry.request,
                )?;
            }
        }
        Ok(last)
    }

    pub(super) fn retire_wal(&self, previous: u64, next: u64) {
        // Sequences inside an immutable group have no separate file.
        for seq in previous + 1..=next {
            if let Err(e) = fs::remove_file(path(&self.root, seq))
                && e.kind() != std::io::ErrorKind::NotFound
            {
                eprintln!("WAL cleanup deferred until reopen: {e}");
            }
        }
    }
}

#[test]
fn column_frames_preserve_wal_replay_and_reject_malformed_batches() {
    let dir = std::env::temp_dir().join(format!("column-wal-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,"durable_writes":true},
        "tables":{"a":[["time","timestamp_us",false],["tag","text",false],["v","int64",false]]}});
    let store = Store::default();
    store
        .dispatch(
            &dir,
            "/datasets/test/create",
            &serde_json::to_vec(&profile).unwrap(),
            false,
            None,
        )
        .unwrap();
    let root = dir.join(".datasets/dataset-test");
    let dataset = Dataset::open_with_direct(root.clone(), false, false).unwrap();
    let rows = json!({"a":[[10,"ø\n",i64::MIN],[1,"",i64::MAX]]});
    let mut frame = b"\x01a\x02\0\0\0".to_vec();
    frame.extend(10i64.to_le_bytes());
    frame.extend((-9i64).to_le_bytes());
    frame.extend(3u32.to_le_bytes());
    frame.extend(0u32.to_le_bytes());
    frame.extend("ø\n".as_bytes());
    frame.extend(i64::MIN.to_be_bytes());
    frame.extend(i64::MAX.to_be_bytes());
    let plain = [b"BTC\x01".as_slice(), &frame].concat();
    let compressed = [
        b"BTC\x02".as_slice(),
        &zstd::bulk::compress(&frame, 1).unwrap(),
    ]
    .concat();
    for body in [&plain, &compressed] {
        for n in 0..body.len() {
            assert!(dataset.append_columns(&body[..n]).is_err());
        }
        let mut bad = body.clone();
        bad.push(0);
        assert!(dataset.append_columns(&bad).is_err());
    }
    for (offset, byte) in [(5, 1), (17, 0x80), (29, 1), (34, 255)] {
        let mut bad = plain.clone();
        bad[offset] = byte;
        assert!(dataset.append_columns(&bad).is_err());
    }
    assert_eq!(dataset.state.lock().unwrap().active.count, 0);
    for (seq, body) in [(1, &plain), (2, &compressed)] {
        assert_eq!(dataset.append_columns(body).unwrap()["durable"], true);
        let entry = read_entry(&dataset.plans, &fs::read(path(&root, seq)).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(entry.rows).unwrap(), rows);
    }
    let bytes = 2 * serde_json::to_vec(&rows).unwrap().len();
    assert_eq!(dataset.state.lock().unwrap().active.bytes, bytes);
    drop(dataset);
    let restored = Dataset::open_with_direct(root, false, false).unwrap();
    assert_eq!(restored.state.lock().unwrap().active.count, 4);
    assert_eq!(restored.state.lock().unwrap().active.bytes, bytes);
    drop(restored);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn direct_commit_checkpoints_inherited_logs_and_retries_before_return() {
    let dir = std::env::temp_dir().join(format!("direct-replay-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,"durable_writes":true},
        "tables":{"a":[["time","timestamp_us",false],["v","int64",false]]}});
    Store::default()
        .dispatch(
            &dir,
            "/datasets/test/create",
            &serde_json::to_vec(&profile).unwrap(),
            false,
            None,
        )
        .unwrap();
    let root = dir.join(".datasets/dataset-test");
    let open = |direct| Dataset::open_with_direct(root.clone(), false, direct).unwrap();
    let query = json!({"table":"a","start":0,"end":10,"interval":10,
        "aggregates":[["count","v"],["sum","v"]]});
    let rows = |t: i64| BTreeMap::from([("a".to_owned(), vec![vec![json!(t), json!(t)]])]);
    let d = open(false);
    d.durable_batch(rows(1), true, None).unwrap();
    assert!(path(&root, 1).exists());
    drop(d);

    let profile_bytes = fs::read(root.join("profile.json")).unwrap();
    let d = open(true);
    assert_eq!(d.recovered_seq, 1);
    assert!(!path(&root, 1).exists());
    assert_eq!(
        d.aggregate(&query, None).unwrap()["rows"],
        json!([[0, 1, 1]])
    );
    assert_eq!(
        d.durable_batch(rows(2), true, None).unwrap()["durable"],
        true
    );
    assert!(!path(&root, 2).exists());
    for t in 1..=2 {
        assert_eq!(
            d.durable_batch(rows(t), true, None).unwrap()["duplicate"],
            true
        );
    }

    // Prevent publication and check that a duplicate cannot acknowledge
    // an uncommitted key from the failed batch.
    let pending = root.join(".catalog.pending");
    fs::create_dir(&pending).unwrap();
    assert!(d.durable_batch(rows(3), true, None).is_err());
    assert!(d.durable_batch(rows(3), true, None).is_err());
    assert_eq!(
        d.aggregate(&query, None).unwrap()["rows"],
        json!([[0, 2, 3]])
    );
    fs::remove_dir(pending).unwrap();
    d.persist(false).unwrap();
    assert_eq!(
        d.durable_batch(rows(3), true, None).unwrap()["duplicate"],
        true
    );
    drop(d);

    let d = open(false);
    assert_eq!(fs::read(root.join("profile.json")).unwrap(), profile_bytes);
    assert_eq!(
        d.durable_batch(rows(2), true, None).unwrap()["duplicate"],
        true
    );
    d.durable_batch(rows(4), true, None).unwrap();
    assert!(path(&root, 4).exists());
    drop(d);
    let d = open(true);
    assert_eq!(
        d.durable_batch(rows(4), true, None).unwrap()["duplicate"],
        true
    );
    assert!(!path(&root, 4).exists());
    assert_eq!(
        d.aggregate(&query, None).unwrap()["rows"],
        json!([[0, 4, 10]])
    );
    drop(d);
    fs::remove_dir_all(dir).unwrap();
}
