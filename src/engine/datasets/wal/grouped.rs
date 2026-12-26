//! Optional group commit for immutable WAL records. One caller owns publication
//! while others prepare and queue their columns. Neither queue admission nor
//! the file sync exposes rows or acknowledges the write.
use super::*;
use std::collections::VecDeque;
use std::sync::{
    Condvar,
    atomic::{AtomicUsize, Ordering},
};

const MAGIC: &[u8; 4] = b"BTG\x01";
const MAX_GROUP: usize = 8;
const GATHER: Duration = Duration::from_micros(250);
// A single compressed binary record can be slightly larger than its
// 16 MiB input. Bound the group on disk as well as work retained in RAM.
pub(super) const FILE_LIMIT: usize = 18 << 20;
const LOGICAL_LIMIT: usize = 64 << 20;

struct Job {
    prepared: Vec<(String, buffer::Prepared)>,
    count: usize,
    logical: usize,
    key: Option<String>,
    payload: Payload,
    // None means a retry already included in the durability barrier.
    decision: Result<Option<u64>>,
    reply: mpsc::SyncSender<Result<Value>>,
}

impl Job {
    fn bound(&self) -> usize {
        let bytes = match &self.payload {
            Payload::Json(data) | Payload::Compressed(_, data) => data.len(),
        };
        // Include group manifest, SHA-256, sequence, and JSON wrapper.
        bytes + 160
    }
}

#[derive(Default)]
struct Pending {
    busy: bool,
    queue: VecDeque<Job>,
}

pub(in crate::engine::datasets) struct Queue {
    pub(super) enabled: bool,
    producers: AtomicUsize,
    pending: Mutex<Pending>,
    changed: Condvar,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            enabled: std::env::var_os("BREAKTEST_DB_WAL_GROUP").as_deref() == Some("1".as_ref()),
            producers: AtomicUsize::new(0),
            pending: Mutex::default(),
            changed: Condvar::new(),
        }
    }
}

pub(super) struct Producer<'a>(&'a Queue);
impl Drop for Producer<'_> {
    fn drop(&mut self) {
        self.0.producers.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Queue {
    pub(super) fn producer(&self, wal: bool) -> Option<Producer<'_>> {
        (wal && self.enabled).then(|| {
            self.producers.fetch_add(1, Ordering::Relaxed);
            Producer(self)
        })
    }

    pub(super) fn submit(
        &self,
        dataset: &Dataset,
        prepared: Vec<(String, buffer::Prepared)>,
        count: usize,
        logical: usize,
        key: Option<String>,
        payload: Payload,
    ) -> Result<Value> {
        let (reply, result) = mpsc::sync_channel(1);
        let mut pending = self.pending.lock().unwrap();
        if pending.queue.len() >= MAX_GROUP {
            return Err("429 dataset flush backlog".into());
        }
        pending.queue.push_back(Job {
            prepared,
            count,
            logical,
            key,
            payload,
            decision: Ok(None),
            reply,
        });
        self.changed.notify_all();
        loop {
            if let Ok(answer) = result.try_recv() {
                return answer;
            }
            if pending.busy {
                pending = self.changed.wait(pending).unwrap();
                continue;
            }
            pending.busy = true;
            // Do not wait on a lone producer. Give overlapping encoders
            // one bounded opportunity to join a newly started group.
            if pending.queue.len() == 1 && self.producers.load(Ordering::Relaxed) > 1 {
                pending = self
                    .changed
                    .wait_timeout_while(pending, GATHER, |p| {
                        p.queue.len() < MAX_GROUP.min(self.producers.load(Ordering::Relaxed))
                    })
                    .unwrap()
                    .0;
            }
            let mut jobs = Vec::new();
            let (mut physical, mut expanded) = (0, 0);
            while let Some(next) = pending.queue.front() {
                physical += next.bound();
                expanded += next.logical;
                if !jobs.is_empty() && (physical > FILE_LIMIT || expanded > LOGICAL_LIMIT) {
                    break;
                }
                jobs.push(pending.queue.pop_front().unwrap());
            }
            drop(pending);
            let barrier = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                dataset.publish_group(&mut jobs)
            }))
            .unwrap_or_else(|_| Err(storage("WAL publication failed")));
            pending = self.pending.lock().unwrap();
            for job in jobs {
                let answer = job.decision.and_then(|seq| {
                    barrier.clone()?;
                    Ok(if seq.is_some() {
                        json!({"accepted":job.count,"durable":true})
                    } else {
                        json!({"accepted":job.count,"duplicate":true})
                    })
                });
                let _ = job.reply.send(answer);
            }
            pending.busy = false;
            self.changed.notify_all();
        }
    }
}

impl Dataset {
    fn publish_group(&self, jobs: &mut [Job]) -> Result<()> {
        let state = self.state.lock().unwrap();
        let mut mark = Self::watermark(&state);
        let previous = mark.seq;
        let (mut count, mut bytes) = (0, 0);
        for job in jobs.iter_mut() {
            if job.key.as_ref().is_some_and(|k| mark.recent.contains(k)) {
                continue;
            }
            if let Err(error) = self.check_append_after(&state, count, bytes) {
                job.decision = Err(error);
                continue;
            }
            let Some(seq) = mark.seq.checked_add(1) else {
                job.decision = Err(storage("WAL sequence overflow"));
                continue;
            };
            mark.seq = seq;
            if let Some(key) = &job.key {
                if mark.recent.len() >= 128 {
                    mark.recent.remove(0);
                }
                mark.recent.push(key.clone());
            }
            job.decision = Ok(Some(seq));
            count += job.count;
            bytes += job.logical;
        }
        drop(state);
        if count == 0 {
            if jobs.iter().any(|job| job.decision.is_ok()) {
                sync_directory(&self.root).map_err(storage)?;
            }
            return Ok(());
        }
        // Only this leader can publish a WAL record. Flush and readers can
        // still run while the invisible temporary file is being synced.
        let tmp = self.root.join(".write.pending");
        let mut f = crate::platform::private_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(storage)?;
        write_group(&mut f, jobs)
            .and_then(|_| f.sync_all())
            .map_err(storage)?;
        drop(f);
        let mut state = self.state.lock().unwrap();
        self.check_append(&state)?;
        if Self::watermark(&state).seq != previous {
            return Err(storage("WAL watermark changed during publication"));
        }
        publish(tmp, path(&self.root, mark.seq)).map_err(storage)?;
        // A flush cannot split this prefix. Advance even on a directory
        // barrier error, so a retry never overwrites a possibly durable file.
        let active = &mut state.active;
        active.since.get_or_insert_with(Instant::now);
        active.bytes += bytes;
        active.count += count;
        active.checkpoint = Some(mark);
        for job in jobs {
            if let Ok(Some(_)) = job.decision {
                for (name, batch) in job.prepared.drain(..) {
                    buffer::append(
                        active.chunks.entry(name).or_default(),
                        batch,
                        self.profile.settings.max_block_rows,
                    );
                }
            }
        }
        sync_directory(&self.root).map_err(storage)
    }
}

// [manifest SHA-256][BTG1][count:u8][lengths:u32 LE][ordinary WAL records].
// The manifest binds both the lengths and the ordered inner checksums.
fn write_group(out: &mut impl Write, jobs: &[Job]) -> std::io::Result<()> {
    let entries: Vec<_> = jobs
        .iter()
        .filter_map(|job| match job.decision {
            Ok(Some(seq)) => Some((seq, job)),
            _ => None,
        })
        .collect();
    if let &[(seq, job)] = entries.as_slice() {
        return write_entry(out, seq, job.key.is_some(), &job.payload);
    }
    let mut bytes = Vec::with_capacity(entries.iter().map(|(_, job)| job.bound()).sum());
    bytes.resize(32, 0);
    bytes.extend_from_slice(MAGIC);
    bytes.push(entries.len() as u8);
    let offset = bytes.len();
    let header = offset + 4 * entries.len();
    bytes.resize(header, 0);
    let mut digest = Sha256::new();
    for (i, (seq, job)) in entries.into_iter().enumerate() {
        let start = bytes.len();
        write_entry(&mut bytes, seq, job.key.is_some(), &job.payload)?;
        let len = (bytes.len() - start) as u32;
        bytes[offset + 4 * i..offset + 4 * i + 4].copy_from_slice(&len.to_le_bytes());
        digest.update(&bytes[start..start + 32]);
    }
    digest.update(&bytes[32..header]);
    bytes[..32].copy_from_slice(&digest.finalize());
    out.write_all(&bytes)
}

pub(super) fn records(bytes: &[u8]) -> Result<Vec<&[u8]>> {
    if bytes.get(32..36) != Some(MAGIC.as_slice()) {
        return Ok(vec![bytes]);
    }
    let invalid = || storage("invalid WAL group");
    let count = *bytes.get(36).ok_or_else(invalid)? as usize;
    if !(2..=MAX_GROUP).contains(&count) || bytes.len() > FILE_LIMIT {
        return Err(invalid());
    }
    let header = 37 + 4 * count;
    let mut tail = bytes.get(header..).ok_or_else(invalid)?;
    let mut records = Vec::with_capacity(count);
    let mut digest = Sha256::new();
    for &len in bytes[37..header].as_chunks::<4>().0 {
        let record = tail
            .split_off(..u32::from_le_bytes(len) as usize)
            .ok_or_else(invalid)?;
        digest.update(record.get(..32).ok_or_else(invalid)?);
        records.push(record);
    }
    digest.update(&bytes[32..header]);
    if !tail.is_empty() || digest.finalize().as_slice() != &bytes[..32] {
        return Err(invalid());
    }
    Ok(records)
}

#[cfg(test)]
mod tests;
