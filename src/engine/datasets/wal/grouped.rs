//! Single and grouped publication for immutable WAL records. One caller owns publication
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
    reply: Option<mpsc::SyncSender<Result<Value>>>,
}

impl Job {
    fn answer(self, barrier: Result<()>) -> Result<Value> {
        let seq = self.decision?;
        barrier?;
        Ok(if seq.is_some() {
            json!({"accepted":self.count,"durable":true})
        } else if self.key.as_deref().is_some_and(|k| k.starts_with('r')) {
            json!({"accepted":self.count,"duplicate":true,"durable":true})
        } else {
            json!({"accepted":self.count,"duplicate":true})
        })
    }

    fn bound(&self) -> usize {
        let bytes = match &self.payload {
            Payload::Json(data) | Payload::Compressed(_, data) => data.len(),
        };
        // Include group manifest, SHA-256, sequence, and JSON wrapper.
        bytes
            + 160
            + if self.key.is_some() {
                REQUEST.len() + KEY_LEN
            } else {
                0
            }
    }
}

#[derive(Default)]
struct Pending {
    busy: bool,
    queue: VecDeque<Job>,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum Mode {
    Single,
    // Share an existing barrier opportunity, without adding a timer or
    // rejecting writers just because eight others are already waiting.
    Opportunistic,
    Gather,
}

pub(in crate::engine::datasets) struct Queue {
    mode: Mode,
    // In ordinary mode the writer owns the temporary file independently
    // of the state mutex. Grouped mode already has a single publisher.
    writer: Mutex<()>,
    producers: AtomicUsize,
    pending: Mutex<Pending>,
    changed: Condvar,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            mode: match std::env::var_os("BREAKTEST_DB_WAL_GROUP") {
                None => Mode::Opportunistic,
                Some(v) if v == "1" => Mode::Gather,
                Some(_) => Mode::Single,
            },
            writer: Mutex::new(()),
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
        (wal && self.mode == Mode::Gather).then(|| {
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
        let mut job = Job {
            prepared,
            count,
            logical,
            key,
            payload,
            decision: Ok(None),
            reply: None,
        };
        if self.mode == Mode::Single {
            let _writer = self.writer.lock().unwrap();
            let barrier = dataset.publish_group(std::slice::from_mut(&mut job), sync_directory);
            return job.answer(barrier);
        }
        let (reply, result) = mpsc::sync_channel(1);
        let mut pending = self.pending.lock().unwrap();
        while pending.queue.len() >= MAX_GROUP {
            if self.mode == Mode::Gather {
                return Err("429 dataset flush backlog".into());
            }
            pending = self.changed.wait(pending).unwrap();
        }
        job.reply = Some(reply);
        pending.queue.push_back(job);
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
            if self.mode == Mode::Gather
                && pending.queue.len() == 1
                && self.producers.load(Ordering::Relaxed) > 1
            {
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
                dataset.publish_group(&mut jobs, sync_directory)
            }))
            .unwrap_or_else(|_| Err(storage("WAL publication failed")));
            pending = self.pending.lock().unwrap();
            for mut job in jobs {
                let reply = job.reply.take().unwrap();
                let _ = reply.send(job.answer(barrier.clone()));
            }
            pending.busy = false;
            self.changed.notify_all();
        }
    }
}

impl Dataset {
    fn publish_group(
        &self,
        jobs: &mut [Job],
        sync: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<()> {
        let state = self.state.lock().unwrap();
        let mut mark = Self::watermark(&state);
        let previous = mark.seq;
        let (mut count, mut bytes) = (0, 0);
        for job in jobs.iter_mut() {
            if let Some(key) = &job.key {
                match duplicate(&mark, key) {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => {
                        job.decision = Err(error);
                        continue;
                    }
                }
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
                sync(&self.root).map_err(storage)?;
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
        let state = self.state.lock().unwrap();
        self.check_append(&state)?;
        if Self::watermark(&state).seq != previous {
            return Err(storage("WAL watermark changed during publication"));
        }
        publish(tmp, path(&self.root, mark.seq)).map_err(storage)?;
        // Only this publisher can advance the watermark. Until the barrier
        // completes, concurrent snapshots and flushes see the previous prefix
        // and cannot retire the new file. Durable datasets cannot be sealed.
        drop(state);
        let barrier = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sync(&self.root)))
            .map_err(|_| storage("WAL directory sync failed"))
            .and_then(|result| result.map_err(storage));
        // Even a failed barrier may have reached disk. Advance atomically
        // before reporting it, so a retry never overwrites the renamed file.
        let mut state = self.state.lock().unwrap();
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
        barrier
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
        return write_entry(out, seq, job.key.as_deref(), &job.payload);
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
        write_entry(&mut bytes, seq, job.key.as_deref(), &job.payload)?;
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
