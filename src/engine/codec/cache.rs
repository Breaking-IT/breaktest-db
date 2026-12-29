//! Process-wide second-touch cache for projected columns. Only the decompressed
//! bytes are shared. Cursors, dictionary materialization and filters stay local.
//! Always read the current compressed bytes. A path or offset can be reused,
//! and a checksum in a damaged column header is not proof of an intact frame.
#[cfg(test)]
use super::{Digest, Sha256};
use crate::engine::memory;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

const SHARDS: usize = 16;
const MAX_COLUMN: usize = 2 << 20;
const ENTRY_OVERHEAD: usize = 384;
const HISTORY: usize = 16384;
const SPARSE_LIMIT: usize = 16;
type Key = ([u8; 32], bool);
type Bytes = Arc<Vec<u8>>;

fn budget(limit: u64, working: u64) -> usize {
    let headroom = limit.saturating_sub(working);
    if headroom < (limit / 8).max(64 << 20) {
        return 0;
    }
    (256 << 20).min(limit / 8).min(headroom / 4) as usize / SHARDS
}

struct Entry {
    frame: Box<[u8]>,
    data: Bytes,
    referenced: bool,
}
impl Entry {
    fn charge(&self) -> usize {
        self.frame.len() + self.data.capacity() + ENTRY_OVERHEAD
    }
}

#[derive(Default)]
struct Shard {
    entries: HashMap<Key, Entry>,
    clock: VecDeque<Key>,
    bytes: usize,
    sparse: Vec<(u16, u16)>,
    history: Vec<u16>,
    misses: u8,
}

impl Shard {
    fn trim(&mut self, max: usize) {
        while self.bytes > max {
            let key = self.clock.pop_front().unwrap();
            let e = self.entries.get_mut(&key).unwrap();
            if std::mem::take(&mut e.referenced) {
                self.clock.push_back(key);
            } else {
                self.bytes -= self.entries.remove(&key).unwrap().charge();
            }
        }
        if max == 0 {
            *self = Self::default();
        }
    }

    fn lookup(&mut self, key: Key, raw: usize, frame: &[u8]) -> Option<Bytes> {
        let entry = self.entries.get_mut(&key)?;
        if entry.data.len() != raw || entry.frame.as_ref() != frame {
            return None;
        }
        entry.referenced = true;
        Some(Arc::clone(&entry.data))
    }

    // Fingerprint collisions only admit extra entries, never produce a hit.
    fn repeat(&mut self, digest: &[u8; 32]) -> bool {
        let i = u16::from_le_bytes([digest[1], digest[2]]) as usize % HISTORY;
        let tag = u16::from_le_bytes([digest[3], digest[4]]).max(1);
        // Small embedded stores touch few columns per shard. Preserve the same
        // slots and collision policy without allocating 32 KiB on first use.
        if self.history.is_empty() {
            if let Some((_, old)) = self.sparse.iter_mut().find(|(slot, _)| *slot as usize == i) {
                return std::mem::replace(old, tag) == tag;
            }
            if self.sparse.len() < SPARSE_LIMIT {
                self.sparse.push((i as u16, tag));
                return false;
            }
            self.history.resize(HISTORY, 0);
            for (slot, old) in std::mem::take(&mut self.sparse) {
                self.history[slot as usize] = old;
            }
        }
        std::mem::replace(&mut self.history[i], tag) == tag
    }

    fn insert(&mut self, key: Key, frame: &[u8], data: Bytes, max: usize) {
        if self.entries.contains_key(&key) {
            return;
        }
        let charge = data.capacity() + frame.len() + ENTRY_OVERHEAD;
        if charge >= max {
            return;
        }
        self.trim(max - charge);
        self.entries.insert(
            key,
            Entry {
                frame: frame.into(),
                data,
                referenced: false,
            },
        );
        self.clock.push_back(key);
        self.bytes += charge;
    }
}

static POPULATED: AtomicBool = AtomicBool::new(false);
static CACHE: OnceLock<[Mutex<Shard>; SHARDS]> = OnceLock::new();
pub(in crate::engine) fn clear() {
    if !POPULATED.swap(false, Ordering::Relaxed) {
        return;
    }
    if let Some(shards) = CACHE.get() {
        for shard in shards {
            shard.lock().unwrap().trim(0);
        }
    }
}

pub(super) struct Admission<'a> {
    shard: &'static Mutex<Shard>,
    key: Key,
    frame: &'a [u8],
}

impl Admission<'_> {
    fn save(self, data: Bytes) {
        let max = budget(memory::limit(), memory::working());
        let mut shard = self.shard.lock().unwrap();
        shard.insert(self.key, self.frame, data, max);
        POPULATED.store(true, Ordering::Relaxed);
    }
    pub(super) fn save_verified(self, data: Bytes) {
        // The decoder checked the column hash before calling us.
        self.save(data);
    }
    pub(super) fn save_dataset(self, data: &[u8]) {
        // Verified containers normally skip per-column hashes. Only cache
        // bytes we can safely share with hash-checking segment readers.
        if super::frame_digest(data) == self.key.0 {
            self.save(Arc::new(data.to_vec()));
        }
    }
}

// The stream and bulk decoders can accept different frame sequences.
// Keep their identities separate even for equal data.
pub(super) fn probe<'a>(
    digest: &[u8],
    raw: usize,
    frame: &'a [u8],
    stream: bool,
) -> Result<Bytes, Option<Admission<'a>>> {
    if !(1024..=MAX_COLUMN).contains(&raw) || frame.len() > MAX_COLUMN {
        return Err(None);
    }
    let max = budget(memory::limit(), memory::working());
    if max == 0 {
        clear();
        return Err(None);
    }
    let key = (digest.try_into().unwrap(), stream);
    let shard = &CACHE.get_or_init(Default::default)[digest[0] as usize % SHARDS];
    let mut state = shard.lock().unwrap();
    if state.bytes > max {
        state.trim(max);
    }
    if let Some(data) = state.lookup(key, raw, frame) {
        return Ok(data);
    }
    let charge = raw + frame.len() + ENTRY_OVERHEAD;
    if charge >= max || !state.repeat(&key.0) {
        return Err(None);
    }
    // A repeating scan larger than the cache would otherwise evict each
    // column just before its next use. Sample replacements after filling.
    if state.bytes + charge > max {
        state.misses = state.misses.wrapping_add(1);
        if state.misses % 16 != 0 {
            return Err(None);
        }
    }
    Err(Some(Admission { shard, key, frame }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn warm_projection_still_rejects_modified_frames() {
        use super::super::adaptive::project::{Block, Decoder};
        let raw = vec![19u8; 4096];
        let frame = zstd::bulk::compress(&raw, 1).unwrap();
        let mut block = b"BTC4".to_vec();
        for n in [1u32, 1, raw.len() as u32, frame.len() as u32] {
            block.extend(n.to_be_bytes());
        }
        block.extend(Sha256::digest(&raw));
        block.extend(&frame);
        let mut decoder = Decoder::new().unwrap();
        for _ in 0..3 {
            decoder
                .scan(Block::Segment(&block), 1, 1, |_, _, data| {
                    assert_eq!(data, raw);
                    Ok(())
                })
                .unwrap();
        }
        // Keep the original raw checksum while damaging the zstd magic.
        block[52] ^= 0xff;
        assert!(
            decoder
                .scan(Block::Segment(&block), 1, 1, |_, _, _| Ok(()))
                .is_err()
        );
    }
    #[test]
    fn small_history_preserves_second_touches_across_promotion() {
        let mut shard = Shard::default();
        let mut digest = [0; 32];
        for i in 0..SPARSE_LIMIT {
            digest[1] = i as u8;
            assert!(!shard.repeat(&digest));
        }
        assert_eq!(shard.history.capacity(), 0);
        digest[3] = 2;
        assert!(!shard.repeat(&digest)); // same slot, new tag
        assert!(shard.repeat(&digest));
        digest[1] = SPARSE_LIMIT as u8;
        assert!(!shard.repeat(&digest));
        assert!(shard.sparse.is_empty());
        for i in 0..=SPARSE_LIMIT {
            digest[1] = i as u8;
            digest[3] = if i < SPARSE_LIMIT - 1 { 0 } else { 2 };
            assert!(shard.repeat(&digest));
        }
    }

    #[test]
    fn exact_identity_and_second_touch() {
        let mut shard = Shard::default();
        let k = ([3; 32], false);
        assert!(!shard.repeat(&k.0));
        assert!(shard.repeat(&k.0));
        shard.insert(k, b"frame", Arc::new(vec![8; 4096]), 65536);
        assert!(shard.lookup(k, 4096, b"frame").is_some());
        assert!(shard.lookup(k, 4096, b"fraMe").is_none());
        assert!(shard.lookup(k, 8192, b"frame").is_none());
        assert!(shard.lookup((k.0, true), 4096, b"frame").is_none());
    }
    #[test]
    fn eviction_preserves_active_reader_and_yields_to_pressure() {
        let mut shard = Shard::default();
        for i in 1..=2 {
            shard.insert(([i; 32], false), b"x", Arc::new(vec![i; 1024]), 3000);
        }
        let held = shard.lookup(([1; 32], false), 1024, b"x").unwrap();
        shard.insert(([3; 32], false), b"x", Arc::new(vec![3; 1024]), 3000);
        assert!(shard.bytes <= 3000);
        assert!(shard.entries.contains_key(&([1; 32], false)));
        assert!(!shard.entries.contains_key(&([2; 32], false)));
        shard.trim(budget(256 << 20, 212 << 20));
        assert_eq!(shard.bytes, 0);
        assert!(shard.entries.is_empty());
        assert_eq!(held[0], 1);
        assert!(budget(256 << 20, 32 << 20) < budget(4096 << 20, 32 << 20));
    }
}
