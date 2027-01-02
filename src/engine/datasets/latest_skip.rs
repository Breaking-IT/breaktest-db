//! Exact group coverage for small immutable leaves. Never infer that a
//! group has disappeared from older data just because a recent leaf lacks it.
use super::*;
use std::collections::{HashMap, VecDeque};

type Key = ([u8; 32], Vec<usize>, u64);
pub(super) type Groups = Vec<(crate::Row, u64)>;
const ENTRY_BYTES: usize = 32768;
#[derive(Default)]
struct Cache {
    entries: HashMap<Key, Arc<Groups>>,
    fifo: VecDeque<Key>,
}
static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();

pub(in crate::engine) fn clear() {
    if let Some(cache) = CACHE.get() {
        *cache.lock().unwrap() = Cache::default();
    }
}

pub(super) fn find(hash: [u8; 32], dims: &[usize], mask: u64) -> Option<Arc<Groups>> {
    CACHE
        .get()?
        .lock()
        .unwrap()
        .entries
        .get(&(hash, dims.to_vec(), mask))
        .cloned()
}

pub(super) fn remember<'a>(
    hash: [u8; 32],
    dims: &[usize],
    mask: u64,
    keys: impl Iterator<Item = (&'a crate::Row, u64)>,
) {
    let limit = (crate::engine::memory::limit() / 128 / ENTRY_BYTES as u64).min(128) as usize;
    if limit == 0 {
        return;
    }
    let mut bytes = 512;
    let mut groups = Vec::new();
    for (key, present) in keys {
        bytes += 96 + key.len() * 48 + key.iter().flatten().map(Vec::len).sum::<usize>();
        if bytes > ENTRY_BYTES {
            return;
        }
        groups.push((key.clone(), present));
    }
    let id = (hash, dims.to_vec(), mask);
    let mut cache = CACHE.get_or_init(Default::default).lock().unwrap();
    if cache.entries.contains_key(&id) {
        return;
    }
    if cache.entries.len() >= limit {
        if let Some(old) = cache.fifo.pop_front() {
            cache.entries.remove(&old);
        }
    }
    cache.fifo.push_back(id.clone());
    cache.entries.insert(id, Arc::new(groups));
}
