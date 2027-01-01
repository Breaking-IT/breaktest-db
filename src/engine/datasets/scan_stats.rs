//! Optional, disposable statistics for spans of immutable raw blocks.
//! These are parsed index pages and column statistics, never query responses. Only complete
//! spans may contribute. Edge blocks and pending rows are handled separately.
use super::*;
use crate::engine::memory;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};

const SHARDS: usize = 8;
type Key = [u8; 32];

pub(super) struct Group {
    pub lo: i64,
    pub hi: i64,
    pub key: Option<Box<[u8]>>,
    pub count: u32,
    pub sums: [i64; 4],
}

pub(super) enum Stats {
    Page(container::IndexPage),
    Groups { mask: u64, rows: Box<[Group]> },
    // At most 128 blocks of 8192 rows. Outliers use the ordinary scan.
    Histogram { bins: Box<[u32]>, nulls: u32 },
}

impl Stats {
    fn cost(&self) -> usize {
        // Both keys, queue, table slack and Arc overhead.
        256 + match self {
            Self::Page(page) => page.cost(),
            Self::Groups { rows, .. } => {
                std::mem::size_of_val(&**rows)
                    + rows
                        .iter()
                        .filter_map(|row| row.key.as_ref())
                        .map(|x| x.len() + 32)
                        .sum::<usize>()
            }
            Self::Histogram { bins, .. } => std::mem::size_of_val(&**bins),
        }
    }
}

#[derive(Default)]
struct Shard {
    entries: HashMap<Key, Arc<Stats>>,
    order: VecDeque<Key>,
    bytes: usize,
}

static CACHE: OnceLock<[Mutex<Shard>; SHARDS]> = OnceLock::new();

pub(in crate::engine) fn clear() {
    if let Some(shards) = CACHE.get() {
        for shard in shards {
            *shard.lock().unwrap() = Shard::default();
        }
    }
}

fn shard(key: Key) -> &'static Mutex<Shard> {
    &CACHE.get_or_init(Default::default)[key[0] as usize % SHARDS]
}

pub(super) fn get(key: Key) -> Option<Arc<Stats>> {
    shard(key).lock().unwrap().entries.get(&key).cloned()
}

pub(super) fn insert(key: Key, value: Stats) {
    let cap = (memory::limit() / 256).min(12 << 20) as usize / SHARDS;
    let cost = value.cost();
    if cost > cap / 4 {
        return;
    }
    let mut store = shard(key).lock().unwrap();
    if let Some(old) = store.entries.remove(&key) {
        store.bytes -= old.cost();
        store.order.retain(|k| k != &key);
    }
    while store.bytes + cost > cap {
        let oldest = store.order.pop_front().unwrap();
        store.bytes -= store.entries.remove(&oldest).unwrap().cost();
    }
    store.entries.insert(key, Arc::new(value));
    store.order.push_back(key);
    store.bytes += cost;
}

/// A checksummed parent supplies each leaf identity (including its deletion
/// mask and any schema widening). Also invalidate on external file changes.
/// No cache lock is held during I/O, decoding or evaluation of a predicate.
pub(super) fn key(
    file: &File,
    leaves: &[(container::Location, (i64, i64))],
    plan: &Plan,
    dimension: usize,
) -> Option<Key> {
    let meta = file.metadata().ok()?;
    let modified = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?;
    let mut hash = Sha256::new();
    hash.update(meta.len().to_le_bytes());
    hash.update(modified.as_nanos().to_le_bytes());
    hash.update([dimension as u8, plan.columns.len() as u8]);
    for (_, kind) in &plan.columns {
        hash.update([kind.len() as u8]);
        hash.update(kind.as_bytes());
    }
    for (loc, (lo, hi)) in leaves {
        if loc.digest.len() != 64 {
            return None;
        }
        hash.update(loc.digest.as_bytes());
        hash.update(lo.to_le_bytes());
        hash.update(hi.to_le_bytes());
    }
    Some(hash.finalize().into())
}
