//! Compact bucket transitions for fully covered immutable blocks. Keep runs
//! in physical order, including returns to an earlier bucket on late data.
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use std::collections::{HashMap, VecDeque};

const SHARDS: usize = 16;
type Key = ([u8; 32], i64, i64);
type Runs = Arc<[(i64, usize)]>; // representative time and exclusive row end
#[derive(Default)]
struct Shard {
    entries: HashMap<Key, Runs>,
    fifo: VecDeque<Key>,
}
static CACHE: OnceLock<[Mutex<Shard>; SHARDS]> = OnceLock::new();

pub(in crate::engine) fn clear() {
    if let Some(shards) = CACHE.get() {
        for shard in shards {
            *shard.lock().unwrap() = Shard::default();
        }
    }
}

pub(super) fn read(
    frame: &container::Frame,
    block: project::Block<'_>,
    width: usize,
    decoder: &mut project::Decoder,
    interval: i64,
    origin: i64,
) -> Result<Runs> {
    let mut hash = [0; 32];
    hex::decode_to_slice(frame.digest(), &mut hash).map_err(storage)?;
    let key = (hash, interval, origin.rem_euclid(interval));
    let shard = &CACHE.get_or_init(Default::default)[hash[0] as usize % SHARDS];
    if let Some(runs) = shard.lock().unwrap().entries.get(&key) {
        return Ok(runs.clone());
    }
    let mut runs = Vec::new();
    decoder.scan(block, width, 1, |_, n, data| {
        let times = project::times(data, n);
        let mut start = 0;
        while start < n {
            let time = times[start];
            let delta = (time as i128 - origin as i128).rem_euclid(interval as i128);
            let lower = time - delta as i64;
            let mut end = start + 1;
            while end < n && times[end] >= lower && times[end].abs_diff(lower) < interval as u64 {
                end += 1;
            }
            runs.push((time, end));
            start = end;
        }
        Ok(())
    })?;
    let runs: Runs = runs.into();
    // At most 24 transitions per retained entry. Allow 640 bytes including
    // both keys and map overhead, under 1/128 of the configured memory limit.
    let cap = (memory::limit() / 128 / 640).min(12288) as usize / SHARDS;
    if runs.len() <= 24 && cap > 0 {
        let mut cache = shard.lock().unwrap();
        if !cache.entries.contains_key(&key) {
            while cache.entries.len() >= cap {
                let victim = cache.fifo.pop_front().unwrap();
                cache.entries.remove(&victim);
            }
            cache.fifo.push_back(key);
            cache.entries.insert(key, runs.clone());
        }
    }
    Ok(runs)
}
