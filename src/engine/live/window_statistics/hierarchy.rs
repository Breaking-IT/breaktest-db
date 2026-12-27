//! Lazy, per-sealed-run exact histograms. Cache the exact window first.
//! Build up to eight child tiles when overlapping reads show reuse.
//! No decoded data is persisted and the cache never outlives its State.
use super::*;
use crate::engine::memory;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

// One shared LRU and byte budget. Studio excludes failed durations,
// while Platform includes them. Counts and failure totals use all rows.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    Requests { successful_only: bool },
    Transactions { successful_only: bool },
}
type Range = (Source, i64, i64);
type Label = (Option<String>, Option<String>);
type Frozen = Vec<(Label, i64, i64, Vec<(i64, u64)>)>;
static USED: AtomicUsize = AtomicUsize::new(0);

struct Tile {
    span: Range,
    data: Frozen,
    bytes: usize,
}

impl Drop for Tile {
    fn drop(&mut self) {
        USED.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub(in crate::engine::live) struct Cache(Mutex<VecDeque<Arc<Tile>>>);

fn budget() -> usize {
    let limit = memory::limit();
    let spare = limit.saturating_sub(memory::working());
    if spare < (limit / 8).max(32 << 20) {
        return 0;
    }
    (limit / 16).min(spare / 8).min(128 << 20) as usize
}

impl Cache {
    fn lookup(&self, span: Range) -> Option<Arc<Tile>> {
        let mut entries = self.0.lock().ok()?;
        let i = entries.iter().position(|t| t.span == span)?;
        let tile = entries.remove(i)?;
        entries.push_back(tile.clone());
        Some(tile)
    }

    fn save(&self, span: Range, groups: &Groups, budget: usize) {
        let per_run = budget.min(32 << 20);
        let mut bytes = 256;
        for ((a, b), g) in groups {
            bytes += 256
                + a.as_ref().map_or(0, String::len)
                + b.as_ref().map_or(0, String::len)
                + g.bin_slots() * 16;
            if bytes > per_run / 4 {
                return;
            }
        }
        let Ok(mut entries) = self.0.lock() else {
            return;
        };
        if entries.iter().any(|t| t.span == span) {
            return;
        }
        let mut occupied: usize = entries.iter().map(|t| t.bytes).sum();
        while entries.len() >= 128 || occupied + bytes > per_run {
            let Some(t) = entries.pop_front() else {
                break;
            };
            occupied -= t.bytes;
        }
        if USED
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n + bytes <= budget).then_some(n + bytes)
            })
            .is_err()
        {
            return;
        }
        let mut tile = Tile {
            span,
            bytes,
            data: Vec::new(),
        };
        drop(entries);
        tile.data = groups
            .iter()
            .map(|(key, g)| (key.clone(), g.count, g.failed, g.freeze()))
            .collect();
        if let Ok(mut entries) = self.0.lock() {
            if entries.len() < 128
                && entries.iter().map(|t| t.bytes).sum::<usize>() + bytes <= per_run
                && !entries.iter().any(|t| t.span == span)
            {
                entries.push_back(Arc::new(tile));
            }
        }
    }

    // A cold query only needs one accumulator per series. Avoid building,
    // merging and freezing child histograms until the caller starts panning.
    // A zoom sharing only the left edge should not pay that cost either.
    fn should_tile(&self, source: Source, start: i64, end: i64, width: i64) -> bool {
        self.0.lock().is_ok_and(|entries| {
            entries.iter().any(|tile| {
                let (kind, a, b) = tile.span;
                if kind != source || a >= end || b <= start {
                    return false;
                }
                // Reuse an existing aligned tile, including a partial last
                // tile, or start caching children on a same-size pan.
                (a >= start && (a - start) % width == 0 && b == a.saturating_add(width).min(end))
                    || (b - a == end - start && a != start)
            })
        })
    }

    fn reduce(
        &self,
        source: Source,
        start: i64,
        end: i64,
        budget: usize,
        mut scan: impl FnMut(i64, i64, i64, usize) -> Vec<Groups>,
    ) -> Groups {
        if budget == 0 {
            if let Ok(mut entries) = self.0.lock() {
                entries.clear();
            }
            return scan(start, end, 0, 1).pop().unwrap();
        }
        let mut result = Groups::new();
        if let Some(tile) = self.lookup((source, start, end)) {
            tile.add_to(&mut result);
            return result;
        }
        // Widths grow by powers of eight. Each tile is half-open and
        // anchored at the user's left edge, including fractional seconds.
        let mut width = 1_000_000;
        while width < (end - start + 7) / 8 {
            width *= 8;
        }
        if width >= end - start || !self.should_tile(source, start, end, width) {
            result = scan(start, end, 0, 1).pop().unwrap();
        } else {
            // Coalesce adjacent misses so a cold window reads each storage
            // block once. Keep hits out of the scan when panning.
            let mut left = start;
            while left < end {
                let mut right = left.saturating_add(width).min(end);
                if let Some(tile) = self.lookup((source, left, right)) {
                    tile.add_to(&mut result);
                    left = right;
                    continue;
                }
                let mut count = 1;
                while right < end {
                    let next = right.saturating_add(width).min(end);
                    if self.lookup((source, right, next)).is_some() {
                        break;
                    }
                    right = next;
                    count += 1;
                }
                let parts = scan(left, right, width, count);
                assert_eq!(parts.len(), count);
                for part in parts {
                    let next = left.saturating_add(width).min(end);
                    self.save((source, left, next), &part, budget);
                    for (label, g) in part {
                        result.entry(label).or_default().merge(g);
                    }
                    left = next;
                }
            }
        }
        self.save((source, start, end), &result, budget);
        result
    }
}

impl Tile {
    fn add_to(&self, out: &mut Groups) {
        for (label, count, failed, bins) in &self.data {
            let g = out.entry(label.clone()).or_default();
            g.count += count;
            g.failed += failed;
            for &(ms, n) in bins {
                g.add_bin(ms, n);
            }
        }
    }
}

pub(super) fn query(
    s: &State,
    source: Source,
    start: i64,
    end: i64,
    mut scan: impl FnMut(i64, i64, i64, usize) -> Vec<Groups>,
) -> Groups {
    if !s.sealed || start < 0 || end <= start || end > MAX_SECONDS * 1_000_000 {
        return scan(start, end, 0, 1).pop().unwrap();
    }
    s.windows.reduce(source, start, end, budget(), scan)
}

#[test]
fn shifted_windows_reuse_tiles_without_rounding_or_losing_errors() {
    let cache = Cache::default();
    let start = 57;
    let budget = 4 << 20;
    let calls = std::cell::Cell::new(0);
    let read = |a, b, width, count| {
        calls.set(calls.get() + 1);
        let mut groups: Vec<_> = (0..count).map(|_| Groups::new()).collect();
        for i in 0..80 {
            let t = start + i * 1_000_000;
            if a <= t && t < b {
                let index = if count == 1 {
                    0
                } else {
                    ((t - a) / width) as usize
                };
                let g = groups[index].entry((None, Some("api".into()))).or_default();
                g.count += 1;
                g.failed += i % 2;
                g.add_bin(i - 1, 1);
            }
        }
        groups
    };
    for (shift, expected) in [(0, 1), (0, 1), (8, 2)] {
        let a = start + shift * 1_000_000;
        let result = cache.reduce(
            Source::Requests {
                successful_only: false,
            },
            a,
            a + 64_000_000,
            budget,
            read,
        );
        assert_eq!(calls.get(), expected);
        let g = result.values().next().unwrap();
        assert_eq!((g.count, g.failed), (64, 32));
        assert_eq!(
            g.freeze(),
            (shift..shift + 64).map(|i| (i - 1, 1)).collect::<Vec<_>>()
        );
    }
    cache.reduce(
        Source::Requests {
            successful_only: false,
        },
        start,
        start + 64_000_000,
        0,
        read,
    );
    assert_eq!(calls.get(), 3);
    assert!(cache.0.lock().unwrap().is_empty());
}

impl Group {
    fn bin_slots(&self) -> usize {
        self.sparse.len() + self.dense.len()
    }
    fn freeze(&self) -> Vec<(i64, u64)> {
        let mut bins = Vec::with_capacity(self.bin_slots());
        bins.extend(self.sparse.iter().map(|(&x, &n)| (x, n)));
        bins.extend(
            self.dense
                .iter()
                .enumerate()
                .filter(|(_, n)| **n != 0)
                .map(|(i, &n)| (i as i64, n)),
        );
        bins
    }
    fn add_bin(&mut self, ms: i64, n: u64) {
        *self.sparse.entry(ms).or_default() += n;
    }
}

#[test]
fn partial_final_tile_and_interior_hit_split_the_scan() {
    let cache = Cache::default();
    let budget = 4 << 20;
    cache.save(
        (
            Source::Requests {
                successful_only: false,
            },
            1_000_000,
            2_000_000,
        ),
        &Groups::new(),
        budget,
    );
    let mut scans = vec![];
    cache.reduce(
        Source::Requests {
            successful_only: false,
        },
        0,
        3_000_001,
        budget,
        |a, b, _, count| {
            scans.push((a, b, count));
            (0..count).map(|_| Groups::new()).collect()
        },
    );
    assert_eq!(scans, [(0, 1_000_000, 1), (2_000_000, 3_000_001, 2)]);
    assert!(
        cache
            .lookup((
                Source::Requests {
                    successful_only: false
                },
                3_000_000,
                3_000_001
            ))
            .is_some()
    );
}

#[test]
fn same_window_keeps_source_and_failed_duration_policy_separate() {
    let cache = Cache::default();
    let budget = 4 << 20;
    for successful_only in [false, true] {
        for source in [
            Source::Requests { successful_only },
            Source::Transactions { successful_only },
        ] {
            let time = if matches!(source, Source::Requests { .. }) {
                17
            } else {
                23
            };
            let first = cache.reduce(source, 1, 2, budget, |_, _, _, _| {
                let mut g = Group::default();
                g.add(Some(false), Some(42), successful_only);
                g.add(Some(true), Some(time), successful_only);
                vec![Groups::from([((None, None), g)])]
            });
            let again = cache.reduce(source, 1, 2, budget, |_, _, _, _| panic!("cache miss"));
            for groups in [first, again] {
                let g = groups.into_values().next().unwrap();
                assert_eq!((g.count, g.failed), (2, 1));
                let bins = g.bins();
                assert_eq!(bins.get(&time), Some(&1));
                assert_eq!(bins.contains_key(&42), !successful_only);
            }
        }
    }
}

#[test]
fn cold_and_disjoint_windows_skip_children_then_pans_reuse_them() {
    let cache = Cache::default();
    let budget = 4 << 20;
    let second = 1_000_000;
    for source in [
        Source::Requests {
            successful_only: true,
        },
        Source::Transactions {
            successful_only: true,
        },
        Source::Transactions {
            successful_only: false,
        },
    ] {
        let mut scans = Vec::new();
        for left in [0, 0, 100, 108, 116] {
            cache.reduce(
                source,
                57 + left * second,
                57 + (left + 64) * second,
                budget,
                |a, b, _, count| {
                    scans.push(((a - 57) / second, (b - 57) / second, count));
                    (0..count).map(|_| Groups::new()).collect()
                },
            );
        }
        assert_eq!(
            scans,
            [(0, 64, 1), (100, 164, 1), (108, 172, 8), (172, 180, 1)]
        );
    }
}
