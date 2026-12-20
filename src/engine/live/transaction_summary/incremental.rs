// Keep only extra information absent from the existing one-second live
// states. Nothing in this cache is serialized. Missing state is rebuilt by the
// checked projection scan at seal, including after a checkpoint restart.
use super::*;

const BUDGET: usize = 16 << 20;
#[derive(Default)]
pub(super) struct Cache {
    rows: u64,
    disabled: bool,
    bytes: usize,
    bounds: Option<(i64, i64)>,
    places: std::collections::BTreeSet<String>,
    missing: bool,
    hist: BTreeMap<String, Vec<u64>>,
}

impl Cache {
    fn disable(&mut self) {
        *self = Self {
            disabled: true,
            ..Default::default()
        };
    }
    fn place(&mut self, place: Option<&str>) {
        if self.disabled {
            return;
        }
        match place {
            None => self.missing = true,
            Some(p) if !self.places.contains(p) => {
                self.bytes += 128 + p.len();
                if self.bytes > BUDGET {
                    return self.disable();
                }
                self.places.insert(p.to_owned());
            }
            _ => {}
        }
    }

    #[cfg(test)]
    fn observe(&mut self, name: Option<&str>, batch: &Batch) {
        if self.disabled {
            return;
        }
        let (first, last) = batch.bounds.unwrap();
        if first < 0 || last == i64::MAX {
            return self.disable();
        }
        self.rows += batch.live.count as u64;
        self.bounds = Some(
            self.bounds
                .map_or((first, last), |(lo, hi)| (lo.min(first), hi.max(last))),
        );
        let Some(name) = name else {
            return;
        };
        if batch.success.is_empty() {
            return;
        }
        if !self.hist.contains_key(name) {
            self.bytes += 192 + name.len();
            if self.bytes > BUDGET {
                return self.disable();
            }
            self.hist.insert(name.to_owned(), Vec::new());
        }
        let bins = self.hist.get_mut(name).unwrap();
        for &ms in &batch.success {
            let i = ms as usize;
            if i >= bins.len() {
                if i >= 65536 {
                    return self.disable();
                }
                let size = (i + 1).next_power_of_two();
                self.bytes += (size - bins.len()) * 8;
                if self.bytes > BUDGET {
                    return self.disable();
                }
                bins.resize(size, 0);
            }
            bins[i] += 1;
        }
    }

    pub(super) fn finish(
        &self,
        live: &LiveGroups,
        plan: &storage::live::ScanPlan,
    ) -> Option<Sealed> {
        if self.disabled || self.rows == 0 {
            return None;
        }
        // Preserve the projection's decompression and checksum checks, and
        // reject incomplete caches (e.g. imported rows bypassing the writer).
        let ranges: Vec<_> = plan.sealed_ranges()?.collect();
        if ranges.is_empty() {
            return None;
        }
        let grant = crate::engine::memory::query::workers((ranges.len() / 8).min(4), 64);
        let workers = grant.width;
        let verify = |blocks: &[(std::path::PathBuf, u64, u64)]| -> u64 {
            blocks
                .iter()
                .map(|(p, a, b)| codec::checked_transaction_count(p, *a, *b))
                .sum()
        };
        let count = std::thread::scope(|scope| {
            let mut chunks = ranges.chunks(ranges.len().div_ceil(workers));
            let first = chunks.next().unwrap();
            let jobs: Vec<_> = chunks
                .map(|chunk| scope.spawn(move || verify(chunk)))
                .collect();
            verify(first) + jobs.into_iter().map(|j| j.join().unwrap()).sum::<u64>()
        });
        if count != self.rows {
            return None;
        }
        let mut out = Sealed {
            bounds: self.bounds,
            places: self.places.clone(),
            missing_place: self.missing,
            ..Default::default()
        };
        for ((us, name), v) in live {
            let Some(name) = name else {
                continue;
            };
            let g = out.groups.0.entry(name.clone()).or_default();
            g.count += v.count;
            g.failed += v.failed;
            if v.passed != 0 {
                g.seconds.insert(us.div_euclid(1_000_000), v.passed);
            }
        }
        for (name, bins) in &self.hist {
            let g = out.groups.0.get_mut(name)?;
            g.hist = bins
                .iter()
                .enumerate()
                .filter(|(_, n)| **n != 0)
                .map(|(i, n)| (i as i32, *n))
                .collect();
        }
        Some(out)
    }
}

// Group nullable cells once, keeping the live population separate from the
// success-only final histogram. Both dense columns are bounded by chunk size.
#[derive(Default)]
struct Batch {
    live: Live,
    bounds: Option<(i64, i64)>,
    durations: Vec<i32>,
    success: Vec<i32>,
}

impl Batch {
    fn push(&mut self, t: i64, ok: Option<bool>, ms: Option<i32>) {
        self.bounds = Some(
            self.bounds
                .map_or((t, t), |(lo, hi)| (lo.min(t), hi.max(t))),
        );
        self.live.count += 1;
        self.live.passed += i64::from(ok == Some(true));
        self.live.failed += i64::from(ok == Some(false));
        if let Some(ms) = ms {
            self.durations.push(ms);
            if ok == Some(true) {
                self.success.push(ms);
            }
        }
    }

    fn reduce(mut self) -> Live {
        let v = &self.durations;
        if v.is_empty() {
            return self.live;
        }
        // Independent lanes permit packed integer min/max and widening sums.
        // At most 2048 signed i32 measurements contribute to the i64 sum.
        let (blocks, tail) = v.as_chunks::<8>();
        let mut min = [i32::MAX; 8];
        let mut max = [i32::MIN; 8];
        let mut sum = [0i64; 8];
        for block in blocks {
            for i in 0..8 {
                min[i] = min[i].min(block[i]);
                max[i] = max[i].max(block[i]);
                sum[i] += i64::from(block[i]);
            }
        }
        self.live.min = min.into_iter().chain(tail.iter().copied()).min();
        self.live.max = max.into_iter().chain(tail.iter().copied()).max();
        self.live.n = v.len() as i64;
        self.live.sum =
            sum.into_iter().sum::<i64>() + tail.iter().map(|&x| i64::from(x)).sum::<i64>();
        self.live
    }
}

/// Pre-reduced transaction batch prepared outside the run write lock.
#[derive(Default)]
pub(in crate::engine::live) struct Prepared {
    places: Vec<Option<String>>,
    seconds: Vec<((i64, Option<String>), Live, Option<(i64, i64)>, Vec<i32>)>,
}

pub(in crate::engine::live) fn prepare(rows: &[Row]) -> Prepared {
    if rows.is_empty() {
        return Prepared::default();
    }
    let mut places: Vec<Option<String>> = Vec::new();
    let mut last_place: Option<Option<&[u8]>> = None;
    let mut partial = HashMap::<(i64, Option<&[u8]>), Batch, crate::engine::FxBuild>::default();
    for r in rows {
        let t = int64(&r[0]);
        let name = r[3].as_deref();
        let place = r[2].as_deref();
        if last_place != Some(place) {
            let p = place.map(|s| std::str::from_utf8(s).unwrap().to_owned());
            if !places.contains(&p) {
                places.push(p);
            }
            last_place = Some(place);
        }
        let ok = r[4].as_ref().map(|s| s[0] != 0);
        let ms = r[7].as_ref().map(|s| i32v(s));
        partial
            .entry((t.div_euclid(1_000_000) * 1_000_000, name))
            .or_default()
            .push(t, ok, ms);
    }
    let mut seconds: Vec<_> = partial
        .into_iter()
        .map(|((t, name), batch)| {
            let bounds = batch.bounds;
            let success = batch.success.clone();
            let live = batch.reduce();
            let name = name.map(|s| std::str::from_utf8(s).unwrap().to_owned());
            ((t, name), live, bounds, success)
        })
        .collect();
    seconds.sort_unstable_by(|(a, ..), (b, ..)| a.cmp(b));
    Prepared { places, seconds }
}

pub(super) fn apply_prepared_index(index: &mut LiveIndex, prepared: &Prepared) -> Option<()> {
    for place in &prepared.places {
        index.cache.place(place.as_deref());
    }
    for ((t, name), live, bounds, success) in &prepared.seconds {
        if !index.cache.disabled {
            let (first, last) = bounds.unwrap();
            if first < 0 || last == i64::MAX {
                index.cache.disable();
            } else {
                index.cache.rows += live.count as u64;
                index.cache.bounds = Some(
                    index
                        .cache
                        .bounds
                        .map_or((first, last), |(lo, hi)| (lo.min(first), hi.max(last))),
                );
                if let Some(name) = name.as_deref()
                    && !success.is_empty()
                {
                    if !index.cache.hist.contains_key(name) {
                        index.cache.bytes += 192 + name.len();
                        if index.cache.bytes > BUDGET {
                            index.cache.disable();
                        } else {
                            index.cache.hist.insert(name.to_owned(), Vec::new());
                        }
                    }
                    if !index.cache.disabled {
                        let bins = index.cache.hist.get_mut(name).unwrap();
                        for &ms in success {
                            let i = ms as usize;
                            if i >= bins.len() {
                                if i >= 65536 {
                                    index.cache.disable();
                                    break;
                                }
                                let size = (i + 1).next_power_of_two();
                                index.cache.bytes += (size - bins.len()) * 8;
                                if index.cache.bytes > BUDGET {
                                    index.cache.disable();
                                    break;
                                }
                                bins.resize(size, 0);
                            }
                            bins[i] += 1;
                        }
                    }
                }
            }
        }
        index.entry((*t, name.clone()))?.merge(live);
    }
    Some(())
}

pub(super) fn apply_prepared_minutes(minutes: &mut Minutes, prepared: &Prepared) -> bool {
    for ((t, name), live, _, _) in &prepared.seconds {
        let key = (t.div_euclid(MINUTE) * MINUTE, name.clone());
        let Some(group) = minutes.index.entry(key.clone()) else {
            return false;
        };
        group.merge(live);
        minutes.dirty.insert(key);
        if minutes.index.charge > INDEX_LIMIT / 4 {
            return false;
        }
    }
    true
}

#[cfg(test)]
pub(super) fn update(index: &mut LiveIndex, rows: &[Row]) -> Option<()> {
    for chunk in rows.chunks(2048) {
        let mut partial = BTreeMap::new();
        let mut last_place = None;
        for r in chunk {
            let t = int64(&r[0]);
            let name = r[3].as_deref().map(|s| std::str::from_utf8(s).unwrap());
            let place = r[2].as_deref();
            if last_place != Some(place) {
                index
                    .cache
                    .place(place.map(|s| std::str::from_utf8(s).unwrap()));
                last_place = Some(place);
            }
            let ok = r[4].as_ref().map(|s| s[0] != 0);
            let ms = r[7].as_ref().map(|s| i32v(s));
            partial
                .entry((t.div_euclid(1_000_000) * 1_000_000, name))
                .or_insert_with(Batch::default)
                .push(t, ok, ms);
        }
        for ((t, name), batch) in partial {
            index.cache.observe(name, &batch);
            index
                .entry((t, name.map(str::to_owned)))?
                .merge(&batch.reduce());
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dense_batch_matches_nullable_scalar_with_tails_and_extremes() {
        for len in (0..35).chain([2047, 2048]) {
            let mut reference = Live::default();
            let mut batch = Batch::default();
            for i in 0..len {
                let ms = match i % 5 {
                    0 => None,
                    1 => Some(i32::MIN),
                    2 => Some(i32::MAX),
                    _ => Some(i32::MAX - 1),
                };
                let ok = [Some(true), Some(false), None][i % 3];
                reference.sample(ok, ms);
                batch.push(i as i64, ok, ms);
            }
            let state = |v: Live| (v.count, v.passed, v.failed, v.sum, v.n, v.min, v.max);
            assert_eq!(state(reference), state(batch.reduce()));
        }
    }

    #[test]
    fn incremental_summary_matches_projection_and_falls_back_when_incomplete() {
        let root = std::env::temp_dir().join(format!("bt-indexed-summary-{}", now_inc()));
        fs::create_dir(&root).unwrap();
        let mut state = State::empty(
            &root,
            json!({"epochs":[1],"run_id":"test","origin_us":0,"block_seconds":10}),
        )
        .unwrap();
        let columns = columns(&[
            ("time", "timestamp with time zone"),
            ("run_id", "text"),
            ("location", "text"),
            ("transaction_name", "text"),
            ("success", "boolean"),
            ("request_size", "integer"),
            ("response_size", "integer"),
            ("response_time", "integer"),
        ]);
        let rows: Vec<_> = (0..5001)
            .map(|i| {
                vec![
                    i64cell((i % 65) * 1_000_000 + i),
                    Some(b"test".to_vec()),
                    (i % 2 != 0).then(|| b"west".to_vec()),
                    (i % 7 != 0).then(|| b"name".to_vec()),
                    (i % 3 != 0).then(|| vec![u8::from(i % 5 != 0)]),
                    None,
                    None,
                    if i % 11 == 0 {
                        None
                    } else {
                        i32cell((i % 117) as i32)
                    },
                ]
            })
            .collect();
        let mut index = LiveIndex::default();
        update(&mut index, &rows).unwrap();
        let engine = state.engine.as_mut().unwrap();
        engine.auxiliary("transactions", rows, columns);
        engine.flush(i64::MAX);
        let plan = engine.plan_projected("transactions", 0, i64::MAX, &[0, 2, 3, 4, 7]);
        let checked = index.cache.finish(&index.groups, &plan).unwrap();
        let expected = sealed(&plan, None);
        assert_eq!(checked.bounds, expected.bounds);
        assert_eq!(
            checked.locations().collect::<Vec<_>>(),
            expected.locations().collect::<Vec<_>>()
        );
        let reference = expected.groups.finish(&state);
        assert_eq!(checked.groups.finish(&state), reference);
        index.cache.rows -= 1;
        assert!(index.cache.finish(&index.groups, &plan).is_none());
        assert_eq!(sealed(&plan, Some(&index)).groups.finish(&state), reference);
        drop(state);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cache_abandons_high_cardinality_and_out_of_range_durations() {
        let mut batch = Batch::default();
        batch.push(1, Some(true), Some(65535));
        let mut cache = Cache::default();
        for n in 0..33 {
            cache.observe(Some(&n.to_string()), &batch);
        }
        assert!(cache.disabled && cache.hist.is_empty());
        for v in [-1, 65536] {
            let mut cache = Cache::default();
            let mut batch = Batch::default();
            batch.push(1, Some(true), Some(v));
            cache.observe(Some("login"), &batch);
            assert!(cache.disabled && cache.hist.is_empty());
        }
    }
}
