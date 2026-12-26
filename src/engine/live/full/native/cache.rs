//! Request-only tag dictionaries repeat in different orders across worker
//! batches. Four bounded slots per run. Never share resolved IDs across sources.
use super::*;
use std::sync::OnceLock;
#[derive(Default)]
pub(in crate::engine::live) struct Cache([Mutex<Slot>; 4]);
#[derive(Default)]
struct Slot {
    pending: Option<Plan>,
    catalog: Option<Arc<Catalog>>,
    misses: u8,
    skip: u8,
}
struct Plan {
    source: usize,
    dictionary: bt_ingest::Dictionary,
    slots: Vec<(usize, usize, bool)>,
    labels: Vec<Row>,
    location: Option<Vec<u8>>,
    mapping: Arc<OnceLock<Vec<i32>>>,
}
// Keep a union of accepted dictionaries. Worker batches often contain
// different subsets of the same population. Resolve each wire key against
// the union in a single lookup, even when no entire batch repeats.
const MAX_SLOTS: usize = 8192;
const KEY_BUDGET: usize = 2 << 20;
struct Catalog {
    source: usize,
    dictionary: bt_ingest::Dictionary,
    key_bytes: usize,
    slots: Vec<(i32, usize, bool)>,
    labels: Vec<Row>,
    location: Option<Vec<u8>>,
}
impl Slot {
    // A cold decode cannot publish an ID until storage has admitted the
    // batch. Promote only a fully bound plan, at the next lookup.
    fn ready(&mut self, source: usize) -> Option<Arc<Catalog>> {
        if self
            .pending
            .as_ref()
            .is_some_and(|p| p.source == source && p.mapping.get().is_some())
        {
            let plan = self.pending.take().unwrap();
            let mapping = plan.mapping.get().unwrap();
            let bytes = plan.dictionary.key_bytes();
            if let Some(current) = self.catalog.as_mut().and_then(Arc::get_mut)
                && current.source == source
                && current.location == plan.location
                && current.slots.len() + plan.slots.len() <= MAX_SLOTS
                && current.key_bytes + bytes <= KEY_BUDGET
            {
                let mut labels: HashMap<_, _, crate::engine::FxBuild> = current
                    .labels
                    .iter()
                    .enumerate()
                    .map(|(i, l)| (l, i))
                    .collect();
                let mut indices = Vec::with_capacity(plan.labels.len());
                for label in &plan.labels {
                    let next = labels.len();
                    indices.push(*labels.entry(label).or_insert(next));
                }
                if labels.len() <= 256 {
                    for (label, &i) in plan.labels.into_iter().zip(&indices) {
                        if i == current.labels.len() {
                            current.labels.push(label);
                        }
                    }
                    current
                        .dictionary
                        .append(plan.dictionary, current.slots.len());
                    current.key_bytes += bytes;
                    current.slots.extend(
                        plan.slots
                            .into_iter()
                            .map(|(id, label, ok)| (mapping[id], indices[label], ok)),
                    );
                    return self.catalog.clone();
                }
            }
            // Readers holding the previous catalog always finish on their
            // original mapping. Start afresh instead of copying a shared map.
            self.catalog = Some(Arc::new(Catalog {
                source,
                dictionary: plan.dictionary,
                key_bytes: bytes,
                slots: plan
                    .slots
                    .into_iter()
                    .map(|(id, label, ok)| (mapping[id], label, ok))
                    .collect(),
                labels: plan.labels,
                location: plan.location,
            }));
        }
        self.catalog
            .as_ref()
            .filter(|p| p.source == source)
            .cloned()
    }
}
impl Cache {
    // Back off once unrelated dictionaries have exhausted the bounded catalog.
    pub(super) fn probe(&self, source: usize) -> bool {
        let mut slot = self.0[source % self.0.len()].lock().unwrap();
        if slot.skip != 0 {
            slot.skip -= 1;
            return false;
        }
        true
    }
    pub(super) fn remember(
        &self,
        source: usize,
        frame: &bt_ingest::Frame<'_>,
        d: &mut Decoded,
        ids: &[Option<Resolved>],
    ) {
        if d.labels.len() > 256 || ids.len() > MAX_SLOTS || ids.iter().any(Option::is_none) {
            return;
        }
        let Some(first) = d.series.first() else {
            return;
        };
        if d.series.iter().any(|r| r[4] != first[4]) {
            return;
        }
        {
            let mut slot = self.0[source % self.0.len()].lock().unwrap();
            if slot.misses >= 3
                || (slot.misses >= 2
                    && slot
                        .catalog
                        .as_ref()
                        .is_some_and(|p| p.slots.len() + ids.len() > MAX_SLOTS))
            {
                slot.misses = 1;
                // Keep the accepted union. During churn, sample a pair of
                // batches after a short cooldown rather than rebuilding on
                // every new dictionary. A hit returns to probing every batch.
                slot.skip = 5;
                return;
            }
        }
        let Some(dictionary) = frame.dictionary() else {
            return;
        };
        let slots = ids
            .iter()
            .flatten()
            .map(|r| (r.id as usize, r.label as usize, r.success))
            .collect();
        let mapping = Arc::new(OnceLock::new());
        d.binding = Some(mapping.clone());
        let mut slot = self.0[source % self.0.len()].lock().unwrap();
        slot.misses = slot.misses.saturating_add(1);
        slot.pending = Some(Plan {
            source,
            dictionary,
            slots,
            labels: d.labels.clone(),
            location: first[4].clone(),
            mapping,
        });
    }
    pub(super) fn hit(
        &self,
        run: &str,
        source: usize,
        frame: &bt_ingest::Frame<'_>,
    ) -> Option<Decoded> {
        let plan = self.0[source % self.0.len()]
            .lock()
            .unwrap()
            .ready(source)?;
        let (ids, requests) = frame.repeated(&plan.dictionary)?;
        self.0[source % self.0.len()].lock().unwrap().misses = 0;
        let slots: Vec<_> = ids.iter().map(|&i| plan.slots[i]).collect();
        let mut d = empty(run, requests.len());
        d.labels = plan.labels.clone();
        let mut groups = vec![(i64::MIN, Stats::default()); d.labels.len()];
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for r in requests {
            crate::engine::memory::row();
            lo = lo.min(r.time);
            hi = hi.max(r.time);
            let second = r.time.div_euclid(1_000_000);
            let (id, label, success) = slots[r.series as usize];
            let packed = storage::live::PackedRaw::new(
                r.time,
                id,
                [
                    Some(r.sent),
                    Some(r.received),
                    r.connect,
                    Some(r.latency),
                    Some(r.elapsed),
                ],
            );
            let (t, g) = &mut groups[label];
            let current = if second >= *t {
                if *t != second {
                    if *t != i64::MIN {
                        d.groups
                            .entry(*t)
                            .or_default()
                            .insert(label as u32, std::mem::take(g));
                    }
                    *t = second;
                }
                g
            } else {
                d.groups
                    .entry(second)
                    .or_default()
                    .entry(label as u32)
                    .or_default()
            };
            current.add_values(packed.stats_values(), Some(success));
            d.packed.push(packed);
        }
        for (i, (t, g)) in groups.into_iter().enumerate() {
            if t != i64::MIN {
                d.groups.entry(t).or_default().insert(i as u32, g);
            }
        }
        if lo <= hi {
            d.admission.first_request = Some(lo);
            d.admission.times = Some((lo, hi));
        }
        single_location_charts(&mut d, &plan.location);
        Some(d)
    }
}

#[test]
fn reuse_requires_accepted_source_and_exact_series_and_tags() {
    let cache = Cache::default();
    let mut batch = Batch::default();
    for (i, name) in ["a", "b", "c"].into_iter().enumerate() {
        batch.tag_sets.push(vec![("cohort".into(), name.into())]);
        batch.series.push(Series {
            run_id: "r".into(),
            sampler: "checkout".into(),
            location: "east".into(),
            success: i != 1,
            tag_set: i as u32 + 1,
            ..Default::default()
        });
    }
    for time in [900_000, 1_500_000, 200_000, 3_000_000, 1_100_000] {
        for series in 0..3 {
            batch.requests.push(bt_ingest::Request {
                time,
                series,
                elapsed: 10 + series as i32,
                ..Default::default()
            });
        }
    }
    let wire = bt_ingest::encode(&batch).unwrap();
    let frame = bt_ingest::Frame::new(&wire).unwrap();
    let (_, first) = decode_native("r", &wire, None, Some((&cache, 0))).unwrap();
    assert!(cache.hit("r", 0, &frame).is_none());
    first.binding.unwrap().set(vec![41, 90, 8]).unwrap();
    assert!(cache.hit("r", 4, &frame).is_none());
    batch.series.reverse();
    batch.tag_sets.reverse();
    for s in &mut batch.series {
        s.tag_set = 4 - s.tag_set;
    }
    let mut encoder = bt_ingest::Encoder::default();
    let mut plain = encoder.encode_plain(&batch).unwrap().to_vec();
    let (digest, fast) = decode_native("r", &plain, None, Some((&cache, 0))).unwrap();
    let (expected, cold) = decode_native("r", &plain, None, None).unwrap();
    assert!(fast.series.is_empty());
    assert_eq!(
        fast.packed.iter().map(|r| r.series).collect::<Vec<_>>(),
        [8, 90, 41].repeat(5)
    );
    assert_eq!(digest, expected);
    assert_eq!(fast.charts, cold.charts);
    assert_eq!(fast.groups.len(), cold.groups.len());
    for (&sec, g) in &cold.groups {
        assert_eq!(
            fast.groups[&sec][&0].row(sec, 0, true),
            g[&0].row(sec, 0, true)
        );
    }
    *plain.last_mut().unwrap() ^= 1;
    assert!(decode_native("r", &plain, None, Some((&cache, 0))).is_err());
    let misses = |b: &Batch| {
        let w = bt_ingest::encode(b).unwrap();
        assert!(
            cache
                .hit("r", 0, &bt_ingest::Frame::new(&w).unwrap())
                .is_none()
        );
    };
    batch.series[0].code = "404".into();
    misses(&batch);
    batch.series[0].code.clear();
    batch.tag_sets[0][0].1 = "new".into();
    misses(&batch);
    batch.tag_sets[0][0].1 = "c".into();
    batch
        .metadata
        .push((1, vec![("trace".into(), "traceid".into())]));
    misses(&batch);
}

#[test]
fn aggregate_partial_dictionaries_remaps_labels_and_excludes_failed_plans() {
    let cache = Cache::default();
    let make = |keys: &[(&str, &str, bool)]| {
        let mut batch = Batch::default();
        for (i, &(sampler, cohort, ok)) in keys.iter().enumerate() {
            batch.tag_sets.push(vec![("cohort".into(), cohort.into())]);
            batch.series.push(Series {
                run_id: "r".into(),
                sampler: sampler.into(),
                location: "west".into(),
                success: ok,
                tag_set: i as u32 + 1,
                ..Series::default()
            });
            batch.requests.push(bt_ingest::Request {
                time: 23,
                series: i as u32,
                elapsed: 11 + i as i32,
                ..Default::default()
            });
        }
        bt_ingest::encode(&batch).unwrap()
    };
    let a = ("login", "a", true);
    let b = ("buy", "a", false);
    let c = ("buy", "c", true);
    let d = ("logout", "b", true);
    let bad = ("logout", "rejected", true);
    for (keys, ids) in [(vec![a, b], vec![4, 1]), (vec![c, d], vec![2, 6])] {
        let w = make(&keys);
        let (_, cold) = decode_native("r", &w, None, Some((&cache, 0))).unwrap();
        cold.binding.unwrap().set(ids).unwrap();
    }
    let rejected = make(&[bad]);
    let _ = decode_native("r", &rejected, None, Some((&cache, 0))).unwrap();
    assert!(
        cache
            .hit("r", 0, &bt_ingest::Frame::new(&rejected).unwrap())
            .is_none()
    );
    let union = make(&[b, d, a, c]);
    let (_, hot) = decode_native("r", &union, None, Some((&cache, 0))).unwrap();
    let (_, reference) = decode_native("r", &union, None, None).unwrap();
    assert!(hot.series.is_empty());
    assert_eq!(hot.charts, reference.charts);
    assert_eq!(
        hot.packed.iter().map(|r| r.series).collect::<Vec<_>>(),
        [1, 6, 4, 2]
    );
    assert_eq!(hot.groups[&0][&1].errors, 1);
}
