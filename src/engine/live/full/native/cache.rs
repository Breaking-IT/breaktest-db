//! Request-only tag dictionaries repeat in different orders across worker
//! batches. Four bounded slots per run. Never share resolved IDs across sources.
use super::*;
use std::sync::OnceLock;
#[derive(Default)]
pub(in crate::engine::live) struct Cache([Mutex<Slot>; 4]);
#[derive(Default)]
struct Slot {
    plan: Option<Arc<Plan>>,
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
impl Cache {
    // A rotating set of unrelated dictionaries makes copying the next plan
    // counterproductive. After three misses, sample one pair of consecutive
    // batches every ten calls until reuse resumes.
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
        if d.labels.len() > 256 || ids.len() > 8192 || ids.iter().any(Option::is_none) {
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
            if slot.misses >= 2 {
                slot.misses = 1;
                slot.skip = 8;
                slot.plan = None;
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
        slot.plan = Some(Arc::new(Plan {
            source,
            dictionary,
            slots,
            labels: d.labels.clone(),
            location: first[4].clone(),
            mapping,
        }));
    }
    pub(super) fn hit(
        &self,
        run: &str,
        source: usize,
        frame: &bt_ingest::Frame<'_>,
    ) -> Option<Decoded> {
        let plan = self.0[source % self.0.len()].lock().unwrap().plan.clone()?;
        if plan.source != source {
            return None;
        }
        let mapping = plan.mapping.get()?;
        let (ids, requests) = frame.repeated(&plan.dictionary)?;
        self.0[source % self.0.len()].lock().unwrap().misses = 0;
        let slots: Vec<_> = ids
            .iter()
            .map(|&i| {
                let (id, label, success) = plan.slots[i];
                (mapping[id], label, success)
            })
            .collect();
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
        // Every series in this plan shares one location, so its label
        // histogram already contains the exact chart sum and count.
        for (&sec, groups) in &d.groups {
            for (&label, g) in groups {
                let mut key = d.labels[label as usize].clone();
                key.push(plan.location.clone());
                d.charts
                    .0
                    .insert((sec * 1_000_000, key), (g.sum[0], g.n[0]));
            }
        }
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
