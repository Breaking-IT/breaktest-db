//! Request-only tag dictionaries repeat in different orders across worker
//! batches. One bounded plan per run. Never share resolved IDs across sources.
use super::*;
use std::sync::OnceLock;
#[derive(Default)]
pub(in crate::engine::live) struct Cache(Mutex<Option<Arc<Plan>>>);
struct Plan {
    source: usize,
    dictionary: bt_ingest::Dictionary,
    slots: Vec<(usize, usize, bool)>,
    labels: Vec<Row>,
    location: Option<Vec<u8>>,
    mapping: Arc<OnceLock<Vec<i32>>>,
}
impl Cache {
    pub(super) fn remember(
        &self,
        source: usize,
        frame: &bt_ingest::Frame<'_>,
        d: &mut Decoded,
        ids: &[Option<i32>],
    ) {
        if d.labels.len() > 256 || ids.len() > 8192 || ids.contains(&None) {
            return;
        }
        let Some(first) = d.series.first() else {
            return;
        };
        if d.series.iter().any(|r| r[4] != first[4]) {
            return;
        }
        let Some(dictionary) = frame.dictionary() else {
            return;
        };
        let by_name: HashMap<_, _> = d
            .labels
            .iter()
            .enumerate()
            .map(|(i, r)| (&r[..], i))
            .collect();
        let slots = ids
            .iter()
            .map(|id| {
                let i = id.unwrap() as usize;
                let row = &d.series[i];
                (i, by_name[&row[..2]], row[2].as_deref() == Some(&[1]))
            })
            .collect();
        let mapping = Arc::new(OnceLock::new());
        d.binding = Some(mapping.clone());
        *self.0.lock().unwrap() = Some(Arc::new(Plan {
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
        let plan = self.0.lock().unwrap().clone()?;
        if plan.source != source {
            return None;
        }
        let mapping = plan.mapping.get()?;
        let (ids, requests) = frame.repeated(&plan.dictionary)?;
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
