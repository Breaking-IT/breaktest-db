//! Optional whole-run all-request histograms. Block summaries retain successful
//! durations only, so merge the complete batch histograms before flushing.
//! Neither a checkpoint nor a raw block depends on this accelerator.
use super::*;

// Preserve the positional summary format without a Value tree per histogram bin.
pub(in crate::engine::live) type SummaryRow =
    (Option<String>, Option<String>, i64, i64, Vec<(usize, u64)>);

const BUDGET: usize = 16 << 20;
const MAX_BINS: usize = 131_072;

#[derive(Default)]
struct Counts {
    count: i64,
    failed: i64,
    bins: Vec<u64>,
}

#[derive(Default)]
pub(in crate::engine::live) struct Rollup {
    groups: BTreeMap<u32, Counts>,
    bytes: usize,
    distinct: usize,
    disabled: bool,
}

impl Rollup {
    pub(in crate::engine::live) fn update(
        &mut self,
        prepared: Option<&BTreeMap<i64, BTreeMap<u32, Stats>>>,
    ) {
        if self.disabled {
            return;
        }
        let Some(seconds) = prepared else {
            return;
        };
        for states in seconds.values() {
            for (&id, state) in states {
                if self.merge(id, state).is_none() {
                    *self = Self {
                        disabled: true,
                        ..Default::default()
                    };
                    return;
                }
            }
        }
    }

    fn merge(&mut self, id: u32, state: &Stats) -> Option<()> {
        if !self.groups.contains_key(&id) {
            self.bytes += 256;
            if self.bytes > BUDGET {
                return None;
            }
        }
        let g = self.groups.entry(id).or_default();
        g.count += state.count;
        g.failed += state.errors;
        let mut observed = 0;
        for (ms, n) in state.all.iter() {
            let i = ms as usize;
            if i >= g.bins.len() {
                if i >= 65_536 {
                    return None;
                }
                let size = (i + 1).next_power_of_two();
                self.bytes += 8 * (size - g.bins.len());
                if self.bytes > BUDGET {
                    return None;
                }
                g.bins.resize(size, 0);
            }
            if g.bins[i] == 0 {
                self.distinct += 1;
                if self.distinct > MAX_BINS {
                    return None;
                }
            }
            g.bins[i] += n;
            observed += n;
        }
        (observed == state.n[0] as u64).then_some(())
    }

    // Only publish if every label agrees with the canonical sealed statistics.
    // After recovery or import an incomplete delta cache is simply discarded.
    fn rows(
        &self,
        stats: &Value,
        labels: impl Fn(u32) -> Option<(Option<String>, Option<String>)>,
    ) -> Option<Vec<SummaryRow>> {
        if self.disabled || self.groups.is_empty() {
            return None;
        }
        let expected = stats.as_array()?;
        if expected.len() != self.groups.len() {
            return None;
        }
        let mut ordered = BTreeMap::new();
        for (&id, g) in &self.groups {
            if ordered.insert(labels(id)?, g).is_some() {
                return None;
            }
        }
        let mut out = BTreeMap::new();
        for row in expected {
            let key = (
                serde_json::from_value::<Option<String>>(row[1].clone()).ok()?,
                serde_json::from_value::<Option<String>>(row[0].clone()).ok()?,
            );
            let g = ordered.remove(&key)?;
            if row[2].as_i64()? != g.count || row[3].as_i64()? != g.failed {
                return None;
            }
            let bins = g
                .bins
                .iter()
                .enumerate()
                .filter(|(_, n)| **n != 0)
                .map(|(ms, n)| (ms, *n))
                .collect::<Vec<_>>();
            out.insert(key, (g.count, g.failed, bins));
        }
        Some(out.into_iter().map(|((name, parent), (count, failed, bins))| {
            (name, parent, count, failed, bins)
        }).collect())
    }
}

pub(in crate::engine::live) fn snapshot(s: &State, stats: &Value) -> Option<Vec<SummaryRow>> {
    if s.root.join(retained::NAME).exists() {
        return None;
    }
    let engine = s.engine.as_ref()?;
    let cache = s.request_totals.lock().ok()?;
    cache.rollup.rows(stats, |id| {
        let row = engine.labels.get(&id)?;
        Some((text(&row[1]), text(&row[0])))
    })
}

#[test]
fn merge_includes_errors_and_omits_null_durations_and_partial_caches() {
    let mut r = Rollup::default();
    let mut g = Stats::default();
    for (ok, ms) in [
        (Some(true), Some(17)),
        (Some(false), Some(31)),
        (None, None),
    ] {
        g.add_values([ms, None, None, None, None], ok);
    }
    let deltas = BTreeMap::from([(0, BTreeMap::from([(42, g)]))]);
    r.update(Some(&deltas));
    let labels = |_| Some((None, Some("post".to_owned())));
    let expected = json!([["post", null, 6, 2]]);
    assert_eq!(r.rows(&expected, labels), None);
    r.update(Some(&deltas));
    assert_eq!(
        r.rows(&expected, labels).map(|rows| json!(rows)),
        Some(json!([[null, "post", 6, 2, [[17, 2], [31, 2]]]]))
    );
    let mut long = Stats::default();
    long.add_values([Some(65536), None, None, None, None], Some(true));
    r.update(Some(&BTreeMap::from([(1, BTreeMap::from([(42, long)]))])));
    assert!(r.disabled && r.groups.is_empty());
}
