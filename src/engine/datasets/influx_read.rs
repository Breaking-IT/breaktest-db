//! A native aggregate is valid only when physical rows and logical points
//! coincide. A strictly increasing clock per *subset* of the identity tags
//! proves this without retaining a key per sample. Failure is conservative.
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use influx::QueryLayout;
use std::collections::HashMap;
use std::sync::Weak;

const SKIP: &str = "ineligible Influx snapshot";

#[derive(Default)]
struct SeriesClocks {
    keys: HashMap<String, u32>,
    bytes: usize,
    tails: Vec<i64>,
    layouts: HashMap<([u8; 32], usize), Box<[u32]>>,
}

impl SeriesClocks {
    fn advance(
        &mut self,
        data: &[u8],
        digest: &[u8],
        times: &[i64],
        visible: &[bool],
    ) -> Result<()> {
        // Only a fully visible layout can populate the cache. A subsequent
        // block with the same tag bytes still has its own visibility mask
        // and must advance every participating clock strictly.
        let key = (digest.try_into().unwrap(), times.len());
        if let Some(ids) = self.layouts.get(&key) {
            for (i, &id) in ids.iter().enumerate() {
                if visible[i] {
                    Self::update(&mut self.tails[id as usize], times[i])?;
                }
            }
            return Ok(());
        }
        let cache = self.layouts.len() < 8 && !visible.contains(&false);
        let mut ids = Vec::new();
        project::visit_bytes(data, times.len(), |i, v| {
            if !visible[i] {
                return Ok(());
            }
            let name = std::str::from_utf8(v.ok_or(SKIP)?).map_err(storage)?;
            let id = if let Some(&id) = self.keys.get(name) {
                id
            } else {
                self.bytes += name.len();
                if self.tails.len() >= 100_000 || self.bytes > 8 << 20 {
                    return Err(SKIP.into());
                }
                let id = self.tails.len() as u32;
                self.keys.insert(name.to_owned(), id);
                self.tails.push(-1);
                id
            };
            if cache {
                ids.push(id);
            }
            Self::update(&mut self.tails[id as usize], times[i])
        })?;
        if cache {
            self.layouts.insert(key, ids.into_boxed_slice());
        }
        Ok(())
    }

    fn update(last: &mut i64, t: i64) -> Result<()> {
        if t <= *last {
            return Err(SKIP.into());
        }
        *last = t;
        Ok(())
    }
}

pub(super) struct Proof {
    index: Weak<Index>,
    table: String,
    measurement_col: String,
    tag: String,
    measurement: String,
    checked: Vec<usize>,
    extra: Option<usize>,
    tails: Option<(i64, i64, bool)>,
}

pub(crate) struct InfluxScan {
    dataset: Arc<Dataset>,
    snapshot: Snapshot,
    table: String,
    tag: String,
    oldest_tail: i64,
    newest_tail: i64,
    pub(crate) mixed: bool,
}

impl Store {
    pub(crate) fn influx_scan(
        &self,
        id: &str,
        layout: &QueryLayout,
        measurement: &str,
        hint: Option<&str>,
    ) -> Result<Option<InfluxScan>> {
        if layout.legacy {
            return Ok(None);
        }
        let Some(dataset) = self.catalog.datasets.lock().unwrap().get(id).cloned() else {
            return Ok(None);
        };
        let table = &layout.table;
        let Some(plan) = dataset.plans.get(table) else {
            return Ok(None);
        };
        let snapshot = dataset.snapshot(table);
        let Some(index) = &snapshot.index else {
            return Ok(None);
        };
        if !snapshot.paths.is_empty()
            || snapshot.frozen.is_some()
            || !snapshot.chunks.is_empty()
            || !snapshot.active.is_empty()
            || !index.retained_ranges(table).is_empty()
            || plan.time.0 != 1_000_000_000
        {
            return Ok(None);
        }
        let text = |name: &str| {
            plan.columns
                .iter()
                .position(|(n, k)| n == name && k == "text")
        };
        let Some(mc) = text(&layout.measurement) else {
            return Ok(None);
        };
        let Some(candidate) = hint.and_then(|k| layout.tags.get(k)).or_else(|| {
            plan.columns
                .iter()
                .map(|(k, _)| k)
                .find(|k| layout.tags.values().any(|v| v == *k))
        }) else {
            return Ok(None);
        };
        // A nullable schema may still contain dense data. Check those columns
        // and any overflow once. Key the proof on the physical mapping, since
        // a route can be replaced without publishing a new storage index.
        let mut checked = vec![];
        for name in layout.tags.values().chain(layout.fields.values()) {
            let Some(c) = plan.columns.iter().position(|(n, _)| n == name) else {
                return Ok(None);
            };
            if !plan.required[c] {
                checked.push(c)
            }
        }
        let extra = if let Some(name) = &layout.extra {
            let Some(c) = plan
                .columns
                .iter()
                .position(|(n, k)| n == name && k == "json")
            else {
                return Ok(None);
            };
            Some(c)
        } else {
            None
        };
        let cached = self
            .influx_proof
            .lock()
            .unwrap()
            .as_ref()
            .filter(|p| {
                p.index.ptr_eq(&Arc::downgrade(index))
                    && &p.table == table
                    && p.measurement_col == layout.measurement
                    && p.measurement == measurement
                    && p.checked == checked
                    && p.extra == extra
                    && layout.tags.values().any(|v| v == &p.tag)
                    && (p.tails.is_some() || p.tag == *candidate)
            })
            .map(|p| (p.tag.clone(), p.tails));
        let (tag, tails) = if let Some(c) = cached {
            c
        } else {
            let tag = candidate;
            let Some(tc) = text(tag) else { return Ok(None) };
            let mut clocks = SeriesClocks::default();
            let mut mixed = false;
            // Validate one immutable leaf at a time. Space is bounded by the
            // series tails and a single block, independent of sample count.
            // Check measurement and visibility first, even if the tag column
            // precedes the measurement in the physical schema.
            let mut decoder = project::Decoder::new().map_err(storage)?;
            let width = plan.columns.len();
            let mask = checked
                .iter()
                .copied()
                .chain(extra)
                .fold(1u64 << tc, |m, c| m | (1 << c));
            let mut visible = Vec::new();
            let mut times = Vec::new();
            let result = index.blocks(&dataset.root, table, 0, 0, i64::MAX, |data, deleted, _| {
                memory::admit("/query")?;
                let block = project::Block::VerifiedContainer(data);
                decoder.scan(block, width, 1 | (1 << mc), |c, n, data| {
                    if c == 0 {
                        times = project::times(data, n);
                        visible.clear();
                        visible.extend(
                            times
                                .iter()
                                .enumerate()
                                .map(|(i, &t)| !deleted.has(i) && (0..i64::MAX).contains(&t)),
                        );
                        return Ok(());
                    }
                    project::visit_bytes(data, n, |i, v| {
                        if visible[i] && v != Some(measurement.as_bytes()) {
                            mixed = true;
                            visible[i] = false;
                        }
                        Ok(())
                    })
                })?;
                if !visible.contains(&true) {
                    return Ok(());
                }
                decoder.scan_frames(block, width, mask, |c, n, data, digest, _| {
                    if c == tc {
                        return clocks.advance(data, digest, &times, &visible);
                    }
                    let kind = &plan.columns[c].1;
                    if Some(c) != extra && project::dense_packed(data, n, kind) {
                        return Ok(());
                    }
                    project::visit_bytes(data, n, |i, v| {
                        if !visible[i] {
                            return Ok(());
                        }
                        if Some(c) == extra || kind == "json" {
                            let cell = raw::projected_value(v, kind)?;
                            if Some(c) == extra
                                && !cell.is_null()
                                && !cell.as_object().is_some_and(|m| m.is_empty())
                                || checked.contains(&c) && cell.is_null()
                            {
                                return Err(SKIP.into());
                            }
                            return Ok(());
                        }
                        v.ok_or(SKIP)?;
                        Ok(())
                    })
                })
            });
            let bounds = match result {
                Err(e) if e == SKIP => None,
                Err(e) => return Err(e),
                Ok(()) => clocks
                    .tails
                    .iter()
                    .min()
                    .zip(clocks.tails.iter().max())
                    .map(|(&lo, &hi)| (lo, hi, mixed)),
            };
            *self.influx_proof.lock().unwrap() = Some(Proof {
                index: Arc::downgrade(index),
                table: table.clone(),
                measurement_col: layout.measurement.clone(),
                tag: tag.clone(),
                measurement: measurement.into(),
                checked,
                extra,
                tails: bounds,
            });
            (tag.clone(), bounds)
        };
        let Some((oldest_tail, newest_tail, mixed)) = tails else {
            return Ok(None);
        };
        Ok(Some(InfluxScan {
            mixed,
            dataset,
            snapshot,
            table: table.clone(),
            tag,
            oldest_tail,
            newest_tail,
        }))
    }
}

impl InfluxScan {
    pub(crate) fn mapped_kind(&self, col: &str) -> Option<&str> {
        let p = &self.dataset.plans[&self.table];
        p.columns
            .iter()
            .find(|(k, _)| k == col)
            .map(|(_, kind)| kind.as_str())
    }
    pub(crate) fn unique_tag(&self, name: &str) -> bool {
        self.tag == name
    }
    pub(crate) fn aggregate(&self, q: &Value) -> Result<Value> {
        self.dataset.aggregate_core(q, None, Some(&self.snapshot))
    }
    pub(crate) fn rows(
        &self,
        cols: &[String],
        filters: Option<&Value>,
        mut start: i64,
        end: i64,
        latest: Option<&str>,
    ) -> Result<Vec<Row>> {
        let plan = &self.dataset.plans[&self.table];
        let positions = cols
            .iter()
            .map(|name| {
                plan.columns
                    .iter()
                    .position(|(k, _)| k == name)
                    .ok_or_else(|| "400 unknown field".to_owned())
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rows: Vec<Row> = Vec::new();
        let mut slots = BTreeMap::<String, usize>::new();
        let mut budget = 32usize << 20;
        // Every key has a row in this suffix, even if different keys stopped
        // at different times. Never trim a historical or field-filtered read.
        if latest == Some(self.tag.as_str()) && end > self.newest_tail && filters.is_none() {
            start = start.max(self.oldest_tail);
        }
        let group = latest.and_then(|k| cols.iter().position(|c| c == k));
        self.dataset.projected(
            &self.table,
            plan,
            &self.snapshot,
            start..end,
            &positions,
            filters,
            &Default::default(),
            |_, r| {
                let mut pos = rows.len();
                if let Some(i) = group {
                    let key = r[i].as_str().ok_or("400 invalid tag")?;
                    pos = *slots.entry(key.into()).or_insert(pos);
                    if pos < rows.len() && rows[pos][0].as_i64() > r[0].as_i64() {
                        return Ok(());
                    }
                }
                let size = |row: &Row| {
                    row.iter()
                        .map(|v| v.as_str().map_or(16, |s| s.len() + 16))
                        .sum::<usize>()
                };
                if pos < rows.len() {
                    budget += size(&rows[pos]);
                }
                budget = budget
                    .checked_sub(size(&r))
                    .ok_or("413 reduce query range")?;
                if pos >= 100000 || (pos + 1) * cols.len() > 1_000_000 {
                    return Err("413 reduce query range".into());
                }
                if pos < rows.len() {
                    rows[pos] = r
                } else {
                    rows.push(r)
                }
                Ok(())
            },
        )?;
        Ok(rows)
    }
}

#[test]
fn repeated_tag_layout_still_checks_each_clock_and_visibility() {
    let mut clocks = SeriesClocks::default();
    let data = [1, 2, b'a', 2, b'b'];
    let digest = [1; 32];
    let both = [true, true];
    clocks.advance(&data, &digest, &[0, 0], &both).unwrap();
    clocks
        .advance(&data, &digest, &[1, 0], &[true, false])
        .unwrap();
    assert_eq!(clocks.tails, [1, 0]);
    clocks.advance(&data, &digest, &[2, 1], &both).unwrap();
    assert_eq!(
        clocks.advance(&data, &digest, &[2, 2], &both).unwrap_err(),
        SKIP
    );
    let mut partial = SeriesClocks::default();
    partial
        .advance(&data, &digest, &[1, 1], &[false, true])
        .unwrap();
    assert!(partial.layouts.is_empty());
    partial.advance(&data, &digest, &[0, 2], &both).unwrap();
    assert_eq!(partial.tails, [2, 0]);
}
