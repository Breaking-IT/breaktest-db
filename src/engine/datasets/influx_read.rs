//! A native aggregate is valid only when physical rows and logical points
//! coincide. A strictly increasing clock per *subset* of the identity tags
//! proves this without retaining a key per sample. Failure is conservative.
use super::*;
use influx::QueryLayout;
use std::sync::Weak;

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
            let mut tails = std::collections::HashMap::<String, i64>::new();
            let mut bytes = 0;
            let mut count = 0;
            let mut mixed = false;
            let mut cols = vec![0, mc, tc];
            cols.extend(checked.iter().copied().filter(|&c| c != tc));
            let dense = cols.len();
            cols.extend(extra);
            const SKIP: &str = "ineligible Influx snapshot";
            let result = dataset.projected(
                table,
                plan,
                &snapshot,
                0..i64::MAX,
                &cols,
                None,
                &Default::default(),
                |_, r| {
                    count += 1;
                    if count > 10_000_000 {
                        return Err(SKIP.into());
                    }
                    if r[1] != measurement {
                        mixed = true;
                        return Ok(());
                    }
                    if r[3..dense].iter().any(Value::is_null)
                        || r.get(dense).is_some_and(|v| {
                            !v.is_null() && !v.as_object().is_some_and(|m| m.is_empty())
                        })
                    {
                        return Err(SKIP.into());
                    }
                    let name = r[2].as_str().ok_or(SKIP)?;
                    let t = r[0].as_i64().ok_or(SKIP)?;
                    if let Some(last) = tails.get_mut(name) {
                        if t <= *last {
                            return Err(SKIP.into());
                        }
                        *last = t;
                    } else {
                        bytes += name.len();
                        if tails.len() >= 100_000 || bytes > 8 << 20 {
                            return Err(SKIP.into());
                        }
                        tails.insert(name.to_owned(), t);
                    }
                    Ok(())
                },
            );
            let bounds = match result {
                Err(e) if e == SKIP => None,
                Err(e) => return Err(e),
                Ok(()) => tails
                    .values()
                    .min()
                    .zip(tails.values().max())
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
