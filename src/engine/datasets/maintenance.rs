//! Preview against immutable committed offsets. Appends never move those offsets.
//! Serialize maintenance with other maintenance, not with ingestion or reads.
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    #[serde(default)]
    filters: Option<Value>,
    #[serde(default, deserialize_with = "bound")]
    start: Option<i64>,
    #[serde(default, deserialize_with = "bound")]
    end: Option<i64>,
}
// An explicit null must not silently expand the deletion range.
fn bound<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<i64>, D::Error> {
    i64::deserialize(d).map(Some)
}
impl Selection {
    fn bounds(&self) -> Result<(i64, i64)> {
        let (a, b) = (self.start.unwrap_or(0), self.end.unwrap_or(i64::MAX));
        if a < 0 || b <= a {
            return Err("400 invalid time range".into());
        }
        Ok((a, b))
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Discover {
    table: String,
    column: String,
    #[serde(default)]
    sort: Option<String>,
    #[serde(default)]
    descending: bool,
    #[serde(default)]
    offset: usize,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(flatten)]
    selection: Selection,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delete {
    tables: Vec<String>,
    dry_run: bool,
    #[serde(default)]
    include_rollups: bool,
    #[serde(flatten)]
    selection: Selection,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Execute {
    dry_run: bool,
    confirmation: String,
}

#[derive(Default)]
pub(super) struct Preview {
    id: String,
    report: Value,
    pub(super) masks: BTreeMap<container::Address, Vec<u8>>,
    ranges: BTreeMap<String, (i64, i64)>,
    partitions: BTreeSet<u32>,
    estimate: u64,
    pub(super) replacements: Buffer,
    #[cfg(feature = "server")]
    through: Option<i64>,
}

impl Dataset {
    fn scan_selected(
        &self,
        index: &Index,
        table: &str,
        s: &Selection,
        mut visit: impl FnMut(container::Address, &[u8], &[i64], &[bool]) -> Result<()>,
    ) -> Result<()> {
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        let (a, b) = s.bounds()?;
        let mut cols = vec![];
        let tests = filters::filters(plan, s.filters.as_ref(), &mut cols, true)?;
        let mask = cols.iter().fold(1u64, |m, c| m | (1 << c));
        let mut decoder = project::Decoder::new().map_err(storage)?;
        index.blocks(&self.root, table, 0, a, b, |data, deleted, addr| {
            memory::admit("/query")?;
            let mut times = vec![];
            let mut keep = vec![];
            decoder.scan(
                project::Block::VerifiedContainer(data),
                plan.columns.len(),
                mask,
                |col, n, bytes| {
                    if col == 0 {
                        times = project::times(bytes, n);
                        keep = times
                            .iter()
                            .enumerate()
                            .map(|(i, &t)| !deleted.has(i) && t >= a && t < b)
                            .collect();
                        return Ok(());
                    }
                    let checks: Vec<_> =
                        tests.iter().filter(|(pos, _)| cols[*pos] == col).collect();
                    project::visit_bytes(bytes, n, |i, v| {
                        if keep[i] {
                            keep[i] = checks.iter().all(|(_, test)| test.matches(v));
                        }
                        Ok(())
                    })
                },
            )?;
            if keep.iter().any(|&v| v) {
                visit(addr, data, &times, &keep)?
            }
            Ok(())
        })
    }

    fn distinct(&self, index: &Index, q: Discover) -> Result<Value> {
        let plan = self.plans.get(&q.table).ok_or("400 unknown table")?;
        let col = plan
            .columns
            .iter()
            .position(|(name, _)| *name == q.column)
            .ok_or("400 unknown column")?;
        let sort = q.sort.as_deref().unwrap_or("value");
        let limit = q.limit.unwrap_or(100);
        if !matches!(sort, "value" | "first_seen" | "last_seen" | "count")
            || !(1..=10000).contains(&limit)
        {
            return Err("400 invalid sort or limit".into());
        }
        let mut groups = HashMap::<Vec<u8>, (i64, i64, u64)>::new();
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let mut budget = 32usize << 20;
        self.scan_selected(index, &q.table, &q.selection, |_, data, times, keep| {
            decoder.scan(
                project::Block::VerifiedContainer(data),
                plan.columns.len(),
                1 << col,
                |_, n, bytes| {
                    project::visit_bytes(bytes, n, |i, v| {
                        if let Some(key) = v.filter(|_| keep[i]) {
                            let t = times[i];
                            if let Some((lo, hi, count)) = groups.get_mut(key) {
                                *lo = (*lo).min(t);
                                *hi = (*hi).max(t);
                                *count += 1;
                            } else {
                                budget = budget
                                    .checked_sub(key.len() + 96)
                                    .ok_or("400 narrow distinct query")?;
                                groups.insert(key.to_vec(), (t, t, 1));
                            }
                        }
                        Ok(())
                    })
                },
            )
        })?;
        let mut rows: Vec<_> = groups.into_iter().collect();
        rows.sort_unstable_by(|(x, a), (y, b)| {
            let order = match sort {
                "first_seen" => a.0.cmp(&b.0),
                "last_seen" => a.1.cmp(&b.1),
                "count" => a.2.cmp(&b.2),
                _ => x.cmp(y),
            }
            .then_with(|| x.cmp(y));
            if q.descending { order.reverse() } else { order }
        });
        let total = rows.len();
        let rows: Vec<_> = rows
            .into_iter()
            .skip(q.offset)
            .take(limit)
            .map(|(v, (lo, hi, n))| {
                json!({"value":segments::value(Some(v),&plan.columns[col].1),
                   "first_seen":lo,"last_seen":hi,"count":n})
            })
            .collect();
        Ok(json!({"total":total,"rows":rows}))
    }

    fn preview_delete(&self, index: &Index, q: Delete, bytes: &[u8]) -> Result<Preview> {
        if !q.dry_run || q.tables.is_empty() || q.selection.filters.is_none() {
            return Err("400 require filters, tables and dry_run true".into());
        }
        let mut tables: BTreeSet<_> = q.tables.iter().cloned().collect();
        if tables.len() != q.tables.len() {
            return Err("400 duplicate tables".into());
        }
        #[cfg(not(feature = "server"))]
        if self
            .root
            .join("windows.json")
            .try_exists()
            .map_err(storage)?
        {
            return Err("409 windows require server".into());
        }
        let mut p = Preview::default();
        let mut counts = BTreeMap::new();
        let mut units = None;
        let (start, end) = q.selection.bounds()?;
        for table in &q.tables {
            let plan = self.plans.get(table).ok_or("400 unknown table")?;
            if units.replace(plan.time.0).is_some_and(|u| u != plan.time.0) {
                return Err("400 mixed time units".into());
            }
            let target = format!("{table}_5m");
            #[cfg(feature = "server")]
            if let Some(w) = &self.windows {
                if w.is_target(table) {
                    return Err("409 select window source".into());
                }
                if w.is_source(table) {
                    if !q.include_rollups {
                        return Err("409 include_rollups required".into());
                    }
                    continue;
                }
            }
            if self.plans.contains_key(&target) {
                #[cfg(feature = "server")]
                if self
                    .windows
                    .as_ref()
                    .is_some_and(|w| w.is_target(&target) || w.is_source(&target))
                {
                    return Err("409 ambiguous window mapping".into());
                }
                let mut cols = vec![];
                filters::filters(plan, q.selection.filters.as_ref(), &mut cols, true)?;
                if cols.iter().any(|&i| {
                    let (name, kind) = &plan.columns[i];
                    kind != "text"
                        || !self.plans[&target]
                            .columns
                            .contains(&(name.clone(), kind.clone()))
                }) {
                    return Err("409 five-minute siblings require shared text tags".into());
                }
                let width = 300 * plan.time.0;
                if !q.include_rollups
                    || start % width != 0
                    || (q.selection.end.is_some() && end % width != 0)
                    || self.plans[&target].time.0 != plan.time.0
                {
                    return Err("409 include_rollups and whole five-minute buckets required".into());
                }
                tables.insert(target);
            }
        }
        for table in tables {
            let mut count = 0u64;
            #[cfg(feature = "server")]
            let mut windows = BTreeSet::new();
            self.scan_selected(index, &table, &q.selection, |addr, data, times, keep| {
                let mut n = 0;
                let mut mask = vec![0u8; keep.len().div_ceil(8)];
                let mut lo = i64::MAX;
                let mut hi = i64::MIN;
                for (i, &hit) in keep.iter().enumerate() {
                    if hit {
                        let t = times[i];
                        mask[i / 8] |= 1 << (i % 8);
                        lo = lo.min(t);
                        hi = hi.max(t);
                        n += 1;
                        #[cfg(feature = "server")]
                        if let Some(w) = &self.windows
                            && w.is_source(&table)
                        {
                            windows.insert(w.bucket(t));
                        }
                    }
                }
                p.partitions.insert(addr.0);
                p.masks.insert(addr, mask);
                let range = p.ranges.entry(table.clone()).or_insert((lo, hi));
                range.0 = range.0.min(lo);
                range.1 = range.1.max(hi);
                p.estimate += n * data.len() as u64 / times.len() as u64;
                count += n;
                Ok(())
            })?;
            counts.insert(table.clone(), count);
            #[cfg(feature = "server")]
            if let Some(w) = &self.windows
                && !windows.is_empty()
            {
                p.through = Some(w.through());
                w.rebuild(self, index, &table, &windows, &mut p, &mut counts)?;
            }
        }
        let mut digest = Sha256::new();
        digest.update(bytes);
        digest.update(
            serde_json::to_vec(&(
                index.commits,
                index.audit.len(),
                &self.root,
                std::time::SystemTime::now(),
            ))
            .map_err(storage)?,
        );
        let id = hex::encode(digest.finalize());
        p.report = json!({
            "dry_run":true,"confirmation":id,"matched_rows":counts,
            "total":counts.values().sum::<u64>(),"affected_segments":p.masks.len(),
            "partitions":p.partitions,"estimated_bytes":p.estimate,
            "replacement_rows":p.replacements.count,
            "request_sha256":hex::encode(Sha256::digest(bytes))
        });
        p.id = id;
        Ok(p)
    }

    pub(super) fn maintenance(&self, op: &str, bytes: &[u8]) -> Result<Value> {
        let started = Instant::now();
        if bytes.len() > 8 << 20 {
            return Err("413 maintenance request".into());
        }
        let mut pending = self.preview.lock().unwrap_or_else(|e| e.into_inner());
        let current = || {
            let state = self.state.lock().unwrap();
            if !state.generations.is_empty() {
                return Err("409 legacy dataset history".to_owned());
            }
            state
                .index
                .clone()
                .ok_or_else(|| "409 calendar storage required".to_owned())
        };
        let index = current()?;
        let mut result = if op == "compact" {
            let _gate = self.flush.lock().unwrap();
            *pending = None;
            self.compact(current()?.as_ref(), bytes)?
        } else if op == "delete"
            && let Ok(q) = serde_json::from_slice::<Execute>(bytes)
        {
            if q.dry_run {
                return Err("400 execution requires dry_run false".into());
            }
            if let Some(report) = index.audit.get(&q.confirmation) {
                sync_directory(&self.root).map_err(storage)?;
                report.clone()
            } else {
                let p = pending
                    .as_ref()
                    .filter(|p| p.id == q.confirmation)
                    .ok_or("409 preview expired")?;
                #[cfg(feature = "server")]
                if p.through
                    .is_some_and(|t| self.windows.as_ref().is_none_or(|w| w.through() != t))
                {
                    return Err("409 windows advanced, preview again".into());
                }
                let _gate = self.flush.lock().unwrap();
                let mut next = (*current()?).clone();
                for (&addr, bits) in &p.masks {
                    next.remove(addr, bits);
                }
                for (table, &(lo, hi)) in &p.ranges {
                    next.mark(table, lo, hi);
                }
                let mut report = p.report.clone();
                report["dry_run"] = json!(false);
                report["committed_at"] = json!(std::time::SystemTime::now());
                next.audit.insert(p.id.clone(), report.clone());
                let next = container::commit(self, &next, &p.replacements)?;
                self.state.lock().unwrap().index = Some(Arc::new(next));
                *pending = None;
                sync_directory(&self.root).map_err(storage)?;
                eprintln!("dataset deletion {:?} {report}", self.root);
                report
            }
        } else {
            self.persist(false)?;
            let index = current()?;
            if op == "distinct" {
                self.distinct(
                    &index,
                    serde_json::from_slice(bytes).map_err(|e| format!("400 distinct: {e}"))?,
                )?
            } else {
                let p = self.preview_delete(
                    &index,
                    serde_json::from_slice(bytes).map_err(|e| format!("400 delete: {e}"))?,
                    bytes,
                )?;
                let report = p.report.clone();
                *pending = Some(p);
                report
            }
        };
        result["elapsed_us"] = json!(started.elapsed().as_micros());
        Ok(result)
    }
}
#[cfg(feature = "server")]
impl Preview {
    pub(super) fn mark(&mut self, table: &str, addr: container::Address, i: usize, t: i64) {
        self.partitions.insert(addr.0);
        let bits = self.masks.entry(addr).or_default();
        if bits.len() <= i / 8 {
            bits.resize(i / 8 + 1, 0);
        }
        bits[i / 8] |= 1 << (i % 8);
        let range = self.ranges.entry(table.to_string()).or_insert((t, t));
        range.0 = range.0.min(t);
        range.1 = range.1.max(t);
    }
}
