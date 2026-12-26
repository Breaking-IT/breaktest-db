//! Preview against immutable committed offsets. Appends never move those offsets.
//! Serialize maintenance with other maintenance, not with ingestion or reads.
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{MutexGuard, PoisonError};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    #[serde(default, deserialize_with = "present_filters")]
    filters: Option<Value>,
    #[serde(default, deserialize_with = "bound")]
    start: Option<i64>,
    #[serde(default, deserialize_with = "bound")]
    end: Option<i64>,
}
fn present_filters<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Vec::<Value>::deserialize(d).map(|items| Some(Value::Array(items)))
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
    #[serde(default)]
    mode: Mode,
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

#[derive(Default, Copy, Clone, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    #[default]
    Cascade,
    RawOnly,
}

#[derive(Default)]
pub(super) struct Preview {
    id: String,
    mode: Mode,
    pub(super) sizes: BTreeMap<container::Address, (usize, u64)>,
    pub(super) repair: repair::Repairs,
    report: Value,
    pub(super) masks: BTreeMap<container::Address, Vec<u8>>,
    ranges: BTreeMap<String, (i64, i64)>,
    partitions: BTreeSet<u32>,
    estimate: u64,
    pub(super) replacements: Buffer,
    #[cfg(feature = "server")]
    pub(super) through: Option<i64>,
}

type PreviewGuard<'a> = MutexGuard<'a, Option<Preview>>;

impl Dataset {
    pub(super) fn recover_preview<'a>(
        &'a self,
        error: PoisonError<PreviewGuard<'a>>,
    ) -> PreviewGuard<'a> {
        // Either a request or the window worker can be first after a panic.
        // Expire the uncertain preview once, before accepting new confirmations.
        let mut pending = error.into_inner();
        *pending = None;
        self.preview.clear_poison();
        pending
    }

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
        let mut by_column: Vec<Vec<_>> = (0..plan.columns.len()).map(|_| Vec::new()).collect();
        for (pos, test) in tests {
            by_column[cols[pos]].push(test);
        }
        // Plain frames can repeat the same tags across millions of rows.
        // Keep a small per-column cache only for expensive regex predicates.
        let mut caches: Vec<_> = by_column
            .iter()
            .map(|tests| {
                tests
                    .iter()
                    .any(|test| matches!(test, filters::Test::Pattern(_)))
                    .then(HashMap::<Vec<u8>, bool>::new)
            })
            .collect();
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
                    let checks = &by_column[col];
                    let matches = |v: Option<&[u8]>| checks.iter().all(|test| test.matches(v));
                    let Some(cache) = &mut caches[col] else {
                        return project::filter_bytes(bytes, &mut keep, matches);
                    };
                    project::filter_bytes(bytes, &mut keep, |v| {
                        let Some(key) = v.filter(|k| k.len() <= 128) else {
                            return matches(v);
                        };
                        if let Some(&hit) = cache.get(key) {
                            return hit;
                        }
                        let hit = matches(v);
                        if cache.len() < 2048 {
                            cache.insert(key.to_vec(), hit);
                        }
                        hit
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

    fn preview_delete(&self, q: Delete, bytes: &[u8]) -> Result<Preview> {
        if !q.dry_run
            || q.tables.is_empty()
            || (q.selection.filters.is_none()
                && q.selection.end.is_none()
                && q.selection.start.unwrap_or(0) == 0)
        {
            return Err("400 require filters or time bounds, tables and dry_run true".into());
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
        let raw_only = q.mode == Mode::RawOnly;
        if raw_only && q.include_rollups {
            return Err("400 raw_only conflicts with include_rollups".into());
        }
        let mut p = Preview {
            mode: q.mode,
            ..Default::default()
        };
        let mut counts = BTreeMap::new();
        let mut units = None;
        let (start, end) = q.selection.bounds()?;
        for table in &q.tables {
            let plan = self.plans.get(table).ok_or("400 unknown table")?;
            if units.replace(plan.time.0).is_some_and(|u| u != plan.time.0) {
                return Err("400 mixed time units".into());
            }
            filters::filters(plan, q.selection.filters.as_ref(), &mut Vec::new(), true)?;
            let target = format!("{table}_5m");
            #[cfg(feature = "server")]
            if let Some(w) = &self.windows {
                if w.is_target(table) {
                    return Err("409 select window source".into());
                }
                if w.is_source(table) {
                    if raw_only {
                        continue;
                    }
                    if !q.include_rollups {
                        return Err("409 include_rollups required".into());
                    }
                    continue;
                }
            }
            if raw_only {
                if self
                    .plans
                    .contains_key(table.strip_suffix("_5m").unwrap_or(""))
                {
                    return Err("409 select raw source".into());
                }
                continue;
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
        self.persist(false)?;
        // A flush after this snapshot must never carry a sum from a bucket
        // we may replace. Release the flush gate before scanning any blocks.
        let snapshot = {
            let _gate = self.flush.lock().unwrap();
            self.finish_direct()?;
            let mut state = self.state.lock().unwrap();
            let index = state
                .index
                .as_mut()
                .ok_or("409 calendar storage required")?;
            if !raw_only {
                let current = Arc::make_mut(index);
                for table in &tables {
                    current.reset_tails(table);
                }
            }
            index.clone()
        };
        let index = snapshot.as_ref();
        #[cfg(feature = "server")]
        let mut window_us = 0u128;
        #[cfg(not(feature = "server"))]
        let window_us = 0u128;
        for table in tables {
            if raw_only && !index.clean(&table, start, end) {
                return Err("409 raw_only requires valid summaries".into());
            }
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
                        if !raw_only
                            && let Some(w) = &self.windows
                            && w.is_source(&table)
                        {
                            windows.insert(w.bucket(t));
                        }
                    }
                }
                p.sizes.insert(addr, (times.len(), data.len() as u64));
                p.masks.insert(addr, mask);
                let range = p.ranges.entry(table.clone()).or_insert((lo, hi));
                range.0 = range.0.min(lo);
                range.1 = range.1.max(hi);
                p.estimate += n * data.len() as u64 / times.len() as u64;
                count += n;
                Ok(())
            })?;
            #[cfg(feature = "server")]
            if raw_only
                && let Some(w) = &self.windows
                && w.is_source(&table)
                && p.ranges
                    .get(&table)
                    .is_some_and(|&(_, last)| last >= w.through())
            {
                return Err("409 raw_only requires completed windows".into());
            }
            if !raw_only && index.retained(&table, start, end) {
                return Err("409 cascade overlaps retained history".into());
            }
            counts.insert(table.clone(), count);
            #[cfg(feature = "server")]
            if let Some(w) = &self.windows
                && !windows.is_empty()
            {
                let started = Instant::now();
                p.through = Some(w.through());
                w.rebuild(
                    self,
                    index,
                    &table,
                    &windows,
                    q.selection.filters.is_none().then_some((start, end)),
                    &mut p,
                    &mut counts,
                )?;
                window_us += started.elapsed().as_micros();
            }
        }
        let repair_started = Instant::now();
        if !raw_only {
            for (table, (lo, hi)) in p.ranges.clone() {
                let complete = (q.selection.filters.is_none() && q.tables.contains(&table))
                    .then_some((start, end));
                repair::prepare(self, index, &table, lo, hi, complete, &mut p)?;
            }
        }
        p.partitions.extend(p.masks.keys().map(|addr| addr.0));
        p.partitions
            .extend(p.repair.frames.iter().map(|frame| frame.period));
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
            "dry_run":true,"confirmation":id,"matched_rows":counts,"mode":q.mode,
            "repair_us":repair_started.elapsed().as_micros()+window_us,"summary_rows_removed":p.repair.removed,
            "summary_rows_written":p.repair.written,"summary_bytes":p.repair.bytes,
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
        let mut pending = self
            .preview
            .lock()
            .unwrap_or_else(|e| self.recover_preview(e));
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
            self.finish_direct()?;
            let before = current()?;
            let result = self.compact(&before, bytes);
            if current()?.commits != before.commits {
                *pending = None;
            }
            result?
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
                self.finish_direct()?;
                let mut next = (*current()?).clone();
                for (&addr, bits) in &p.masks {
                    let (rows, len) = p.sizes[&addr];
                    next.remove(addr, bits, rows, len);
                }
                if p.mode == Mode::RawOnly {
                    for (table, &(lo, hi)) in &p.ranges {
                        next.retain(table, lo, hi);
                    }
                } else {
                    for table in p.ranges.keys() {
                        next.reset_tails(table);
                    }
                }
                let mut report = p.report.clone();
                report["dry_run"] = json!(false);
                report["committed_at"] = json!(std::time::SystemTime::now());
                next.audit.insert(p.id.clone(), report.clone());
                let next =
                    container::commit_repaired(self, next, &p.replacements, &p.repair.frames)?;
                self.state.lock().unwrap().index = Some(Arc::new(next));
                *pending = None;
                sync_directory(&self.root).map_err(storage)?;
                eprintln!("dataset deletion {:?} {report}", self.root);
                report
            }
        } else if op == "distinct" {
            let q = serde_json::from_slice(bytes).map_err(|e| format!("400 distinct: {e}"))?;
            self.persist(false)?;
            self.distinct(current()?.as_ref(), q)?
        } else {
            drop(index);
            let q = serde_json::from_slice(bytes).map_err(|e| format!("400 delete: {e}"))?;
            let p = self.preview_delete(q, bytes)?;
            let report = p.report.clone();
            *pending = Some(p);
            report
        };
        result["elapsed_us"] = json!(started.elapsed().as_micros());
        Ok(result)
    }
}
#[cfg(feature = "server")]
impl Preview {
    pub(super) fn mark(&mut self, table: &str, addr: container::Address, i: usize, t: i64) {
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
