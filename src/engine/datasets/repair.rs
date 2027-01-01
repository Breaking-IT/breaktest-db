//! Replace only affected (level, bucket, dimension tuple) summaries. The preview
//! owns encoded replacements, so commit never rescans a moving ingestion tail.
use super::*;
use crate::engine::codec::adaptive::{self, project};
use maintenance::Preview;
use rollup::{Kind, Partial};
type Key = (i64, crate::Row);
const LIMIT: usize = 128 << 20;

#[derive(Default)]
pub(super) struct Repairs {
    pub frames: Vec<Frame>,
    pub removed: u64,
    pub written: u64,
    pub bytes: usize,
}
pub(super) struct Frame {
    pub key: String,
    pub period: u32,
    pub lo: i64,
    pub hi: i64,
    pub bytes: Vec<u8>,
    pub endpoints: Vec<u8>,
}

pub(super) fn schema(plan: &Plan, key: &str) -> Result<segments::Schema> {
    if key.ends_with("/0") {
        return Ok(plan.columns.clone());
    }
    if key.starts_with('#') {
        return Ok(plan
            .grouped
            .as_ref()
            .ok_or("503 missing grouped schema")?
            .schema
            .clone());
    }
    if key.starts_with('@') {
        let levels = plan.summaries.as_ref().ok_or("503 missing global schema")?;
        return Ok(levels.schema());
    }
    Ok(container::summary_columns())
}

struct Stream<'a> {
    name: String,
    width: i64,
    phase: i64,
    dims: &'a [usize],
    fields: &'a [(usize, Kind)],
    legacy: Option<usize>,
}

#[derive(Default)]
struct Group {
    removed: i64,
    prior: i64,
    rows: i64,
    states: Vec<Partial>,
    legacy: Aggregate,
}
impl Stream<'_> {
    fn tick(&self, t: i64) -> i64 {
        (t - (t - self.phase).rem_euclid(self.width)).max(0)
    }
    fn end(&self, t: i64) -> i64 {
        if t == 0 && self.phase > 0 {
            self.phase
        } else {
            t.saturating_add(self.width)
        }
    }
    fn row(&self, (t, dims): Key, g: Group, edges: &mut Vec<u8>) -> crate::Row {
        let mut row = vec![Some(t.to_be_bytes().to_vec())];
        if self.legacy.is_some() {
            let a = g.legacy;
            row.extend(dims);
            row.extend([
                Some(a.sum.to_be_bytes().to_vec()),
                Some(a.count.to_be_bytes().to_vec()),
                a.min.map(|x| x.to_be_bytes().to_vec()),
                a.max.map(|x| x.to_be_bytes().to_vec()),
            ]);
        } else {
            row.push(Some(g.rows.to_be_bytes().to_vec()));
            row.extend(dims);
            row.extend(g.states.into_iter().map(|s| Some(s.encode(edges))));
        }
        row
    }
}

fn selected(mask: &[u8], i: usize) -> bool {
    mask.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0)
}

// Decode times first. Materialize dimension and measure cells only at needed offsets.
fn project_rows(
    decoder: &mut project::Decoder,
    data: &[u8],
    width: usize,
    cols: &[usize],
    mut include: impl FnMut(usize, i64) -> bool,
    mut visit: impl FnMut(usize, i64, &mut crate::Row) -> Result<()>,
) -> Result<usize> {
    let mask = cols.iter().fold(1u64, |m, c| m | (1 << c));
    let mut times = vec![];
    let mut rows = vec![];
    // A small compressed dictionary can expand into many copies of a large
    // dimension. Bound allocations before cloning, even for duplicate keys.
    let mut remaining = LIMIT;
    decoder.scan(
        project::Block::VerifiedContainer(data),
        width,
        mask,
        |c, n, bytes| {
            if c == 0 {
                times = project::times(bytes, n);
                for (i, &t) in times.iter().enumerate() {
                    if include(i, t) {
                        remaining = remaining
                            .checked_sub(width * size_of::<Option<Vec<u8>>>())
                            .ok_or("400 narrow rollup projection")?;
                        rows.push(Some(vec![None; width]));
                    } else {
                        rows.push(None);
                    }
                }
                return Ok(());
            }
            project::visit_bytes(bytes, n, |i, v| {
                if let (Some(row), Some(value)) = (&mut rows[i], v) {
                    remaining = remaining
                        .checked_sub(value.len())
                        .ok_or("400 narrow rollup projection")?;
                    row[c] = Some(value.to_vec());
                }
                Ok(())
            })
        },
    )?;
    for (i, row) in rows.iter_mut().enumerate() {
        if let Some(row) = row {
            visit(i, times[i], row)?
        }
    }
    Ok(times.len())
}

pub(super) fn prepare(
    db: &Dataset,
    index: &Index,
    table: &str,
    lo: i64,
    hi: i64,
    whole: Option<(i64, i64)>,
    p: &mut Preview,
) -> Result<()> {
    let plan = &db.plans[table];
    let mut run = |s: Stream| s.repair(db, index, table, lo, hi, whole, p);
    if let Some(l) = &plan.summaries {
        for &width in &l.widths {
            run(Stream {
                name: format!("@{table}"),
                width,
                phase: l.origin.rem_euclid(width),
                dims: &[],
                fields: &l.fields,
                legacy: None,
            })?
        }
    }
    if let Some(g) = &plan.grouped {
        let l = &g.measures;
        for &width in &l.widths {
            run(Stream {
                name: format!("#{table}"),
                width,
                phase: l.origin.rem_euclid(width),
                dims: &g.dimensions,
                fields: &l.fields,
                legacy: None,
            })?
        }
    }
    if let Some((dim, val, widths)) = &plan.rollup {
        for &width in widths {
            run(Stream {
                name: table.into(),
                width,
                phase: 0,
                dims: std::slice::from_ref(dim),
                fields: &[],
                legacy: Some(*val),
            })?
        }
    }
    Ok(())
}

impl Stream<'_> {
    fn repair(
        &self,
        db: &Dataset,
        index: &Index,
        table: &str,
        lo: i64,
        hi: i64,
        whole: Option<(i64, i64)>,
        p: &mut Preview,
    ) -> Result<()> {
        let plan = &db.plans[table];
        let key = format!("{}/{}", self.name, self.width);
        let schema = schema(plan, &key)?;
        let (first, last) = (self.tick(lo), self.tick(hi));
        let covered = |t: i64| {
            whole.is_some_and(|(a, b)| {
                a <= t && t.checked_add(self.width).is_some() && self.end(t) <= b
            })
        };
        if index.retained(table, first, self.end(last)) {
            return Err("409 bucket overlaps retained history".into());
        }
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let mut groups = BTreeMap::<Key, Group>::new();
        let mut budget = LIMIT;
        // No predicate and an aligned range implies every key of each covered
        // bucket expires, even when its fragments span multiple calendar shards.
        if whole.is_none() || !covered(first) || !covered(last) {
            index.selected_blocks(
                &db.root,
                table,
                lo,
                hi.saturating_add(1),
                |addr, a, b| {
                    p.masks.contains_key(&addr) && !(covered(self.tick(a)) && covered(self.tick(b)))
                },
                |data, _, addr| {
                    let Some(bits) = p.masks.get(&addr) else {
                        return Ok(());
                    };
                    project_rows(
                        &mut decoder,
                        data,
                        plan.columns.len(),
                        self.dims,
                        |i, t| selected(bits, i) && !covered(self.tick(t)),
                        |_, t, row| {
                            let dims: crate::Row =
                                self.dims.iter().map(|&c| row[c].take()).collect();
                            let entry = groups.entry((self.tick(t), dims));
                            if let std::collections::btree_map::Entry::Vacant(e) = &entry {
                                budget = budget
                                    .checked_sub(
                                        256 + self.fields.len() * 160
                                            + e.key()
                                                .1
                                                .iter()
                                                .map(|v| 32 + v.as_ref().map_or(0, Vec::len))
                                                .sum::<usize>(),
                                    )
                                    .ok_or("400 narrow rollup repair")?;
                            }
                            entry.or_default().removed += 1;
                            Ok(())
                        },
                    )?;
                    Ok(())
                },
            )?;
        }
        let legacy = self.legacy.is_some();
        let offset = if legacy { 1 } else { 2 };
        let mut cols: Vec<_> = (offset..offset + self.dims.len()).collect();
        // The original dimension format counts non-null values only.
        // On nullable fields we must inspect survivors, even for zero counts.
        let count_col = match self.legacy {
            None => Some(1),
            Some(c) if plan.required[c] => Some(3),
            Some(_) => None,
        };
        cols.extend(count_col);
        index.blocks(
            &db.root,
            &self.name,
            self.width,
            first,
            last.saturating_add(1),
            |data, deleted, addr| {
                let mut bits = vec![];
                let n = project_rows(
                    &mut decoder,
                    data,
                    schema.len(),
                    &cols,
                    |i, t| !deleted.has(i) && t >= first && t <= last,
                    |i, t, row| {
                        if !covered(t) {
                            let dims = row[offset..offset + self.dims.len()].to_vec();
                            let Some(g) = groups.get_mut(&(t, dims)) else {
                                return Ok(());
                            };
                            if let Some(c) = count_col {
                                g.prior +=
                                    crate::i64v(row[c].as_deref().ok_or("503 missing count")?);
                            }
                        }
                        if bits.len() <= i / 8 {
                            bits.resize(i / 8 + 1, 0u8);
                        }
                        bits[i / 8] |= 1 << (i % 8);
                        p.repair.removed += 1;
                        Ok(())
                    },
                )?;
                if !bits.is_empty() {
                    p.masks.insert(addr, bits);
                    p.sizes.insert(addr, (n, data.len() as u64));
                }
                Ok(())
            },
        )?;
        // New rows for managed window targets go through ordinary commit encoding
        // and produce their own fragments. Repair only surviving persisted samples.
        if count_col.is_some() {
            if groups.values().any(|g| g.prior < g.removed) {
                return Err("503 inconsistent summary coverage".into());
            }
            groups.retain(|_, g| g.prior > g.removed);
        }
        if groups.is_empty() {
            return Ok(());
        }
        self.reduce(db, index, table, &p.masks, &mut groups)?;
        let mut rows = vec![];
        let mut edges = vec![];
        let mut period = 0;
        let mut size = 0;
        let mut flush = |period, rows: &mut Vec<crate::Row>, edges: &mut Vec<u8>| -> Result<()> {
            let mut bytes = vec![];
            adaptive::write_block(&mut bytes, rows, &schema, 3, true);
            let endpoints = rollup::endpoints::pack(edges)?;
            edges.clear();
            p.repair.bytes += bytes.len() + endpoints.len();
            if p.repair.bytes > LIMIT {
                return Err("400 narrow rollup repair".into());
            }
            p.repair.written += rows.len() as u64;
            p.repair.frames.push(Frame {
                key: key.clone(),
                period,
                lo: crate::i64v(rows[0][0].as_ref().unwrap()),
                hi: crate::i64v(rows.last().unwrap()[0].as_ref().unwrap()),
                bytes,
                endpoints,
            });
            rows.clear();
            Ok(())
        };
        for (k, g) in groups {
            if count_col.is_some() && g.prior - g.removed != g.rows {
                return Err("503 incomplete summary repair".into());
            }
            if g.rows == 0 {
                continue;
            }
            let next = plan.time.period(
                k.0,
                db.profile.settings.partition.as_deref() == Some("month"),
            )?;
            if !rows.is_empty()
                && (next != period
                    || rows.len() >= db.profile.settings.max_block_rows
                    || size >= 4 << 20)
            {
                flush(period, &mut rows, &mut edges)?;
                size = 0;
            }
            period = next;
            let row = self.row(k, g, &mut edges);
            size += row.iter().flatten().map(Vec::len).sum::<usize>();
            rows.push(row);
        }
        if !rows.is_empty() {
            flush(period, &mut rows, &mut edges)?;
        }
        Ok(())
    }
}

// Match each sample to a slot by narrowing a sorted range one projected
// dimension at a time. No per-sample key allocation, including dictionary tags.
impl Stream<'_> {
    fn reduce(
        &self,
        db: &Dataset,
        index: &Index,
        table: &str,
        masks: &BTreeMap<container::Address, Vec<u8>>,
        groups: &mut BTreeMap<Key, Group>,
    ) -> Result<()> {
        let plan = &db.plans[table];
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let needed: BTreeSet<_> = groups.keys().map(|k| k.0).collect();
        let mut entries: Vec<_> = groups.iter_mut().collect();
        let mut order: Vec<_> = (0..self.dims.len()).collect();
        order.sort_unstable_by_key(|&d| self.dims[d]);
        if !self.dims.is_sorted() {
            entries.sort_unstable_by(|(a, _), (b, _)| {
                a.0.cmp(&b.0).then_with(|| {
                    order
                        .iter()
                        .map(|&d| &a.1[d])
                        .cmp(order.iter().map(|&d| &b.1[d]))
                })
            });
        }
        for (_, g) in &mut entries {
            g.states = self.fields.iter().map(|(_, k)| k.empty()).collect();
        }
        let dim_mask = self.dims.iter().fold(1u64, |m, c| m | (1 << c));
        let fields = self.fields.iter().fold(0u64, |m, (c, _)| m | (1 << c))
            | self.legacy.map_or(0, |c| 1 << c);
        let mut slots = vec![];
        let mut times = vec![];
        index.selected_blocks(
            &db.root,
            table,
            *needed.first().unwrap(),
            self.end(*needed.last().unwrap()),
            |_, a, b| needed.range(self.tick(a)..=self.tick(b)).next().is_some(),
            |data, deleted, addr| {
                let bits = masks.get(&addr);
                slots.clear();
                decoder.scan(
                    project::Block::VerifiedContainer(data),
                    plan.columns.len(),
                    dim_mask,
                    |col, n, bytes| {
                        if col == 0 {
                            let mut last = None;
                            let mut bounds = (0, 0);
                            times = project::times(bytes, n);
                            for (i, &t) in times.iter().enumerate() {
                                if deleted.has(i) || bits.is_some_and(|b| selected(b, i)) {
                                    slots.push((0, 0));
                                    continue;
                                }
                                let tick = self.tick(t);
                                if last != Some(tick) {
                                    let lo = entries.partition_point(|(key, _)| key.0 < tick);
                                    let hi = lo
                                        + entries[lo..].partition_point(|(key, _)| key.0 == tick);
                                    bounds = (lo, hi);
                                    last = Some(tick);
                                }
                                slots.push(bounds);
                            }
                            return Ok(());
                        }
                        let d = self.dims.iter().position(|&c| c == col).unwrap();
                        project::visit_bytes(bytes, n, |i, v| {
                            let (start, end) = slots[i];
                            if start < end {
                                let candidates = &entries[start..end];
                                let lo = candidates.partition_point(|(k, _)| k.1[d].as_deref() < v);
                                let hi = lo
                                    + candidates[lo..]
                                        .partition_point(|(k, _)| k.1[d].as_deref() == v);
                                slots[i] = (start + lo, start + hi);
                            }
                            Ok(())
                        })
                    },
                )?;
                let mut found = false;
                for &(a, b) in &slots {
                    if a < b {
                        entries[a].1.rows += 1;
                        found = true;
                    }
                }
                if !found {
                    return Ok(());
                }
                decoder.scan(
                    project::Block::VerifiedContainer(data),
                    plan.columns.len(),
                    fields,
                    |col, n, bytes| {
                        let field = self.fields.iter().position(|&(c, _)| c == col);
                        project::visit_bytes(bytes, n, |i, v| {
                            let (a, b) = slots[i];
                            if let Some(v) = v.filter(|_| a < b) {
                                let g = &mut entries[a].1;
                                if let Some(f) = field {
                                    self.fields[f].1.push(&mut g.states[f], times[i], v)
                                } else if let Some(x) =
                                    segments::value(Some(v.to_vec()), &plan.columns[col].1).as_f64()
                                {
                                    g.legacy.merge(x, 1, Some(x), Some(x))
                                }
                            }
                            Ok(())
                        })
                    },
                )
            },
        )
    }
}

/// Reuse the deletion repair reducer with no new masks. Discover tuples
/// from the original summaries, then replay their samples in storage order.
/// Each window must contain whole buckets and fit the repair budget.
pub(super) fn rebuild_grouped(
    db: &Dataset,
    index: &Index,
    table: &str,
    width: i64,
    range: std::ops::Range<i64>,
    mut emit: impl FnMut(&[crate::Row], &[u8]) -> Result<()>,
) -> Result<(u64, u64)> {
    let grouped = db.plans[table].grouped.as_ref().unwrap();
    let stream = Stream {
        name: format!("#{table}"),
        width,
        phase: 0,
        dims: &grouped.dimensions,
        fields: &grouped.measures.fields,
        legacy: None,
    };
    let mut groups = BTreeMap::<Key, Group>::new();
    let cols: Vec<_> = (1..2 + stream.dims.len()).collect();
    let mut decoder = project::Decoder::new().map_err(storage)?;
    let mut budget = LIMIT;
    index.blocks(
        &db.root,
        &stream.name,
        width,
        range.start,
        range.end,
        |data, _, _| {
            project_rows(
                &mut decoder,
                data,
                grouped.schema.len(),
                &cols,
                |_, t| range.contains(&t),
                |_, t, row| {
                    let key = (
                        t,
                        row[2..2 + stream.dims.len()]
                            .iter_mut()
                            .map(Option::take)
                            .collect(),
                    );
                    let entry = groups.entry(key);
                    if let std::collections::btree_map::Entry::Vacant(e) = &entry {
                        let bytes = 256
                            + stream.fields.len() * 160
                            + stream.dims.len() * 32
                            + e.key().1.iter().flatten().map(Vec::len).sum::<usize>();
                        budget = budget
                            .checked_sub(bytes)
                            .ok_or("413 grouped consolidation budget")?;
                    }
                    let count = crate::i64v(row[1].as_deref().ok_or("503 missing grouped count")?);
                    if count <= 0 || t % width != 0 {
                        return Err("503 invalid grouped summary".into());
                    }
                    let g = entry.or_default();
                    g.prior = g
                        .prior
                        .checked_add(count)
                        .ok_or("503 invalid grouped count")?;
                    Ok(())
                },
            )?;
            Ok(())
        },
    )?;
    if groups.is_empty() {
        return Ok((0, 0));
    }
    stream.reduce(db, index, table, &BTreeMap::new(), &mut groups)?;
    let mut rows = vec![];
    let mut size = 0;
    let mut edges = vec![];
    let mut samples = 0;
    let count = groups.len() as u64;
    for (key, g) in groups {
        if g.prior != g.rows {
            return Err("503 incomplete grouped coverage".into());
        }
        samples += g.rows as u64;
        let row = stream.row(key, g, &mut edges);
        size += row.iter().flatten().map(Vec::len).sum::<usize>();
        rows.push(row);
        if rows.len() == db.profile.settings.max_block_rows || size >= 4 << 20 {
            emit(&rows, &edges)?;
            edges.clear();
            rows.clear();
            size = 0;
        }
    }
    if !rows.is_empty() {
        emit(&rows, &edges)?;
        edges.clear();
    }
    Ok((samples, count))
}
