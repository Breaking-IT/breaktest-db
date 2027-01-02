//! Apply raw predicates before enforcing the output limit. Keep a complete
//! observation per key so nullable fields never come from an older sample.
use super::*;
use std::rc::Rc;

enum Predicate {
    Text(usize, predicate::Test),
    Range(usize, numeric::Filter),
}

pub(super) struct Selection {
    filters: Vec<Predicate>,
    latest: Option<usize>,
    positions: BTreeMap<Option<String>, usize>,
}

impl Selection {
    pub(super) fn new(plan: &Plan, q: &Value, rollup: bool) -> Result<Self> {
        if rollup && (q.get("filters").is_some() || q.get("latest_by").is_some()) {
            return Err("400 filters and latest_by require raw rows".into());
        }
        let column = |name: &Value| {
            plan.columns
                .iter()
                .position(|(n, _)| Some(n.as_str()) == name.as_str())
                .ok_or("400 unknown selection column")
        };
        let latest = match q.get("latest_by") {
            None => None,
            Some(v) => {
                let a = v
                    .as_array()
                    .filter(|a| a.len() == 1)
                    .ok_or("400 expected one latest_by column")?;
                let i = column(&a[0])?;
                if plan.columns[i].1 != "text" {
                    return Err("400 expected text latest_by column".into());
                }
                Some(i)
            }
        };
        let mut filters = vec![];
        if let Some(v) = q.get("filters") {
            for f in v
                .as_array()
                .filter(|a| (1..=32).contains(&a.len()))
                .ok_or("400 expected 1 to 32 filters")?
            {
                let a = f
                    .as_array()
                    .filter(|a| a.len() == 3)
                    .ok_or("400 invalid raw filter")?;
                let i = column(&a[0])?;
                filters.push(match (plan.columns[i].1.as_str(), a[1].as_str()) {
                    ("text", Some("eq")) => Predicate::Text(
                        i,
                        predicate::Test::Eq(a[2].as_str().ok_or("400 expected text")?.into()),
                    ),
                    ("text", Some(op)) => Predicate::Text(i, predicate::Test::text(op, &a[2])?),
                    (kind, Some(op)) => Predicate::Range(i, numeric::Filter::new(kind, op, &a[2])?),
                    _ => return Err("400 unsupported raw filter".into()),
                });
            }
        }
        Ok(Self {
            filters,
            latest,
            positions: BTreeMap::new(),
        })
    }

    pub(super) fn accept(&mut self, row: &Row, time: i64, rows: &mut Vec<Row>) -> Result<()> {
        for filter in &self.filters {
            let yes = match filter {
                Predicate::Text(i, s) => s.matches(row[*i].as_str().map(str::as_bytes)),
                Predicate::Range(i, filter) => filter.matches(&row[*i]),
            };
            if !yes {
                return Ok(());
            }
        }
        if let Some(i) = self.latest {
            let key = row[i].as_str().map(str::to_owned);
            let pos = *self.positions.entry(key).or_insert(rows.len());
            if pos < rows.len() {
                if time >= rows[pos][0].as_i64().ok_or("503 invalid timestamp")? {
                    rows[pos].clone_from(row);
                }
                return Ok(());
            }
        }
        rows.push(row.clone());
        Ok(())
    }

    pub(super) fn latest_column(&self) -> Option<usize> {
        self.latest
    }

    pub(super) fn needs_projection(&self) -> bool {
        self.latest.is_some() || !self.filters.is_empty()
    }

    pub(super) fn indexed(
        &mut self,
        index: &Index,
        root: &Path,
        table: &str,
        plan: &Plan,
        range: std::ops::Range<i64>,
        rows: &mut Vec<Row>,
    ) -> Result<()> {
        use crate::engine::{codec::adaptive::project, memory};
        let mut reader = projected::Reader::new()?;
        let width = plan.columns.len();
        // Each key owns one winning ordinal, with the extent shared by keys
        // in the same frame. Nothing retains compressed data across frames.
        struct Winner {
            time: i64,
            block: Rc<(container::Location, usize)>,
            ordinal: usize,
        }
        let mut winners: Vec<Winner> = vec![];
        let terms = self
            .filters
            .iter()
            .filter_map(|filter| match filter {
                Predicate::Text(i, s) => Some(text_skip::Expr::Test(
                    *i,
                    Box::new(move |v| s.matches(v.as_str().map(str::as_bytes))),
                )),
                Predicate::Range(i, filter) => {
                    Some(filter.clone().into_pruner(*i, &plan.columns[*i].1))
                }
            })
            .collect();
        let mut pruner = text_skip::Pruner::new(width, terms)?;
        index.filtered_frames(
            root,
            table,
            0,
            range.start,
            Some(range.end),
            pruner.as_mut(),
            |frame| {
                memory::admit("/query")?;
                let bytes = reader.begin(&frame)?;
                let mut selected: Vec<bool> = vec![];
                for filter in &self.filters {
                    let hits = match filter {
                        Predicate::Text(i, s) => reader.test(plan, bytes, *i, |v| s.matches(v))?,
                        Predicate::Range(i, filter) => {
                            filter.mask(reader.numbers(plan, bytes, *i)?)
                        }
                    };
                    if crate::engine::selection::combine(&mut selected, hits, false) {
                        return Ok(());
                    }
                }
                let Some(key_col) = self.latest else {
                    return container::read_matching(
                        bytes,
                        &plan.columns,
                        range.start,
                        Some(range.end),
                        &selected,
                        |row| {
                            if rows.len() >= 100_000 {
                                return Err("400 narrow dataset query".into());
                            }
                            rows.push(row);
                            Ok(())
                        },
                    );
                };
                let mut times = vec![];
                let mut location = None;
                reader.decoder.scan(
                    project::Block::VerifiedContainer(bytes),
                    width,
                    1 | (1 << key_col),
                    |col, n, data| {
                        if col == 0 {
                            times = project::times(data, n);
                            return Ok(());
                        }
                        let mut slots = vec![usize::MAX; n + 1];
                        project::visit_keys(data, n, |i, code, value| {
                            let t = times[i];
                            if !range.contains(&t) || !selected.is_empty() && !selected[i] {
                                return Ok(());
                            }
                            if slots[code] == usize::MAX {
                                let key = value
                                    .map(|s| std::str::from_utf8(s).map(str::to_owned))
                                    .transpose()
                                    .map_err(storage)?;
                                slots[code] = *self.positions.entry(key).or_insert(winners.len());
                            }
                            let slot = slots[code];
                            if slot >= 100_000 {
                                return Err("400 narrow dataset query".into());
                            }
                            if slot == winners.len() || t >= winners[slot].time {
                                let loc = location
                                    .get_or_insert_with(|| Rc::new((frame.location.clone(), n)));
                                let candidate = Winner {
                                    time: t,
                                    block: Rc::clone(loc),
                                    ordinal: i,
                                };
                                if slot == winners.len() {
                                    winners.push(candidate);
                                } else {
                                    winners[slot] = candidate;
                                }
                            }
                            Ok(())
                        })
                    },
                )
            },
        )?;
        if self.latest.is_none() {
            return Ok(());
        }
        // Fetch each winning frame once. Restore first-seen key order before
        // merging in-memory rows, including NULL keys and equal timestamps.
        rows.resize_with(winners.len(), Vec::new);
        let mut blocks = BTreeMap::<_, Vec<_>>::new();
        for (slot, winner) in winners.into_iter().enumerate() {
            blocks
                .entry(winner.block)
                .or_default()
                .push((winner.ordinal, slot));
        }
        for (block, mut picks) in blocks {
            memory::admit("/query")?;
            let (location, n) = block.as_ref();
            let frame = location.read(root)?;
            let mut hits = vec![false; *n];
            for &(i, _) in &picks {
                hits[i] = true;
            }
            picks.sort_unstable();
            let mut picks = picks.into_iter();
            container::read_matching(
                frame.verified()?,
                &plan.columns,
                range.start,
                Some(range.end),
                &hits,
                |row| {
                    let (_, slot) = picks.next().ok_or("503 invalid selected row")?;
                    rows[slot] = row;
                    Ok(())
                },
            )?;
            if picks.next().is_some() {
                return Err("503 missing selected row".into());
            }
        }
        Ok(())
    }
}
