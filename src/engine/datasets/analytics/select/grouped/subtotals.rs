//! Reuse exact integer subtotals across narrower projections, time windows
//! and new predicates on the same text dimension. Input spans have no WHERE
//! clause. A summary is eligible only when none of its buckets needs splitting.
use super::*;
use scan_stats::{Group, Stats};

impl<'a> Grouped<'a> {
    pub(super) fn partial(&self, a: i64, b: i64) -> Self {
        Self {
            query: self.query.partial(a, b),
            dims: self.dims.clone(),
            project: self.project.clone(),
            filters: self.filters.clone(),
            profile: None,
            ordered: vec![],
            slots: BTreeMap::new(),
        }
    }

    pub(super) fn subtotals(
        &self,
        index: &Index,
        root: &Path,
        table: &str,
        a: i64,
        b: i64,
        report: &mut Report,
        deferred: Option<&text_skip::Expr<'_>>,
    ) -> Result<Option<(usize, Vec<Self>)>> {
        let q = &self.query;
        if !q.use_block_stats
            || !q.mergeable()
            || q.projection.raw
            || q.metrics
                .iter()
                .any(|m| m.scale.is_some() || !matches!(m.op, Count | Sum | Avg))
        {
            return Ok(None);
        }
        let dim = match self.dims.as_slice() {
            &[dim] if self.project.len() == 1 => dim,
            [] if self.project.len() == 1 && !self.filters.is_empty() => self.project[0],
            _ => return Ok(None),
        };
        let mask = q.projection.output.mask() & !1;
        if q.plan.columns[dim].1 != "text"
            || mask.count_ones() > 4
            || q.fields.iter().enumerate().skip(1).any(|(i, f)| {
                !f.is_empty() && !matches!(q.plan.columns[i].1.as_str(), "integer" | "bigint")
            })
        {
            return Ok(None);
        }
        let Some((count, parts)) = parallel::spans(
            index,
            root,
            table,
            a,
            b,
            false,
            || (self.partial(a, b), 0usize),
            |(out, hits), decoder, file, leaves| {
                let (_, (lo, hi)) = &leaves[0];
                if *lo < a || *hi >= b {
                    debug_assert_eq!(leaves.len(), 1);
                    let frame = leaves.pop().unwrap().0.read_from(file)?;
                    out.raw_block(decoder, frame.projected()?, a, b)?;
                    return out.query.check_scratch();
                }
                let key = scan_stats::key(file, leaves, q.plan, dim).ok_or(parallel::SERIAL)?;
                if let Some(data) = scan_stats::get(key)
                    && out.apply_subtotals(mask, &data)?
                {
                    *hits += leaves.len();
                    return Ok(());
                }
                // Learn the whole dictionary even when the first request
                // selected one key. Never give up known block exclusions.
                let mut part = out.partial(a, b);
                if out.dims.is_empty() {
                    let Some(expr) = deferred else {
                        return Err(parallel::SERIAL.into());
                    };
                    for (loc, _) in leaves.iter() {
                        if expr.cached(&loc.digest)?.0 == text_skip::Match::None {
                            return Err(parallel::SERIAL.into());
                        }
                    }
                    part.dims.push(dim);
                }
                part.filters.clear();
                let mut first = i64::MAX;
                let mut last = i64::MIN;
                let mut buffer = Vec::new();
                for (location, (lo, hi)) in leaves.drain(..) {
                    first = first.min(lo);
                    last = last.max(hi);
                    let mut frame = location.read_into(file, buffer)?;
                    frame.time_bounds = Some((lo, hi));
                    if !part.dictionary_groups(&frame, frame.projected()?, decoder, a, b)?
                        || part.slots.len() + part.ordered.len() > 1024
                        || part.query.budget.bytes > 65536
                    {
                        return Err(parallel::SERIAL.into());
                    }
                    buffer = frame.into_buffer();
                    part.query.check_scratch()?;
                }
                let mut rows = Vec::with_capacity(part.slots.len() + part.ordered.len());
                for ((time, mut group), slot) in part.ordered.into_iter().chain(part.slots) {
                    let mut sums = [0; 4];
                    let mut columns = mask;
                    while columns != 0 {
                        let col = columns.trailing_zeros() as usize;
                        let id = part.query.fields[col][0];
                        let pos = (mask & ((1u64 << col) - 1)).count_ones() as usize;
                        // At most 128 blocks of 8192 dense i32 values.
                        sums[pos] = part.query.metrics[id].states[slot].integer as i64;
                        columns &= columns - 1;
                    }
                    rows.push(Group {
                        lo: first.max(time),
                        hi: last.min(time.saturating_add(q.interval - 1)),
                        key: group.pop().unwrap().map(Vec::into_boxed_slice),
                        count: part.query.metrics[0].states[slot].count as u32,
                        sums,
                    });
                }
                let stats = Stats::Groups {
                    mask,
                    rows: rows.into_boxed_slice(),
                };
                if !out.apply_subtotals(mask, &stats)? {
                    return Err(parallel::SERIAL.into());
                }
                scan_stats::insert(key, stats);
                Ok(())
            },
        )?
        else {
            return Ok(None);
        };
        let hits = parts.iter().map(|(_, hits)| *hits).sum::<usize>();
        report.stats_blocks += hits;
        Ok(Some((
            count - hits,
            parts.into_iter().map(|(g, _)| g).collect(),
        )))
    }

    fn apply_subtotals(&mut self, mask: u64, stats: &Stats) -> Result<bool> {
        let Some((known, rows)) = self.query.usable_subtotals(mask, stats)? else {
            return Ok(false);
        };
        for r in rows {
            if !self
                .filters
                .iter()
                .all(|(_, test)| test.matches(r.key.as_deref()))
            {
                continue;
            }
            let key = if self.dims.is_empty() {
                vec![]
            } else {
                group_for(r)
            };
            let (_, slot) = self.slot(r.lo, key)?;
            self.query.add_subtotal(slot, r, mask, known);
        }
        self.query.check_scratch()?;
        Ok(true)
    }
}

fn group_for(row: &Group) -> crate::Row {
    vec![row.key.as_deref().map(<[u8]>::to_vec)]
}
