//! Exact additive state for whole blocks that straddle bucket boundaries.
//! Keep physical runs separate, even when late rows return to an earlier
//! bucket. A different interval or origin may combine runs, never split one.
use super::*;
use scan_stats::{Group, Stats};

impl Query<'_> {
    pub(super) fn usable_subtotals<'a>(
        &self,
        requested: u64,
        stats: &'a Stats,
    ) -> Result<Option<(u64, &'a [Group])>> {
        let Stats::Groups { mask, rows } = stats else {
            return Ok(None);
        };
        if requested & !mask != 0 {
            return Ok(None);
        }
        for r in rows {
            if self.lower(r.lo)? != self.lower(r.hi)? {
                return Ok(None);
            }
        }
        Ok(Some((*mask, rows)))
    }

    pub(super) fn add_subtotal(&mut self, slot: usize, r: &Group, mut requested: u64, known: u64) {
        self.row_count(slot, u64::from(r.count));
        while requested != 0 {
            let col = requested.trailing_zeros() as usize;
            let pos = (known & ((1u64 << col) - 1)).count_ones() as usize;
            for &id in &self.fields[col] {
                let state = &mut self.metrics[id].states[slot];
                state.integer += i128::from(r.sums[pos]);
                state.count += u64::from(r.count);
            }
            requested &= requested - 1;
        }
    }

    pub(super) fn boundary_block(
        &mut self,
        decoder: &mut project::Decoder,
        file: &mut File,
        leaf: parallel::Leaf,
        requested: u64,
    ) -> Result<bool> {
        // Column zero is always time. Text group and histogram entries
        // use the nonzero ordinal of their dimension.
        let key = scan_stats::key(file, std::slice::from_ref(&leaf), self.plan, 0);
        if let Some(stats) = key.and_then(scan_stats::get)
            && let Some((known, rows)) = self.usable_subtotals(requested, &stats)?
        {
            for r in rows {
                let (_, slot) = self.slot(r.lo)?;
                self.add_subtotal(slot, r, requested, known);
            }
            return Ok(true);
        }

        let (location, (lo, hi)) = leaf;
        let frame = location.read_from(file)?;
        let block = frame.projected()?;
        let width = self.plan.columns.len();
        let runs = bucket_runs::read(&frame, block, width, decoder, self.interval, self.origin)?;
        if runs.len() > 8 {
            self.block(decoder, block)?;
            return Ok(false);
        }
        let mut rows = Vec::with_capacity(runs.len());
        let mut start = 0;
        for &(time, end) in runs.iter() {
            let lower = self.lower(time)?;
            rows.push(Group {
                lo: lo.max(lower),
                hi: hi.min(lower.saturating_add(self.interval - 1)),
                key: None,
                count: (end - start) as u32,
                sums: [0; 4],
            });
            start = end;
        }
        // Do not publish or merge anything until every selected measure
        // is dense. Nullable and wide columns use the regular accumulator.
        let mut dense = 0u64;
        decoder.scan(block, width, requested, |col, n, data| {
            let kind = &self.plan.columns[col].1;
            if project::dense_i32(data, n, kind, &mut self.integers) {
                let pos = (requested & ((1u64 << col) - 1)).count_ones() as usize;
                let mut start = 0;
                for (row, &(_, end)) in rows.iter_mut().zip(runs.iter()) {
                    row.sums[pos] = widened_sum(&self.integers[start..end]);
                    start = end;
                }
                dense |= 1 << col;
            }
            Ok(())
        })?;
        if requested != dense {
            self.block(decoder, block)?;
            return Ok(false);
        }
        for r in &rows {
            let (_, slot) = self.slot(r.lo)?;
            self.add_subtotal(slot, r, requested, requested);
        }
        if let Some(key) = key {
            scan_stats::insert(
                key,
                Stats::Groups {
                    mask: requested,
                    rows: rows.into_boxed_slice(),
                },
            );
        }
        Ok(false)
    }
}
