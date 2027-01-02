//! Reduce short text dictionaries in block-local lanes. Resolve the
//! database-wide group only once per populated (bucket run, code) pair.
use super::*;

impl Grouped<'_> {
    pub(super) fn dictionary_groups(
        &mut self,
        frame: &container::Frame,
        block: project::Block<'_>,
        decoder: &mut project::Decoder,
        a: i64,
        b: i64,
    ) -> Result<bool> {
        let [dim] = self.dims[..] else {
            return Ok(false);
        };
        let plan = self.query.plan;
        let width = plan.columns.len();
        if !self.filters.is_empty()
            || plan.columns[dim].1 != "text"
            || self
                .query
                .metrics
                .iter()
                .any(|m| m.scale.is_some() || !matches!(m.op, Count | Sum | Avg))
            || self.query.fields.iter().enumerate().skip(1).any(|(i, f)| {
                !f.is_empty() && !matches!(plan.columns[i].1.as_str(), "integer" | "bigint")
            })
        {
            return Ok(false);
        }
        let Some((lo, hi)) = frame.time_bounds else {
            return Ok(false);
        };
        if lo < a || hi >= b {
            return Ok(false);
        }
        let single = [(lo, block.row_count()?)];
        let cached;
        let runs = if self.query.lower(lo)? == self.query.lower(hi)? {
            &single[..]
        } else {
            cached = bucket_runs::read(
                frame,
                block,
                width,
                decoder,
                self.query.interval,
                self.query.origin,
            )?;
            &cached[..]
        };
        // Keep scratch proportional to one short dictionary even on
        // disordered data. Longer runs use the ordinary slot reader.
        if runs.len() > 8 {
            return Ok(false);
        }
        let mut keys = vec![];
        let mut codes = vec![];
        let mut counts = [0u64; 128];
        decoder.scan(block, width, 1 << dim, |_, n, data| {
            let Some((dict, ids)) = project::byte_dictionary(data, n) else {
                return Ok(());
            };
            if runs.len() * dict.len() > 128 {
                return Ok(());
            }
            codes.resize(n, 0);
            let mut start = 0;
            for (r, &(_, end)) in runs.iter().enumerate() {
                let offset = (r * dict.len()) as u8;
                // The first (typically only) bucket uses the dictionary IDs directly.
                let lanes = &mut codes[start..end];
                lanes.copy_from_slice(&ids[start..end]);
                if offset != 0 {
                    for lane in lanes.iter_mut() {
                        *lane += offset;
                    }
                }
                for &lane in lanes.iter() {
                    counts[usize::from(lane)] += 1;
                }
                start = end;
            }
            keys = dict
                .iter()
                .map(|key| key.map(<[u8]>::to_vec))
                .collect::<crate::Row>();
            Ok(())
        })?;
        if codes.is_empty() {
            return Ok(false);
        }
        // Stage sums until all columns have proved dense and narrow.
        // Each subtotal is bounded by 8192 signed 32-bit values.
        let mut sums = Vec::new();
        let mask = self.query.projection.output.mask() & !1;
        decoder.scan(block, width, mask, |col, n, data| {
            if project::dense_i32(data, n, &plan.columns[col].1, &mut self.query.integers) {
                let mut subtotal = [0i64; 128];
                for (&code, &x) in codes.iter().zip(&self.query.integers) {
                    subtotal[code as usize] += i64::from(x);
                }
                sums.push((col, subtotal));
            }
            Ok(())
        })?;
        if sums.len() != mask.count_ones() as usize {
            return Ok(false);
        }
        for (lane, &count) in counts.iter().enumerate().filter(|(_, count)| **count != 0) {
            let time = runs[lane / keys.len()].0;
            let (_, slot) = self.slot(time, vec![keys[lane % keys.len()].clone()])?;
            self.query.row_count(slot, count);
            for (col, subtotal) in &sums {
                for &id in &self.query.fields[*col] {
                    let state = &mut self.query.metrics[id].states[slot];
                    state.count += count;
                    state.integer += i128::from(subtotal[lane]);
                }
            }
        }
        Ok(true)
    }
}
