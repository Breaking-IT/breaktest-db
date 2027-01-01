//! One mask per fully covered block. Evaluate dictionary predicates once
//! per entry and reduce dense signed measures without a per-row slot array.
use super::*;

impl Grouped<'_> {
    pub(super) fn total_columns(&self) -> Option<(u64, Option<usize>)> {
        if self.filters.is_empty()
            || !self.dims.is_empty()
            || self
                .query
                .metrics
                .iter()
                .any(|m| m.scale.is_some() || !matches!(m.op, Count | Sum | Avg))
        {
            return None;
        }
        let columns = &self.query.plan.columns;
        let mut measures = self
            .query
            .fields
            .iter()
            .enumerate()
            .skip(1)
            .filter_map(|(i, f)| (!f.is_empty()).then_some(i));
        let measure = measures.next();
        if measures.next().is_some()
            || measure.is_some_and(|i| !matches!(columns[i].1.as_str(), "integer" | "bigint"))
        {
            return None;
        }
        let mut mask = 0u64;
        for &(j, ref test) in &self.filters {
            let col = self.project[j];
            if columns[col].1 != "text" && !(Some(col) == measure && matches!(test, Test::Range(_)))
            {
                return None;
            }
            mask |= 1 << col;
        }
        if let Some(col) = measure {
            mask |= 1 << col;
        }
        Some((mask, measure))
    }

    pub(super) fn filtered_total(
        &mut self,
        frame: &container::Frame,
        block: project::Block<'_>,
        decoder: &mut project::Decoder,
        a: i64,
        b: i64,
    ) -> Result<bool> {
        let Some((mask, measure)) = self.total_columns() else {
            return Ok(false);
        };
        let Some((lo, hi)) = frame.time_bounds else {
            return Ok(false);
        };
        if lo < a || hi >= b || self.query.lower(lo)? != self.query.lower(hi)? {
            return Ok(false);
        }
        let columns = &self.query.plan.columns;
        let mut hash = [0; 32];
        hex::decode_to_slice(frame.digest(), &mut hash).map_err(storage)?;
        let mut keep = vec![true; block.row_count()?];
        let xs = &mut self.query.integers;
        let mut dense = true;
        decoder.scan(block, columns.len(), mask, |col, n, data| {
            let kind = &columns[col].1;
            if Some(col) == measure {
                dense = project::dense_i32(data, n, kind, xs);
                if !dense {
                    return Ok(());
                }
                let mut remembered = false;
                for (j, test) in &self.filters {
                    if self.project[*j] != col {
                        continue;
                    }
                    let Test::Range(range) = test else {
                        unreachable!()
                    };
                    if !remembered {
                        text_skip::remember_bounds(hash, col, kind, || {
                            Box::new([
                                Value::from(*xs.iter().min().unwrap()),
                                Value::from(*xs.iter().max().unwrap()),
                            ])
                        });
                        remembered = true;
                    }
                    range.intersect_signed(xs, &mut keep);
                }
            } else {
                text_skip::remember_text(hash, col, data, n);
                project::filter_bytes(data, &mut keep, |key| {
                    self.filters
                        .iter()
                        .all(|(j, test)| self.project[*j] != col || test.matches(key))
                })?;
            }
            Ok(())
        })?;
        // Never commit a partial reduction when a nullable or wide block
        // requires the general reader.
        if !dense {
            return Ok(false);
        }
        let count = keep.iter().map(|&ok| u64::from(ok)).sum::<u64>();
        if count != 0 {
            // At most 8192 signed 32-bit lanes per block.
            let sum = if measure.is_some() {
                xs.iter()
                    .zip(&keep)
                    .map(|(&x, &hit)| i64::from(x) * i64::from(hit))
                    .sum::<i64>()
            } else {
                0
            };
            let (_, slot) = self.slot(lo, vec![])?;
            self.query.row_count(slot, count);
            if let Some(col) = measure {
                for &id in &self.query.fields[col] {
                    let state = &mut self.query.metrics[id].states[slot];
                    state.count += count;
                    state.integer += i128::from(sum);
                }
            }
        }
        Ok(true)
    }
}
