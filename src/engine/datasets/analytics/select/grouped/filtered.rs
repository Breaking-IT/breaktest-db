//! One mask per fully covered block. Evaluate dictionary predicates once
//! per entry and reduce dense signed measures without a per-row slot array.
use super::*;

impl Grouped<'_> {
    pub(super) fn total_columns(&self) -> Option<(u64, Option<usize>)> {
        self.scalar_columns(false)
    }

    pub(super) fn scalar_columns(&self, distribution: bool) -> Option<(u64, Option<usize>)> {
        if (self.filters.is_empty() && !distribution)
            || !self.dims.is_empty()
            || !self.query.scalar_reduction(distribution)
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
        // COUNT(*) has no projected measure. A range still needs its
        // comparison column and must exclude nulls in that column.
        let measure = measures.next().or_else(|| {
            self.filters.iter().find_map(|&(j, ref test)| {
                matches!(test, Test::Range(_)).then_some(self.project[j])
            })
        });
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
        let mut keep = Vec::new();
        let xs = &mut self.query.integers;
        let selection = Selection {
            plan: self.query.plan,
            filters: &self.filters,
            project: &self.project,
            mask,
            measure,
        };
        if !selection.decode(frame, block, decoder, xs, &mut keep, None)? {
            return Ok(false);
        }
        for (_, test) in &self.filters {
            if let Test::Range(range) = test {
                range.intersect_signed(xs, &mut keep);
            }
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

/// Keep text qualification separate from the numeric bound. The same
/// projected cells can feed a single total or a reusable value distribution.
pub(super) struct Selection<'a> {
    pub plan: &'a Plan,
    pub filters: &'a [(usize, Test)],
    pub project: &'a [usize],
    pub mask: u64,
    pub measure: Option<usize>,
}

impl Selection<'_> {
    pub fn decode(
        &self,
        frame: &container::Frame,
        block: project::Block<'_>,
        decoder: &mut project::Decoder,
        xs: &mut Vec<i32>,
        keep: &mut Vec<bool>,
        time: Option<std::ops::Range<i64>>,
    ) -> Result<bool> {
        let columns = &self.plan.columns;
        let mut hash = [0; 32];
        hex::decode_to_slice(frame.digest(), &mut hash).map_err(storage)?;
        keep.clear();
        keep.resize(block.row_count()?, true);
        let mut dense = true;
        let mask = self.mask | u64::from(time.is_some());
        decoder.scan(block, columns.len(), mask, |col, n, data| {
            let kind = &columns[col].1;
            if col == 0 {
                let range = time.as_ref().unwrap();
                for (ok, t) in keep.iter_mut().zip(project::times(data, n)) {
                    *ok = range.contains(&t);
                }
            } else if Some(col) == self.measure {
                dense = project::dense_i32(data, n, kind, xs);
                if dense && self.filters.iter().any(|(j, _)| self.project[*j] == col) {
                    text_skip::remember_bounds(hash, col, kind, || {
                        Box::new([
                            Value::from(*xs.iter().min().unwrap()),
                            Value::from(*xs.iter().max().unwrap()),
                        ])
                    });
                }
            } else {
                text_skip::remember_text(hash, col, data, n);
                project::filter_bytes(data, keep, |key| {
                    self.filters
                        .iter()
                        .all(|(j, test)| self.project[*j] != col || test.matches(key))
                })?;
            }
            Ok(())
        })?;
        Ok(dense)
    }

    /// The tag columns, operators and length-delimited literals determine
    /// membership. Deliberately omit the numeric thresholds on the measure.
    pub fn dimension_key(&self) -> Option<[u8; 32]> {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        for (pos, test) in self.filters {
            if matches!(test, Test::Range(_)) {
                continue;
            }
            hash.update([self.project[*pos] as u8]);
            let (op, text) = match test {
                Test::Eq(x) => (0, x),
                Test::Ne(x) => (1, x),
                Test::Prefix(x) => (2, x),
                Test::Exclude(x) => (3, x),
                Test::In(set, include) => {
                    hash.update([4, *include as u8]);
                    hash.update(set.len().to_le_bytes());
                    for x in set {
                        hash.update(x.len().to_le_bytes());
                        hash.update(x.as_bytes());
                    }
                    continue;
                }
                Test::Null(want) => {
                    hash.update([5, *want as u8]);
                    continue;
                }
                _ => return None,
            };
            hash.update([op]);
            hash.update(text.len().to_le_bytes());
            hash.update(text.as_bytes());
        }
        Some(hash.finalize().into())
    }
}
