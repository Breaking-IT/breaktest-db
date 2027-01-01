//! Fast path for fully covered frames. Prove a single group and uniform
//! predicate outcome before touching any aggregate state.
use super::*;

impl Grouped<'_> {
    pub(super) fn constant_runs(
        &mut self,
        frame: &container::Frame,
        block: project::Block<'_>,
        decoder: &mut project::Decoder,
        whole: Option<i64>,
        text_matched: bool,
        endpoints: bool,
    ) -> Result<bool> {
        let width = self.query.fields.len();
        if self.query.metrics.iter().any(|m| m.scale.is_some()) {
            return Ok(false);
        }
        if let Some(t) = whole
            && !endpoints
            && self.dims.is_empty()
            && let [(0, Test::Null(want_null))] = self.filters[..]
            && let [col] = self.project[..]
            && self.query.plan.columns[col].1 == "double precision"
            && self.query.projection.remaining() == 0
        {
            // The aggregate already skips nulls. Only COUNT(*) needs the
            // selected length, including when every value is missing.
            decoder.scan(block, width, 1 << col, |_, n, data| {
                project::floats(data, n, &mut self.query.floats);
                Ok(())
            })?;
            let n = self.query.floats.len();
            let missing = self.query.floats.iter().filter(|x| x.is_nan()).count();
            let count = if want_null { missing } else { n - missing };
            if count > 0 {
                let (_, slot) = self.slot(t, vec![])?;
                self.query.row_count(slot, count as u64);
                if !want_null {
                    self.query.spans.clear();
                    self.query.spans.push(Span { lo: 0, hi: n, slot });
                    self.query.numbers(col, &[])?;
                }
            }
            return Ok(true);
        }

        // match_bounds certifies the text predicates only. Inspect hidden
        // numeric filters too. An unknown set or mixed verdict needs rows.
        let columns = if text_matched {
            &self.dims
        } else {
            &self.project
        };
        // Avoid projecting wide keys twice or decoding float predicates
        // just to discover that their encoding has no small dictionary.
        if columns.len() > 4
            || columns.iter().any(|&col| {
                matches!(
                    self.query.plan.columns[col].1.as_str(),
                    "real" | "double precision"
                )
            })
        {
            return Ok(false);
        }
        let mask = columns.iter().fold(0u64, |m, &i| m | (1 << i));
        let mut key = vec![None; self.dims.len()];
        let mut mixed = false;
        let mut reject = false;
        if mask != 0 {
            decoder.scan(block, width, mask, |col, n, data| {
                let pos = columns.iter().position(|&i| i == col).unwrap();
                let values = project::small_value_set(data, n);
                if values.is_empty() {
                    mixed = true;
                    return Ok(());
                }
                if pos < key.len() {
                    if let [v] = values.as_slice() {
                        key[pos] = v.map(<[u8]>::to_vec);
                    } else {
                        mixed = true;
                    }
                }
                if !text_matched {
                    for (_, test) in self.filters.iter().filter(|(p, _)| *p == pos) {
                        let count = values.iter().filter(|v| test.matches(**v)).count();
                        reject |= count == 0;
                        mixed |= count != values.len();
                    }
                }
                Ok(())
            })?;
        }
        if reject {
            return Ok(true);
        }
        if mixed {
            return Ok(false);
        }

        self.query.spans.clear();
        if let Some(t) = whole {
            let (_, slot) = self.slot(t, key)?;
            self.query.spans.push(Span {
                lo: 0,
                hi: block.row_count()?,
                slot,
            });
        } else {
            let runs = bucket_runs::read(
                frame,
                block,
                width,
                decoder,
                self.query.interval,
                self.query.origin,
            )?;
            let mut lo = 0;
            for &(t, hi) in runs.iter() {
                let (_, slot) = self.slot(t, key.clone())?;
                self.query.spans.push(Span { lo, hi, slot });
                lo = hi;
            }
        }
        self.query.time_metrics(&[])?;
        let mask = if endpoints {
            self.query.projection.output.mask() | 1
        } else {
            self.query.projection.output.mask() & !1
        };
        self.query.scan_columns(decoder, block, mask, false)?;
        Ok(true)
    }
}
