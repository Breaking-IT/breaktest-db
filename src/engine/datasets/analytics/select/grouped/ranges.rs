//! A range on the measure itself needs only one projected column. Keep
//! physical order for floating point sums and for disordered bucket runs.
use super::*;
use projected::Numbers;

impl Grouped<'_> {
    pub(super) fn range_block(
        &mut self,
        frame: &container::Frame,
        block: project::Block<'_>,
        decoder: &mut project::Decoder,
        lo: i64,
        hi: i64,
    ) -> Result<bool> {
        let [col] = self.project[..] else {
            return Ok(false);
        };
        if !self.dims.is_empty()
            || self.query.metrics.iter().any(|m| m.scale.is_some())
            || !self
                .filters
                .iter()
                .all(|(_, test)| matches!(test, Test::Range(_)))
        {
            return Ok(false);
        }
        memory::admit("/query")?;
        let width = self.query.fields.len();
        let kind = &self.query.plan.columns[col].1;
        let mut values = None;
        decoder.scan(block, width, 1 << col, |_, n, data| {
            values = Some(Numbers::decode(kind, data, n)?);
            Ok(())
        })?;
        let values = values.ok_or("503 missing range column")?;
        let mut hash = [0; 32];
        hex::decode_to_slice(frame.digest(), &mut hash).map_err(storage)?;
        text_skip::remember(hash, col, kind, &values);
        let mut hits: Vec<bool> = Vec::new();
        for (_, test) in &self.filters {
            let Test::Range(filter) = test else {
                unreachable!()
            };
            let mask = filter.mask(&values);
            if hits.is_empty() {
                hits = mask;
            } else {
                for (keep, hit) in hits.iter_mut().zip(mask) {
                    *keep &= hit;
                }
            }
        }
        if !hits.contains(&true) {
            return Ok(true);
        }
        self.query.spans.clear();
        if self.query.lower(lo)? == self.query.lower(hi)? {
            self.range_span(col, lo, &values, &hits, 0)?;
        } else {
            let runs = bucket_runs::read(
                frame,
                block,
                width,
                decoder,
                self.query.interval,
                self.query.origin,
            )?;
            let mut start = 0;
            for &(t, end) in runs.iter() {
                self.range_span(col, t, &values, &hits[start..end], start)?;
                start = end;
            }
        }
        // The predicate column was already aggregated from the decoded
        // values. Only project additional measures when some rows matched.
        let other = self.query.projection.remaining();
        if other != 0 {
            self.query.scan_columns(decoder, block, other, false)?;
        }
        Ok(true)
    }

    fn range_span(
        &mut self,
        col: usize,
        time: i64,
        values: &Numbers,
        hits: &[bool],
        start: usize,
    ) -> Result<()> {
        let count = hits.iter().map(|&hit| u64::from(hit)).sum::<u64>();
        if count == 0 {
            return Ok(());
        }
        let (_, slot) = self.slot(time, vec![])?;
        self.query.row_count(slot, count);
        if self.query.projection.remaining() != 0 {
            // Share consecutive matches across the remaining measures.
            // No span may cross a time bucket, even with late arrivals.
            if count as usize == hits.len() {
                self.query.spans.push(Span {
                    lo: start,
                    hi: start + hits.len(),
                    slot,
                });
            } else {
                let mut lo = start;
                for run in hits.chunk_by(|a, b| a == b) {
                    let hi = lo + run.len();
                    if run[0] {
                        self.query.spans.push(Span { lo, hi, slot });
                    }
                    lo = hi;
                }
            }
        }
        for &idx in &self.query.fields[col] {
            let m = &mut self.query.metrics[idx];
            let state = &mut m.states[slot];
            if m.op == Count {
                state.count += count;
                continue;
            }
            match values {
                Numbers::Float(xs) => {
                    accumulate(m.op, &mut state.count, &mut state.float, &xs[start..], hits)
                }
                Numbers::Int(xs) => accumulate(
                    m.op,
                    &mut state.count,
                    &mut state.integer,
                    &xs[start..],
                    hits,
                ),
            }
        }
        Ok(())
    }
}

fn accumulate<T: Copy + PartialOrd + std::ops::AddAssign>(
    op: Op,
    count: &mut u64,
    acc: &mut T,
    xs: &[T],
    hits: &[bool],
) {
    for (&x, &hit) in xs.iter().zip(hits) {
        if hit {
            State::number(op, *count, acc, x);
            *count += 1;
        }
    }
}
