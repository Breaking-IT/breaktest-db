//! Exact frequencies for one time bucket grouped by one integer key.
//! Partial ranges still check every timestamp. Mixed and pending data are
//! merged via Grouped::slot using the same byte keys as the generic reader.
use super::*;

struct Frequencies {
    dense: Vec<u64>,
    other: BTreeMap<u64, u64>,
    nulls: u64,
    scratch: Vec<i32>,
}

impl Frequencies {
    fn new() -> Self {
        Self {
            dense: Vec::new(),
            other: BTreeMap::new(),
            nulls: 0,
            scratch: Vec::new(),
        }
    }

    fn ensure(&mut self, x: usize) {
        if self.dense.len() <= x {
            self.dense.resize((x + 1).next_power_of_two(), 0);
        }
    }

    fn add(&mut self, value: Option<i128>) {
        match value {
            None => self.nulls += 1,
            Some(x) if (0..65536).contains(&x) => {
                self.ensure(x as usize);
                self.dense[x as usize] += 1;
            }
            // Stop growing once the response would exceed the group limit.
            // Signed keys preserve their original two's complement bits.
            Some(x) if self.other.len() <= 100_000 => *self.other.entry(x as u64).or_default() += 1,
            _ => {}
        }
    }

    fn block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        deleted: container::Deleted,
        width: usize,
        dim: usize,
        kind: &str,
        range: std::ops::Range<i64>,
    ) -> Result<()> {
        memory::admit("/query")?;
        let mut times = Vec::new();
        decoder.scan(block, width, 1 | (1 << dim), |col, n, data| {
            if col == 0 {
                times = project::times(data, n);
                deleted.hide(&mut times);
                return Ok(());
            }
            if times.iter().all(|t| range.contains(t))
                && project::dense_i32(data, n, kind, &mut self.scratch)
                && self.scratch.iter().all(|&x| (x as u32) < 65536)
            {
                self.ensure(*self.scratch.iter().max().unwrap() as usize);
                for &x in &self.scratch {
                    self.dense[x as usize] += 1;
                }
            } else {
                project::visit_integers(data, n, kind, |i, x| {
                    if range.contains(&times[i]) {
                        self.add(x);
                    }
                })?;
            }
            if self.other.len() > 100_000 {
                return Err(LIMIT.into());
            }
            Ok(())
        })
    }
}

impl Grouped<'_> {
    pub(super) fn histogram(
        &mut self,
        index: &container::Index,
        root: &std::path::Path,
        table: &str,
        a: i64,
        b: i64,
        report: &mut Report,
    ) -> Result<bool> {
        let [dim] = self.dims[..] else {
            return Ok(false);
        };
        if !self.filters.is_empty()
            || self.query.metrics.len() != 1
            || (self.query.fields[0].is_empty() && self.query.fields[dim].is_empty())
            || self.query.metrics[0].op != Count
            || self.query.lower(a)? != self.query.lower(b - 1)?
        {
            return Ok(false);
        }
        let columns = &self.query.plan.columns;
        let kind = columns[dim].1.as_str();
        let size = match kind {
            "smallint" => 2,
            "integer" | "uint32" => 4,
            "bigint" | "uint64" => 8,
            _ => return Ok(false),
        };
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let mut partial = Frequencies::new();
        index.blocks(root, table, 0, a, b, |bytes, deleted, _| {
            report.raw_blocks += 1;
            partial.block(
                &mut decoder,
                project::Block::VerifiedContainer(bytes),
                deleted,
                columns.len(),
                dim,
                kind,
                a..b,
            )
        })?;
        // count(key) excludes nulls but must still emit the null group.
        if partial.nulls > 0 {
            let (_, slot) = self.slot(a, vec![None])?;
            self.query.row_count(slot, partial.nulls);
        }
        for (x, count) in partial
            .dense
            .into_iter()
            .enumerate()
            .map(|(i, c)| (i as u64, c))
            .chain(partial.other)
        {
            if count != 0 {
                let key = x.to_be_bytes()[8 - size..].to_vec();
                let (_, slot) = self.slot(a, vec![Some(key)])?;
                self.query.metrics[0].states[slot].count += count;
            }
        }
        Ok(true)
    }
}
