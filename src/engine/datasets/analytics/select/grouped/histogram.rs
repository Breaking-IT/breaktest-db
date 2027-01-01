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
        width: usize,
        dim: usize,
        kind: &str,
        range: std::ops::Range<i64>,
        full: bool,
    ) -> Result<()> {
        memory::admit("/query")?;
        let mut times = Vec::new();
        decoder.scan(
            block,
            width,
            u64::from(!full) | (1 << dim),
            |col, n, data| {
                if col == 0 {
                    times = project::times(data, n);
                    return Ok(());
                }
                if full && project::packed_histogram(data, n, kind, &mut self.dense) {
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
                        if full || range.contains(&times[i]) {
                            self.add(x);
                        }
                    })?;
                }
                if self.other.len() > 100_000 {
                    return Err(LIMIT.into());
                }
                Ok(())
            },
        )
    }
}

// A small exact distribution serves both GROUP BY value and arbitrary
// ranges on that value. Never cache partial time windows or unbounded keys.
impl Frequencies {
    fn merge_dense(&mut self, bins: &[u32], nulls: u32) {
        self.nulls += u64::from(nulls);
        if self.dense.len() < bins.len() {
            self.dense.resize(bins.len(), 0);
        }
        for (total, &n) in self.dense.iter_mut().zip(bins) {
            *total += u64::from(n);
        }
    }

    fn span(
        &mut self,
        plan: &Plan,
        dim: usize,
        decoder: &mut project::Decoder,
        file: &mut File,
        leaves: &mut Vec<parallel::Leaf>,
        range: std::ops::Range<i64>,
        scalar: bool,
        conditional: Option<&(filtered::Selection<'_>, [u8; 32])>,
        pruner: Option<&text_skip::Expr<'_>>,
        stats: &mut usize,
    ) -> Result<()> {
        let all = leaves
            .iter()
            .all(|(_, (lo, hi))| *lo >= range.start && *hi < range.end);
        let key = if all {
            scan_stats::key(file, leaves, plan, dim).map(|key| match conditional {
                Some((_, tags)) => {
                    use sha2::{Digest, Sha256};
                    Sha256::new()
                        .chain_update(key)
                        .chain_update(tags)
                        .finalize()
                        .into()
                }
                None => key,
            })
        } else {
            None
        };
        if let Some(data) = key.and_then(scan_stats::get)
            && let scan_stats::Stats::Histogram { bins, nulls } = data.as_ref()
        {
            self.merge_dense(bins, *nulls);
            *stats += leaves.len();
            return Ok(());
        }
        let mut part = Self::new();
        let mut keep = Vec::new();
        let mut buffer = Vec::new();
        let kind = plan.columns[dim].1.as_str();
        for (location, (lo, hi)) in leaves.drain(..) {
            if let Some(expr) = pruner
                && expr.cached(&location.digest)?.0 == text_skip::Match::None
            {
                // Leave selective scans with known exclusions to the pruner.
                return Err(parallel::SERIAL.into());
            }
            let frame = location.read_into(file, buffer)?;
            if let Some((selection, _)) = conditional {
                let block = frame.projected()?;
                selection.decode(
                    &frame,
                    block,
                    decoder,
                    &mut part.scratch,
                    &mut keep,
                    (!all).then(|| range.clone()),
                )?;
                // Qualify tags first even when the measure physically
                // precedes its filter columns. Decompress each column once.
                decoder.scan(block, plan.columns.len(), 1 << dim, |_, n, data| {
                    if project::selected_histogram(data, &keep, kind, &mut part.dense) {
                        return Ok(());
                    }
                    project::visit_integers(data, n, kind, |i, value| {
                        if keep[i] {
                            part.add(value);
                        }
                    })?;
                    if !part.other.is_empty() {
                        return Err(parallel::SERIAL.into());
                    }
                    Ok(())
                })?;
                buffer = frame.into_buffer();
                continue;
            }
            part.block(
                decoder,
                frame.projected()?,
                plan.columns.len(),
                dim,
                kind,
                range.clone(),
                range.start <= lo && hi < range.end,
            )?;
            // A range reduction enumerates only the dense lanes. Retry on
            // the normal scan as soon as a negative or wide key is seen.
            if scalar && !part.other.is_empty() {
                return Err(parallel::SERIAL.into());
            }
            buffer = frame.into_buffer();
        }
        if let Some(key) = key
            && part.other.is_empty()
        {
            while part.dense.last() == Some(&0) {
                part.dense.pop();
            }
            let bins: Box<[u32]> = part.dense.iter().map(|&n| n as u32).collect();
            self.merge_dense(&bins, part.nulls as u32);
            scan_stats::insert(
                key,
                scan_stats::Stats::Histogram {
                    bins,
                    nulls: part.nulls as u32,
                },
            );
        } else {
            if self.dense.len() < part.dense.len() {
                self.dense.resize(part.dense.len(), 0);
            }
            for (dst, n) in self.dense.iter_mut().zip(part.dense) {
                *dst += n;
            }
            self.nulls += part.nulls;
            for (x, n) in part.other {
                *self.other.entry(x).or_default() += n;
                if self.other.len() > 100_000 {
                    return Err(LIMIT.into());
                }
            }
        }
        Ok(())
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
        pruner: Option<&text_skip::Expr<'_>>,
    ) -> Result<bool> {
        if self.query.lower(a)? != self.query.lower(b - 1)? {
            return Ok(false);
        }
        let ranks = self
            .query
            .metrics
            .iter()
            .any(|m| matches!(m.op, Median | Percentile { .. }));
        let bounded = self
            .filters
            .iter()
            .any(|(_, t)| matches!(t, Test::Range(_)));
        let (dim, scalar, tags) = match self.dims.as_slice() {
            &[dim]
                if self.filters.is_empty()
                    && self.query.metrics.len() == 1
                    && self.query.fields[0].len() == 1
                    && self.query.metrics[0].op == Count =>
            {
                (dim, false, 0)
            }
            [] if self.query.use_block_stats
                && (ranks || bounded)
                && self.ordered.is_empty()
                && self.slots.is_empty()
                && let Some((mask, Some(dim))) = self.scalar_columns(true) =>
            {
                (dim, true, mask & !(1 << dim))
            }
            _ => return Ok(false),
        };
        let conditional = if tags != 0 {
            let selection = filtered::Selection {
                plan: self.query.plan,
                mask: tags,
                measure: None,
                filters: &self.filters,
                project: &self.project,
            };
            let Some(tags) = selection.dimension_key() else {
                return Ok(false);
            };
            Some((selection, tags))
        } else {
            None
        };
        let columns = &self.query.plan.columns;
        let kind = columns[dim].1.as_str();
        let size = match kind {
            "smallint" => 2,
            "integer" | "uint32" => 4,
            "bigint" | "uint64" => 8,
            _ => return Ok(false),
        };
        let consume = |s: &mut Frequencies,
                       decoder: &mut project::Decoder,
                       block: project::Block<'_>,
                       frame: &container::Frame| {
            s.block(
                decoder,
                block,
                columns.len(),
                dim,
                kind,
                a..b,
                frame.time_bounds.is_some_and(|(lo, hi)| a <= lo && hi < b),
            )
        };
        let spans = if self.query.use_block_stats {
            parallel::spans(
                index,
                root,
                table,
                a,
                b,
                ranks,
                || (Frequencies::new(), 0usize),
                |(freq, hits), decoder, file, leaves| {
                    freq.span(
                        self.query.plan,
                        dim,
                        decoder,
                        file,
                        leaves,
                        a..b,
                        scalar,
                        conditional.as_ref(),
                        pruner,
                        hits,
                    )
                },
            )?
        } else {
            None
        };
        let (blocks, partials) = if let Some((blocks, parts)) = spans {
            let hits = parts.iter().map(|(_, hits)| *hits).sum::<usize>();
            report.stats_blocks += hits;
            (blocks - hits, parts.into_iter().map(|(f, _)| f).collect())
        } else if scalar {
            // Unsupported predicates and small ranges use the normal pruned scan.
            return Ok(false);
        } else {
            match parallel::scan(index, root, table, a, b, None, Frequencies::new, consume)? {
                Some(data) => data,
                None => {
                    let mut decoder = project::Decoder::streaming().map_err(storage)?;
                    let mut state = Frequencies::new();
                    let mut count = 0;
                    index.frames(root, table, 0, a, b, |frame| {
                        count += 1;
                        consume(&mut state, &mut decoder, frame.projected()?, &frame)
                    })?;
                    (count, vec![state])
                }
            }
        };
        report.raw_blocks += blocks;
        if scalar {
            self.reduce_distribution(a, dim, size, partials, bounded, ranks)?;
            return Ok(true);
        }
        for partial in partials {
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
                    self.query.row_count(slot, count);
                }
            }
        }
        Ok(true)
    }

    // Apply numeric predicates to distinct values, then share one exact
    // distribution across all projected aggregates of this column. The
    // pending-row pass continues updating these same states.
    fn reduce_distribution(
        &mut self,
        time: i64,
        dim: usize,
        size: usize,
        parts: Vec<Frequencies>,
        bounded: bool,
        ranks: bool,
    ) -> Result<()> {
        let mut bins = Vec::new();
        let mut count = 0u64;
        let mut nulls = 0;
        let mut sum = 0i128;
        let mut minimum = usize::MAX;
        let mut maximum = 0;
        for part in parts {
            if !bounded {
                nulls += part.nulls;
            }
            if ranks && bins.len() < part.dense.len() {
                bins.resize(part.dense.len(), 0);
            }
            for (value, n) in part.dense.into_iter().enumerate() {
                if n == 0 {
                    continue;
                }
                let bytes = (value as u64).to_be_bytes();
                if bounded
                    && !self.filters.iter().all(|(_, test)| {
                        !matches!(test, Test::Range(_)) || test.matches(Some(&bytes[8 - size..]))
                    })
                {
                    continue;
                }
                count += n;
                sum += value as i128 * i128::from(n);
                minimum = minimum.min(value);
                maximum = maximum.max(value);
                if ranks {
                    bins[value] += n;
                }
            }
        }
        if count + nulls == 0 {
            return Ok(());
        }
        let (_, slot) = self.slot(time, vec![])?;
        self.query.row_count(slot, count + nulls);
        for &id in &self.query.fields[dim] {
            let metric = &mut self.query.metrics[id];
            let state = &mut metric.states[slot];
            state.count = count;
            match metric.op {
                Count => {}
                Min => state.integer = minimum as i128,
                Max => state.integer = maximum as i128,
                Avg | Sum => state.integer = sum,
                Median | Percentile { .. } => state.set_distribution(std::mem::take(&mut bins)),
                _ => unreachable!(),
            }
        }
        Ok(())
    }
}
