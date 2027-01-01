//! Dense timestamp and cell buffers. Snapshots share sealed chunks with the writer.
use super::{Plan, Result, Row, segments};
use std::sync::{Arc, OnceLock};
mod json;
pub(super) use json::dense_json;
type Cells = crate::Row;
const NULL: u32 = 1 << 31;

#[derive(Clone, Default)]
struct Column {
    // Nonzero only for complete fixed-width payloads. Keep charging the
    // original logical bytes so block boundaries and flow control agree.
    stride: usize,
    data: Vec<u8>,
    ends: Vec<u32>,
}
impl Column {
    // The profile validated these values before preparation. Copy common
    // scalar representations directly into the batch, without per-cell Vecs.
    fn push(&mut self, value: &super::Value, kind: &str) -> Result<()> {
        if value.is_null() {
            self.ends.push(self.data.len() as u32 | NULL);
            return Ok(());
        }
        match kind {
            "text" | "decimal" => self
                .data
                .extend_from_slice(value.as_str().unwrap().as_bytes()),
            "bigint" => self
                .data
                .extend_from_slice(&value.as_i64().unwrap().to_be_bytes()),
            "uint64" => self
                .data
                .extend_from_slice(&value.as_u64().unwrap().to_be_bytes()),
            "integer" => self
                .data
                .extend_from_slice(&(value.as_i64().unwrap() as i32).to_be_bytes()),
            "boolean" => self.data.push(u8::from(value.as_bool().unwrap())),
            "double precision" => self
                .data
                .extend_from_slice(&value.as_f64().unwrap().to_be_bytes()),
            _ => self
                .data
                .extend_from_slice(&segments::cell(value, kind)?.unwrap()),
        }
        self.ends.push(self.data.len() as u32);
        Ok(())
    }

    fn extend(&mut self, source: &Column, start: usize, end: usize) {
        if source.stride != 0 && self.ends.is_empty() {
            debug_assert!(self.stride == 0 || self.stride == source.stride);
            self.stride = source.stride;
            self.data
                .extend_from_slice(&source.data[start * self.stride..end * self.stride]);
            return;
        }
        // JSON rows and deferred blocks can share a chunk with columnar
        // batches. Expand offsets only when the representations actually mix.
        if self.stride != 0 {
            self.ends.extend(
                (self.stride..=self.data.len())
                    .step_by(self.stride)
                    .map(|i| i as u32),
            );
            self.stride = 0;
        }
        if source.stride != 0 {
            let base = self.data.len();
            self.data
                .extend_from_slice(&source.data[start * source.stride..end * source.stride]);
            self.ends
                .extend((1..=end - start).map(|i| (base + i * source.stride) as u32));
            return;
        }
        let lo = if start == 0 {
            0
        } else {
            source.ends[start - 1] & !NULL
        };
        let hi = source.ends[end - 1] & !NULL;
        let base = self.data.len() as u32;
        self.data
            .extend_from_slice(&source.data[lo as usize..hi as usize]);
        // Offsets below the null bit are bounded by the block byte limit.
        self.ends
            .extend(source.ends[start..end].iter().map(|&v| (v - lo) + base));
    }
    fn get(&self, i: usize) -> Option<&[u8]> {
        if self.stride != 0 {
            return Some(&self.data[i * self.stride..(i + 1) * self.stride]);
        }
        let end = self.ends[i];
        if end & NULL != 0 {
            return None;
        }
        let start = if i == 0 { 0 } else { self.ends[i - 1] & !NULL };
        Some(&self.data[start as usize..end as usize])
    }
}

#[derive(Clone)]
pub(super) struct Chunk {
    pub period: u32,
    // Direct writers can encode a sealed block before taking the sequence lock.
    pub(super) encoded: OnceLock<(Vec<u8>, Option<String>)>,
    times: Vec<i64>,
    columns: Vec<Column>,
    bytes: usize,
    pub min: i64,
    pub max: i64,
}
impl Chunk {
    // A cut can cross one sealed chunk. Copy just that chunk without
    // invalidating snapshots or decoding nullable variable-length cells.
    fn slice(&self, lo: usize, hi: usize) -> Arc<Self> {
        let times = self.times[lo..hi].to_vec();
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|source| {
                let mut column = Column::default();
                column.extend(source, lo, hi);
                column
            })
            .collect();
        Arc::new(Self {
            period: self.period,
            encoded: OnceLock::new(),
            min: *times.iter().min().unwrap(),
            max: *times.iter().max().unwrap(),
            bytes: 8 * times.len()
                + columns
                    .iter()
                    .map(|c| c.data.len() + 4 * (hi - lo))
                    .sum::<usize>(),
            times,
            columns,
        })
    }

    pub fn len(&self) -> usize {
        self.times.len()
    }
    pub(super) fn times(&self) -> &[i64] {
        &self.times
    }
    /// Fixed-width scalar values are packed consecutively, omitting nulls.
    pub(super) fn packed_column(&self, column: usize) -> &[u8] {
        &self.columns[column - 1].data
    }
    // Validated bigint cells contribute exactly eight bytes or zero for
    // null. A full payload therefore proves every row is present.
    pub(super) fn bigint_words(&self, column: usize) -> Option<&[[u8; 8]]> {
        let data = self.packed_column(column);
        (data.len() == self.len() * 8).then(|| data.as_chunks::<8>().0)
    }
    pub(super) fn cell(&self, column: usize, row: usize) -> Option<&[u8]> {
        self.columns[column - 1].get(row)
    }
    pub fn cells(&self, i: usize) -> Cells {
        let mut row = Vec::with_capacity(self.columns.len() + 1);
        row.push(Some(self.times[i].to_be_bytes().to_vec()));
        row.extend(self.columns.iter().map(|c| c.get(i).map(<[u8]>::to_vec)));
        row
    }
    pub fn metrics(
        &self,
        dim: usize,
        val: usize,
        kind: &str,
        mut accept: impl FnMut(i64, &str, Option<f64>) -> Result<()>,
    ) -> Result<()> {
        for (i, &time) in self.times.iter().enumerate() {
            let label = std::str::from_utf8(self.columns[dim - 1].get(i).unwrap())
                .map_err(super::storage)?;
            let value = self.columns[val - 1].get(i).map(|v| match kind {
                "smallint" => i16::from_be_bytes(v.try_into().unwrap()) as f64,
                "integer" => i32::from_be_bytes(v.try_into().unwrap()) as f64,
                "bigint" => i64::from_be_bytes(v.try_into().unwrap()) as f64,
                "uint32" => u32::from_be_bytes(v.try_into().unwrap()) as f64,
                "uint64" => u64::from_be_bytes(v.try_into().unwrap()) as f64,
                "real" => f32::from_be_bytes(v.try_into().unwrap()) as f64,
                "double precision" => f64::from_be_bytes(v.try_into().unwrap()),
                _ => unreachable!("compiled numeric rollup"),
            });
            accept(time, label, value)?;
        }
        Ok(())
    }
    pub fn visit(
        &self,
        plan: &Plan,
        start: i64,
        end: i64,
        visit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        self.visit_until(plan, start, Some(end), visit)
    }
    pub fn visit_until(
        &self,
        plan: &Plan,
        start: i64,
        end: Option<i64>,
        mut visit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        if self.max < start || end.is_some_and(|e| self.min >= e) {
            return Ok(());
        }
        for (i, &t) in self.times.iter().enumerate() {
            if t >= start && end.is_none_or(|e| t < e) {
                let row = self
                    .cells(i)
                    .into_iter()
                    .zip(&plan.columns)
                    .map(|(v, (_, k))| segments::value(v, k))
                    .collect();
                visit(&row)?;
            }
        }
        Ok(())
    }
}

pub(super) struct Prepared {
    columns: Vec<Column>,
    // Calendar partition, tick and exact encoded buffer cost per row.
    rows: Vec<(u32, i64, usize)>,
}

impl Prepared {
    pub(super) fn ticks(&self) -> impl ExactSizeIterator<Item = i64> + '_ {
        self.rows.iter().map(|r| r.1)
    }

    pub(super) fn column_bytes(&self, index: usize) -> &[u8] {
        &self.columns[index - 1].data
    }

    pub(super) fn lengths(&self, index: usize) -> impl Iterator<Item = Option<u32>> + '_ {
        let mut start = 0;
        let column = &self.columns[index - 1];
        (0..self.rows.len()).map(move |i| {
            if column.stride != 0 {
                return Some(column.stride as u32);
            }
            let end = column.ends[i];
            let size = (end & !NULL) - start;
            start += size;
            (end & NULL == 0).then_some(size)
        })
    }
}

// Prepare outside the writer lock. Invalid input cannot publish a partial batch.
pub(super) fn prepare(plan: &Plan, rows: Vec<Row>, monthly: bool) -> Result<Prepared> {
    let mut batch = Prepared {
        columns: plan.columns[1..]
            .iter()
            .map(|_| Column {
                stride: 0,
                data: Vec::new(),
                ends: Vec::with_capacity(rows.len()),
            })
            .collect(),
        rows: Vec::with_capacity(rows.len()),
    };
    // A UTC day belongs to one calendar partition. Dense streams rarely
    // need a second calendar conversion within the same batch.
    let mut previous_day = None;
    let mut period = 0;
    for row in rows {
        let t = row[0].as_i64().ok_or("400 time")?;
        let day = t / (plan.time.0 * 86400);
        if previous_day != Some(day) {
            period = plan.time.period(t, monthly)?;
            previous_day = Some(day);
        }
        let mut bytes = 8;
        for ((column, value), (_, kind)) in batch
            .columns
            .iter_mut()
            .zip(&row[1..])
            .zip(&plan.columns[1..])
        {
            let before = column.data.len();
            column.push(value, kind)?;
            bytes += 4 + column.data.len() - before;
        }
        batch.rows.push((period, t, bytes));
    }
    Ok(batch)
}

pub(super) fn prepare_f64<const N: usize>(
    plan: &Plan,
    rows: &[(i64, [f64; N])],
    monthly: bool,
) -> Result<Prepared> {
    let mut batch = Prepared {
        columns: (0..N)
            .map(|_| Column {
                stride: 0,
                data: Vec::with_capacity(rows.len() * 8),
                ends: Vec::with_capacity(rows.len()),
            })
            .collect(),
        rows: Vec::with_capacity(rows.len()),
    };
    for (t, values) in rows {
        if *t < 0 || !values.iter().all(|v| v.is_finite()) {
            return Err("400 invalid dense row".into());
        }
        batch
            .rows
            .push((plan.time.period(*t, monthly)?, *t, 8 + 12 * N));
        for (c, v) in batch.columns.iter_mut().zip(values) {
            c.data.extend_from_slice(&v.to_be_bytes());
            c.ends.push(c.data.len() as u32);
        }
    }
    Ok(batch)
}

pub(super) fn append(chunks: &mut Vec<Arc<Chunk>>, batch: Prepared, limit: usize) {
    let mut start = 0;
    while start < batch.rows.len() {
        let (period, t, _) = batch.rows[start];
        if chunks.last().is_none_or(|c| {
            c.encoded.get().is_some()
                || c.period != period
                || c.len() >= limit
                || c.bytes >= 4 << 20
                || Arc::strong_count(c) > 1
        }) {
            chunks.push(Arc::new(Chunk {
                period,
                encoded: OnceLock::new(),
                times: vec![],
                columns: vec![Column::default(); batch.columns.len()],
                bytes: 0,
                min: t,
                max: t,
            }));
        }
        let chunk = Arc::get_mut(chunks.last_mut().unwrap()).unwrap();
        let mut end = start;
        for &(part, tick, bytes) in &batch.rows[start..] {
            if part != period || chunk.len() >= limit || chunk.bytes >= 4 << 20 {
                break;
            }
            chunk.times.push(tick);
            chunk.min = chunk.min.min(tick);
            chunk.max = chunk.max.max(tick);
            chunk.bytes += bytes;
            end += 1;
        }
        for (column, source) in chunk.columns.iter_mut().zip(&batch.columns) {
            column.extend(source, start, end);
        }
        start = end;
    }
}

// Keep only a contiguous suffix. If the last bucket overlaps older
// out-of-order batches, decline the cut instead of reordering any samples.
pub(super) fn take_tail(chunks: &mut Vec<Arc<Chunk>>, width: i64, origin: i64) -> Vec<Arc<Chunk>> {
    let Some(last) = chunks.last() else {
        return vec![];
    };
    let t = i128::from(*last.times.last().unwrap());
    let boundary = t - (t - i128::from(origin)).rem_euclid(i128::from(width));
    let Ok(boundary) = i64::try_from(boundary) else {
        return vec![];
    };
    let i = chunks.iter().position(|c| c.max >= boundary).unwrap();
    if chunks[i + 1..].iter().any(|c| c.min < boundary) {
        return vec![];
    }
    let c = &chunks[i];
    if c.min >= boundary {
        return chunks.split_off(i);
    }
    let cut = c.times.iter().position(|&x| x >= boundary).unwrap();
    if c.times[cut..].iter().any(|&x| x < boundary) {
        return vec![];
    }
    let prefix = c.slice(0, cut);
    let suffix = c.slice(cut, c.len());
    chunks[i] = suffix;
    let tail = chunks.split_off(i);
    chunks.push(prefix);
    tail
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prepared_ranges_preserve_cells_across_splits_snapshots_and_calendar_changes() {
        let profile: super::super::Profile = serde_json::from_value(json!({
            "version":1,"lifecycle":"continuous",
            "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608},
            "tables":{"check":[["time","timestamp_s",false],["label","text",true],
                ["status","boolean",true],["size","int32",true],["value","float64",true],
                ["counter","uint64",true],["exact","decimal",true]]}
        }))
        .unwrap();
        let plans = profile.compile().unwrap();
        let plan = &plans["check"];
        let mut chunks = vec![];
        let mut expected = vec![];
        let mut frozen = None;
        for batch in 0..4 {
            let rows = (0..13)
                .map(|i| {
                    let t = if batch == 2 && i > 5 { 32_000_000 } else { i };
                    if i % 4 == 2 {
                        vec![
                            json!(t),
                            json!(null),
                            json!(null),
                            json!(null),
                            json!(null),
                            json!(null),
                            json!(null),
                        ]
                    } else {
                        vec![
                            json!(t),
                            json!(if i % 2 == 0 { "" } else { "café" }),
                            json!(i % 2 == 0),
                            json!(i32::MIN + i),
                            json!(-0.0),
                            json!(u64::MAX),
                            json!("12.300"),
                        ]
                    }
                })
                .collect::<Vec<_>>();
            expected.extend(rows.iter().map(|row| {
                row.iter()
                    .zip(&plan.columns)
                    .map(|(v, (_, kind))| segments::cell(v, kind).unwrap())
                    .collect::<Cells>()
            }));
            append(&mut chunks, prepare(plan, rows, false).unwrap(), 5);
            if batch == 1 {
                frozen = chunks.last().cloned();
            }
        }
        assert_eq!(frozen.unwrap().len(), 1);
        let mut index = 0;
        for chunk in chunks {
            assert!(chunk.len() <= 5);
            let mut size = 0;
            for (i, t) in chunk.times().iter().enumerate() {
                assert_eq!(chunk.period, plan.time.period(*t, false).unwrap());
                let cells = chunk.cells(i);
                assert_eq!(cells, expected[index]);
                size += 8 + cells[1..]
                    .iter()
                    .map(|c| 4 + c.as_ref().map_or(0, Vec::len))
                    .sum::<usize>();
                index += 1;
            }
            assert_eq!(size, chunk.bytes);
        }
        assert_eq!(index, expected.len());
    }
}

mod columns;
pub(super) use columns::{columns, decode_frame};

impl Chunk {
    pub(super) fn size(&self) -> usize {
        self.bytes
    }

    /// Recover a deferred suffix in the original binary representation.
    /// No JSON conversions, including for large counters and signed zero.
    pub(super) fn restore(
        decoder: &mut crate::engine::codec::adaptive::project::Decoder,
        data: &[u8],
        width: usize,
        period: u32,
        mut budget: usize,
    ) -> Result<Arc<Self>> {
        use crate::engine::codec::adaptive::project;
        let mut times = Vec::new();
        let mut columns = Vec::with_capacity(width - 1);
        let bytes = budget;
        decoder.scan(
            project::Block::VerifiedContainer(data),
            width,
            u64::MAX,
            |c, n, data| {
                if c == 0 {
                    budget = budget
                        .checked_sub((8 + 4 * (width - 1)) * n)
                        .ok_or("503 invalid deferred block size")?;
                    times = project::times(data, n);
                    return Ok(());
                }
                let mut column = Column {
                    stride: 0,
                    data: vec![],
                    ends: Vec::with_capacity(n),
                };
                project::visit_bytes(data, n, |_, value| {
                    if let Some(value) = value {
                        budget = budget
                            .checked_sub(value.len())
                            .ok_or("503 invalid deferred cell size")?;
                        column.data.extend_from_slice(value);
                    }
                    column
                        .ends
                        .push(column.data.len() as u32 | if value.is_none() { NULL } else { 0 });
                    Ok(())
                })?;
                columns.push(column);
                Ok(())
            },
        )?;
        Ok(Arc::new(Self {
            period,
            encoded: OnceLock::new(),
            min: *times.iter().min().ok_or("503 empty deferred block")?,
            max: *times.iter().max().unwrap(),
            bytes: bytes - budget,
            times,
            columns,
        }))
    }
}
