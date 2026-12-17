//! Dense timestamp and cell buffers. Snapshots share sealed chunks with the writer.
use super::{Plan, Result, Row, segments};
use std::sync::Arc;
type Cells = crate::Row;
const NULL: u32 = 1 << 31;

#[derive(Clone, Default)]
struct Column {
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
    times: Vec<i64>,
    columns: Vec<Column>,
    bytes: usize,
    pub min: i64,
    pub max: i64,
}
impl Chunk {
    pub fn len(&self) -> usize {
        self.times.len()
    }
    pub(super) fn times(&self) -> &[i64] {
        &self.times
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
        mut visit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        if self.max < start || self.min >= end {
            return Ok(());
        }
        for (i, &t) in self.times.iter().enumerate() {
            if t >= start && t < end {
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

// Prepare outside the writer lock. Invalid input cannot publish a partial batch.
pub(super) fn prepare(plan: &Plan, rows: Vec<Row>, monthly: bool) -> Result<Prepared> {
    let mut batch = Prepared {
        columns: plan.columns[1..]
            .iter()
            .map(|_| Column {
                data: Vec::new(),
                ends: Vec::with_capacity(rows.len()),
            })
            .collect(),
        rows: Vec::with_capacity(rows.len()),
    };
    for row in rows {
        let t = row[0].as_i64().ok_or("400 time")?;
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
        batch.rows.push((plan.time.period(t, monthly)?, t, bytes));
    }
    Ok(batch)
}

pub(super) fn append(chunks: &mut Vec<Arc<Chunk>>, batch: Prepared, limit: usize) {
    let mut start = 0;
    while start < batch.rows.len() {
        let (period, t, _) = batch.rows[start];
        if chunks.last().is_none_or(|c| {
            c.period != period || c.len() >= limit || c.bytes >= 4 << 20 || Arc::strong_count(c) > 1
        }) {
            chunks.push(Arc::new(Chunk {
                period,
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
