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
    fn push(&mut self, cell: Option<Vec<u8>>) {
        let flag = if let Some(bytes) = cell {
            self.data.extend(bytes);
            0
        } else {
            NULL
        };
        self.ends.push(self.data.len() as u32 | flag);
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

// Validate and convert before taking the writer lock. A rejected batch cannot
// publish a partial row or advance any stream's clock.
pub(super) fn prepare(
    plan: &Plan,
    rows: Vec<Row>,
    monthly: bool,
) -> Result<Vec<(u32, i64, Cells)>> {
    rows.into_iter()
        .map(|row| {
            let t = row[0].as_i64().ok_or("400 time")?;
            let cells = row
                .iter()
                .zip(&plan.columns)
                .skip(1)
                .map(|(v, (_, k))| segments::cell(v, k))
                .collect::<Result<_>>()?;
            Ok((plan.time.period(t, monthly)?, t, cells))
        })
        .collect()
}
pub(super) fn append(chunks: &mut Vec<Arc<Chunk>>, rows: Vec<(u32, i64, Cells)>, limit: usize) {
    for (period, t, cells) in rows {
        if chunks.last().is_none_or(|c| {
            c.period != period || c.len() >= limit || c.bytes >= 4 << 20 || Arc::strong_count(c) > 1
        }) {
            chunks.push(Arc::new(Chunk {
                period,
                times: vec![],
                columns: vec![Column::default(); cells.len()],
                bytes: 0,
                min: t,
                max: t,
            }));
        }
        let chunk = Arc::get_mut(chunks.last_mut().unwrap()).unwrap();
        chunk.times.push(t);
        chunk.min = chunk.min.min(t);
        chunk.max = chunk.max.max(t);
        chunk.bytes += 8;
        for (column, cell) in chunk.columns.iter_mut().zip(cells) {
            chunk.bytes += 4 + cell.as_ref().map_or(0, Vec::len);
            column.push(cell);
        }
    }
}
