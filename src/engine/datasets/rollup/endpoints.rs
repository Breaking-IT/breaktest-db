//! Optional row-major first/last samples. The original aggregate frame is
//! unchanged. Its checksummed companion follows it inside the same shard.
use super::super::storage as storage_error;
use super::Result;

pub(crate) const SIZE: usize = 32;

#[derive(Default)]
pub(crate) struct Pair {
    first: i64,
    last: i64,
    head: [u8; 8],
    tail: [u8; 8],
}

impl Pair {
    pub(super) fn observe(&mut self, t: i64, data: &[u8], empty: bool) {
        // Keep the earliest occurrence for FIRST and the latest for LAST
        // when equal timestamps are encountered in storage order.
        if empty || t < self.first {
            self.first = t;
            self.head[..data.len()].copy_from_slice(data);
        }
        if empty || t >= self.last {
            self.last = t;
            self.tail[..data.len()].copy_from_slice(data);
        }
    }

    pub(super) fn write(self, out: &mut Vec<u8>) {
        out.extend(self.first.to_be_bytes());
        out.extend(self.head);
        out.extend(self.last.to_be_bytes());
        out.extend(self.tail);
    }
}

pub(in crate::engine::datasets) fn pack(data: &[u8]) -> Result<Vec<u8>> {
    if data.is_empty() {
        return Ok(vec![]);
    }
    zstd::bulk::compress(data, 1).map_err(storage_error)
}

pub(in crate::engine::datasets) fn unpack(
    frame: &[u8],
    rows: usize,
    fields: usize,
) -> Result<Vec<u8>> {
    if frame.is_empty() {
        return Ok(vec![]);
    }
    let len = rows * fields * SIZE;
    let data = zstd::bulk::decompress(frame, len).map_err(storage_error)?;
    if data.len() != len {
        return Err("503 invalid rollup endpoints".into());
    }
    Ok(data)
}

pub(crate) struct Samples {
    data: Vec<u8>,
    fields: usize,
}

impl Samples {
    pub(crate) fn read(frame: &[u8], block: &[u8], fields: usize) -> Result<Self> {
        let data = if frame.is_empty() {
            vec![]
        } else {
            unpack(
                frame,
                crate::engine::codec::adaptive::project::verified_rows(block)?,
                fields,
            )?
        };
        Ok(Self { data, fields })
    }
    pub(crate) fn get(&self, row: usize, field: usize) -> Option<&[u8]> {
        let start = (row * self.fields + field) * SIZE;
        self.data.get(start..start + SIZE)
    }
}
