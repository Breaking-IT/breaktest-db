//! Optional, exact totals in the existing checksummed leaf descriptors.
//! Version 1 stores row count, mask and zigzag sums as unsigned varints.
//! A mask bit guarantees every row has a value. Nulls, unsupported types
//! and sums outside i64 leave that column on the ordinary scan path.
use super::{Chunk, segments};
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use std::sync::LazyLock;

pub(super) fn encode<T: Cells + ?Sized>(chunk: &T, columns: &segments::Schema) -> Option<String> {
    static ENABLED: LazyLock<bool> =
        LazyLock::new(|| super::metadata_enabled("BREAKTEST_DB_BLOCK_STATS"));
    if !*ENABLED || chunk.len() < 512 {
        return None;
    }
    build(chunk, columns)
}

/// Sum of an integer column, or None unless every row has a value.
pub(super) trait Cells {
    fn len(&self) -> usize;
    fn sum(&self, col: usize, kind: &str) -> Option<i128>;
}

impl Cells for Chunk {
    fn len(&self) -> usize {
        Chunk::len(self)
    }
    fn sum(&self, col: usize, kind: &str) -> Option<i128> {
        let data = self.packed_column(col);
        macro_rules! total {
            ($t:ty) => {{
                let (cells, tail) = data.as_chunks::<{ size_of::<$t>() }>();
                (tail.is_empty() && cells.len() == Chunk::len(self)).then(|| {
                    cells
                        .iter()
                        .map(|&v| <$t>::from_be_bytes(v) as i128)
                        .sum::<i128>()
                })
            }};
        }
        match kind {
            "bigint" => total!(i64),
            "integer" => total!(i32),
            "smallint" => total!(i16),
            "uint32" => total!(u32),
            "uint64" => total!(u64),
            _ => None,
        }
    }
}

// Compaction decodes small blocks into rows before combining them.
impl Cells for [crate::Row] {
    fn len(&self) -> usize {
        <[crate::Row]>::len(self)
    }
    fn sum(&self, col: usize, kind: &str) -> Option<i128> {
        macro_rules! total {
            ($t:ty) => {
                self.iter()
                    .map(|row| {
                        let cell = row[col].as_deref()?.try_into().ok()?;
                        Some(<$t>::from_be_bytes(cell) as i128)
                    })
                    .sum()
            };
        }
        match kind {
            "bigint" => total!(i64),
            "integer" => total!(i32),
            "smallint" => total!(i16),
            "uint32" => total!(u32),
            "uint64" => total!(u64),
            _ => None,
        }
    }
}

fn build<T: Cells + ?Sized>(chunk: &T, columns: &segments::Schema) -> Option<String> {
    let mut mask = 0u64;
    let mut sums = Vec::new();
    for (col, (_, kind)) in columns.iter().enumerate().skip(1).take(63) {
        let Some(wide) = chunk.sum(col, kind) else {
            continue;
        };
        if let Ok(sum) = i64::try_from(wide) {
            mask |= 1 << col;
            put(&mut sums, ((sum << 1) ^ (sum >> 63)) as u64);
        }
    }
    if mask == 0 {
        return None;
    }
    let mut bytes = vec![1];
    put(&mut bytes, chunk.len() as u64);
    put(&mut bytes, mask);
    bytes.extend(sums);
    Some(STANDARD_NO_PAD.encode(bytes))
}

fn put(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn take(input: &mut &[u8]) -> Option<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = input.split_first()?;
        *input = rest;
        if shift == 63 && byte > 1 {
            return None;
        }
        n |= ((byte & 127) as u64) << shift;
        if byte < 128 {
            return Some(n);
        }
    }
    None
}

pub(in crate::engine::datasets) struct Totals {
    pub rows: u64,
    pub sums: [i128; 64],
}

impl Totals {
    pub fn read(encoded: &str, required: u64) -> Option<Self> {
        // At most 63 ten-byte sums plus the version, count and mask.
        let mut bytes = [0; 656];
        let n = STANDARD_NO_PAD.decode_slice(encoded, &mut bytes).ok()?;
        let mut input = bytes[..n].strip_prefix(&[1])?;
        let rows = take(&mut input)?;
        let mut mask = take(&mut input)?;
        if rows == 0 || rows > u32::MAX as u64 || mask & 1 != 0 || required & !(mask | 1) != 0 {
            return None;
        }
        let mut sums = [0; 64];
        while mask != 0 {
            let v = take(&mut input)?;
            sums[mask.trailing_zeros() as usize] = ((v >> 1) as i64 ^ -((v & 1) as i64)) as i128;
            mask &= mask - 1;
        }
        input.is_empty().then_some(Self { rows, sums })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_totals_reject_missing_nullable_overflow_and_unknown_versions() {
        let schema = ["timestamp", "bigint", "bigint", "uint64", "integer"]
            .map(|kind| (String::new(), kind.to_owned()))
            .to_vec();
        let rows = [vec![
            None,
            Some(i64::MIN.to_be_bytes().to_vec()),
            Some(i64::MAX.to_be_bytes().to_vec()),
            Some(u64::MAX.to_be_bytes().to_vec()),
            None,
        ]];
        let encoded = build(&rows[..], &schema).unwrap();
        let totals = Totals::read(&encoded, 7).unwrap();
        assert_eq!(totals.rows, 1);
        assert_eq!(totals.sums[1], i128::from(i64::MIN));
        assert_eq!(totals.sums[2], i128::from(i64::MAX));
        for mask in [8, 16, 32] {
            assert!(Totals::read(&encoded, mask).is_none());
        }
        let mut bytes = STANDARD_NO_PAD.decode(encoded).unwrap();
        bytes[0] = 2;
        assert!(Totals::read(&STANDARD_NO_PAD.encode(bytes), 1).is_none());
    }
}
