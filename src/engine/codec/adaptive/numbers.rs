//! Optional numeric transforms for continuous containers. Arithmetic operates
//! on the original bits, so signed zero and the full u64 range round trip.
use super::{get, put, take, unzig, zig};

pub(super) const PACKED: u8 = 14;
pub(super) const DELTA: u8 = 15;
pub(super) const XOR: u8 = 16;

fn bits(data: &[u8]) -> u64 {
    let mut word = [0; 8];
    word[8 - data.len()..].copy_from_slice(data);
    u64::from_be_bytes(word)
}

pub(super) fn candidates(rows: &[Option<&[u8]>], kind: &str, mut consider: impl FnMut(Vec<u8>)) {
    let (size, sign, float) = match kind {
        "smallint" => (2, 1 << 15, false),
        "integer" => (4, 1 << 31, false),
        "bigint" => (8, 1u64 << 63, false),
        "uint32" => (4, 0, false),
        "uint64" => (8, 0, false),
        "real" => (4, 0, true),
        "double precision" => (8, 0, true),
        _ => return,
    };
    let mut previous = 0u64;
    let mut min = u64::MAX;
    let mut max = 0u64;
    let mut header = vec![if float { XOR } else { DELTA }, size];
    header.resize(2 + rows.len().div_ceil(8), 0);
    let mut data = header.clone();
    for (i, row) in rows.iter().enumerate() {
        if let Some(v) = row {
            let x = bits(v);
            data[2 + i / 8] |= 1 << (i % 8);
            min = min.min(x ^ sign);
            max = max.max(x ^ sign);
            let d = if float {
                (x ^ previous).reverse_bits() >> (64 - size * 8)
            } else {
                zig(x.wrapping_sub(previous) as i64)
            };
            put(d, &mut data);
            previous = x;
        }
    }
    if min > max {
        return;
    }
    if !float {
        header.copy_from_slice(&data[..2 + rows.len().div_ceil(8)]);
    }
    consider(data);
    if float {
        return;
    }
    let width = 64 - (max - min).leading_zeros();
    header[0] = PACKED;
    header.push(width as u8);
    put(min ^ sign, &mut header);
    let mut acc = 0u128;
    let mut used = 0;
    for row in rows {
        if let Some(v) = row {
            acc |= u128::from((bits(v) ^ sign) - min) << used;
            used += width;
            while used >= 8 {
                header.push(acc as u8);
                used -= 8;
                acc >>= 8;
            }
        }
    }
    if used != 0 {
        header.push(acc as u8);
    }
    consider(header);
}

pub(super) fn decode(data: &[u8], n: usize) -> std::vec::IntoIter<Option<Vec<u8>>> {
    let size = data[1] as usize;
    let mut values = Vec::with_capacity(n);
    visit_bits(data, n, |v| {
        values.push(v.map(|x| x.to_be_bytes()[8 - size..].to_vec()))
    });
    values.into_iter()
}

pub(super) fn visit_bits(data: &[u8], n: usize, mut emit: impl FnMut(Option<u64>)) {
    let (tag, size) = (data[0], data[1] as usize);
    assert!(matches!(size, 2 | 4 | 8));
    let mut src = &data[2..];
    let present = take(&mut src, n.div_ceil(8));
    let (width, base) = if tag == PACKED {
        (take(&mut src, 1)[0], get(&mut src))
    } else {
        (0, 0)
    };
    assert!(width <= 64);
    let mut acc = 0u128;
    let mut used = 0;
    let mut prev = 0u64;
    for i in 0..n {
        if present[i / 8] & (1 << (i % 8)) == 0 {
            emit(None);
            continue;
        }
        let x = match tag {
            PACKED => {
                while used < width {
                    acc |= u128::from(take(&mut src, 1)[0]) << used;
                    used += 8;
                }
                let delta = (acc & ((1u128 << width) - 1)) as u64;
                used -= width;
                acc >>= width;
                base.wrapping_add(delta)
            }
            XOR => prev ^ (get(&mut src).reverse_bits() >> (64 - size * 8)),
            DELTA => prev.wrapping_add(unzig(get(&mut src)) as u64),
            _ => unreachable!(),
        };
        emit(Some(x));
        prev = x;
    }
    assert!(src.is_empty() && acc == 0);
}

#[test]
fn nullable_bits_and_extremes() {
    for (kind, size) in [
        ("integer", 4),
        ("smallint", 2),
        ("bigint", 8),
        ("uint32", 4),
        ("uint64", 8),
        ("real", 4),
        ("double precision", 8),
    ] {
        for words in [
            vec![0u64; 29],
            vec![0, 1, 3, 5, 4, 3, 1, 0, 1, 2, 3],
            vec![u64::MAX, 0, 1 << 63, 1 << 31, 32768, 32767, 1, 2, 3],
        ] {
            let rows: Vec<crate::Row> = words
                .iter()
                .enumerate()
                .map(|(i, x)| vec![(i != 5).then(|| x.to_be_bytes()[8 - size..].to_vec())])
                .collect();
            let cells: Vec<_> = rows.iter().map(|r| r[0].as_deref()).collect();
            candidates(&cells, kind, |data| {
                let result = decode(&data, rows.len()).collect::<Vec<_>>();
                assert_eq!(
                    result,
                    rows.iter().map(|r| r[0].clone()).collect::<Vec<_>>()
                );
            });
        }
    }
}
