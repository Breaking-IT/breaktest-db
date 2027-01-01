//! Numeric projection for raw request timings and trends. Keep the fixed-width
//! input slices in the scan loop and dispatch on encoding once per block.
use super::{ColumnCursor, DENSE_I32, get, skip_varint, take, unzig};

#[inline]
pub(super) fn number(input: &mut &[u8], tag: u8, base: i64, previous: &mut i64) -> Option<i64> {
    assert!(matches!(tag, 4 | 8 | 9 | DENSE_I32));
    let present = if tag == DENSE_I32 {
        1
    } else {
        take(input, 1)[0]
    };
    assert!(present <= 1);
    if present == 0 {
        return None;
    }
    let v = get(input);
    let x = if tag == 8 {
        previous.wrapping_add(unzig(v))
    } else if matches!(tag, 4 | DENSE_I32) {
        let x = base.checked_add(i64::try_from(v).unwrap()).unwrap();
        i32::try_from(x).unwrap();
        x
    } else {
        i64::try_from(base as i128 + v as i128).unwrap()
    };
    *previous = x;
    Some(x)
}

#[inline]
fn skip_number(input: &mut &[u8]) {
    let present = take(input, 1)[0];
    assert!(present <= 1);
    if present != 0 {
        skip_varint(input);
    }
}

/// Fast selective scan for 3-column `[time, series, value]` request blocks:
/// skips decoding/validating `value` for rows outside `window` or rejected by `allowed`.
pub(super) fn scan_filtered_3(
    columns: &[ColumnCursor],
    count: usize,
    window: std::ops::Range<i64>,
    allowed: &[bool],
    out: &mut Vec<Option<i64>>,
) -> bool {
    if columns.len() != 3 || columns[0].tag != 8 || columns[1].tag != 4 || columns[2].tag != 4 {
        return false;
    }
    let mut t_in = &columns[0].data[columns[0].pos..];
    let mut s_in = &columns[1].data[columns[1].pos..];
    let mut v_in = &columns[2].data[columns[2].pos..];
    let s_base = columns[1].base;
    let v_base = columns[2].base;
    let mut previous = columns[0].previous;
    let (start, end) = (window.start, window.end);
    // Pre-compute raw offset range for `s_in` when `s_base >= 0`.
    let allowed_len = allowed.len();
    for _ in 0..count {
        // Fast inline decode for `t` (tag 8, almost always present) and `s` (tag 4, almost always present).
        let tp = take(&mut t_in, 1)[0];
        let t = if tp == 1 {
            let v = get(&mut t_in);
            let x = previous.wrapping_add(unzig(v));
            previous = x;
            Some(x)
        } else {
            assert_eq!(tp, 0);
            None
        };
        let sp = take(&mut s_in, 1)[0];
        let (s, series_ok) = if sp == 1 {
            let sv = get(&mut s_in);
            let sx = s_base.checked_add(i64::try_from(sv).unwrap()).unwrap();
            let ok = if sx >= 0 && (sx as usize) < allowed_len {
                allowed[sx as usize]
            } else {
                true
            };
            (Some(sx), ok)
        } else {
            assert_eq!(sp, 0);
            (None, true)
        };
        if series_ok && t.is_some_and(|x| x >= start && x < end) {
            if let Some(sx) = s {
                i32::try_from(sx).unwrap();
            }
            let v = number(&mut v_in, 4, v_base, &mut 0);
            out.push(t);
            out.push(s);
            out.push(v);
        } else {
            skip_number(&mut v_in);
        }
    }
    assert!(t_in.is_empty() && s_in.is_empty() && v_in.is_empty());
    true
}

pub(super) fn scan(
    columns: &[ColumnCursor],
    count: usize,
    consume: &mut impl FnMut(&[Option<i64>]),
) -> bool {
    // Scalar chart states contain a timestamp, label, 13 wide counters
    // and two extrema. Leave other physical layouts on the general decoder.
    if let Ok(cols) = <&[ColumnCursor; 17]>::try_from(columns)
        && cols[0].tag == 8
        && cols[1].tag == 4
        && cols[2..15].iter().all(|c| c.tag == 9)
        && cols[15..].iter().all(|c| c.tag == 4)
    {
        let mut inputs: [_; 17] = std::array::from_fn(|i| &cols[i].data[cols[i].pos..]);
        let mut row = [None; 17];
        let mut previous = cols[0].previous;
        for _ in 0..count {
            crate::engine::memory::row();
            row[0] = number(&mut inputs[0], 8, 0, &mut previous);
            for i in [1, 15, 16] {
                row[i] = number(&mut inputs[i], 4, cols[i].base, &mut 0);
            }
            for i in 2..15 {
                row[i] = number(&mut inputs[i], 9, cols[i].base, &mut 0);
            }
            consume(&row);
        }
        assert!(inputs.iter().all(|input| input.is_empty()));
        return true;
    }
    scan_while(columns, count, &mut |row| {
        consume(row);
        true
    })
}

fn short_column(column: &ColumnCursor, count: usize) -> bool {
    super::projection::short_i32(&column.data[column.pos..], column.base, count)
}

pub(super) fn scan_while(
    columns: &[ColumnCursor],
    count: usize,
    consume: &mut impl FnMut(&[Option<i64>]) -> bool,
) -> bool {
    if !matches!(columns.len(), 3 | 4 | 5 | 7)
        || columns[0].tag != 8
        || columns[1..].iter().any(|c| c.tag != 4)
    {
        return false;
    }
    // One loop for both layouts. The short-column mask is constant in
    // each specialization, so no codec dispatch remains in the row loop.
    fn reduce<const N: usize, const SHORT: u8>(
        columns: &[ColumnCursor; N],
        count: usize,
        consume: &mut impl FnMut(&[Option<i64>]) -> bool,
    ) {
        let mut inputs: [_; N] = std::array::from_fn(|i| &columns[i].data[columns[i].pos..]);
        let mut row = [None; N];
        let mut previous = columns[0].previous;
        for i in 0..count {
            crate::engine::memory::row();
            row[0] = number(&mut inputs[0], 8, 0, &mut previous);
            for j in 1..N {
                row[j] = if SHORT & (1 << j) != 0 {
                    Some(columns[j].base + i64::from(inputs[j][2 * i + 1]))
                } else {
                    number(&mut inputs[j], 4, columns[j].base, &mut 0)
                };
            }
            if !consume(&row) && i + 1 < count {
                return;
            }
        }
        for (i, input) in inputs.iter().enumerate() {
            if SHORT & (1 << i) == 0 {
                assert!(input.is_empty());
            }
        }
    }

    fn dispatch<const N: usize, const SHORT: u8>(
        columns: &[ColumnCursor; N],
        count: usize,
        consume: &mut impl FnMut(&[Option<i64>]) -> bool,
    ) {
        if count >= 128 && (1..N).all(|j| SHORT & (1 << j) == 0 || short_column(&columns[j], count))
        {
            reduce::<N, SHORT>(columns, count, consume);
        } else {
            reduce::<N, 0>(columns, count, consume);
        }
    }

    match columns.len() {
        3 => dispatch::<3, 0b010>(columns.try_into().unwrap(), count, consume),
        4 => dispatch::<4, 0b0110>(columns.try_into().unwrap(), count, consume),
        5 => dispatch::<5, 0b00110>(columns.try_into().unwrap(), count, consume),
        // Series, sent bytes, connect time and latency often fit in
        // short deltas. Received bytes and elapsed stay variable width.
        7 => dispatch::<7, 0b0110110>(columns.try_into().unwrap(), count, consume),
        _ => unreachable!(),
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::codec::{put, zig};

    #[test]
    fn projections_match_scalar_across_nulls_wrapping_deltas_and_extremes() {
        let mut times = vec![8];
        let mut ints = vec![4];
        ints.extend(i64::from(i32::MIN).to_be_bytes());
        let mut prev = 0i64;
        for i in 0..521 {
            let time = [i64::MAX, i64::MIN, 0, -19][i % 4];
            times.push(u8::from(i % 7 != 0));
            if i % 7 != 0 {
                put(zig(time.wrapping_sub(prev)), &mut times);
                prev = time;
            }
            ints.push(u8::from(i % 5 != 0));
            if i % 5 != 0 {
                put([0, 1, 128, u32::MAX as u64][i % 4], &mut ints);
            }
        }
        for width in [2, 3, 4, 5, 7] {
            let mut columns = vec![ColumnCursor::new(times.clone(), 521)];
            columns.extend((1..width).map(|_| ColumnCursor::new(ints.clone(), 521)));
            let mut rows = Vec::new();
            assert_eq!(
                scan(&columns, 521, &mut |r| rows.push(r.to_vec())),
                width != 2
            );
            assert_eq!(rows.len(), if width == 2 { 0 } else { 521 });
            for row in rows {
                for (n, c) in row.into_iter().zip(&mut columns) {
                    assert_eq!(n, c.next_number());
                }
            }
        }
    }

    #[test]
    fn chart_projection_matches_scalar_and_declines_other_layouts() {
        let mut cols: Vec<_> = (0..17)
            .map(|i| {
                let tag = match i {
                    0 => 8,
                    1 | 15 | 16 => 4,
                    _ => 9,
                };
                let mut data = vec![tag];
                if tag != 8 {
                    let base = if tag == 4 {
                        i64::from(i32::MIN)
                    } else {
                        i64::MIN
                    };
                    data.extend(base.to_be_bytes());
                }
                data.extend([1, 0, 0, 1]);
                put(
                    if tag == 4 {
                        u64::from(u32::MAX)
                    } else {
                        u64::MAX
                    },
                    &mut data,
                );
                ColumnCursor::new(data, 3)
            })
            .collect();
        let mut actual = Vec::new();
        assert!(scan(&cols, 3, &mut |row| actual.push(row.to_vec())));
        assert_eq!(actual.len(), 3);
        for row in actual {
            for (value, cursor) in row.into_iter().zip(&mut cols) {
                assert_eq!(value, cursor.next_number());
            }
        }
        cols.swap(1, 2);
        assert!(!scan(&cols, 3, &mut |_| panic!("unexpected chart")));
    }

    #[test]
    #[should_panic]
    fn projections_reject_trailing_integer_bytes() {
        let cols = [
            ColumnCursor::new(vec![8, 0], 1),
            ColumnCursor::new(vec![4, 0, 0, 0, 0, 0, 0, 0, 0, 0], 1),
            ColumnCursor::new(vec![4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 1),
        ];
        scan(&cols, 1, &mut |_| {});
    }
}
