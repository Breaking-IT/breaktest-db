//! Numeric projection for raw request timings and trends. Keep the fixed-width
//! input slices in the scan loop and dispatch on encoding once per block.
use super::{ColumnCursor, projection::number};

fn short_column(column: &ColumnCursor, count: usize) -> bool {
    super::projection::short_i32(&column.data[column.pos..], column.base, count)
}

pub(super) fn scan(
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
                scan(&columns, 521, &mut |r| {
                    rows.push(r.to_vec());
                    true
                }),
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
    fn short_columns_require_valid_markers_and_exact_deltas() {
        let n = 257;
        let mut times = vec![8];
        let mut ints = vec![4];
        ints.extend((-19i64).to_be_bytes());
        for i in 0..n {
            times.extend([1, 2]);
            ints.extend([1, (i % 128) as u8]);
        }
        let column = ColumnCursor::new(ints.clone(), n);
        assert!(short_column(&column, n));
        // A null followed by a two-byte delta takes exactly as much
        // space as two present values with one-byte deltas.
        let mut nullable = ints.clone();
        nullable[9..13].copy_from_slice(&[0, 1, 128, 1]);
        assert!(!short_column(&ColumnCursor::new(nullable.clone(), n), n));
        for width in [3, 4, 5, 7] {
            for middle in [&ints, &nullable] {
                let mut columns = vec![ColumnCursor::new(times.clone(), n)];
                columns.extend((1..width - 1).map(|j| {
                    let bytes = if j == 3 { &nullable } else { middle };
                    ColumnCursor::new(bytes.clone(), n)
                }));
                columns.push(ColumnCursor::new(nullable.clone(), n));
                let mut rows = vec![];
                assert!(scan(&columns, n, &mut |r| {
                    rows.push(r.to_vec());
                    true
                }));
                assert_eq!(rows.len(), n);
                let mut calls = 0;
                assert!(scan(&columns, n, &mut |_| {
                    calls += 1;
                    calls < 5
                }));
                assert_eq!(calls, 5);
                for row in rows {
                    for (c, x) in columns.iter_mut().zip(row) {
                        assert_eq!(x, c.next_number());
                    }
                }
            }
        }
        ints[1..9].copy_from_slice(&i64::MAX.to_be_bytes());
        assert!(!short_column(&ColumnCursor::new(ints, n), n));
    }

    #[test]
    #[should_panic]
    fn projections_reject_trailing_integer_bytes() {
        let cols = [
            ColumnCursor::new(vec![8, 0], 1),
            ColumnCursor::new(vec![4, 0, 0, 0, 0, 0, 0, 0, 0, 0], 1),
            ColumnCursor::new(vec![4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 1),
        ];
        scan(&cols, 1, &mut |_| true);
    }
}
