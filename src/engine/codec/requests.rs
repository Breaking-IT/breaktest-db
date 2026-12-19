//! Numeric projection for raw request timings and trends. Keep the three or
//! four input slices in the scan loop and dispatch on encoding once per block.
use super::{ColumnCursor, get, take, unzig};

#[inline]
pub(super) fn number(input: &mut &[u8], tag: u8, base: i64, previous: &mut i64) -> Option<i64> {
    assert!(matches!(tag, 4 | 8 | 9));
    let present = take(input, 1)[0];
    assert!(present <= 1);
    if present == 0 {
        return None;
    }
    let v = get(input);
    let x = if tag == 8 {
        previous.wrapping_add(unzig(v))
    } else {
        i64::try_from(base as i128 + v as i128).unwrap()
    };
    if tag == 4 {
        i32::try_from(x).unwrap();
    }
    *previous = x;
    Some(x)
}

pub(super) fn scan(
    columns: &[ColumnCursor],
    count: usize,
    consume: &mut impl FnMut(&[Option<i64>]),
) -> bool {
    if !matches!(columns.len(), 3 | 4)
        || columns[0].tag != 8
        || columns[1..].iter().any(|c| c.tag != 4)
    {
        return false;
    }
    fn reduce<const N: usize>(
        columns: &[ColumnCursor; N],
        count: usize,
        consume: &mut impl FnMut(&[Option<i64>]),
    ) {
        let mut inputs: [_; N] = std::array::from_fn(|i| &columns[i].data[columns[i].pos..]);
        let mut row = [None; N];
        let mut previous = columns[0].previous;
        for _ in 0..count {
            crate::engine::memory::row();
            row[0] = number(&mut inputs[0], 8, 0, &mut previous);
            // Integer columns are frame-of-reference, independent of previous rows.
            for i in 1..N {
                row[i] = number(&mut inputs[i], 4, columns[i].base, &mut 0);
            }
            consume(&row);
        }
        assert!(inputs.iter().all(|input| input.is_empty()));
    }
    if columns.len() == 3 {
        reduce::<3>(columns.try_into().unwrap(), count, consume);
    } else {
        reduce::<4>(columns.try_into().unwrap(), count, consume);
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
        for width in [2, 3, 4] {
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
