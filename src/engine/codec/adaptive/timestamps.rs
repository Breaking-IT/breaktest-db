//! Optional container-only candidates. Each timestamp is reconstructed in the
//! original table's ticks, including duplicate, delayed and submillisecond data.
use super::{get, i64v, put, unzig, zig};

pub(super) const REGULAR: u8 = 10;
pub(super) const SCALED: u8 = 11;
pub(super) const SECOND: u8 = 12;
pub(super) const EXCEPTIONS: u8 = 13;

fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

pub(super) fn candidates(rows: &[Option<&[u8]>], mut try_encoding: impl FnMut(Vec<u8>)) {
    let times: Vec<i64> = rows.iter().map(|r| i64v(r.unwrap())).collect();
    let first = times[0];
    let step = times.get(1).map_or(0, |t| t - first);
    let mut regular = vec![REGULAR];
    put(first as u64, &mut regular);
    put(zig(step), &mut regular);
    let mut previous = 0;
    let mut scale = 0;
    let mut last_exception = 0;
    let mut second = vec![SECOND];
    put(first as u64, &mut second);
    for (i, pair) in times.windows(2).enumerate() {
        let delta = pair[1] - pair[0];
        scale = gcd(scale, delta.unsigned_abs());
        put(zig(delta.wrapping_sub(previous)), &mut second);
        previous = delta;
        if delta != step {
            regular[0] = EXCEPTIONS;
            put((i + 1 - last_exception) as u64, &mut regular);
            put(zig(delta), &mut regular);
            last_exception = i + 1;
        }
    }
    try_encoding(regular);
    try_encoding(second);
    if scale > 1 {
        let mut scaled = vec![SCALED];
        put(first as u64, &mut scaled);
        put(scale, &mut scaled);
        for pair in times.windows(2) {
            put(zig((pair[1] - pair[0]) / scale as i64), &mut scaled);
        }
        try_encoding(scaled);
    }
}

pub(super) fn decode(data: &[u8], n: usize) -> std::vec::IntoIter<i64> {
    let tag = data[0];
    let mut b = &data[1..];
    let mut t = i64::try_from(get(&mut b)).unwrap();
    let mut out = Vec::with_capacity(n);
    out.push(t);
    let step = if matches!(tag, REGULAR | EXCEPTIONS) {
        unzig(get(&mut b))
    } else {
        0
    };
    let scale = if tag == SCALED {
        i64::try_from(get(&mut b)).unwrap()
    } else {
        1
    };
    let mut delta = 0i64;
    let mut exception = 0;
    for i in 1..n {
        delta = match tag {
            REGULAR => step,
            EXCEPTIONS => {
                if exception < i && !b.is_empty() {
                    let skip = usize::try_from(get(&mut b)).unwrap();
                    assert!(skip > 0 && skip < n - exception);
                    exception += skip;
                }
                if exception == i {
                    unzig(get(&mut b))
                } else {
                    step
                }
            }
            SECOND => delta.wrapping_add(unzig(get(&mut b))),
            SCALED => unzig(get(&mut b)).checked_mul(scale).unwrap(),
            _ => unreachable!(),
        };
        t = t.checked_add(delta).unwrap();
        assert!(t >= 0);
        out.push(t);
    }
    assert!(b.is_empty());
    out.into_iter()
}

#[test]
fn lossless_time_encodings() {
    for times in [
        vec![0],
        vec![100; 128],
        vec![0, 1000, 2000, 3000],
        vec![1001, 2001, 3001, 3001, 9001, 8001, 9001, 9001],
        vec![0, i64::MAX, 0, i64::MAX, 1, 1, 1, 3],
        vec![
            1760000000000000001,
            1760000000000000002,
            1760000000000000005,
        ],
    ] {
        let rows: Vec<crate::Row> = times
            .iter()
            .map(|t| vec![Some(t.to_be_bytes().to_vec())])
            .collect();
        let cells: Vec<_> = rows.iter().map(|r| r[0].as_deref()).collect();
        candidates(&cells, |b| {
            assert_eq!(decode(&b, times.len()).collect::<Vec<_>>(), times)
        });
    }
}
