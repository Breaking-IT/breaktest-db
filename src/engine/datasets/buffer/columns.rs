//! Validated columnar append. No untrusted bytes reach the log before the
//! entire frame has been checked against the compiled table definition.
use super::{Column, NULL, Plan, Prepared, Result};
use std::collections::BTreeMap;

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    src.split_off(..n)
        .ok_or_else(|| "400 truncated column batch".into())
}

fn digits(v: i64) -> usize {
    v.unsigned_abs().max(1).ilog10() as usize + 1 + usize::from(v < 0)
}

// Sum exactly the escaped JSON sizes used by admission control. Most tag
// columns are printable ASCII. Check that case in one vectorizable pass.
// For general UTF-8 validate *each cell*, since a size can split a codepoint.
fn text_bytes(data: &[u8], ends: &[u32]) -> Result<usize> {
    let mut slow = false;
    for &c in data {
        slow |= (c < 32) | (c >= 128) | (c == b'"') | (c == b'\\');
    }
    let mut bytes = data.len() + 2 * ends.len();
    if slow {
        let mut start = 0;
        for &end in ends {
            let end = end & !NULL;
            let cell = &data[start..end as usize];
            std::str::from_utf8(cell).map_err(|_| "400 invalid UTF-8")?;
            for &c in cell {
                bytes += match c {
                    b'"' | b'\\' | 8 | 9 | 10 | 12 | 13 => 1,
                    0..=31 => 5,
                    _ => 0,
                };
            }
            start = end as usize;
        }
    }
    Ok(bytes)
}

// Count common nonnegative counters in a vectorizable pass. If any value
// exceeds five digits (including signed negatives), use the general count.
fn integer_bytes(values: &[[u8; 8]]) -> usize {
    let mut large = false;
    let mut len = values.len();
    for &v in values {
        let x = u64::from_be_bytes(v);
        large |= x >= 100_000;
        len += usize::from(x >= 10)
            + usize::from(x >= 100)
            + usize::from(x >= 1000)
            + usize::from(x >= 10_000);
    }
    if large {
        values.iter().map(|&v| digits(i64::from_be_bytes(v))).sum()
    } else {
        len
    }
}

fn width(kind: &str) -> Result<usize> {
    match kind {
        "text" => Ok(0),
        "integer" => Ok(4),
        "bigint" | "double precision" => Ok(8),
        _ => Err("400 unsupported column type".into()),
    }
}

pub(in super::super) fn columns(
    plans: &BTreeMap<String, Plan>,
    mut src: &[u8],
    monthly: bool,
) -> Result<(String, Prepared, usize)> {
    let len = take(&mut src, 1)?[0] as usize;
    let name = std::str::from_utf8(take(&mut src, len)?).map_err(|_| "400 invalid table")?;
    let plan = plans.get(name).ok_or("400 unknown table")?;
    let n = u32::from_le_bytes(take(&mut src, 4)?.try_into().unwrap()) as usize;
    if !(1..=65536).contains(&n) {
        return Err("400 invalid column batch count".into());
    }
    let mut logical = 6 + len + n * (2 + plan.columns.len());
    // Each non-time cell contributes an offset, including nulls. Charge
    // fixed-width required data up front and variable lengths as we read them.
    let mut fixed = 8 + 4 * (plan.columns.len() - 1);
    for (i, (_, kind)) in plan.columns.iter().enumerate().skip(1) {
        let width = width(kind)?;
        if plan.required[i] {
            fixed += width;
        }
    }
    let mut rows = Vec::with_capacity(n);
    let mut cols = Vec::with_capacity(plan.columns.len() - 1);
    let (mut tick, mut day, mut period) = (0i64, -1, 0);
    for delta in take(&mut src, n * 8)?.as_chunks::<8>().0 {
        tick = tick
            .checked_add(i64::from_le_bytes(*delta))
            .filter(|v| *v >= 0)
            .ok_or("400 invalid tick")?;
        let d = tick / (plan.time.0 * 86400);
        if d != day {
            period = plan.time.period(tick, monthly)?;
            day = d;
        }
        logical += digits(tick);
        rows.push((period, tick, fixed));
    }
    let mut scratch = Vec::new();
    for (i, (_, kind)) in plan.columns.iter().enumerate().skip(1) {
        let width = width(kind)?;
        let stride = if plan.required[i] { width } else { 0 };
        let mut ends = Vec::new();
        let mut nulls = 0;
        let size = if stride != 0 {
            n * width
        } else {
            // The same layout is used by WAL v2. Reject a malformed cell
            // before we let the original compressed frame reach the log.
            ends.reserve(n);
            let sizes = take(&mut src, n * 4)?.as_chunks::<4>().0;
            let mut total = 0;
            for (row, size) in rows.iter_mut().zip(sizes) {
                let len = u32::from_le_bytes(*size);
                if len == u32::MAX && !plan.required[i] {
                    nulls += 1;
                    ends.push(total as u32 | NULL);
                    continue;
                }
                let len = len as usize;
                if len > 65536 || (width != 0 && len != width) {
                    return Err("400 invalid column cell size".into());
                }
                total += len;
                if total > src.len() {
                    return Err("400 truncated column batch".into());
                }
                row.2 += len;
                ends.push(total as u32);
            }
            total
        };
        let data = take(&mut src, size)?;
        logical += match kind.as_str() {
            // text_bytes includes two quotes for each null's empty slice.
            "text" => text_bytes(data, &ends)? + 2 * nulls,
            "bigint" => integer_bytes(data.as_chunks::<8>().0) + 4 * nulls,
            "integer" => {
                data.as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| digits(i32::from_be_bytes(*b) as i64))
                    .sum::<usize>()
                    + 4 * nulls
            }
            "double precision" => {
                let mut len = 4 * nulls;
                for b in data.as_chunks::<8>().0 {
                    let x = f64::from_be_bytes(*b);
                    if !x.is_finite() {
                        return Err("400 non-finite column value".into());
                    }
                    scratch.clear();
                    serde_json::to_writer(&mut scratch, &x).map_err(|_| "400 invalid float")?;
                    len += scratch.len();
                }
                len
            }
            _ => unreachable!("checked column kind"),
        };
        cols.push(Column {
            stride,
            data: data.to_vec(),
            ends,
        });
    }
    if !src.is_empty() {
        return Err("400 trailing column data".into());
    }
    Ok((
        name.into(),
        Prepared {
            rows,
            columns: cols,
        },
        logical,
    ))
}

// Share at most one idle scratch allocation across all connections. Never
// hold the lock through decoding, validation, or waiting for publication.
pub(in super::super) fn decode_frame<T>(
    bytes: &[u8],
    parse: impl FnOnce(&[u8]) -> Result<T>,
) -> Result<T> {
    use std::sync::Mutex;
    const LIMIT: usize = 8 << 20;
    type Scratch = (zstd::bulk::Decompressor<'static>, Vec<u8>);
    static IDLE: Mutex<Option<Scratch>> = Mutex::new(None);
    if zstd::zstd_safe::find_frame_compressed_size(bytes) != Ok(bytes.len()) {
        return Err("400 invalid column frame".into());
    }
    let idle = IDLE.lock().unwrap().take();
    let (mut decoder, mut frame) =
        idle.unwrap_or_else(|| (Default::default(), Vec::with_capacity(LIMIT)));
    decoder
        .decompress_to_buffer(bytes, &mut frame)
        .map_err(|_| "400 invalid compressed column batch")?;
    let result = parse(&frame);
    frame.clear();
    let replaced = IDLE.lock().unwrap().replace((decoder, frame));
    drop(replaced);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_json_charges_and_utf8_boundaries() {
        let values = [
            0i64,
            1,
            9,
            10,
            99,
            100,
            999,
            1000,
            9999,
            10000,
            99999,
            100000,
            -1,
            i64::MIN,
            i64::MAX,
        ];
        for n in 0..=values.len() {
            assert_eq!(
                integer_bytes(&values.map(i64::to_be_bytes)[..n]),
                values[..n]
                    .iter()
                    .map(|x| x.to_string().len())
                    .sum::<usize>()
            );
        }
        for tag in ["", "ASCII", "👋", "\u{0}\u{1}\t\r\n\u{8}\u{c}\"\\"] {
            assert_eq!(
                text_bytes(tag.as_bytes(), &[tag.len() as u32]).unwrap(),
                serde_json::to_vec(tag).unwrap().len()
            );
        }
        assert!(text_bytes("ø".as_bytes(), &[1, 2]).is_err());
    }

    #[test]
    fn reuse_checks_frame_length_and_bound() {
        for size in [8192, 1, (8 << 20) + 1, 0, 7] {
            let frame = zstd::bulk::compress(&vec![1; size], 1).unwrap();
            let result = decode_frame(&frame, |data| Ok(data.len()));
            if size > 8 << 20 {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap(), size);
            }
            assert!(decode_frame(&[frame.as_slice(), &frame].concat(), |_| Ok(())).is_err());
        }
    }
}

#[test]
fn nullable_columns_match_normalized_json_and_validate_before_append() {
    use serde_json::json;
    let profile: super::super::Profile = serde_json::from_value(json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"partition":"month","flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
        "tables":{"u":[["time","timestamp_us",false],["device","text",false],
            ["port","int32",false],["mode","text",true],["power","float64",true],
            ["rx","int64",true],["tx","int64",true]]}
    }))
    .unwrap();
    let plans = profile.compile().unwrap();
    let mut body = b"\x01u\x03\0\0\0".to_vec();
    for dt in [4i64, 1, -2] {
        body.extend(dt.to_le_bytes());
    }
    for size in [1u32, 1, 1] {
        body.extend(size.to_le_bytes());
    }
    body.extend(b"abc");
    for id in [-1i32, 0, i32::MAX] {
        body.extend(id.to_be_bytes());
    }
    let nullable = body.len();
    for size in [u32::MAX, 0, 2] {
        body.extend(size.to_le_bytes());
    }
    body.extend("ø".as_bytes());
    let power = body.len();
    for size in [8u32, u32::MAX, 8] {
        body.extend(size.to_le_bytes());
    }
    body.extend((-0.0f64).to_be_bytes());
    body.extend(2.75f64.to_be_bytes());
    for size in [8u32, 8, u32::MAX] {
        body.extend(size.to_le_bytes());
    }
    for x in [i64::MIN, 100000] {
        body.extend(x.to_be_bytes());
    }
    body.extend([255; 12]);
    let rows = json!([
        [4, "a", -1, null, -0.0, i64::MIN, null],
        [5, "b", 0, "", null, 100000, null],
        [3, "c", i32::MAX, "ø", 2.75, null, null]
    ]);
    let (_, parsed, charge) = columns(&plans, &body, true).unwrap();
    assert_eq!(
        charge,
        serde_json::to_vec(&json!({"u":rows})).unwrap().len()
    );
    let expected =
        super::prepare(&plans["u"], serde_json::from_value(rows).unwrap(), true).unwrap();
    assert_eq!(parsed.rows, expected.rows);
    for (col, want) in parsed.columns.iter().zip(&expected.columns) {
        for i in 0..3 {
            assert_eq!(col.get(i), want.get(i));
        }
        assert_eq!(col.data, want.data);
    }
    for i in 0..body.len() {
        assert!(columns(&plans, &body[..i], true).is_err());
    }
    for (offset, invalid) in [(power, 7u32), (nullable, 65537), (30, u32::MAX)] {
        let mut bad = body.clone();
        bad[offset..offset + 4].copy_from_slice(&invalid.to_le_bytes());
        assert!(columns(&plans, &bad, true).is_err());
    }
    for v in [f64::NAN, f64::NEG_INFINITY, f64::INFINITY] {
        let mut bad = body.clone();
        bad[power + 12..power + 20].copy_from_slice(&v.to_be_bytes());
        assert!(columns(&plans, &bad, true).is_err());
    }
}

#[test]
fn fixed_and_offset_columns_mix_in_either_order() {
    for stride in [4, 8] {
        let data = (0..(5 * stride) as u8).collect::<Vec<_>>();
        let fixed = Column {
            stride,
            data: data.clone(),
            ends: vec![],
        };
        let indexed = Column {
            stride: 0,
            data,
            ends: (1..=5).map(|i| (i * stride) as u32).collect(),
        };
        for (left, right) in [(&fixed, &indexed), (&indexed, &fixed), (&fixed, &fixed)] {
            let mut chunk = Column::default();
            chunk.extend(left, 1, 4);
            chunk.extend(right, 2, 5);
            for (i, j) in [1, 2, 3, 2, 3, 4].into_iter().enumerate() {
                assert_eq!(chunk.get(i), indexed.get(j));
            }
            if left.stride != 0 && right.stride != 0 {
                assert!(chunk.ends.is_empty());
            }
        }
    }
}
