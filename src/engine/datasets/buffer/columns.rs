//! Validated columnar append. No untrusted bytes reach the log before the
//! entire frame has been checked against the compiled table definition.
use super::{Column, Plan, Prepared, Result};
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

pub(in super::super) fn columns(
    plans: &BTreeMap<String, Plan>,
    mut src: &[u8],
    monthly: bool,
) -> Result<(String, Prepared, usize)> {
    let len = take(&mut src, 1)?[0] as usize;
    let name = std::str::from_utf8(take(&mut src, len)?).map_err(|_| "400 invalid table")?;
    let plan = plans.get(name).ok_or("400 unknown table")?;
    let n = u32::from_le_bytes(take(&mut src, 4)?.try_into().unwrap()) as usize;
    if !(1..=65536).contains(&n) || plan.required.contains(&false) {
        return Err("400 invalid count or nullable schema".into());
    }
    let mut logical = 6 + len + n * (2 + plan.columns.len());
    // Every non-time cell carries one offset, and every integer eight bytes.
    let fixed = 8
        + 4 * (plan.columns.len() - 1)
        + 8 * plan.columns[1..]
            .iter()
            .filter(|(_, ty)| ty == "bigint")
            .count();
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
    for (_, kind) in &plan.columns[1..] {
        let mut ends = Vec::with_capacity(n);
        let data = match kind.as_str() {
            "bigint" => {
                let data = take(&mut src, n * 8)?;
                logical += integer_bytes(data.as_chunks::<8>().0);
                ends.extend((1..=n as u32).map(|i| i * 8));
                data.to_vec()
            }
            "text" => {
                let sizes = take(&mut src, n * 4)?.as_chunks::<4>().0;
                let mut total = 0;
                for (row, size) in rows.iter_mut().zip(sizes) {
                    let len = u32::from_le_bytes(*size) as usize;
                    if len > 65536 {
                        return Err("400 text too long".into());
                    }
                    total += len;
                    if total > src.len() {
                        return Err("400 truncated column batch".into());
                    }
                    row.2 += len;
                    ends.push(total as u32);
                }
                let data = take(&mut src, total)?;
                logical += text_bytes(data, &ends)?;
                data.to_vec()
            }
            _ => return Err("400 unsupported column type".into()),
        };
        cols.push(Column { data, ends });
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
