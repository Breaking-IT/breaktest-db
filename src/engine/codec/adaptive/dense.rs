//! Hot path for long, non-null continuous columns. Pick one lossless BTC4
//! transform instead of compressing every candidate and discarding all but one.
use super::{encode_cells, i64v, numbers, put, timestamps, zig};

pub(super) fn encode(rows: &[Option<&[u8]>], kind: &str, container: bool) -> Option<Vec<u8>> {
    if !container || rows.len() < 512 || rows.iter().any(Option::is_none) {
        return None;
    }
    match kind {
        "timestamp with time zone" => {
            let mut out = Vec::with_capacity(rows.len() * 2 + 10);
            out.push(timestamps::SECOND);
            let mut last = i64v(rows[0].unwrap());
            put(last as u64, &mut out);
            let first = last;
            let stride = i64v(rows[1].unwrap()) - first;
            let mut regular = true;
            let mut step = 0;
            for row in &rows[1..] {
                let t = i64v(row.unwrap());
                let d = t - last;
                put(zig(d.wrapping_sub(step)), &mut out);
                regular &= d == stride;
                step = d;
                last = t;
            }
            if regular {
                out.clear();
                out.push(timestamps::REGULAR);
                put(first as u64, &mut out);
                put(zig(stride), &mut out);
            }
            Some(out)
        }
        "bigint" => bigint(rows.iter().map(|cell| i64v(cell.unwrap()))),
        "text" => short_tags(rows).or_else(|| Some(encode_cells(rows.iter().copied(), kind))),
        _ => None,
    }
}

// A short dictionary uses one byte per reference. Probe a small table
// with the tag suffix, checking the complete value before reusing an ID.
// Fall back to the general dictionary on collisions or large cardinality.
fn short_tags(rows: &[Option<&[u8]>]) -> Option<Vec<u8>> {
    let mut slots = [0u8; 256];
    let mut keys = [b"".as_slice(); 128];
    let mut count = 0usize;
    let mut ids = Vec::with_capacity(rows.len());
    for cell in rows {
        let value = (*cell)?;
        let hash = match value.last_chunk::<4>() {
            Some(bytes) => u32::from_be_bytes(*bytes),
            None => value.iter().fold(0u32, |v, &x| (v << 8) | u32::from(x)),
        };
        let slot = &mut slots[(hash.wrapping_mul(0x9e3779b1) >> 24) as usize];
        if *slot == 0 {
            count += 1;
            *keys.get_mut(count)? = value;
            *slot = count as u8;
        } else if keys[*slot as usize] != value {
            return None;
        }
        ids.push(*slot);
    }
    let mut out = Vec::with_capacity(rows.len() + 2 + count * 8);
    out.extend([0, count as u8]);
    for value in &keys[1..=count] {
        put(value.len() as u64, &mut out);
        out.extend_from_slice(value);
    }
    out.extend_from_slice(&ids);
    Some(out)
}

pub(super) fn bigint(rows: impl ExactSizeIterator<Item = i64> + Clone) -> Option<Vec<u8>> {
    let mut lo = i64::MAX;
    let mut hi = i64::MIN;
    for v in rows.clone() {
        lo = lo.min(v);
        hi = hi.max(v);
    }
    let width = 64 - hi.abs_diff(lo).leading_zeros();
    // Wide ranges often favour delta or dictionaries, e.g. counters
    // with resets. Leave these to the general adaptive selector.
    if width > 32 {
        return None;
    }
    let header = 2 + rows.len().div_ceil(8);
    let mut out = Vec::with_capacity(header + 11 + (rows.len() * width as usize).div_ceil(8));
    out.resize(header, 255);
    out[0] = numbers::PACKED;
    out[1] = 8;
    out[header - 1] >>= (8 - rows.len() % 8) % 8;
    out.push(width as u8);
    put(lo as u64, &mut out);
    if width > 0 {
        let mut bits = 0u64;
        let mut used = 0;
        for v in rows {
            bits |= ((v - lo) as u64) << used;
            used += width;
            if used >= 32 {
                out.extend_from_slice(&(bits as u32).to_le_bytes());
                bits >>= 32;
                used -= 32;
            }
        }
        out.extend_from_slice(&bits.to_le_bytes()[..used.div_ceil(8) as usize]);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::super::Cursor;
    use super::*;

    fn round_trip(kind: &str, data: Vec<[u8; 8]>) {
        let mut cells: Vec<_> = data.iter().map(|x| Some(x.as_slice())).collect();
        let body = encode(&cells, kind, true).unwrap();
        let mut cursor = Cursor::new(body, cells.len());
        for v in &data {
            assert_eq!(cursor.next().as_deref(), Some(v.as_slice()));
        }
        cursor.finished();
        assert!(encode(&cells, kind, false).is_none());
        cells[0] = None;
        assert!(encode(&cells, kind, true).is_none());
    }

    #[test]
    fn short_tags_preserve_ids_and_collisions_fall_back() {
        let tags = [
            Some(b"eu".as_slice()),
            Some(b"us".as_slice()),
            Some(b"".as_slice()),
        ]
        .repeat(200);
        assert_eq!(
            short_tags(&tags).unwrap(),
            encode_cells(tags.iter().copied(), "text")
        );
        let collision = [Some(b"x-same".as_slice()), Some(b"y-same".as_slice())].repeat(256);
        assert!(short_tags(&collision).is_none());
        assert_eq!(
            encode(&collision, "text", true).unwrap(),
            encode_cells(collision.iter().copied(), "text")
        );
    }

    #[test]
    fn packed_boundaries_and_partial_words() {
        for width in 0..=32 {
            let span = (1i64 << width) - 1;
            for base in [i64::MIN, -(span / 2), i64::MAX - span] {
                round_trip(
                    "bigint",
                    (0..523i64)
                        .map(|i| (base + (i.wrapping_mul(span) & span)).to_be_bytes())
                        .collect(),
                );
            }
        }
        let lo = i64::MIN.to_be_bytes();
        let hi = i64::MAX.to_be_bytes();
        let rows = [Some(lo.as_slice()), Some(hi.as_slice())].repeat(256);
        assert!(encode(&rows, "bigint", true).is_none());
    }

    #[test]
    fn irregular_and_descending_timestamps_and_dictionary_ids() {
        let times: Vec<_> = (0..8192i64)
            .rev()
            .map(|t| (t * 1000).to_be_bytes())
            .collect();
        round_trip("timestamp with time zone", times.clone());
        round_trip("text", times);
        round_trip(
            "timestamp with time zone",
            (0..513)
                .map(|i| [0, 0, i64::MAX][i % 3].to_be_bytes())
                .collect(),
        );
    }
}
