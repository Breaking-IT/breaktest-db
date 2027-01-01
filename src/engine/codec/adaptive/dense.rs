//! Hot path for long, non-null continuous columns. Pick one lossless BTC4
//! transform instead of compressing every candidate and discarding all but one.
use super::{encode_cells, get, i64v, numbers, plain, put, timestamps, zig};

pub(super) fn encode(rows: &[Option<&[u8]>], kind: &str, container: bool) -> Option<Vec<u8>> {
    if !container || rows.len() < 512 || rows.iter().any(Option::is_none) {
        return None;
    }
    match kind {
        "timestamp with time zone" => {
            let mut out = Vec::with_capacity(rows.len() * 2 + 10);
            let deltas = prefer_deltas(&rows[..65]);
            out.push(if deltas {
                timestamps::SCALED
            } else {
                timestamps::SECOND
            });
            let mut last = i64v(rows[0].unwrap());
            put(last as u64, &mut out);
            if deltas {
                put(1, &mut out);
            }
            let first = last;
            let stride = i64v(rows[1].unwrap()) - first;
            let mut regular = true;
            let mut step = 0;
            for row in &rows[1..] {
                let t = i64v(row.unwrap());
                let d = t - last;
                put(zig(d.wrapping_sub(step)), &mut out);
                regular &= d == stride;
                if !deltas {
                    step = d;
                }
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
        "text" => {
            if let Some(dict) = short_tags(rows) {
                return Some(dict);
            }
            let dict = encode_cells(rows.iter().copied(), kind);
            // Do not store a second stream of mostly unique dictionary IDs.
            if get(&mut &dict[1..]) as usize > rows.len() / 2 {
                Some(plain(rows, false))
            } else {
                Some(dict)
            }
        }
        _ => None,
    }
}

// A short prefix is enough to recognize clustered events or an irregular
// monotone stream. For clusters, first differences retain runs of zero.
// For jitter larger than a one-byte residual, second differences tend to
// encode both signs of the same jitter. Keep them for nearly regular data.
fn prefer_deltas(sample: &[Option<&[u8]>]) -> bool {
    let mut duplicates = 0;
    let mut irregular = 0;
    let mut previous = 0i64;
    let mut last = i64v(sample[0].unwrap());
    for cell in &sample[1..] {
        let t = i64v(cell.unwrap());
        let delta = t - last;
        let change = delta.abs_diff(previous);
        duplicates += usize::from(delta == 0);
        irregular += usize::from(delta > 0 && change >= 64 && change > delta.unsigned_abs() / 4);
        previous = delta;
        last = t;
    }
    duplicates >= 24 || irregular >= 32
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
    let mut last = rows.clone().next().unwrap();
    let mut small_steps = 0;
    for v in rows.clone() {
        small_steps += usize::from(v.abs_diff(last) < 64);
        last = v;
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
    // Smooth counters can be thousands of times smaller as a
    // stream of repeated deltas than as independent packed values.
    if width > 8 && small_steps * 4 > rows.len() * 3 {
        out[0] = numbers::DELTA;
        let mut previous = 0;
        for v in rows {
            put(zig(v.wrapping_sub(previous)), &mut out);
            previous = v;
        }
        return Some(out);
    }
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
    fn short_tags_match_first_seen_ids_and_handle_collisions() {
        for tags in [
            vec!["api03", "", "api01", "api02", "api03"],
            vec!["north-meter", "south-meter"],
            vec!["aa", "bb", "cc"],
        ] {
            let rows = tags
                .iter()
                .cycle()
                .take(1024)
                .map(|s| Some(s.as_bytes()))
                .collect::<Vec<_>>();
            let general = encode_cells(rows.iter().copied(), "text");
            if tags[0] == "north-meter" {
                assert!(short_tags(&rows).is_none());
            } else {
                assert_eq!(short_tags(&rows).unwrap(), general);
            }
            assert_eq!(encode(&rows, "text", true).unwrap(), general);
        }
    }

    #[test]
    fn contiguous_bigints_match_projected_frames() {
        let schema = [("value".to_owned(), "bigint".to_owned())];
        for n in [511, 512, 523] {
            for step in [0i64, 1, 3719, i64::MAX] {
                let data: Vec<_> = (0..n)
                    .map(|i| step.wrapping_mul(i as i64).to_be_bytes())
                    .collect();
                let mut reference = Vec::new();
                super::super::write_projected(&mut reference, n, &schema, 3, true, |_, cells| {
                    cells.extend(data.iter().map(|word| Some(word.as_slice())));
                    None
                });
                let mut contiguous = Vec::new();
                super::super::write_projected(&mut contiguous, n, &schema, 3, true, |_, _| {
                    Some(&data)
                });
                assert_eq!(reference, contiguous);
            }
        }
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
    fn smooth_counters_and_unique_labels_avoid_expensive_references() {
        let data: Vec<_> = (0..4096i64).map(|i| (i64::MIN + i).to_be_bytes()).collect();
        let cells: Vec<_> = data.iter().map(|x| Some(x.as_slice())).collect();
        assert_eq!(encode(&cells, "bigint", true).unwrap()[0], numbers::DELTA);
        assert_eq!(
            encode(&cells, "text", true).unwrap()[0],
            super::super::PLAIN
        );
        round_trip("bigint", data);
    }

    #[test]
    fn jitter_and_smooth_ticks_choose_lossless_legacy_encodings() {
        let kind = "timestamp with time zone";
        for (amplitude, expected) in [(1, timestamps::SECOND), (475, timestamps::SCALED)] {
            let ticks: Vec<_> = (0..4096i64)
                .map(|i| {
                    let t = if i == 3800 {
                        i64::MAX
                    } else {
                        i * 1000 + (i % 2) * amplitude
                    };
                    t.to_be_bytes()
                })
                .collect();
            let cells: Vec<_> = ticks.iter().map(|x| Some(x.as_slice())).collect();
            assert_eq!(encode(&cells, kind, true).unwrap()[0], expected);
            round_trip(kind, ticks);
        }
    }

    #[test]
    fn clustered_timestamp_deltas_keep_regular_and_out_of_order_ticks() {
        let kind = "timestamp with time zone";
        for constant in [false, true] {
            let ticks: Vec<_> = (0..8192i64)
                .map(|i| {
                    let t = if constant {
                        5
                    } else if i == 8000 {
                        1
                    } else {
                        (i / 2) * 1579
                    };
                    t.to_be_bytes()
                })
                .collect();
            let cells: Vec<_> = ticks.iter().map(|x| Some(x.as_slice())).collect();
            assert_eq!(
                encode(&cells, kind, true).unwrap()[0],
                if constant {
                    timestamps::REGULAR
                } else {
                    timestamps::SCALED
                }
            );
            round_trip(kind, ticks);
        }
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
