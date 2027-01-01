//! Shared projected-column primitives. Dataset scans reuse scratch space,
//! run cursors retain their decoded columns until the block is consumed.
use super::{get, take, unzig};
use sha2::{Digest, Sha256};

pub(super) fn bulk(
    decoder: &mut zstd::bulk::Decompressor<'_>,
    frame: &[u8],
    raw: usize,
    digest: Option<&[u8]>,
    out: &mut Vec<u8>,
) -> Result<(), &'static str> {
    // A fresh run column can be written into uninitialized capacity.
    // Reused scratch must still constrain decompression to the declared size.
    let bytes = if out.capacity() == 0 {
        out.reserve_exact(raw);
        decoder.decompress_to_buffer(frame, out)
    } else {
        out.resize(raw, 0);
        decoder.decompress_to_buffer(frame, &mut out[..])
    }
    .map_err(|_| "503 invalid compressed dataset column")?;
    if bytes != raw || digest.is_some_and(|expected| &Sha256::digest(&out[..])[..] != expected) {
        return Err("503 dataset column checksum mismatch");
    }
    Ok(())
}

// BTC3 timestamps use wrapping deltas. Frame-of-reference integers can
// span the full signed range, so check the signed result of adding an unsigned delta.
#[inline]
pub(super) fn number(input: &mut &[u8], tag: u8, base: i64, previous: &mut i64) -> Option<i64> {
    let present = take(input, 1)[0];
    assert!(present <= 1);
    if present == 0 {
        return None;
    }
    let delta = get(input);
    let x = match tag {
        8 => previous.wrapping_add(unzig(delta)),
        4 => i64::from(i32::try_from(base.checked_add_unsigned(delta).unwrap()).unwrap()),
        9 => base.checked_add_unsigned(delta).unwrap(),
        _ => panic!("expected numeric column"),
    };
    *previous = x;
    Some(x)
}

/// Check the entire frame before indexing two-byte integer cells directly.
/// A null and a wider delta can cancel out in the total byte length.
pub(super) fn short_i32(bytes: &[u8], base: i64, count: usize) -> bool {
    if bytes.len() != count * 2
        || !(i64::from(i32::MIN)..=i64::from(i32::MAX) - 127).contains(&base)
    {
        return false;
    }
    bytes
        .as_chunks::<2>()
        .0
        .iter()
        .fold(0u8, |bad, &[present, delta]| {
            bad | (present ^ 1) | (delta & 128)
        })
        == 0
}

pub(super) fn visit_numbers(mut data: &[u8], n: usize, mut emit: impl FnMut(usize, Option<i64>)) {
    let tag = take(&mut data, 1)[0];
    assert!(matches!(tag, 4 | 8 | 9));
    let base = if tag == 8 {
        0
    } else {
        i64::from_be_bytes(take(&mut data, 8).try_into().unwrap())
    };
    if tag == 4 && n >= 128 && short_i32(data, base, n) {
        for (i, pair) in data.as_chunks::<2>().0.iter().enumerate() {
            emit(i, Some(base + i64::from(pair[1])));
        }
        return;
    }
    let mut previous = 0;
    for i in 0..n {
        emit(i, number(&mut data, tag, base, &mut previous));
    }
    assert!(data.is_empty());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_integer_frames_match_scalar_at_signed_boundaries() {
        for base in [i32::MIN, -9, i32::MAX - 127] {
            let mut data = vec![4];
            data.extend(i64::from(base).to_be_bytes());
            for delta in 0..=127 {
                data.extend([1, delta]);
            }
            assert!(short_i32(&data[9..], i64::from(base), 128));
            let mut scalar = super::super::ColumnCursor::new(data.clone(), 128);
            visit_numbers(&data, 128, |_, value| {
                assert_eq!(value, scalar.next_number())
            });
            scalar.finished();
        }
    }

    #[test]
    fn short_integer_validation_covers_every_word_and_tail_byte() {
        for count in 128..132 {
            let mut cells = [1, 127].repeat(count);
            assert!(short_i32(&cells, 0, count));
            for i in 0..cells.len() {
                cells[i] ^= 128;
                assert!(!short_i32(&cells, 0, count));
                cells[i] ^= 128;
            }
        }
    }

    #[test]
    fn full_width_delta_and_null() {
        let mut bytes = vec![9];
        bytes.extend(i64::MIN.to_be_bytes());
        bytes.extend([1, 0, 0, 1]);
        super::super::put(u64::MAX, &mut bytes);
        let mut values = [None; 3];
        visit_numbers(&bytes, 3, |i, v| values[i] = v);
        assert_eq!(values, [Some(i64::MIN), None, Some(i64::MAX)]);
    }

    #[test]
    fn empty_dictionary_value_is_distinct_from_null() {
        let mut cursor = super::super::ColumnCursor::new(vec![0, 1, 0, 0, 1], 2);
        assert_eq!(cursor.next_bytes(), None);
        assert_eq!(cursor.next_bytes(), Some(&b""[..]));
        cursor.finished();
    }

    #[test]
    fn scratch_reuse_checks_length_and_checksum() {
        let mut decoder = zstd::bulk::Decompressor::new().unwrap();
        let mut out = vec![];
        for data in [b"longer".as_slice(), b"x"] {
            let frame = zstd::bulk::compress(data, 1).unwrap();
            let digest = Sha256::digest(data);
            bulk(&mut decoder, &frame, data.len(), Some(&digest), &mut out).unwrap();
            assert_eq!(out, data);
            assert!(bulk(&mut decoder, &frame, data.len(), Some(&[0; 32]), &mut out).is_err());
            assert!(bulk(&mut decoder, &frame, data.len() + 1, None, &mut out).is_err());
        }
    }
}
