//! Project a BTC3 or BTC4 block one column at a time. Reuse the decompressor and
//! scratch space across blocks. Unrequested frames stay compressed.
use super::*;

/// The immutable index authenticates either the full compressed frame or
/// its headers. In the latter case each projected column must also match
/// the decoded checksum in its header, as for a legacy segment.
#[derive(Clone, Copy)]
pub(in crate::engine) enum Block<'a> {
    VerifiedContainer(&'a [u8]),
    VerifiedHeaders(&'a [u8]),
    Segment(&'a [u8]),
}

/// Authenticate the block shape and the ordered list of column extents
/// and decoded checksums. Treat lengths as untrusted until the hash matches.
pub(in crate::engine) fn header_digest(data: &[u8]) -> Option<[u8; 32]> {
    let (header, mut frames) = data.split_at_checked(12)?;
    if !matches!(&header[..4], b"BTC3" | b"BTC4") {
        return None;
    }
    let width = u32::from_be_bytes(header[8..].try_into().ok()?) as usize;
    if !(1..=64).contains(&width) {
        return None;
    }
    let mut headers = [0; 12 + 40 * 64];
    let used = &mut headers[..12 + width * 40];
    used[..12].copy_from_slice(header);
    for dest in used[12..].chunks_exact_mut(40) {
        let (column, tail) = frames.split_at_checked(40)?;
        let len = u32::from_be_bytes(column[4..8].try_into().ok()?) as usize;
        frames = tail.get(len..)?;
        dest.copy_from_slice(column);
    }
    frames.is_empty().then(|| frame_digest(used))
}

/// Read the row count before projection when the timestamp frame can be
/// skipped. The normal scan still validates the header and frame extents.
pub(in crate::engine) fn verified_rows(data: &[u8]) -> Result<usize, String> {
    let bytes = data.get(4..8).ok_or("503 invalid dataset block")?;
    let n = u32::from_be_bytes(bytes.try_into().unwrap()) as usize;
    if !(1..=8192).contains(&n) {
        return Err("503 invalid dataset block".into());
    }
    Ok(n)
}

pub(in crate::engine) struct Decoder {
    cache: bool,
    zstd: zstd::bulk::Decompressor<'static>,
    scratch: Vec<u8>,
}

impl Decoder {
    pub(in crate::engine) fn new() -> std::io::Result<Self> {
        Ok(Self {
            zstd: zstd::bulk::Decompressor::new()?,
            scratch: Vec::new(),
            cache: true,
        })
    }

    pub(in crate::engine) fn scan(
        &mut self,
        block: Block<'_>,
        width: usize,
        mask: u64,
        mut visit: impl FnMut(usize, usize, &[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        self.scan_frames(block, width, mask, |col, n, data, _, _| visit(col, n, data))
    }

    pub(in crate::engine) fn scan_frames(
        &mut self,
        block: Block<'_>,
        width: usize,
        mask: u64,
        mut visit: impl FnMut(usize, usize, &[u8], &[u8], &[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        fn size(data: &mut &[u8]) -> usize {
            u32::from_be_bytes(take(data, 4).try_into().unwrap()) as usize
        }
        let (mut data, verify_columns) = match block {
            Block::Segment(data) | Block::VerifiedHeaders(data) => (data, true),
            Block::VerifiedContainer(data) => (data, false),
        };
        // The existing adaptive codecs assert their input invariants.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert!(matches!(take(&mut data, 4), b"BTC3" | b"BTC4"));
            let n = size(&mut data);
            assert!((1..=8192).contains(&n));
            assert_eq!(size(&mut data), width);
            for col in 0..width {
                let raw = size(&mut data);
                let len = size(&mut data);
                let digest = take(&mut data, 32);
                let frame = take(&mut data, len);
                if mask & (1 << col) == 0 {
                    continue;
                }
                assert!((1..=128 << 20).contains(&raw));
                // The cache keeps both the frame and its decoded bytes. For
                // lightly compressed columns in a verified container this
                // costs almost two copies and a second hash on admission.
                // Legacy segments still benefit from cached verification.
                let admission = if !self.cache
                    || !matches!(block, Block::Segment(_)) && frame.len() >= raw - raw / 4
                {
                    None
                } else {
                    match crate::engine::codec::cache::probe(digest, raw, frame, false) {
                        Ok(bytes) => {
                            visit(col, n, &bytes, digest, frame)?;
                            continue;
                        }
                        Err(admission) => admission,
                    }
                };
                self.scratch.resize(raw, 0);
                let bytes = self
                    .zstd
                    .decompress_to_buffer(frame, &mut self.scratch[..])
                    .map_err(|_| "503 invalid compressed dataset column")?;
                if bytes != raw || (verify_columns && frame_digest(&self.scratch) != digest) {
                    return Err("503 dataset column checksum mismatch".into());
                }
                if let Some(admission) = admission {
                    if verify_columns {
                        admission.save_verified(std::sync::Arc::new(self.scratch.clone()));
                    } else {
                        admission.save_dataset(&self.scratch);
                    }
                }
                visit(col, n, &self.scratch, digest, frame)?;
            }
            assert!(data.is_empty());
            Ok(())
        }))
        .map_err(|_| "503 invalid dataset block")?
    }
}

pub(in crate::engine) fn cells(
    data: &[u8],
    n: usize,
    mut visit: impl FnMut(usize, Option<Vec<u8>>) -> Result<(), String>,
) -> Result<(), String> {
    let mut cursor = Cursor::new(data.to_vec(), n);
    for i in 0..n {
        visit(i, cursor.next())?;
    }
    cursor.finished();
    Ok(())
}

/// Summary counts and accumulators are consumed during the column visit.
/// Borrow plain runs and dictionary entries instead of allocating each cell.
pub(in crate::engine) fn visit_bytes(
    data: &[u8],
    n: usize,
    mut visit: impl FnMut(usize, Option<&[u8]>) -> Result<(), String>,
) -> Result<(), String> {
    let tag = data[0];
    if matches!(tag, numbers::DELTA | numbers::PACKED | numbers::XOR) {
        // Borrow the decoded word for this callback instead of allocating
        // a byte vector per numeric value and a second vector for the block.
        let width = data[1] as usize;
        let mut i = 0;
        let mut result = Ok(());
        numbers::visit_bits(data, n, |word| {
            if result.is_ok() {
                let bytes = word.map(u64::to_be_bytes);
                result = visit(i, bytes.as_ref().map(|b| &b[8 - width..]));
            }
            i += 1;
        });
        return result;
    }
    if !matches!(tag, 0 | PLAIN | RUNS | DICT_RUNS) {
        return cells(data, n, |i, value| visit(i, value.as_deref()));
    }
    visit_encoded(data, n, |v| v, visit)
}

/// Evaluate expensive matchers once per dictionary entry or run.
pub(in crate::engine) fn filter_bytes(
    data: &[u8],
    keep: &mut [bool],
    mut matches: impl FnMut(Option<&[u8]>) -> bool,
) -> Result<(), String> {
    if let Some((dict, ids)) = byte_dictionary(data, keep.len()) {
        let mut allowed = [false; 128];
        for (i, key) in dict.iter().enumerate() {
            allowed[i] = matches(*key);
        }
        // A single matching dictionary entry turns an indexed lookup into
        // a contiguous byte comparison that the compiler can vectorize.
        let mut hits = allowed[..dict.len()]
            .iter()
            .enumerate()
            .filter_map(|(id, &hit)| hit.then_some(id as u8));
        match (hits.next(), hits.next()) {
            (None, _) => keep.fill(false),
            (Some(code), None) => {
                for (ok, &id) in keep.iter_mut().zip(ids) {
                    *ok &= id == code;
                }
            }
            _ => {
                for (ok, &id) in keep.iter_mut().zip(ids) {
                    *ok &= allowed[id as usize];
                }
            }
        }
        return Ok(());
    }
    if !matches!(data[0], 0 | RUNS | DICT_RUNS) {
        return visit_bytes(data, keep.len(), |i, value| {
            if keep[i] {
                keep[i] = matches(value);
            }
            Ok(())
        });
    }
    visit_encoded(data, keep.len(), matches, |i, hit| {
        keep[i] &= hit;
        Ok(())
    })
}

/// Group keys need the code as well as the bytes. A repeated dictionary
/// value or plain run can reuse its last bucket lookup within this frame.
pub(in crate::engine) fn visit_keys(
    data: &[u8],
    n: usize,
    mut visit: impl FnMut(usize, usize, Option<&[u8]>) -> Result<(), String>,
) -> Result<(), String> {
    if !matches!(data[0], 0 | PLAIN | RUNS | DICT_RUNS) {
        return visit_bytes(data, n, |i, value| visit(i, i, value));
    }
    let mut next = 0;
    visit_encoded(
        data,
        n,
        |value| {
            let id = next;
            next += 1;
            (id, value)
        },
        |i, (id, value)| visit(i, id, value),
    )
}

fn visit_encoded<'a, T: Copy>(
    data: &'a [u8],
    n: usize,
    mut map: impl FnMut(Option<&'a [u8]>) -> T,
    mut visit: impl FnMut(usize, T) -> Result<(), String>,
) -> Result<(), String> {
    let tag = data[0];
    let mut src = &data[1..];
    let mut dict = Vec::new();
    if matches!(tag, 0 | DICT_RUNS) {
        let size = get(&mut src) as usize;
        assert!(size <= n);
        dict.reserve(size + 1);
        dict.push(map(None));
        for _ in 0..size {
            let len = get(&mut src) as usize;
            dict.push(map(Some(take(&mut src, len))));
        }
    }
    let mut i = 0;
    while i < n {
        let run = if matches!(tag, RUNS | DICT_RUNS) {
            get(&mut src) as usize
        } else {
            1
        };
        assert!((1..=n - i).contains(&run));
        let code = get(&mut src) as usize;
        let value = if dict.is_empty() {
            map((code != 0).then(|| take(&mut src, code - 1)))
        } else {
            dict[code]
        };
        for j in i..i + run {
            visit(j, value)?;
        }
        i += run;
    }
    assert!(src.is_empty());
    Ok(())
}

/// Decode a dense signed column into narrow lanes when its entire range fits.
/// This is an optional projection. Sparse, wide or differently encoded blocks
/// fall back to visit_integers, including validation of the remaining frame.
pub(in crate::engine) fn dense_i32(data: &[u8], n: usize, kind: &str, out: &mut Vec<i32>) -> bool {
    let size = match kind {
        "bigint" => 8,
        "integer" => 4,
        _ => return false,
    };
    let signed = |bits: u64| {
        if size == 8 {
            bits as i64
        } else {
            bits as i32 as i64
        }
    };
    let mut src = &data[1..];
    out.clear();
    if data[0] == 0 {
        // With one-byte dictionary IDs there is no per-row varint decoding.
        let len = get(&mut src) as usize;
        if len > 127 {
            return false;
        }
        let mut dict = [0i32; 128];
        for value in &mut dict[1..=len] {
            assert_eq!(get(&mut src) as usize, size);
            let mut word = [0; 8];
            word[8 - size..].copy_from_slice(take(&mut src, size));
            let Ok(x) = i32::try_from(signed(u64::from_be_bytes(word))) else {
                return false;
            };
            *value = x;
        }
        if src.len() != n || src.iter().any(|&id| id == 0 || id as usize > len) {
            return false;
        }
        out.extend(src.iter().map(|&id| dict[id as usize]));
        return true;
    }
    let Some(packed) = packed_i32(data, n, kind) else {
        return false;
    };
    let Packed {
        width, base, src, ..
    } = packed;
    match width {
        0 => out.resize(n, base),
        8 => out.extend(src.iter().map(|&v| base + v as i32)),
        16 => out.extend(
            src.as_chunks::<2>()
                .0
                .iter()
                .map(|&v| base + u16::from_le_bytes(v) as i32),
        ),
        _ => {
            out.reserve(n);
            let start = packed.unpack(|group| out.extend_from_slice(&group));
            out.extend((start..n).map(|i| packed.at(i)));
        }
    }
    true
}

/// Sum a whole, required integer column without expanding it to n i32s.
/// The input is at most 8192 values and both endpoints fit in i32.
pub(in crate::engine) fn packed_sum(data: &[u8], n: usize, kind: &str) -> Option<i64> {
    let p = packed_i32(data, n, kind)?;
    // Eight deltas occupy exactly W bytes. Specializing the widths keeps
    // shifts constant and avoids a bounds check per individual value.
    fn deltas<const W: usize>(p: &Packed<'_>) -> i64 {
        let (groups, _) = p.src.as_chunks::<W>();
        let mut sum = 0i64;
        for group in groups {
            let mut word = [0; 16];
            word[..W].copy_from_slice(group);
            let word = u128::from_le_bytes(word);
            for j in 0..8 {
                sum += ((word >> (W * j)) & ((1 << W) - 1)) as i64;
            }
        }
        let tail = (groups.len() * 8..p.n).map(|i| i64::from(p.at(i)) - i64::from(p.base));
        sum + tail.sum::<i64>()
    }
    let offsets = match p.width {
        0 => 0,
        1 => p.src.iter().map(|x| i64::from(x.count_ones())).sum(),
        8 => p.src.iter().map(|&x| i64::from(x)).sum(),
        9 => deltas::<9>(&p),
        10 => deltas::<10>(&p),
        11 => deltas::<11>(&p),
        12 => deltas::<12>(&p),
        13 => deltas::<13>(&p),
        14 => deltas::<14>(&p),
        15 => deltas::<15>(&p),
        16 => p
            .src
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&x| i64::from(u16::from_le_bytes(x)))
            .sum(),
        _ => {
            let mut sum = 0i64;
            let start = p.unpack(|group| sum += group.into_iter().map(i64::from).sum::<i64>());
            return Some(sum + (start..n).map(|i| i64::from(p.at(i))).sum::<i64>());
        }
    };
    Some(i64::from(p.base) * n as i64 + offsets)
}

struct Packed<'a> {
    src: &'a [u8],
    n: usize,
    base: i32,
    width: usize,
    mask: u64,
}

impl Packed<'_> {
    // Groups of four start on a byte or half-byte boundary. Through
    // width 16 the last bit fits in one word (15 * 4 + 4 or 16 * 4).
    fn unpack(&self, mut emit: impl FnMut([i32; 4])) -> usize {
        if self.width > 16 {
            return 0;
        }
        let mut i = 0;
        while i + 4 <= self.n {
            let bit = i * self.width;
            let Some(bytes) = self.src[bit / 8..].first_chunk::<8>() else {
                break;
            };
            let word = u64::from_le_bytes(*bytes) >> (bit % 8);
            emit(std::array::from_fn(|lane| {
                self.base + ((word >> (lane * self.width)) & self.mask) as i32
            }));
            i += 4;
        }
        i
    }

    fn at(&self, i: usize) -> i32 {
        let bit = i * self.width;
        let bytes = &self.src[bit / 8..];
        let word = if let Some(word) = bytes.first_chunk::<8>() {
            u64::from_le_bytes(*word)
        } else {
            let mut tail = [0; 8];
            tail[..bytes.len()].copy_from_slice(bytes);
            u64::from_le_bytes(tail)
        };
        self.base
            .wrapping_add(((word >> (bit % 8)) & self.mask) as i32)
    }
}

// Decode just the selected lanes of a dense packed column. The header,
// presence bitmap and complete payload extent are checked before indexing.
pub(in crate::engine) fn gather_i32(
    data: &[u8],
    n: usize,
    kind: &str,
    indices: &[usize],
    out: &mut Vec<i32>,
) -> bool {
    let Some(packed) = packed_i32(data, n, kind) else {
        return false;
    };
    out.clear();
    out.extend(indices.iter().map(|&i| packed.at(i)));
    true
}

#[cfg(feature = "influx-query")]
pub(in crate::engine) fn dense_packed(data: &[u8], n: usize, kind: &str) -> bool {
    packed_i32(data, n, kind).is_some()
}

fn packed_i32<'a>(data: &'a [u8], n: usize, kind: &str) -> Option<Packed<'a>> {
    if data[0] != numbers::PACKED {
        return None;
    }
    let size = match kind {
        "bigint" => 8,
        "integer" => 4,
        _ => return None,
    };
    let mut src = &data[1..];
    assert_eq!(take(&mut src, 1)[0] as usize, size);
    let valid = take(&mut src, n.div_ceil(8));
    if valid.iter().map(|b| b.count_ones() as usize).sum::<usize>() != n
        || (n % 8 != 0 && valid.last().unwrap() >> (n % 8) != 0)
    {
        return None;
    }
    let width = take(&mut src, 1)[0] as usize;
    if width > 32 {
        return None;
    }
    let bits = get(&mut src);
    let base = if size == 8 {
        bits as i64
    } else {
        bits as i32 as i64
    };
    let mask = (1u64 << width) - 1;
    if base < i32::MIN as i64 || base > i32::MAX as i64 - mask as i64 {
        return None;
    }
    let base = base as i32;
    assert_eq!(src.len(), (width * n).div_ceil(8));
    let used = width * n % 8;
    assert!(used == 0 || src.last().unwrap() >> used == 0);
    Some(Packed {
        src,
        n,
        base,
        width,
        mask,
    })
}

/// A validated dense, nonnegative packed frame needs no row scratch buffer.
pub(in crate::engine) fn packed_histogram(
    data: &[u8],
    n: usize,
    kind: &str,
    counts: &mut Vec<u64>,
) -> bool {
    let Some(packed) = histogram_lanes(data, n, kind, counts) else {
        return false;
    };
    if packed.width == 0 {
        counts[packed.base as usize] += n as u64;
    } else {
        let start = packed.unpack(|group| {
            for x in group {
                counts[x as usize] += 1;
            }
        });
        for i in start..n {
            counts[packed.at(i) as usize] += 1;
        }
    }
    true
}

fn histogram_lanes<'a>(
    data: &'a [u8],
    n: usize,
    kind: &str,
    counts: &mut Vec<u64>,
) -> Option<Packed<'a>> {
    let packed = packed_i32(data, n, kind)?;
    if packed.base < 0 || packed.base as u64 + packed.mask >= 65536 {
        return None;
    }
    let len = packed.base as usize + packed.mask as usize + 1;
    if counts.len() < len {
        counts.resize(len.next_power_of_two(), 0);
    }
    Some(packed)
}

/// Read just the packed lanes selected by the dictionary predicates.
/// Check the entire frame extent before indexing any selected lane.
pub(in crate::engine) fn selected_histogram(
    data: &[u8],
    keep: &[bool],
    kind: &str,
    counts: &mut Vec<u64>,
) -> bool {
    let Some(packed) = histogram_lanes(data, keep.len(), kind, counts) else {
        return false;
    };
    let (chunks, tail) = keep.as_chunks::<8>();
    for (group, hits) in chunks.iter().enumerate() {
        let mut word = u64::from_le_bytes(hits.map(u8::from));
        while word != 0 {
            let i = group * 8 + word.trailing_zeros() as usize / 8;
            counts[packed.at(i) as usize] += 1;
            word &= word - 1;
        }
    }
    for (i, &hit) in tail.iter().enumerate() {
        if hit {
            counts[packed.at(chunks.len() * 8 + i) as usize] += 1;
        }
    }
    true
}

// A short dictionary has exactly one byte per row. Check even unselected
// IDs so a sparse gather cannot silently accept an invalid code.
pub(in crate::engine) fn byte_dictionary(
    data: &[u8],
    n: usize,
) -> Option<(Vec<Option<&[u8]>>, &[u8])> {
    if data[0] != 0 {
        return None;
    }
    let mut src = &data[1..];
    let len = get(&mut src) as usize;
    if len > 127 {
        return None;
    }
    assert!(len <= n);
    let mut dict = Vec::with_capacity(len + 1);
    dict.push(None);
    for _ in 0..len {
        let size = get(&mut src) as usize;
        dict.push(Some(take(&mut src, size)));
    }
    if src.len() != n {
        return None;
    }
    // Reduce the entire vector before branching, including masked IDs.
    assert!(src.iter().copied().max().unwrap_or(0) as usize <= len);
    Some((dict, src))
}

/// Resolve only dictionary entries occurring in this frame, including ID 0
/// for NULL. Longer varints and runs stay on the general key visitor.
pub(in crate::engine) fn short_dictionary<'a>(
    data: &'a [u8],
    n: usize,
    mut key: impl FnMut(usize, Option<&[u8]>, u64) -> Result<(), String>,
) -> Result<Option<&'a [u8]>, String> {
    if data[0] != 0 {
        return Ok(None);
    }
    let mut src = &data[1..];
    let len = get(&mut src) as usize;
    if len > 127 {
        return Ok(None);
    }
    let mut keys = [None; 128];
    for entry in &mut keys[1..=len] {
        let bytes = get(&mut src) as usize;
        *entry = Some(take(&mut src, bytes));
    }
    if src.len() != n {
        return Ok(None);
    }
    let mut counts = [0u64; 128];
    for &id in src {
        counts[id as usize] += 1;
    }
    for (id, count) in counts.into_iter().enumerate() {
        if count != 0 {
            assert!(id <= len);
            key(id, keys[id], count)?;
        }
    }
    Ok(Some(src))
}

/// Decode straight into the accumulator's signed, widened representation.
/// Preserve unsigned 64-bit values and sign-extend narrow signed integers.
pub(in crate::engine) fn visit_integers(
    data: &[u8],
    n: usize,
    kind: &str,
    mut emit: impl FnMut(usize, Option<i128>),
) -> Result<(), String> {
    let (size, signed) = match kind {
        "smallint" => (2, true),
        "integer" => (4, true),
        "bigint" => (8, true),
        "uint32" => (4, false),
        "uint64" => (8, false),
        _ => return Err("503 invalid integer kind".into()),
    };
    if matches!(data[0], 4 | 9) && signed && matches!((data[0], size), (4, 4) | (9, 8)) {
        let mut cursor = ColumnCursor::new(data.to_vec(), n);
        for i in 0..n {
            emit(i, cursor.next_number().map(i128::from));
        }
        cursor.finished();
        return Ok(());
    }
    let widen = |bits: u64| {
        if signed {
            let shift = 64 - size * 8;
            ((bits << shift) as i64 >> shift) as i128
        } else {
            bits as i128
        }
    };
    if matches!(data[0], numbers::DELTA | numbers::PACKED) {
        assert_eq!(data[1] as usize, size);
        let mut i = 0;
        numbers::visit_bits(data, n, |x| {
            emit(i, x.map(widen));
            i += 1;
        });
        return Ok(());
    }
    visit_bytes(data, n, |i, v| {
        emit(
            i,
            v.map(|bytes| {
                let mut word = [0; 8];
                word[8 - size..].copy_from_slice(bytes);
                widen(u64::from_be_bytes(word))
            }),
        );
        Ok(())
    })
}

/// A positive constant stride permits exact row offsets at bucket boundaries.
pub(in crate::engine) fn regular(data: &[u8], n: usize) -> Option<(i64, i64)> {
    if data[0] != timestamps::REGULAR {
        return None;
    }
    let mut src = &data[1..];
    let first = i64::try_from(get(&mut src)).unwrap();
    let step = unzig(get(&mut src));
    assert!(src.is_empty());
    let last = first as i128 + step as i128 * (n - 1) as i128;
    assert!((0..=i64::MAX as i128).contains(&last));
    (step > 0).then_some((first, step))
}

pub(in crate::engine) fn times(data: &[u8], n: usize) -> Vec<i64> {
    if matches!(data[0], timestamps::REGULAR..=timestamps::EXCEPTIONS) {
        return timestamps::decode(data, n).collect();
    }
    if data[0] == 8 {
        let mut cursor = ColumnCursor::new(data.to_vec(), n);
        let out = (0..n).map(|_| cursor.next_number().unwrap()).collect();
        cursor.finished();
        return out;
    }
    let mut out = Vec::with_capacity(n);
    cells(data, n, |_, cell| {
        out.push(i64::from_be_bytes(cell.unwrap().try_into().unwrap()));
        Ok(())
    })
    .unwrap();
    out
}

// Input validation excludes non-finite floats. A NaN here represents SQL
// NULL only inside the scratch vector, never in the stored or returned data.
pub(in crate::engine) fn floats(data: &[u8], n: usize, out: &mut Vec<f64>) {
    fn number(src: &mut &[u8]) -> f64 {
        let v = f64::from_be_bytes(take(src, 8).try_into().unwrap());
        assert!(v.is_finite());
        v
    }
    out.clear();
    out.reserve(n);
    let tag = data[0];
    if tag == numbers::XOR {
        assert_eq!(data[1], 8);
        // Common dense gauges have no holes. Keep the XOR chain in
        // reversed bit order and decode directly into the reusable buffer.
        let mut src = &data[2..];
        let presence = take(&mut src, n.div_ceil(8));
        if presence[..n / 8].iter().all(|&b| b == u8::MAX)
            && (n % 8 == 0 || presence[n / 8] == (1u8 << (n % 8)) - 1)
        {
            let mut word = 0u64;
            out.resize(n, 0.);
            for dst in out.iter_mut() {
                word ^= get(&mut src);
                *dst = f64::from_bits(word.reverse_bits());
                assert!(dst.is_finite());
            }
            assert!(src.is_empty());
            return;
        }
        numbers::visit_bits(data, n, |x| {
            out.push(x.map_or(f64::NAN, |bits| {
                let v = f64::from_bits(bits);
                assert!(v.is_finite());
                v
            }))
        });
        return;
    }
    let mut src = &data[1..];
    if tag == PLAIN && src.len() == n * 9 {
        // Every length must be nine if this column contains no nulls.
        out.extend(src.as_chunks::<9>().0.iter().map(|row| {
            assert_eq!(row[0], 9);
            number(&mut &row[1..])
        }));
        return;
    }
    let mut dict = Vec::new();
    if matches!(tag, 0 | DICT_RUNS) {
        let len = get(&mut src) as usize;
        assert!(len <= n);
        dict.reserve(len + 1);
        dict.push(f64::NAN);
        for _ in 0..len {
            assert_eq!(get(&mut src), 8);
            dict.push(number(&mut src));
        }
    }
    if tag == 0 && dict.len() <= 128 {
        assert_eq!(src.len(), n);
        out.extend(src.iter().map(|&id| dict[id as usize]));
        return;
    }
    while out.len() < n {
        let run = if matches!(tag, RUNS | DICT_RUNS) {
            get(&mut src) as usize
        } else {
            1
        };
        assert!((1..=n - out.len()).contains(&run));
        let code = get(&mut src) as usize;
        let v = match tag {
            0 | DICT_RUNS => dict[code],
            PLAIN | RUNS if code == 0 => f64::NAN,
            PLAIN | RUNS if code == 9 => number(&mut src),
            _ => panic!("invalid float encoding"),
        };
        if run == 1 {
            out.push(v);
        } else {
            out.resize(out.len() + run, v);
        }
    }
    assert!(src.is_empty());
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dictionary_filter_intersects_previous_masks_and_checks_hidden_ids() {
        for n in [3, 15, 16, 17, 127, 128, 129, 8192] {
            let mut data = vec![0, 2, 1, b'a', 1, b'b'];
            let ids: Vec<_> = (0..n).map(|i| (i % 3) as u8).collect();
            data.extend_from_slice(&ids);
            for mask in 0..8 {
                let mut keep: Vec<_> = (0..n).map(|i| i % 5 != 0).collect();
                let expected: Vec<_> = keep
                    .iter()
                    .zip(&ids)
                    .map(|(&ok, &id)| ok && mask & (1 << id) != 0)
                    .collect();
                filter_bytes(&data, &mut keep, |cell| {
                    let id = match cell {
                        None => 0,
                        Some(b"a") => 1,
                        Some(b"b") => 2,
                        _ => unreachable!(),
                    };
                    mask & (1 << id) != 0
                })
                .unwrap();
                assert_eq!(keep, expected);
            }
        }
        let invalid = [0, 1, 1, b'a', 1, 2];
        assert!(std::panic::catch_unwind(|| byte_dictionary(&invalid, 2)).is_err());
    }

    #[test]
    fn dense_signed_projection_handles_all_packed_widths_and_tails() {
        let mut out = vec![];
        for width in 0..=32 {
            let mask = (1i64 << width) - 1;
            let values: Vec<_> = (0..259i64)
                .map(|i| i32::MIN as i64 + (i * 123456791 & mask))
                .chain([i32::MIN as i64, i32::MIN as i64 + mask])
                .collect();
            let bytes: Vec<_> = values.iter().map(|x| x.to_be_bytes()).collect();
            for (kind, offset) in [("bigint", 0), ("integer", 4)] {
                let cells: Vec<_> = bytes.iter().map(|v| Some(&v[offset..])).collect();
                numbers::candidates(&cells, kind, |frame| {
                    if frame[0] == numbers::PACKED {
                        assert_eq!(
                            packed_sum(&frame, values.len(), kind),
                            Some(values.iter().sum())
                        );
                        assert!(dense_i32(&frame, values.len(), kind, &mut out));
                        assert!(out.iter().map(|&x| i64::from(x)).eq(values.iter().copied()));
                    }
                });
            }
        }
    }

    #[test]
    fn packed_totals_match_scalar_for_every_tail_and_reject_nulls() {
        for width in 0..=16 {
            for n in 16..24 {
                let max = (1i64 << width) - 1;
                let values: Vec<_> = (0..n)
                    .map(|i| (if i % 2 == 0 { max } else { 0 }) - 900)
                    .collect();
                let bytes: Vec<_> = values.iter().map(|x| x.to_be_bytes()).collect();
                let mut cells: Vec<_> = bytes.iter().map(|v| Some(&v[..])).collect();
                for nullable in [false, true] {
                    if nullable {
                        cells[3] = None;
                    }
                    let mut checked = false;
                    numbers::candidates(&cells, "bigint", |frame| {
                        if frame[0] == numbers::PACKED {
                            let expected = (!nullable).then(|| values.iter().sum());
                            assert_eq!(packed_sum(&frame, n, "bigint"), expected);
                            checked = true;
                        }
                    });
                    assert!(checked);
                }
            }
        }
    }

    #[test]
    fn packed_histogram_matches_scalar_for_partial_groups() {
        for width in 0..=16 {
            let max = (1u32 << width) - 1;
            for n in 64..72 {
                let mut values: Vec<_> = (0..n).map(|i| (i * 3719) & max).collect();
                values[1] = max;
                let bytes: Vec<_> = values.iter().map(|x| x.to_be_bytes()).collect();
                let cells: Vec<_> = bytes.iter().map(|x| Some(&x[..])).collect();
                let mut checked = false;
                numbers::candidates(&cells, "integer", |data| {
                    if data[0] != numbers::PACKED {
                        return;
                    }
                    let mut counts = vec![1];
                    assert!(packed_histogram(&data, cells.len(), "integer", &mut counts));
                    let mut selected = vec![];
                    let keep: Vec<_> = (0..values.len()).map(|i| i % 5 == 2 || i > 65).collect();
                    assert!(selected_histogram(&data, &keep, "integer", &mut selected));
                    let mut filtered = vec![0; selected.len()];
                    for (&x, hit) in values.iter().zip(keep) {
                        filtered[x as usize] += u64::from(hit);
                    }
                    assert_eq!(selected, filtered);
                    let mut expected = vec![0; counts.len()];
                    expected[0] = 1;
                    for &x in &values {
                        expected[x as usize] += 1;
                    }
                    assert_eq!(counts, expected);
                    checked = true;
                });
                assert!(checked);
            }
        }
    }

    #[test]
    fn dense_dictionary_projection_rejects_null_and_wide_values() {
        let mut out = vec![];
        let a = (-5i64).to_be_bytes();
        let b = (9i64).to_be_bytes();
        let wide = i64::MAX.to_be_bytes();
        for last in [Some(&a[..]), None, Some(&wide[..])] {
            let cells = [Some(&a[..]), Some(&b[..]), last];
            let data = dictionaries(&cells).0;
            assert_eq!(dense_i32(&data, 3, "bigint", &mut out), last == cells[0]);
            if last == cells[0] {
                assert_eq!(out, [-5, 9, -5]);
            }
        }
    }

    fn samples() -> Vec<Row> {
        (0..259i64)
            .map(|i| {
                vec![
                    Some((i * 3).to_be_bytes().to_vec()),
                    (i % 9 != 0).then(|| ((i / 4) as f64 * -0.5).to_be_bytes().to_vec()),
                    Some(vec![1; 10]),
                ]
            })
            .collect()
    }
    fn check(data: &[u8], rows: &[Row]) {
        let mut seen = 0;
        visit_bytes(data, rows.len(), |i, v| {
            assert_eq!(i, seen);
            assert_eq!(v, rows[i][1].as_deref());
            seen += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, rows.len());
        let mut out = vec![];
        floats(data, rows.len(), &mut out);
        assert_eq!(out.len(), rows.len());
        for (r, x) in rows.iter().zip(out) {
            assert_eq!(r[1], (!x.is_nan()).then(|| x.to_be_bytes().to_vec()));
        }
    }

    #[test]
    fn all_adaptive_double_encodings() {
        let rows = samples();
        let cells: Vec<_> = rows.iter().map(|r| r[1].as_deref()).collect();
        let dict = encode(&rows, 1, "double precision");
        for data in [
            &dict,
            &dictionary_runs(&dict),
            &plain(&cells, false),
            &plain(&cells, true),
        ] {
            check(data, &rows);
        }
        numbers::candidates(&cells, "double precision", |data| check(&data, &rows));
    }

    #[test]
    fn dense_xor_preserves_signed_zero_and_partial_presence_bytes() {
        for n in [7, 8, 9, 8192] {
            let rows: Vec<Row> = (0..n)
                .map(|i| {
                    let x = [-0., 0., -1., f64::MAX, f64::MIN_POSITIVE, 1.25][i % 6];
                    vec![None, Some(x.to_be_bytes().to_vec())]
                })
                .collect();
            let cells: Vec<_> = rows.iter().map(|r| r[1].as_deref()).collect();
            numbers::candidates(&cells, "double precision", |data| check(&data, &rows));
        }
    }

    #[test]
    fn legacy_projection_verifies_selected_columns() {
        let rows = samples();
        let mut block = vec![];
        write_columns(
            &mut block,
            &rows,
            &[
                ("time".into(), "timestamp with time zone".into()),
                ("temp".into(), "double precision".into()),
                ("state".into(), "text".into()),
            ],
            1,
        );
        *block.last_mut().unwrap() ^= 1;
        let mut decoder = Decoder::new().unwrap();
        let mut seen = vec![];
        decoder
            .scan(Block::Segment(&block), 3, 3, |col, n, data| {
                assert_eq!(n, rows.len());
                seen.push(col);
                match col {
                    0 => assert_eq!(
                        times(data, n),
                        (0..n as i64).map(|i| i * 3).collect::<Vec<_>>()
                    ),
                    1 => check(data, &rows),
                    _ => unreachable!(),
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, [0, 1]);
        assert!(
            decoder
                .scan(Block::Segment(&block), 3, 7, |_, _, _| Ok(()))
                .unwrap_err()
                .starts_with("503")
        );
    }
}

/// Maintenance-only recompression. Keep each column's encoding and checksum,
/// so readers do exactly the same projection and decoding work as before.
pub(in crate::engine) struct Repacker {
    decoder: Decoder,
    encoder: zstd::bulk::Compressor<'static>,
    output: Vec<u8>,
}
impl Repacker {
    pub(in crate::engine) fn new() -> std::io::Result<Self> {
        Ok(Self {
            decoder: Decoder::new()?,
            encoder: zstd::bulk::Compressor::new(6)?,
            output: vec![],
        })
    }

    pub(in crate::engine) fn repack(&mut self, data: &[u8]) -> Result<&[u8], String> {
        let header = data.get(..12).ok_or("503 short block")?;
        let width = u32::from_be_bytes(header[8..].try_into().unwrap()) as usize;
        if !(1..=64).contains(&width) {
            return Err("503 invalid block width".into());
        }
        let out = &mut self.output;
        out.clear();
        out.extend_from_slice(header);
        self.decoder.scan_frames(
            Block::VerifiedContainer(data),
            width,
            u64::MAX,
            |_, _, raw, digest, frame| {
                let candidate = self
                    .encoder
                    .compress(raw)
                    .map_err(|e| format!("503 recompression: {e}"))?;
                let best = if candidate.len() < frame.len() {
                    &candidate[..]
                } else {
                    frame
                };
                out.extend_from_slice(&u32b(raw.len()));
                out.extend_from_slice(&u32b(best.len()));
                out.extend_from_slice(digest);
                out.extend_from_slice(best);
                Ok(())
            },
        )?;
        Ok(out)
    }
}

#[cfg(test)]
mod repack_tests {
    use super::*;

    #[test]
    fn repacking_preserves_encoded_cells_and_column_checksums() {
        let schema = vec![
            ("time".into(), "timestamp with time zone".into()),
            ("label".into(), "text".into()),
            ("value".into(), "double precision".into()),
        ];
        let rows: Vec<Row> = (0..8192i64)
            .map(|i| {
                vec![
                    Some((i * 200000).to_be_bytes().to_vec()),
                    (i % 7 != 0).then(|| format!("tag-{}", i % 1000).into_bytes()),
                    Some(((i * 37 % 10001) as f64 / 100.0).to_be_bytes().to_vec()),
                ]
            })
            .collect();
        let mut block = vec![];
        write_block(&mut block, &rows, &schema, 3, true);
        let mut pack = Repacker::new().unwrap();
        let packed = pack.repack(&block).unwrap();
        assert!(packed.len() <= block.len());
        let columns = |bytes: &[u8]| {
            let mut columns = vec![];
            Decoder::new()
                .unwrap()
                .scan(
                    Block::Segment(bytes),
                    schema.len(),
                    u64::MAX,
                    |_, n, data| {
                        columns.push((n, data.to_vec()));
                        Ok(())
                    },
                )
                .unwrap();
            columns
        };
        assert_eq!(columns(packed), columns(&block));
        assert!(pack.repack(&block[..block.len() - 1]).is_err());
    }
}

impl Decoder {
    pub(in crate::engine) fn streaming() -> std::io::Result<Self> {
        Ok(Self {
            cache: false,
            ..Self::new()?
        })
    }
}
impl Block<'_> {
    // A fully covered, single-bucket frame only needs the row count.
    // Decoder::scan still validates the column layout before returning.
    pub(in crate::engine) fn row_count(self) -> Result<usize, String> {
        let (Self::VerifiedContainer(data) | Self::VerifiedHeaders(data) | Self::Segment(data)) =
            self;
        data.get(4..8)
            .map(|v| u32::from_be_bytes(v.try_into().unwrap()) as usize)
            .filter(|n| (1..=8192).contains(n))
            .ok_or_else(|| "503 invalid dataset block".into())
    }
}
pub(in crate::engine) fn visit_cells(
    data: &[u8],
    n: usize,
    mut emit: impl FnMut(usize, Option<&[u8]>) -> Result<(), String>,
) -> Result<(), String> {
    if matches!(data[0], numbers::PACKED..=numbers::XOR) {
        let size = data[1] as usize;
        let mut i = 0;
        let mut result = Ok(());
        numbers::visit_bits(data, n, |bits| {
            if result.is_ok() {
                let bytes = bits.map(u64::to_be_bytes);
                result = emit(i, bytes.as_ref().map(|b| &b[8 - size..]));
            }
            i += 1;
        });
        return result;
    }
    if matches!(data[0], 4 | 8 | 9) {
        let start = if data[0] == 4 { 4 } else { 0 };
        let mut result = Ok(());
        crate::engine::codec::projection::visit_numbers(data, n, |i, value| {
            if result.is_ok() {
                let bytes = value.map(i64::to_be_bytes);
                result = emit(i, bytes.as_ref().map(|b| &b[start..]));
            }
        });
        return result;
    }
    visit_bytes(data, n, emit)
}
pub(in crate::engine) fn visit_text_values(
    data: &[u8],
    n: usize,
    mut visit: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), String> {
    if matches!(data[0], 0 | DICT_RUNS) {
        let mut src = &data[1..];
        let count = get(&mut src) as usize;
        assert!(count <= n);
        for _ in 0..count {
            let len = get(&mut src) as usize;
            visit(take(&mut src, len))?;
        }
        return Ok(());
    }
    // Non-dictionary codes are the starting row of each run.
    visit_keys(data, n, |_, _, value| {
        if let Some(bytes) = value {
            visit(bytes)?;
        }
        Ok(())
    })
}

/// Return all distinct values, or an empty vector for unknown. Only
/// small dictionaries justify retaining a summary. For plain and RLE
/// encodings, give up as soon as the budget is exceeded.
pub(in crate::engine) fn small_value_set<'a>(data: &'a [u8], n: usize) -> Vec<Option<&'a [u8]>> {
    let mut values = Vec::new();
    let mut bytes = 0;
    let mut add = |value: Option<&'a [u8]>| {
        if values.contains(&value) {
            return true;
        }
        bytes += value.map_or(0, <[u8]>::len);
        if values.len() >= 4 || bytes > 96 {
            return false;
        }
        values.push(value);
        true
    };
    let mut src = &data[1..];
    match data[0] {
        0 | DICT_RUNS => {
            let count = get(&mut src) as usize;
            if count > 4 {
                return vec![];
            }
            for _ in 0..count {
                let len = get(&mut src) as usize;
                if !add(Some(take(&mut src, len))) {
                    return vec![];
                }
            }
            // Codes fit in one byte. Zero denotes NULL. A nonzero
            // varint run length never contains a zero byte.
            if data[0] == 0 && src.len() != n {
                return vec![];
            }
            if src.contains(&0) && !add(None) {
                return vec![];
            }
        }
        RUNS | PLAIN => {
            let mut left = n;
            while left != 0 {
                let run = if data[0] == RUNS {
                    get(&mut src) as usize
                } else {
                    1
                };
                assert!((1..=left).contains(&run));
                left -= run;
                let len = get(&mut src) as usize;
                if !add((len != 0).then(|| take(&mut src, len - 1))) {
                    return vec![];
                }
            }
            assert!(src.is_empty());
        }
        _ => return vec![],
    }
    values
}
