//! Generic datasets only. Compare complete zstd frames, including dictionary
//! overhead and run counts. BTC4 keeps BTC3's per-column length and checksum.
use super::*;
mod dense;
mod numbers;
pub(in crate::engine) mod project;
mod timestamps;

const PLAIN: u8 = 1;
const RUNS: u8 = 2;
const DICT_RUNS: u8 = 3;

fn plain(rows: &[Option<&[u8]>], rle: bool) -> Vec<u8> {
    let mut out = vec![if rle { RUNS } else { PLAIN }];
    let mut i = 0;
    while i < rows.len() {
        let value = &rows[i];
        i += 1;
        if rle {
            let start = i - 1;
            while i < rows.len() && &rows[i] == value {
                i += 1;
            }
            put((i - start) as u64, &mut out);
        }
        match value {
            None => put(0, &mut out),
            Some(bytes) => {
                put(bytes.len() as u64 + 1, &mut out);
                out.extend_from_slice(bytes);
            }
        }
    }
    out
}

// Wire numbers are big-endian. Hashing them as little-endian leaves the
// low bucket bits identical for nearby timestamps and small integers.
// A final fold also spreads timestamps aligned to whole seconds.
#[derive(PartialEq, Eq)]
struct Key<'a>(&'a [u8]);
impl std::hash::Hash for Key<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let n = match self.0.len() {
            4 => u32::from_be_bytes(self.0.try_into().unwrap()) as u64,
            8 => u64::from_be_bytes(self.0.try_into().unwrap()),
            _ => return self.0.hash(state),
        };
        let mixed = n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        state.write_u64(mixed ^ (mixed >> 32));
    }
}

// Assign first-seen IDs once per run. Both dictionary formats share the
// same prefix. Build their references directly instead of decoding them.
fn dictionaries(rows: &[Option<&[u8]>]) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let mut ids = HashMap::<Key<'_>, u64, super::FxBuild>::default();
    let mut entries = Vec::new();
    let mut references = Vec::with_capacity(rows.len());
    let mut runs = Vec::new();
    let mut values = vec![RUNS];
    let mut i = 0;
    while i < rows.len() {
        let start = i;
        let value = rows[i];
        i += 1;
        while i < rows.len() && rows[i] == value {
            i += 1;
        }
        let count = i - start;
        put(count as u64, &mut values);
        let id = if let Some(bytes) = value {
            put(bytes.len() as u64 + 1, &mut values);
            values.extend_from_slice(bytes);
            let next = ids.len() as u64 + 1;
            *ids.entry(Key(bytes)).or_insert_with(|| {
                put(bytes.len() as u64, &mut entries);
                entries.extend_from_slice(bytes);
                next
            })
        } else {
            values.push(0);
            0
        };
        put(count as u64, &mut runs);
        put(id, &mut runs);
        if id < 128 {
            references.resize(references.len() + count, id as u8);
        } else {
            for _ in 0..count {
                put(id, &mut references);
            }
        }
    }
    let frame = |tag, tail: &[u8]| {
        let mut data = Vec::with_capacity(3 + entries.len() + tail.len());
        data.push(tag);
        put(ids.len() as u64, &mut data);
        data.extend_from_slice(&entries);
        data.extend_from_slice(tail);
        data
    };
    (frame(0, &references), frame(DICT_RUNS, &runs), values)
}

#[cfg(test)]
fn dictionary_runs(dict: &[u8]) -> Vec<u8> {
    let mut src = &dict[1..];
    for _ in 0..get(&mut src) {
        let size = get(&mut src) as usize;
        take(&mut src, size);
    }
    let mut out = dict[..dict.len() - src.len()].to_vec();
    out[0] = DICT_RUNS;
    let mut last = None;
    let mut count = 0;
    while !src.is_empty() {
        let id = get(&mut src);
        if last != Some(id) {
            if let Some(prev) = last {
                put(count, &mut out);
                put(prev, &mut out);
            }
            count = 0;
            last = Some(id);
        }
        count += 1;
    }
    if let Some(prev) = last {
        put(count, &mut out);
        put(prev, &mut out);
    }
    out
}

fn choose(
    rows: &[Option<&[u8]>],
    col: usize,
    kind: &str,
    level: i32,
    container: bool,
) -> (Vec<u8>, Vec<u8>) {
    choose_frame(rows, col, kind, container, |data| {
        zstd::encode_all(data, level).unwrap()
    })
}

fn choose_frame(
    rows: &[Option<&[u8]>],
    col: usize,
    kind: &str,
    container: bool,
    mut compress: impl FnMut(&[u8]) -> Vec<u8>,
) -> (Vec<u8>, Vec<u8>) {
    let (dictionary, runs, values) = dictionaries(rows);
    let (initial, dict) = if matches!(kind, "integer" | "bigint" | "timestamp with time zone") {
        (encode_cells(rows.iter().copied(), kind), Some(dictionary))
    } else {
        (dictionary, None)
    };
    let mut compressed = compress(&initial);
    let mut winner = initial;
    let mut consider = |data: Vec<u8>| {
        let z = compress(&data);
        if z.len() < compressed.len() {
            winner = data;
            compressed = z;
        }
    };
    if let Some(data) = dict {
        consider(data);
    }
    consider(plain(rows, false));
    consider(values);
    consider(runs);
    if container && col == 0 && kind == "timestamp with time zone" {
        timestamps::candidates(rows, consider);
    } else if container {
        numbers::candidates(rows, kind, consider);
    }
    (winner, compressed)
}

pub(in crate::engine) fn write(
    f: &mut impl Write,
    rows: &[Row],
    columns: &[(String, String)],
    level: i32,
) {
    write_block(f, rows, columns, level, false);
}

pub(in crate::engine) fn write_block(
    f: &mut impl Write,
    rows: &[Row],
    columns: &[(String, String)],
    level: i32,
    container: bool,
) {
    write_projected(f, rows.len(), columns, level, container, |i, cells| {
        cells.extend(rows.iter().map(|row| row[i].as_deref()));
        None
    });
}

/// Borrow one column at a time. Projectors may return a contiguous
/// non-null bigint column instead of filling the per-row references.
pub(in crate::engine) fn write_projected<'a>(
    f: &mut impl Write,
    count: usize,
    columns: &[(String, String)],
    level: i32,
    container: bool,
    project: impl FnMut(usize, &mut Vec<Option<&'a [u8]>>) -> Option<&'a [[u8; 8]]>,
) {
    encode_projected_block(f, count, columns, level, container, false, project)
}

pub(in crate::engine) fn write_accumulated(
    f: &mut impl Write,
    rows: &[Row],
    columns: &[(String, String)],
) {
    encode_projected_block(f, rows.len(), columns, 3, true, true, |i, cells| {
        cells.extend(rows.iter().map(|row| row[i].as_deref()));
        None
    });
}

fn encode_projected_block<'a>(
    f: &mut impl Write,
    count: usize,
    columns: &[(String, String)],
    level: i32,
    container: bool,
    accumulated: bool,
    mut project: impl FnMut(usize, &mut Vec<Option<&'a [u8]>>) -> Option<&'a [[u8; 8]]>,
) {
    assert!((1..=8192).contains(&count));
    f.write_all(b"BTC4").unwrap();
    f.write_all(&u32b(count)).unwrap();
    f.write_all(&u32b(columns.len())).unwrap();
    // Amortize the zstd context over all dense columns in this block.
    let mut compressor = None;
    let mut tags = None;
    let mut cells = Vec::with_capacity(count);
    for (i, (_, kind)) in columns.iter().enumerate() {
        cells.clear();
        let dense = if let Some(words) = project(i, &mut cells) {
            assert_eq!(words.len(), count);
            assert_eq!(kind, "bigint");
            let frame = if container && count >= 512 {
                dense::bigint(words.iter().copied().map(i64::from_be_bytes))
            } else {
                None
            };
            // Only wide ranges and short blocks need general candidates.
            if frame.is_none() {
                cells.extend(words.iter().map(|word| Some(word.as_slice())));
            }
            frame
        } else {
            assert_eq!(cells.len(), count);
            // Compress accumulated binary states once, avoiding multiple
            // dictionary and run trials on the flush path.
            if accumulated && kind == "binary" && count >= 512 {
                Some(plain(&cells, false))
            } else {
                dense::encode(&cells, kind, container)
            }
        };
        let (b, z) = if let Some(b) = dense {
            // For short dictionaries the hot input is a byte per ID.
            // Level 1 both packs these streams more tightly and avoids
            // expensive match searches. Leave other column settings alone.
            let codec = if level == 3 && kind == "text" && b[0] == 0 && b[1] < 128 {
                tags.get_or_insert_with(|| zstd::bulk::Compressor::new(1).unwrap())
            } else {
                compressor.get_or_insert_with(|| zstd::bulk::Compressor::new(level).unwrap())
            };
            let frame = codec.compress(&b).unwrap();
            (b, frame)
        } else if container && count < 512 {
            // Fragmented direct writes and their rollups can have very few
            // rows. Reuse one compressor for all candidate transforms and
            // columns in this block, still choosing by actual frame length.
            let codec =
                compressor.get_or_insert_with(|| zstd::bulk::Compressor::new(level).unwrap());
            choose_frame(&cells, i, kind, true, |data| codec.compress(data).unwrap())
        } else {
            choose(&cells, i, kind, level, container)
        };
        f.write_all(&u32b(b.len())).unwrap();
        f.write_all(&u32b(z.len())).unwrap();
        f.write_all(&frame_digest(&b)).unwrap();
        f.write_all(&z).unwrap();
    }
}

enum Cursor {
    Original(ColumnCursor),
    Ticks(std::vec::IntoIter<i64>),
    Numbers(std::vec::IntoIter<Option<Vec<u8>>>),
    Bytes {
        data: Vec<u8>,
        pos: usize,
        remaining: usize,
        current: Option<Vec<u8>>,
    },
}
impl Cursor {
    fn new(mut data: Vec<u8>, n: usize) -> Self {
        match data[0] {
            numbers::PACKED..=numbers::XOR => Self::Numbers(numbers::decode(&data, n)),
            timestamps::REGULAR..=timestamps::EXCEPTIONS => {
                Self::Ticks(timestamps::decode(&data, n))
            }
            PLAIN | RUNS => Self::Bytes {
                data,
                pos: 1,
                remaining: 0,
                current: None,
            },
            DICT_RUNS => {
                // Only expand integer IDs, never the values they refer to.
                let mut src = &data[1..];
                let size = get(&mut src) as usize;
                assert!(size <= n);
                for _ in 0..size {
                    let len = get(&mut src) as usize;
                    take(&mut src, len);
                }
                let mut ids = Vec::with_capacity(n);
                let mut left = n;
                let prefix = data.len() - src.len();
                while !src.is_empty() {
                    let count = get(&mut src) as usize;
                    let id = get(&mut src);
                    assert!(count > 0 && count <= left && id <= size as u64);
                    for _ in 0..count {
                        put(id, &mut ids);
                    }
                    left -= count;
                }
                assert_eq!(left, 0);
                data.truncate(prefix);
                data[0] = 0;
                data.extend(ids);
                Self::Original(ColumnCursor::new(data, n))
            }
            _ => Self::Original(ColumnCursor::new(data, n)),
        }
    }
    fn next(&mut self) -> Option<Vec<u8>> {
        match self {
            Self::Numbers(nums) => nums.next().unwrap(),
            Self::Ticks(t) => Some(t.next().unwrap().to_be_bytes().to_vec()),
            Self::Original(c) => c.next(),
            Self::Bytes {
                data,
                pos,
                remaining,
                current,
            } => {
                if *remaining == 0 {
                    let mut b = &data[*pos..];
                    *remaining = if data[0] == RUNS {
                        get(&mut b) as usize
                    } else {
                        1
                    };
                    assert!((1..=8192).contains(remaining));
                    let size = get(&mut b) as usize;
                    *current = (size > 0).then(|| take(&mut b, size - 1).to_vec());
                    *pos = data.len() - b.len();
                }
                *remaining -= 1;
                if *remaining == 0 {
                    current.take()
                } else {
                    current.clone()
                }
            }
        }
    }
    fn skip(&mut self) {
        match self {
            Self::Original(c) => c.skip_cell(),
            Self::Ticks(t) => { t.next().unwrap(); }
            Self::Bytes { remaining, .. } if *remaining > 0 => *remaining -= 1,
            // At a run boundary retain the decoded value for future hits.
            _ => { self.next(); }
        }
    }
    fn finished(&self) {
        match self {
            Self::Numbers(nums) => assert_eq!(nums.len(), 0),
            Self::Ticks(t) => assert_eq!(t.len(), 0),
            Self::Original(c) => c.finished(),
            Self::Bytes {
                data,
                pos,
                remaining,
                ..
            } => {
                assert_eq!(*pos, data.len());
                assert_eq!(*remaining, 0);
            }
        }
    }
}
pub(super) fn read(f: &mut impl Read, decoder: &mut FrameDecoder, consume: &mut impl FnMut(Row)) {
    read_selected(f, decoder, &mut ||true, consume)
}
pub(super) fn read_selected(f:&mut impl Read, decoder:&mut FrameDecoder, keep:&mut impl FnMut()->bool, consume:&mut impl FnMut(Row)) {
    let mut h = [0; 4];
    f.read_exact(&mut h).unwrap();
    let n = u32::from_be_bytes(h) as usize;
    f.read_exact(&mut h).unwrap();
    let width = u32::from_be_bytes(h) as usize;
    assert!((1..=8192).contains(&n) && (1..=64).contains(&width));
    let mut columns: Vec<_> = (0..width)
        .map(|_| Cursor::new(read_column(f, decoder), n))
        .collect();
    for _ in 0..n {
        crate::engine::memory::row();
        if keep() {
            consume(columns.iter_mut().map(Cursor::next).collect());
        } else {
            columns.iter_mut().for_each(Cursor::skip);
        }
    }
    for c in columns {
        c.finished();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn small_container_candidates_preserve_nulls_bits_and_frame_boundaries() {
        let schema = crate::engine::columns(&[
            ("time", "timestamp with time zone"),
            ("tag", "text"),
            ("value", "double precision"),
            ("count", "bigint"),
            ("state", "binary"),
        ]);
        let mut decoder = None;
        for n in [1, 2, 64, 255, 511, 512] {
            let rows: Vec<Row> = (0..n)
                .map(|i| {
                    let ts = (i as i64 * 10) % 103;
                    let x = if i % 2 == 0 { -0.0f64 } else { 1.25 };
                    vec![
                        Some(ts.to_be_bytes().to_vec()),
                        match i % 3 {
                            0 => None,
                            1 => Some(vec![]),
                            _ => Some(b"port".to_vec()),
                        },
                        (i % 5 != 1).then(|| x.to_be_bytes().to_vec()),
                        Some((i64::MAX - ts).to_be_bytes().to_vec()),
                        Some(vec![i as u8; i % 11]),
                    ]
                })
                .collect();
            let mut data = Vec::new();
            write_block(&mut data, &rows, &schema, 3, true);
            assert_eq!(&data[..4], b"BTC4");
            let mut input = &data[4..];
            let mut actual = vec![];
            read(&mut input, &mut decoder, &mut |row| actual.push(row));
            assert_eq!(rows, actual);
            assert!(input.is_empty());
            data.clear();
            write_accumulated(&mut data, &rows, &schema);
            let mut input = &data[4..];
            actual.clear();
            read(&mut input, &mut decoder, &mut |row| actual.push(row));
            assert_eq!(rows, actual);
            assert!(input.is_empty());
        }
    }

    #[test]
    fn fused_candidates_match_independent_encoders_byte_for_byte() {
        for run in [1, 2, 127, 128, 8192] {
            let data: Vec<_> = (0..8192u64)
                .map(|i| {
                    let k = (i / run) % 521;
                    match k % 7 {
                        0 => None,
                        1 => Some(Vec::new()),
                        2 => Some((k as u32).to_be_bytes().to_vec()),
                        3 => Some((k * 1_000_000).to_be_bytes().to_vec()),
                        4 => Some(k.to_be_bytes().to_vec()),
                        5 => Some(vec![k as u8; 128]),
                        _ => Some(vec![0]),
                    }
                })
                .collect();
            let cells: Vec<_> = data.iter().map(Option::as_deref).collect();
            let expected = encode_cells(cells.iter().copied(), "text");
            let (dict, ids, values) = dictionaries(&cells);
            assert_eq!(dict, expected);
            assert_eq!(ids, dictionary_runs(&expected));
            assert_eq!(values, plain(&cells, true));
        }
    }

    #[test]
    fn all_forms_round_trip_and_choose_smallest_compressed_payload() {
        for run in [1, 11, 257, 8192] {
            let rows: Vec<Row> = (0..8192)
                .map(|i| {
                    let key = (i / run) % 259;
                    vec![
                        match key {
                            0 => None,
                            1 => Some(vec![]),
                            _ => Some(format!("state-{key:05}").into_bytes()),
                        },
                        Some((i as i64 - 100).to_be_bytes().to_vec()),
                    ]
                })
                .collect();
            for (col, kind) in [(0, "text"), (1, "bigint"), (1, "timestamp with time zone")] {
                let cells: Vec<_> = rows.iter().map(|r| r[col].as_deref()).collect();
                let dict = encode(&rows, col, "text");
                let candidates = [
                    encode(&rows, col, kind),
                    plain(&cells, false),
                    plain(&cells, true),
                    dictionary_runs(&dict),
                    dict,
                ];
                let (data, frame) = choose(&cells, col, kind, 3, false);
                assert_eq!(zstd::decode_all(frame.as_slice()).unwrap(), data);
                assert!(candidates.contains(&data));
                for bytes in candidates {
                    assert!(frame.len() <= zstd::encode_all(bytes.as_slice(), 3).unwrap().len());
                    let mut cursor = Cursor::new(bytes, rows.len());
                    for row in &rows {
                        assert_eq!(cursor.next(), row[col]);
                    }
                    cursor.finished();
                }
            }
        }
    }

    #[test]
    fn reject_invalid_run_lengths() {
        for bytes in [
            vec![RUNS, 0, 0],
            vec![RUNS, 2, 0],
            vec![DICT_RUNS, 0, 2, 0],
            vec![DICT_RUNS, 0, 0, 0],
        ] {
            assert!(
                std::panic::catch_unwind(|| {
                    let mut c = Cursor::new(bytes, 1);
                    c.next();
                    c.finished();
                })
                .is_err()
            );
        }
    }
}

#[cfg(test)]
mod study;

// Synthesize a single null run per missing column without decoding any existing frame.
pub(in crate::engine) fn pad_nulls(
    block: &mut Vec<u8>,
    width: u32,
    target: u32,
) -> Result<(), String> {
    let n = project::verified_rows(block)?;
    // Most scans see many full blocks of the same size. Cache only the
    // last short encoded run, independently of column type or dataset.
    thread_local! {
        static NULL_RUN: std::cell::RefCell<(usize,Vec<u8>)> = const { std::cell::RefCell::new((0,Vec::new())) };
    }
    NULL_RUN.with_borrow_mut(|(count, encoded)| -> Result<(), String> {
        if *count != n {
            let mut raw = vec![RUNS];
            put(n as u64, &mut raw);
            put(0, &mut raw);
            let frame = zstd::bulk::compress(&raw, 1).map_err(|_| "503 null frame")?;
            encoded.clear();
            encoded.extend(u32b(raw.len()));
            encoded.extend(u32b(frame.len()));
            encoded.extend_from_slice(&Sha256::digest(&raw));
            encoded.extend_from_slice(&frame);
            *count = n;
        }
        for _ in width..target {
            block.extend_from_slice(encoded);
        }
        Ok(())
    })?;
    block[8..12].copy_from_slice(&target.to_be_bytes());
    Ok(())
}
