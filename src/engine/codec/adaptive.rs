//! Generic datasets only. Compare complete zstd frames, including dictionary
//! overhead and run counts. BTC4 keeps BTC3's per-column length and checksum.
use super::*;
mod numbers;
pub(in crate::engine) mod project;
mod timestamps;

const PLAIN: u8 = 1;
const RUNS: u8 = 2;
const DICT_RUNS: u8 = 3;

fn plain(rows: &[Row], col: usize, rle: bool) -> Vec<u8> {
    let mut out = vec![if rle { RUNS } else { PLAIN }];
    let mut i = 0;
    while i < rows.len() {
        let value = &rows[i][col];
        i += 1;
        if rle {
            let start = i - 1;
            while i < rows.len() && &rows[i][col] == value {
                i += 1;
            }
            put((i - start) as u64, &mut out);
        }
        match value {
            None => put(0, &mut out),
            Some(bytes) => {
                put(bytes.len() as u64 + 1, &mut out);
                out.extend(bytes);
            }
        }
    }
    out
}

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

fn best(rows: &[Row], col: usize, kind: &str, level: i32) -> (Vec<u8>, Vec<u8>) {
    choose(rows, col, kind, level, false)
}

fn choose(rows: &[Row], col: usize, kind: &str, level: i32, container: bool) -> (Vec<u8>, Vec<u8>) {
    let initial = encode(rows, col, kind);
    let numeric = initial[0] != 0;
    let mut compressed = zstd::encode_all(initial.as_slice(), level).unwrap();
    let dict = numeric.then(|| encode(rows, col, "text"));
    let runs = dictionary_runs(dict.as_deref().unwrap_or(&initial));
    let mut winner = initial;
    let mut consider = |data: Vec<u8>| {
        let z = zstd::encode_all(data.as_slice(), level).unwrap();
        if z.len() < compressed.len() {
            winner = data;
            compressed = z;
        }
    };
    if let Some(data) = dict {
        consider(data);
    }
    consider(plain(rows, col, false));
    consider(plain(rows, col, true));
    consider(runs);
    if container && col == 0 && kind == "timestamp with time zone" {
        timestamps::candidates(rows, col, consider);
    } else if container {
        numbers::candidates(rows, col, kind, consider);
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
    assert!(!rows.is_empty() && rows.len() <= 8192);
    f.write_all(b"BTC4").unwrap();
    f.write_all(&u32b(rows.len())).unwrap();
    f.write_all(&u32b(columns.len())).unwrap();
    for (i, (_, kind)) in columns.iter().enumerate() {
        let (b, z) = if container {
            choose(rows, i, kind, level, true)
        } else {
            best(rows, i, kind, level)
        };
        f.write_all(&u32b(b.len())).unwrap();
        f.write_all(&u32b(z.len())).unwrap();
        f.write_all(&Sha256::digest(&b)).unwrap();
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
pub(super) fn read(f: &mut impl Read, consume: &mut impl FnMut(Row)) {
    let mut h = [0; 4];
    f.read_exact(&mut h).unwrap();
    let n = u32::from_be_bytes(h) as usize;
    f.read_exact(&mut h).unwrap();
    let width = u32::from_be_bytes(h) as usize;
    assert!((1..=8192).contains(&n) && (1..=64).contains(&width));
    let mut columns: Vec<_> = (0..width).map(|_| Cursor::new(read_column(f), n)).collect();
    for _ in 0..n {
        crate::engine::memory::row();
        consume(columns.iter_mut().map(Cursor::next).collect());
    }
    for c in columns {
        c.finished();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
                let dict = encode(&rows, col, "text");
                let candidates = [
                    encode(&rows, col, kind),
                    plain(&rows, col, false),
                    plain(&rows, col, true),
                    dictionary_runs(&dict),
                    dict,
                ];
                let (data, frame) = best(&rows, col, kind, 3);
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
