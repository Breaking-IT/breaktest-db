//! v3: timestamp deltas, numeric frame-of-reference, dictionary byte columns; zstd 1/3.
use super::*;
pub(super) mod cache;
pub(super) mod jvm;
pub(super) mod adaptive;
mod requests;

#[test]
fn frame_digest_matches_existing_files() {
    for size in [0, 1, 55, 56, 63, 64, 65, 8192, 65537] {
        let data: Vec<_> = (0..size).map(|i| i as u8).collect();
        assert_eq!(frame_digest(&data)[..], Sha256::digest(&data)[..]);
    }
}

/// Virtual CPUs may expose AVX but lack SHA instructions. Use ring's
/// runtime dispatch there, preserving the exact SHA-256 bytes on disk.
pub(super) fn frame_digest(bytes: &[u8]) -> [u8; 32] {
    #[cfg(target_arch = "x86_64")]
    if !std::is_x86_feature_detected!("sha") {
        return ring::digest::digest(&ring::digest::SHA256, bytes)
            .as_ref()
            .try_into()
            .unwrap();
    }
    Sha256::digest(bytes).into()
}

// Same frame of reference as tag 4. Every integer is present so there
// are no presence flags. Only native request payloads with compact columns emit it.
const DENSE_I32: u8 = 0x84;
pub(super) const MAX_ROWS: usize = 1_000_000;
#[inline]
fn put(mut x: u64, b: &mut Vec<u8>) {
    if x < 128 {
        b.push(x as u8);
        return;
    }
    while x >= 128 {
        b.push((x as u8) | 128);
        x >>= 7;
    }
    b.push(x as u8);
}
#[inline]
fn get(b: &mut &[u8]) -> u64 {
    let first = take(b, 1)[0];
    if first < 128 {
        return first as u64;
    }
    get_rest(b, first)
}
#[cold]
#[inline(never)]
fn get_rest(b: &mut &[u8], first: u8) -> u64 {
    let mut x = (first & 127) as u64;
    for shift in (7..=63).step_by(7) {
        let v = take(b, 1)[0];
        assert!(shift < 63 || v <= 1);
        x |= ((v & 127) as u64) << shift;
        if v < 128 {
            return x;
        }
    }
    panic!("varint overflow")
}
/// Skip one varint without assembling its value (still validates bounds/overflow).
#[inline]
fn skip_varint(b: &mut &[u8]) {
    let first = take(b, 1)[0];
    if first < 128 {
        return;
    }
    let _ = get_rest(b, first);
}
fn zig(x: i64) -> u64 {
    ((x << 1) ^ (x >> 63)) as u64
}
fn unzig(x: u64) -> i64 {
    ((x >> 1) as i64) ^ (-((x & 1) as i64))
}
fn encode(rows: &[Row], col: usize, kind: &str) -> Vec<u8> {
    encode_cells(rows.iter().map(|r| r[col].as_deref()), kind)
}

fn encode_cells<'a>(
    values: impl Iterator<Item = Option<&'a [u8]>> + Clone,
    kind: &str,
) -> Vec<u8> {
    let numeric = matches!(kind, "integer" | "bigint" | "timestamp with time zone");
    let delta = kind == "timestamp with time zone";
    let mut b = vec![if numeric {
        if kind == "integer" {
            4
        } else if delta {
            8
        } else {
            9
        }
    } else {
        0
    }];
    if numeric {
        let base = values.clone()
            .filter_map(|r| {
                r.map(|v| {
                    if kind == "integer" {
                        i32v(v) as i64
                    } else {
                        i64v(v)
                    }
                })
            })
            .min()
            .unwrap_or(0);
        if !delta {
            b.extend(base.to_be_bytes());
        }
        let mut previous = 0i64;
        for r in values {
            match r {
                None => b.push(0),
                Some(v) => {
                    b.push(1);
                    let x = if kind == "integer" {
                        i32v(v) as i64
                    } else {
                        i64v(v)
                    };
                    put(
                        if delta {
                            zig(x.wrapping_sub(previous))
                        } else {
                            (x as i128 - base as i128) as u64
                        },
                        &mut b,
                    );
                    previous = x;
                }
            }
        }
    } else {
        let mut ids = HashMap::<&[u8], u64, super::FxBuild>::default();
        let mut dict = Vec::new();
        // Keep first-seen IDs and encode each reference during the single lookup.
        let mut references = Vec::with_capacity(values.size_hint().0);
        for value in values {
            let id = value.map_or(0, |v| {
                *ids.entry(v).or_insert_with(|| {
                    dict.push(v);
                    dict.len() as u64
                })
            });
            put(id, &mut references);
        }
        put(dict.len() as u64, &mut b);
        for v in dict {
            put(v.len() as u64, &mut b);
            b.extend_from_slice(v);
        }
        b.extend_from_slice(&references);
    }
    b
}
#[cfg(test)]
fn decode(mut b: &[u8], rows: &mut [Row]) {
    let tag = take(&mut b, 1)[0];
    if matches!(tag, 4 | 8 | 9 | DENSE_I32) {
        let base = if tag == 8 { 0 } else { i64v(take(&mut b, 8)) };
        let mut previous = 0i64;
        for row in rows {
            let present = if tag == DENSE_I32 { 1 } else { take(&mut b, 1)[0] };
            assert!(present <= 1);
            row.push(if present == 0 {
                None
            } else {
                let v = get(&mut b);
                let x = if tag == 8 {
                    previous.wrapping_add(unzig(v))
                } else {
                    i64::try_from(base as i128 + v as i128).unwrap()
                };
                previous = x;
                Some(if matches!(tag, 4 | DENSE_I32) {
                    i32::try_from(x).unwrap().to_be_bytes().to_vec()
                } else {
                    x.to_be_bytes().to_vec()
                })
            });
        }
    } else {
        assert_eq!(tag, 0);
        let n = get(&mut b) as usize;
        assert!(n <= rows.len());
        let mut dict = vec![None];
        for _ in 0..n {
            let len = get(&mut b) as usize;
            dict.push(Some(take(&mut b, len).to_vec()));
        }
        for row in rows {
            row.push(dict[get(&mut b) as usize].clone());
        }
    }
    assert!(b.is_empty());
}
// Keep columns encoded in memory and materialize only the current callback row.
// Large physical blocks must not allocate millions of per-cell byte vectors.
// Dictionary entries store byte ranges into `data` instead of cloning each entry.
pub(super) struct ColumnCursor {
    pub(super) data: std::sync::Arc<Vec<u8>>,
    pub(super) pos: usize,
    pub(super) tag: u8,
    pub(super) base: i64,
    pub(super) previous: i64,
    dictionary: Vec<Option<(usize, usize)>>,
}
impl ColumnCursor {
    fn new(data: impl Into<std::sync::Arc<Vec<u8>>>, rows: usize) -> Self {
        let data = data.into();
        let full = data.len();
        let mut b = data.as_slice();
        let tag = take(&mut b, 1)[0];
        let mut base = 0;
        let mut dictionary = Vec::new();
        if matches!(tag, 4 | 8 | 9 | DENSE_I32) {
            if tag != 8 {
                base = i64v(take(&mut b, 8));
            }
        } else {
            assert_eq!(tag, 0);
            let n = get(&mut b) as usize;
            assert!(n <= rows);
            dictionary.reserve(n + 1);
            dictionary.push(None);
            for _ in 0..n {
                let len = get(&mut b) as usize;
                let start = full - b.len();
                let _ = take(&mut b, len);
                dictionary.push(Some((start, start + len)));
            }
        }
        let pos = full - b.len();
        Self { data, pos, tag, base, previous: 0, dictionary }
    }
    #[inline]
    pub(super) fn dict_len(&self) -> usize {
        self.dictionary.len()
    }
    #[inline]
    pub(super) fn dict_bytes(&self, index: usize) -> Option<&[u8]> {
        self.dictionary[index].map(|(a, b)| &self.data[a..b])
    }
    #[inline]
    pub(super) fn next_dict_index(&mut self) -> usize {
        debug_assert_eq!(self.tag, 0);
        let mut input = &self.data[self.pos..];
        let index = get(&mut input) as usize;
        self.pos = self.data.len() - input.len();
        index
    }
    fn next(&mut self) -> Option<Vec<u8>> {
        let mut b = &self.data[self.pos..];
        let value = if self.tag == 0 {
            self.dictionary[get(&mut b) as usize].map(|(a, e)| self.data[a..e].to_vec())
        } else {
            let present = if self.tag == DENSE_I32 { 1 } else { take(&mut b, 1)[0] };
            assert!(present <= 1);
            if present == 0 {
                None
            } else {
                let v = get(&mut b);
                let x = if self.tag == 8 {
                    self.previous.wrapping_add(unzig(v))
                } else {
                    i64::try_from(self.base as i128 + v as i128).unwrap()
                };
                self.previous = x;
                Some(if matches!(self.tag, 4 | DENSE_I32) {
                    i32::try_from(x).unwrap().to_be_bytes().to_vec()
                } else {
                    x.to_be_bytes().to_vec()
                })
            }
        };
        self.pos = self.data.len() - b.len();
        value
    }
    #[inline]
    pub(super) fn next_bytes(&mut self) -> Option<&[u8]> {
        assert_eq!(self.tag, 0);
        let mut input = &self.data[self.pos..];
        let index = get(&mut input) as usize;
        self.pos = self.data.len() - input.len();
        self.dictionary[index].map(|(a, b)| &self.data[a..b])
    }
    #[inline]
    pub(super) fn skip_cell(&mut self) {
        if self.tag == 0 {
            let mut input = &self.data[self.pos..];
            let index = get(&mut input) as usize;
            assert!(index < self.dictionary.len());
            self.pos = self.data.len() - input.len();
        } else {
            self.next_number();
        }
    }
    #[inline]
    pub(super) fn next_number(&mut self) -> Option<i64> {
        let mut input = &self.data[self.pos..];
        let value = requests::number(&mut input, self.tag, self.base, &mut self.previous);
        self.pos = self.data.len() - input.len();
        value
    }
    pub(super) fn finished(&self) {
        assert_eq!(self.pos, self.data.len());
    }
}

// One streaming context per block. Reset between columns to preserve
// independent, byte-identical BTC3 frames and avoid a mapping per column.
type ColumnEncoder = zstd::zstd_safe::CCtx<'static>;

fn compress_column(context: &mut ColumnEncoder, bytes: &[u8], level: i32) -> Vec<u8> {
    use zstd::zstd_safe::{CParameter, ResetDirective};
    context.reset(ResetDirective::SessionAndParameters).unwrap();
    context.set_parameter(CParameter::CompressionLevel(level)).unwrap();
    let mut encoder = zstd::stream::write::Encoder::with_context(Vec::new(), context);
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

// Same BTC3 numeric encoding, directly from the packed canonical fields.
#[cfg(test)]
pub(super) fn write_numeric(f:&mut File,n:usize,columns:&[(String,String)],level:i32,value:impl Fn(usize,usize)->Option<i64> + Sync) {
    f.write_all(&encode_numeric(n,columns,level,value)).unwrap();
}
/// One BTC3 numeric block as bytes, so it can be encoded without holding the
/// run lock and appended to its segment afterwards.
pub(super) fn encode_numeric(n:usize,columns:&[(String,String)],level:i32,value:impl Fn(usize,usize)->Option<i64> + Sync)->Vec<u8> {
    assert!(n>0 && n<=MAX_ROWS);let mut out=Vec::new();out.extend(b"BTC3");out.extend(u32b(n));out.extend(u32b(columns.len()));
    let encode=|col:usize, context: &mut ColumnEncoder| {
        let kind=&columns[col].1;
        assert!(matches!(kind.as_str(),"integer"|"bigint"|"timestamp with time zone"));
        let delta=kind=="timestamp with time zone";
        let base=if delta {0} else {(0..n).filter_map(|r| value(r,col)).min().unwrap_or(0)};
        let mut b = Vec::with_capacity(n * 3 + 9);
        b.push(if kind == "integer" {
            4
        } else if delta {
            8
        } else {
            9
        });
        if !delta {
            b.extend(base.to_be_bytes());
        }
        let mut previous = 0i64;
        for r in 0..n {
            match value(r, col) {
                None => b.push(0),
                Some(x) => {
                    b.push(1);
                    put(
                        if delta {
                            zig(x.wrapping_sub(previous))
                        } else {
                            (x as i128 - base as i128) as u64
                        },
                        &mut b,
                    );
                    previous = x;
                }
            }
        }
        let z=compress_column(context, &b, level);
        (b.len(),Sha256::digest(&b),z)
    };
    let mut emit=|(len,hash,z):(usize,_,Vec<u8>)| {out.extend(u32b(len));out.extend(u32b(z.len()));out.extend(hash);out.extend(z);};
    // Bound concurrent scratch buffers and preserve the exact ordered format.
    // Large packed blocks have independent numeric columns; use spare cores.
    let workers=if n>=65536 {std::thread::available_parallelism().map_or(1,|n|n.get()).min(4).min(columns.len())} else {1};
    if workers==1 {
        let mut context = ColumnEncoder::create();
        for col in 0..columns.len() {emit(encode(col, &mut context));}
        return out;
    }
    for base in (0..columns.len()).step_by(workers) {
        let encoded=std::thread::scope(|scope| {
            let tasks:Vec<_>=(base..(base+workers).min(columns.len())).map(|col|scope.spawn(move || encode(col, &mut ColumnEncoder::create()))).collect();
            tasks.into_iter().map(|t|t.join().unwrap()).collect::<Vec<_>>()
        });
        for part in encoded {emit(part);}
    }
    out
}

pub fn write(f: &mut impl Write, rows: &[Row], columns: &[(String, String)], level: i32) {
    if columns.len() == jvm::COLUMNS.len()
        && columns.iter().map(|c| c.0.as_str()).eq(jvm::COLUMNS)
    {
        assert!(rows.len() <= MAX_ROWS);
        return jvm::write(f, rows, columns, level);
    }
    write_columns(f, rows, columns, level);
}

fn write_columns(f: &mut impl Write, rows: &[Row], columns: &[(String, String)], level: i32) {
    if rows.is_empty() {
        return;
    }
    assert!(rows.len() <= MAX_ROWS, "writer block exceeds reader row bound");
    f.write_all(b"BTC3").unwrap();
    f.write_all(&u32b(rows.len())).unwrap();
    f.write_all(&u32b(columns.len())).unwrap();
    let mut context = ColumnEncoder::create();
    for (i, (_, kind)) in columns.iter().enumerate() {
        let b = encode(rows, i, kind);
        let z = compress_column(&mut context, &b, level);
        f.write_all(&u32b(b.len())).unwrap();
        f.write_all(&u32b(z.len())).unwrap();
        f.write_all(&Sha256::digest(&b)).unwrap();
        f.write_all(&z).unwrap();
    }
}
pub fn read(path: &Path, mut consume: impl FnMut(Row)) {
    read_stream(File::open(path).unwrap(), &mut consume);
}
/// Checkpoint metadata is already in memory. Size zstd's workspace for
/// small snapshots, and avoid worst-case reservations for large ones.
pub(super) fn compress_metadata(bytes: &[u8]) -> std::io::Result<Vec<u8>> {
    if bytes.len() <= 1 << 20 {
        zstd::bulk::compress(bytes, 3)
    } else {
        zstd::encode_all(bytes, 3)
    }
}

// A query borrows this across columns and ranges, then releases it. Idle
// pool workers need not retain one zstd context for the process lifetime.
type FrameDecoder = Option<zstd::bulk::Decompressor<'static>>;

/// Decompress one column frame whose decoded size is recorded in its header.
/// One call into a scan-local context, straight into an exact-size
/// buffer. A frame that decodes to more or fewer bytes than `raw` panics, as
/// the streaming reader's length check did.
fn decompress_exact(z: &[u8], raw: usize, context: &mut FrameDecoder) -> Vec<u8> {
    // Columns are small. Do not reserve an implausible header size up
    // front: stream such a frame and let the length check reject it.
    if raw > 64 << 20 {
        let mut b = Vec::new();
        zstd::stream::read::Decoder::with_buffer(z).unwrap()
            .take(raw as u64 + 1).read_to_end(&mut b).unwrap();
        assert_eq!(raw, b.len());
        return b;
    }
    let mut b = Vec::with_capacity(raw);
    let decoder = context.get_or_insert_with(|| zstd::bulk::Decompressor::new().unwrap());
    decoder.decompress_to_buffer(z, &mut b).expect("column frame does not match its size");
    assert_eq!(raw, b.len());
    b
}

/// Positioned reads over one published byte range of a segment file. Small
/// headers come from one buffered read; skipped columns cost no syscall.
struct BlockReader<'a> {
    file: &'a File,
    pos: u64,
    end: u64,
    buf: Vec<u8>,
    // File offset of buf[0]; buf holds valid bytes only.
    buf_at: u64,
}
impl<'a> BlockReader<'a> {
    const FILL: usize = 64 * 1024;
    fn new(file: &'a File, offset: u64, end: u64) -> Self {
        Self { file, pos: offset, end, buf: Vec::new(), buf_at: offset }
    }
    fn read_at(&self, out: &mut [u8], at: u64) {
        assert!(at + out.len() as u64 <= self.end, "truncated block");
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(self.file, out, at).unwrap();
        #[cfg(windows)]
        {
            let (mut done, mut at) = (0, at);
            while done < out.len() {
                let n = std::os::windows::fs::FileExt::seek_read(self.file, &mut out[done..], at).unwrap();
                assert!(n > 0, "unexpected end of segment");
                done += n;
                at += n as u64;
            }
        }
    }
    fn buffered(&self) -> Option<std::ops::Range<usize>> {
        let start = self.pos.checked_sub(self.buf_at)? as usize;
        (start <= self.buf.len()).then(|| start..self.buf.len())
    }
    /// Copy exactly `out.len()` bytes at the current position.
    fn fill(&mut self, out: &mut [u8]) {
        let mut done = 0;
        if let Some(range) = self.buffered() {
            done = range.len().min(out.len());
            out[..done].copy_from_slice(&self.buf[range.start..range.start + done]);
        }
        let rest = out.len() - done;
        if rest > 0 {
            let at = self.pos + done as u64;
            if rest >= Self::FILL / 2 {
                self.read_at(&mut out[done..], at);
            } else {
                let size = (Self::FILL as u64).min(self.end - at) as usize;
                self.buf.resize(size, 0);
                let mut buf = std::mem::take(&mut self.buf);
                self.read_at(&mut buf, at);
                self.buf = buf;
                self.buf_at = at;
                out[done..].copy_from_slice(&self.buf[..rest]);
            }
        }
        self.pos += out.len() as u64;
    }
    fn array<const N: usize>(&mut self) -> [u8; N] {
        let mut h = [0; N];
        self.fill(&mut h);
        h
    }
    fn u32(&mut self) -> usize {
        u32::from_be_bytes(self.array()) as usize
    }
    fn skip(&mut self, n: usize) {
        assert!(self.pos + n as u64 <= self.end, "truncated column");
        self.pos += n as u64;
    }
}
impl Read for BlockReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let n = out.len().min((self.end - self.pos) as usize);
        self.fill(&mut out[..n]);
        Ok(n)
    }
}

fn read_column(f: &mut impl Read, decoder: &mut FrameDecoder) -> Vec<u8> {
    let mut h = [0; 4];
    f.read_exact(&mut h).unwrap();
    let raw = u32::from_be_bytes(h) as usize;
    f.read_exact(&mut h).unwrap();
    let len = u32::from_be_bytes(h) as usize;
    let mut hash = [0; 32];
    f.read_exact(&mut hash).unwrap();
    crate::engine::memory::allocation(raw.saturating_mul(2).saturating_add(len));
    let mut z = vec![0; len];
    f.read_exact(&mut z).unwrap();
    let b = decompress_exact(&z, raw, decoder);
    assert_eq!(Sha256::digest(&b).as_slice(), hash);
    b
}
pub fn read_stream(f: impl Read, consume: impl FnMut(Row)) {
    read_selected(f, ||true, consume)
}
pub(super) fn read_selected(mut f:impl Read, mut keep:impl FnMut()->bool, mut consume:impl FnMut(Row)) {
    let mut decoder = None;
    loop {
        let mut h = [0; 4];
        match f.read(&mut h).unwrap() {
            0 => break,
            4 => {}
            _ => panic!("short header"),
        };
        if &h == b"BTC4" {
            adaptive::read_selected(&mut f, &mut decoder, &mut keep, &mut consume);
            continue;
        }
        if &h == jvm::MAGIC {
            jvm::expand(&jvm::read(&mut f), &[0,1,2,3,4,5,6,7,8], |row| if keep(){consume(row)});
            continue;
        }
        assert_eq!(&h, b"BTC3");
        f.read_exact(&mut h).unwrap();
        let n = u32::from_be_bytes(h) as usize;
        assert!(n <= MAX_ROWS);
        f.read_exact(&mut h).unwrap();
        let width = u32::from_be_bytes(h) as usize;
        assert!(width < 128);
        let mut columns=Vec::with_capacity(width);
        for _ in 0..width {
            let b = read_column(&mut f, &mut decoder);
            columns.push(ColumnCursor::new(b,n));
        }
        for _ in 0..n {
            crate::engine::memory::row();
            if keep() {
                consume(columns.iter_mut().map(ColumnCursor::next).collect());
            } else {
                columns.iter_mut().for_each(ColumnCursor::skip_cell);
            }
        }
        for c in &columns {c.finished();}
    }
}
/// Column blocks skip unselected compressed columns. JVM sample blocks verify
/// the whole frame and materialize only the selected logical fields.
#[cfg(any(test, feature = "experiments"))]
pub fn read_projected(path: &Path, selected: &[usize], consume: impl FnMut(Row)) {
    read_projected_range(path,0,fs::metadata(path).unwrap().len(),selected,consume);
}
pub fn read_projected_range(path: &Path, offset: u64, end: u64, selected: &[usize], consume: impl FnMut(Row)) {
    read_projected_window(path, offset, end, selected, None, consume);
}

// Discard out-of-window rows before allocating their byte cells. Still decode
// every value to validate dictionary references and maintain delta state.
// The caller retains its final time filter for JVM and legacy blocks.
pub(super) fn read_projected_window(path: &Path, offset: u64, end: u64, selected: &[usize],
    window: Option<std::ops::Range<i64>>, mut consume: impl FnMut(Row)) {
    projected_blocks(path, offset, end, selected, |block| project_window(block, selected, window.as_ref(), &mut consume));
}

/// `read_projected_window` over consecutive block ranges, rows in the same order.
/// Spare cores read, decompress and verify later ranges meanwhile.
pub(super) fn read_projected_ranges(ranges: &[(&Path, u64, u64)], selected: &[usize],
    window: Option<std::ops::Range<i64>>, mut consume: impl FnMut(Row) -> bool) {
    let mut more = true;
    parallel_blocks(ranges, selected, |block| {
        project_window(block, selected, window.as_ref(), &mut |row| if more {more = consume(row);});
        more
    });
}

fn project_window(block: Projected, selected: &[usize], window: Option<&std::ops::Range<i64>>, consume: &mut impl FnMut(Row)) {
    match block {
        Projected::Jvm(data) => jvm::expand(&data, selected, consume),
        Projected::Columns(mut columns, count) => {
            if let Some(range) = window.filter(|_| selected.first() == Some(&0)
                && columns.first().is_some_and(|c| c.tag == 8)) {
                let (time, rest) = columns.split_first_mut().unwrap();
                for _ in 0..count {
                    crate::engine::memory::row();
                    let t = time.next_number().expect("missing row timestamp");
                    if range.contains(&t) {
                        let mut row = Vec::with_capacity(selected.len());
                        row.push(Some(t.to_be_bytes().to_vec()));
                        row.extend(rest.iter_mut().map(ColumnCursor::next));
                        consume(row);
                    } else {
                        for col in &mut *rest {
                            col.skip_cell();
                        }
                    }
                }
            } else {
                for _ in 0..count {
                    crate::engine::memory::row();
                    consume(columns.iter_mut().map(ColumnCursor::next).collect());
                }
            }
            for column in columns {
                column.finished();
            }
        }
    }
}

pub(super) fn read_jvm_range(
    path: &Path,
    offset: u64,
    end: u64,
    visitor: &mut impl FnMut(JvmRow<'_>),
) {
    // Legacy cells are in projection order. Packed samples keep all nine
    // values together, and their fields borrow directly from the frame.
    projected_blocks(path, offset, end, &[0, 2, 3, 4, 5, 6, 7], |block| match block {
        Projected::Jvm(data) => jvm::samples(&data, |time, dims, values| {
            visitor(JvmRow::Packed(i64v(time), dims[1], dims[2], values));
        }),
        Projected::Columns(mut columns, count) => {
            for _ in 0..count {
                let mut values: Row = columns.iter_mut().map(ColumnCursor::next).collect();
                values.insert(1, None);
                visitor(JvmRow::Named(&values));
            }
            for column in columns {
                column.finished();
            }
        }
    });
}

pub(super) enum JvmRow<'a> {
    Packed(i64, Option<&'a [u8]>, Option<&'a [u8]>, [Option<&'a [u8]>; 9]),
    Named(&'a [Option<Vec<u8>>]),
}

#[cfg(test)]
pub fn read_numeric_range(path: &Path, offset: u64, end: u64, selected: &[usize], mut consume: impl FnMut(&[Option<i64>])) {
    projected_blocks(path, offset, end, selected, |block| numeric_rows(block, &mut consume));
}

/// `read_numeric_range` over consecutive block ranges, rows in the same order.
/// Stops after the block in which `consume` first returns false. With `allowed`,
/// rows of other series (and rows outside `window`) may be left out.
pub(super) fn read_numeric_ranges(
    ranges: &[(&Path, u64, u64)],
    selected: &[usize],
    window: std::ops::Range<i64>,
    allowed: Option<&[bool]>,
    bounded_limit: bool,
    mut consume: impl FnMut(&[Option<i64>]) -> bool,
) {
    // Loaders also decode small blocks (pre-aggregated streams), so the
    // consumer only merges. Large raw blocks stay lazily decoded, keeping
    // blocks in flight at their compressed-column footprint, unless a
    // selective `allowed` filter shrinks them while decoding.
    enum Rows { Decoded(Vec<Option<i64>>, usize), Lazy(Projected) }
    const DECODE_VALUES: usize = 1 << 16;
    let mut more = true;
    // LIMIT queries generally need only a prefix. Avoid predecoding
    // extra blocks and retain the series/time checks in the consumer.
    let max_lanes = if bounded_limit {0} else {usize::MAX};
    let decode = |block: Projected| -> Rows {
        match &block {
            Projected::Columns(columns, count) if !columns.is_empty()
                && (allowed.is_some() || count * columns.len() <= DECODE_VALUES) => {
                let width = columns.len();
                let mut values = Vec::with_capacity(if allowed.is_some() { 0 } else { count * width });
                if let Some(allowed) = allowed {
                    if requests::scan_filtered_3(columns, *count, window.clone(), allowed, &mut values) {
                        return Rows::Decoded(values, width);
                    }
                    let (start, end) = (window.start, window.end);
                    numeric_rows(block, &mut |row| {
                        let t = row[0].unwrap();
                        let ok = t >= start && t < end
                            && row[1]
                                .and_then(|id| usize::try_from(id).ok())
                                .and_then(|id| allowed.get(id).copied())
                                .unwrap_or(true);
                        if ok {
                            values.extend_from_slice(row);
                        }
                    });
                } else {
                    numeric_rows(block, &mut |row| values.extend_from_slice(row));
                }
                Rows::Decoded(values, width)
            }
            _ => Rows::Lazy(block),
        }
    };
    parallel_map_bounded(ranges, selected, max_lanes, decode, |block| {
        if let (Some(allowed), Projected::Columns(columns, count)) = (allowed, &block)
            && columns.len() == 3
        {
            let mut values = Vec::new();
            if requests::scan_filtered_3(columns, *count, window.clone(), allowed, &mut values) {
                return Rows::Decoded(values, 3);
            }
        }
        Rows::Lazy(block)
    }, |rows| {
        match rows {
            Rows::Decoded(values, width) => for row in values.chunks_exact(width) {
                if !more { break; }
                more = consume(row);
            },
            Rows::Lazy(block) => {
                if bounded_limit && let Projected::Columns(columns, count) = &block
                    && requests::scan_while(columns, *count, &mut |row| {more=consume(row);more}) {
                    return more;
                }
                numeric_rows(block, &mut |values| if more {more=consume(values);});
            }
        }
        more
    });
}

/// Work-stealing parallel numeric reduction across block ranges.
pub(super) fn reduce_numeric_ranges<R: Send>(
    ranges: &[(&Path, u64, u64)],
    selected: &[usize],
    init: impl Fn() -> R + Sync,
    add: impl Fn(&mut R, &[Option<i64>]) + Sync,
    merge: impl FnMut(R),
) {
    parallel_reduce(ranges, selected, init, |acc, _, block| {
        numeric_rows(block, &mut |row| add(acc, row));
    }, merge);
}

/// Work-stealing parallel zero-allocation histogram reduction across block ranges.
/// `selected` must be `&[0, 1, 2, 3]` (time, id, all, success), `&[0, 1, 3]`
/// (time, id, success), or `&[0, 3]` (time, success for pooled timings).
pub(super) fn reduce_histograms_ranges<R: Send>(
    ranges: &[(&Path, u64, u64)],
    selected: &[usize],
    window: std::ops::Range<i64>,
    init: impl Fn() -> R + Sync,
    add: impl Fn(&mut R, i64, u32, Option<&[u8]>, Option<&[u8]>) + Sync,
    merge: impl FnMut(R),
) {
    let has_id = selected.get(1) == Some(&1);
    let has_all = selected.contains(&2);
    parallel_reduce(ranges, selected, init, |acc, _, block| {
        let Projected::Columns(mut columns, count) = block else {
            panic!("expected histogram columns");
        };
        match (has_id, has_all) {
            (true, true) => {
                let [times, ids, all, success] = columns.as_mut_slice() else { unreachable!() };
                for _ in 0..count {
                    let t = times.next_number().unwrap();
                    if window.contains(&t) {
                        let id = ids.next_number().unwrap() as u32;
                        add(acc, t, id, all.next_bytes(), success.next_bytes());
                    } else {
                        ids.skip_cell();
                        all.skip_cell();
                        success.skip_cell();
                    }
                }
            }
            (true, false) => {
                let [times, ids, success] = columns.as_mut_slice() else { unreachable!() };
                for _ in 0..count {
                    let t = times.next_number().unwrap();
                    if window.contains(&t) {
                        let id = ids.next_number().unwrap() as u32;
                        add(acc, t, id, None, success.next_bytes());
                    } else {
                        ids.skip_cell();
                        success.skip_cell();
                    }
                }
            }
            (false, false) => {
                let [times, success] = columns.as_mut_slice() else { unreachable!() };
                for _ in 0..count {
                    let t = times.next_number().unwrap();
                    if window.contains(&t) {
                        add(acc, t, 0, None, success.next_bytes());
                    } else {
                        success.skip_cell();
                    }
                }
            }
            _ => unreachable!(),
        }
        for column in columns { column.finished(); }
    }, merge);
}

/// Work-stealing parallel pooled transaction histogram reduction (`[0, 3, 4, 7]`).
/// Skips `location` (column 2) and avoids UTF-8 validation on every row.
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(super) fn reduce_pooled_transactions(ranges: &[(&Path, u64, u64)]) -> super::hist::Hist {
    let mut total = super::hist::Hist::default();
    parallel_reduce(ranges, &[0, 3, 4, 7], super::hist::Hist::default, |hist, _, block| {
        let Projected::Columns(mut columns, count) = block else {
            panic!("expected transaction columns");
        };
        let [times, names, outcomes, durations] = columns.as_mut_slice() else { unreachable!() };
        // Pre-compute which outcome dictionary indices mean `true` (1 byte == 1).
        let ok_dict: Vec<bool> = (0..outcomes.dict_len())
            .map(|i| outcomes.dict_bytes(i) == Some(&[1]))
            .collect();
        for _ in 0..count {
            let t = times.next_number().expect("missing transaction timestamp");
            let name_idx = names.next_dict_index();
            let ok_idx = outcomes.next_dict_index();
            if t >= 0 && t < i64::MAX && name_idx != 0 && ok_dict[ok_idx] {
                if let Some(ms) = durations.next_number() {
                    hist.add(i32::try_from(ms).unwrap(), 1);
                }
            } else {
                durations.skip_cell();
            }
        }
        for column in columns { column.finished(); }
    }, |part| total.merge(&part));
    total
}

/// Per-worker accumulator for `error_groups` (both `error_counts_1s` and raw `requests_error`).
#[derive(Default)]
pub(super) struct ErrorGroupAcc {
    pub(super) ids: HashMap<Vec<Option<Vec<u8>>>, u32, super::FxBuild>,
    pub(super) labels: Vec<Vec<Option<Vec<u8>>>>,
    pub(super) groups: HashMap<(i64, u32), i64, super::FxBuild>,
}
impl ErrorGroupAcc {
    pub(super) fn intern(&mut self, key: &[Option<&[u8]>]) -> u32 {
        // Fast check without allocating if already interned (common case: ~4-8 labels).
        for (idx, existing) in self.labels.iter().enumerate() {
            if existing.len() == key.len()
                && existing.iter().zip(key).all(|(a, b)| a.as_deref() == *b)
            {
                return idx as u32;
            }
        }
        let owned: Vec<Option<Vec<u8>>> = key.iter().map(|v| v.map(<[u8]>::to_vec)).collect();
        if let Some(&id) = self.ids.get(&owned) {
            return id;
        }
        let id = self.labels.len() as u32;
        self.labels.push(owned.clone());
        self.ids.insert(owned, id);
        id
    }
    pub(super) fn merge_from(&mut self, other: Self) {
        let remap: Vec<u32> = other.labels.into_iter().map(|label| {
            if let Some(&id) = self.ids.get(&label) {
                id
            } else {
                let id = self.labels.len() as u32;
                self.labels.push(label.clone());
                self.ids.insert(label, id);
                id
            }
        }).collect();
        for ((t, id), n) in other.groups {
            *self.groups.entry((t, remap[id as usize])).or_default() += n;
        }
    }
}

/// Work-stealing parallel zero-alloc reduction for `error_counts_1s` (`has_count=true`)
/// or raw `requests_error` (`has_count=false`).
pub(super) fn reduce_error_groups_ranges(
    ranges: &[(&Path, u64, u64)],
    selected: &[usize],
    window: std::ops::Range<i64>,
    width: i64,
    has_count: bool,
    target: &mut ErrorGroupAcc,
) {
    let label_cols = selected.len() - 1 - usize::from(has_count);
    parallel_reduce(ranges, selected, ErrorGroupAcc::default, |acc, _, block| {
        let Projected::Columns(mut columns, count) = block else {
            panic!("expected error group columns");
        };
        if label_cols == 2 {
            // Fast dictionary-index interning: resolve each (d0, d1) pair at most once per block.
            let mut local_ids = HashMap::<(usize, usize), u32, super::FxBuild>::default();
            for _ in 0..count {
                let t = columns[0].next_number().unwrap();
                if window.contains(&t) {
                    let d0 = columns[1].next_dict_index();
                    let d1 = columns[2].next_dict_index();
                    let n = if has_count {
                        columns[3].next_number().unwrap_or(0)
                    } else {
                        1
                    };
                    let id = *local_ids.entry((d0, d1)).or_insert_with(|| {
                        let k0 = columns[1].dict_bytes(d0);
                        let k1 = columns[2].dict_bytes(d1);
                        acc.intern(&[k0, k1])
                    });
                    *acc.groups.entry((t.div_euclid(width) * width, id)).or_default() += n;
                } else {
                    columns[1].skip_cell();
                    columns[2].skip_cell();
                    if has_count {
                        columns[3].skip_cell();
                    }
                }
            }
        } else {
            for _ in 0..count {
                let t = columns[0].next_number().unwrap();
                if window.contains(&t) {
                    let mut idxs = [0usize; 8];
                    for j in 0..label_cols {
                        idxs[j] = columns[1 + j].next_dict_index();
                    }
                    let n = if has_count {
                        columns[1 + label_cols].next_number().unwrap_or(0)
                    } else {
                        1
                    };
                    let mut key = [None; 8];
                    for j in 0..label_cols {
                        key[j] = columns[1 + j].dict_bytes(idxs[j]);
                    }
                    let id = acc.intern(&key[..label_cols]);
                    *acc.groups.entry((t.div_euclid(width) * width, id)).or_default() += n;
                } else {
                    for c in &mut columns[1..] {
                        c.skip_cell();
                    }
                }
            }
        }
        for column in columns { column.finished(); }
    }, |part| target.merge_from(part));
}

/// One formatted chunk of wire JSON rows produced by `format_wire_ranges`.
pub(super) struct WireChunk {
    pub(super) range_idx: usize,
    pub(super) body: Vec<u8>,
    pub(super) rows: Vec<(i64, usize, usize)>,
    pub(super) sorted: bool,
    pub(super) min_t: i64,
    pub(super) max_t: i64,
}

fn write_raw_cell(out: &mut Vec<u8>, bytes: Option<&[u8]>, kind: &str, ibuf: &mut itoa::Buffer) {
    let Some(v) = bytes else {
        out.extend_from_slice(b"null");
        return;
    };
    match kind {
        "integer" => out.extend_from_slice(ibuf.format(i32v(v)).as_bytes()),
        "bigint" | "timestamp with time zone" => out.extend_from_slice(ibuf.format(i64v(v)).as_bytes()),
        "boolean" => out.extend_from_slice(if v[0] != 0 { b"true" } else { b"false" }),
        "double precision" => {
            serde_json::to_writer(&mut *out, &f64::from_be_bytes(v.try_into().unwrap())).unwrap();
        }
        "uuid" => {
            let h = hex::encode(v);
            out.push(b'"');
            out.extend_from_slice(&h.as_bytes()[..8]);
            out.push(b'-');
            out.extend_from_slice(&h.as_bytes()[8..12]);
            out.push(b'-');
            out.extend_from_slice(&h.as_bytes()[12..16]);
            out.push(b'-');
            out.extend_from_slice(&h.as_bytes()[16..20]);
            out.push(b'-');
            out.extend_from_slice(&h.as_bytes()[20..]);
            out.push(b'"');
        }
        "bytea" => {
            out.push(b'"');
            out.extend_from_slice(hex::encode(v).as_bytes());
            out.push(b'"');
        }
        _ => serde_json::to_writer(&mut *out, std::str::from_utf8(v).unwrap()).unwrap(),
    }
}

/// One equality / IN-list column filter evaluated directly inside `format_wire_ranges`.
pub(super) struct WireFilter<'a> {
    /// Logical schema column index (used for memory/JVM rows).
    pub(super) col_idx: usize,
    /// Index into the projected `physical` column array (`0..physical.len()`).
    pub(super) phys_pos: usize,
    /// Column SQL type string (`"text"`, `"integer"`, `"bigint"`, `"double precision"`, ...).
    pub(super) kind: &'a str,
    /// Wanted JSON value (scalar or array of options, matching `stream_rows` semantics).
    pub(super) wanted: &'a Value,
    /// Pre-parsed allowed `Option<i64>` values when filtering a numeric column (`tag != 0`).
    pub(super) allowed_i64: Vec<Option<i64>>,
}

impl<'a> WireFilter<'a> {
    pub(super) fn new(col_idx: usize, phys_pos: usize, kind: &'a str, wanted: &'a Value) -> Self {
        let mut allowed_i64 = Vec::new();
        let push_opt = |v: &Value, dst: &mut Vec<Option<i64>>| {
            if v.is_null() {
                dst.push(None);
            } else if let Some(n) = v.as_i64() {
                dst.push(Some(n));
            }
        };
        if let Some(opts) = wanted.as_array() {
            for opt in opts {
                push_opt(opt, &mut allowed_i64);
            }
        } else {
            push_opt(wanted, &mut allowed_i64);
        }
        Self { col_idx, phys_pos, kind, wanted, allowed_i64 }
    }
}

fn raw_cell_value(bytes: Option<&[u8]>, kind: &str) -> Value {
    let Some(v) = bytes else {
        return Value::Null;
    };
    match kind {
        "integer" => json!(i32v(v)),
        "bigint" | "timestamp with time zone" => json!(i64v(v)),
        "boolean" => json!(v[0] != 0),
        "double precision" => json!(f64::from_be_bytes(v.try_into().unwrap())),
        "uuid" => {
            let h = hex::encode(v);
            json!(format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]))
        }
        "bytea" => json!(hex::encode(v)),
        _ => Value::String(String::from_utf8(v.to_vec()).unwrap()),
    }
}

fn wire_filter_matches_bytes(wanted: &Value, bytes: Option<&[u8]>, kind: &str) -> bool {
    // Fast path for UTF-8 text columns (avoid allocating a String per dictionary entry).
    if !matches!(kind, "integer" | "bigint" | "timestamp with time zone" | "boolean" | "double precision" | "uuid" | "bytea") {
        let text = bytes.map(|b| std::str::from_utf8(b).unwrap());
        let eq = |opt: &Value| match (text, opt) {
            (None, Value::Null) => true,
            (Some(s), Value::String(w)) => s == w,
            _ => false,
        };
        return match wanted.as_array() {
            Some(opts) => opts.iter().any(eq),
            None => eq(wanted),
        };
    }
    let actual = raw_cell_value(bytes, kind);
    match wanted.as_array() {
        Some(opts) => opts.contains(&actual),
        None => wanted == &actual,
    }
}

/// Evaluate all `filters` against a schema-indexed `Row` (for in-memory tail rows).
pub(super) fn wire_filters_match_row(row: &Row, filters: &[WireFilter<'_>]) -> bool {
    filters.iter().all(|f| {
        let bytes = row.get(f.col_idx).and_then(|c| c.as_deref());
        wire_filter_matches_bytes(f.wanted, bytes, f.kind)
    })
}

/// Evaluate all `filters` against a projected-indexed `Row` (for `Projected::Jvm` rows).
fn wire_filters_match_projected(row: &Row, filters: &[WireFilter<'_>]) -> bool {
    filters.iter().all(|f| {
        let bytes = row.get(f.phys_pos).and_then(|c| c.as_deref());
        wire_filter_matches_bytes(f.wanted, bytes, f.kind)
    })
}

fn format_block_into(
    block: Projected,
    physical: &[usize],
    selected_pos: &[usize],
    kinds: &[&str],
    time_pos: Option<usize>,
    window: std::ops::Range<i64>,
    filters: &[WireFilter<'_>],
    limit: usize,
    chunk: &mut WireChunk,
    total_rows: &mut usize,
) {
    let mut ibuf = itoa::Buffer::new();
    match block {
        Projected::Jvm(data) => {
            jvm::expand(&data, physical, &mut |r: Row| {
                if *total_rows >= limit { return; }
                let t = int64(&r[0]);
                if !window.contains(&t) { return; }
                if !filters.is_empty() && !wire_filters_match_projected(&r, filters) { return; }
                if !chunk.rows.is_empty() { chunk.body.push(b','); }
                let at = chunk.body.len();
                chunk.body.push(b'[');
                for (n, &pos) in selected_pos.iter().enumerate() {
                    if n > 0 { chunk.body.push(b','); }
                    write_raw_cell(&mut chunk.body, r[pos].as_deref(), kinds[n], &mut ibuf);
                }
                chunk.body.push(b']');
                let key = time_pos.map_or(0, |tp| i64v(r[tp].as_ref().unwrap()));
                if !chunk.rows.is_empty() && key < chunk.max_t { chunk.sorted = false; }
                if chunk.rows.is_empty() || key < chunk.min_t { chunk.min_t = key; }
                if chunk.rows.is_empty() || key > chunk.max_t { chunk.max_t = key; }
                chunk.rows.push((key, at, chunk.body.len()));
                *total_rows += 1;
            });
        }
        Projected::Columns(mut columns, count) => {
            // Resolve dictionary and numeric filter predicates once per block.
            // If any filter matches zero entries in this block's dictionary, prune the whole block immediately.
            let mut dict_filters: Vec<(usize, Vec<bool>)> = Vec::new();
            let mut num_filters: Vec<(usize, &[Option<i64>])> = Vec::new();
            for f in filters {
                let col = &columns[f.phys_pos];
                if col.tag == 0 {
                    let mask: Vec<bool> = (0..col.dict_len())
                        .map(|idx| wire_filter_matches_bytes(f.wanted, col.dict_bytes(idx), f.kind))
                        .collect();
                    if !mask.iter().any(|&ok| ok) {
                        return;
                    }
                    dict_filters.push((f.phys_pos, mask));
                } else {
                    if f.allowed_i64.is_empty() {
                        return;
                    }
                    num_filters.push((f.phys_pos, f.allowed_i64.as_slice()));
                }
            }
            let filtered = !filters.is_empty();
            // Pre-format dictionary entries ONCE per block for low-cardinality columns
            // (or all columns when unfiltered). When filtering, skip eager pre-formatting
            // of high-cardinality columns (e.g. float metric_value) so filtered-out rows pay zero format cost.
            struct DictJson {
                buf: Vec<u8>,
                ranges: Vec<(usize, usize)>,
            }
            let mut dicts: Vec<Option<DictJson>> = Vec::with_capacity(columns.len());
            for (phys_idx, col) in columns.iter().enumerate() {
                if col.tag == 0 && (!filtered || col.dict_len() <= 256) {
                    let kind = selected_pos.iter().position(|&p| p == phys_idx).map(|n| kinds[n]);
                    if let Some(kind) = kind {
                        let mut buf = Vec::with_capacity(col.dict_len() * 16);
                        let mut ranges = Vec::with_capacity(col.dict_len());
                        for idx in 0..col.dict_len() {
                            let start = buf.len();
                            write_raw_cell(&mut buf, col.dict_bytes(idx), kind, &mut ibuf);
                            ranges.push((start, buf.len()));
                        }
                        dicts.push(Some(DictJson { buf, ranges }));
                    } else {
                        dicts.push(None);
                    }
                } else {
                    dicts.push(None);
                }
            }
            let time_is_col0 = physical.first() == Some(&0) && columns[0].tag == 8;
            let mut nums = vec![None::<i64>; columns.len()];
            let mut dict_idxs = vec![0usize; columns.len()];
            let est_rows = if filtered { (count / 16).max(64) } else { count };
            chunk.body.reserve(est_rows.min(limit.saturating_sub(*total_rows)).saturating_mul(selected_pos.len() * 12));
            for _ in 0..count {
                if time_is_col0 {
                    let t = columns[0].next_number().unwrap();
                    if !window.contains(&t) || *total_rows >= limit {
                        for col in &mut columns[1..] { col.skip_cell(); }
                        continue;
                    }
                    nums[0] = Some(t);
                    for (j, col) in columns.iter_mut().enumerate().skip(1) {
                        if col.tag == 0 {
                            dict_idxs[j] = col.next_dict_index();
                        } else {
                            nums[j] = col.next_number();
                        }
                    }
                } else {
                    for (j, col) in columns.iter_mut().enumerate() {
                        if col.tag == 0 {
                            dict_idxs[j] = col.next_dict_index();
                        } else {
                            nums[j] = col.next_number();
                        }
                    }
                    let t = if columns[0].tag == 0 {
                        i64v(columns[0].dict_bytes(dict_idxs[0]).unwrap())
                    } else {
                        nums[0].unwrap()
                    };
                    if !window.contains(&t) || *total_rows >= limit {
                        continue;
                    }
                }
                if filtered {
                    if dict_filters.iter().any(|(pos, mask)| !mask[dict_idxs[*pos]]) {
                        continue;
                    }
                    if num_filters.iter().any(|(pos, allowed)| !allowed.contains(&nums[*pos])) {
                        continue;
                    }
                }
                if !chunk.rows.is_empty() { chunk.body.push(b','); }
                let at = chunk.body.len();
                chunk.body.push(b'[');
                for (n, &pos) in selected_pos.iter().enumerate() {
                    if n > 0 { chunk.body.push(b','); }
                    if let Some(dj) = &dicts[pos] {
                        let (a, b) = dj.ranges[dict_idxs[pos]];
                        chunk.body.extend_from_slice(&dj.buf[a..b]);
                    } else if columns[pos].tag == 0 {
                        write_raw_cell(&mut chunk.body, columns[pos].dict_bytes(dict_idxs[pos]), kinds[n], &mut ibuf);
                    } else {
                        match nums[pos] {
                            None => chunk.body.extend_from_slice(b"null"),
                            Some(x) => chunk.body.extend_from_slice(ibuf.format(x).as_bytes()),
                        }
                    }
                }
                chunk.body.push(b']');
                let key = match time_pos {
                    None => 0,
                    Some(tp) => if columns[tp].tag == 0 {
                        i64v(columns[tp].dict_bytes(dict_idxs[tp]).unwrap())
                    } else {
                        nums[tp].unwrap()
                    },
                };
                if !chunk.rows.is_empty() && key < chunk.max_t { chunk.sorted = false; }
                if chunk.rows.is_empty() || key < chunk.min_t { chunk.min_t = key; }
                if chunk.rows.is_empty() || key > chunk.max_t { chunk.max_t = key; }
                chunk.rows.push((key, at, chunk.body.len()));
                *total_rows += 1;
            }
            for col in columns { col.finished(); }
        }
    }
}

/// Format plain-table disk blocks directly to wire JSON chunks, pre-escaping
/// every dictionary entry once per block. Parallelizes across cores when `limit == usize::MAX`.
pub(super) fn format_wire_ranges(
    ranges: &[(&Path, u64, u64)],
    physical: &[usize],
    selected_pos: &[usize],
    kinds: &[&str],
    time_pos: Option<usize>,
    window: std::ops::Range<i64>,
    filters: &[WireFilter<'_>],
    limit: usize,
) -> Vec<WireChunk> {
    if limit == 0 {
        return Vec::new();
    }
    if limit == usize::MAX {
        let mut all_chunks = Vec::new();
        parallel_reduce(ranges, physical, Vec::<WireChunk>::new, |chunks, range_idx, block| {
            let mut chunk = WireChunk {
                range_idx,
                body: Vec::new(),
                rows: Vec::new(),
                sorted: true,
                min_t: i64::MAX,
                max_t: i64::MIN,
            };
            let mut count = 0usize;
            format_block_into(block, physical, selected_pos, kinds, time_pos, window.clone(), filters, usize::MAX, &mut chunk, &mut count);
            if !chunk.rows.is_empty() {
                chunks.push(chunk);
            }
        }, |mut part| all_chunks.append(&mut part));
        all_chunks.sort_by_key(|c| c.range_idx);
        all_chunks
    } else {
        let mut chunk = WireChunk {
            range_idx: 0,
            body: Vec::new(),
            rows: Vec::new(),
            sorted: true,
            min_t: i64::MAX,
            max_t: i64::MIN,
        };
        let mut total = 0usize;
        parallel_blocks(ranges, physical, |block| {
            format_block_into(block, physical, selected_pos, kinds, time_pos, window.clone(), filters, limit, &mut chunk, &mut total);
            total < limit
        });
        if chunk.rows.is_empty() { Vec::new() } else { vec![chunk] }
    }
}

fn numeric_rows(block: Projected, consume: &mut impl FnMut(&[Option<i64>])) {
    let Projected::Columns(columns, count) = block else {
        panic!("numeric projection requires numeric columns");
    };
    if requests::scan(&columns, count, consume) {
        return;
    }
    let width = columns.len();
    let mut inputs: Vec<&[u8]> = columns.iter().map(|c| &c.data[c.pos..]).collect();
    let tags: Vec<u8> = columns.iter().map(|c| c.tag).collect();
    let bases: Vec<i64> = columns.iter().map(|c| c.base).collect();
    let mut prevs: Vec<i64> = columns.iter().map(|c| c.previous).collect();
    let mut values = vec![None; width];
    for _ in 0..count {
        crate::engine::memory::row();
        for j in 0..width {
            values[j] = requests::number(&mut inputs[j], tags[j], bases[j], &mut prevs[j]);
        }
        consume(&values);
    }
    assert!(inputs.iter().all(|input| input.is_empty()));
}

/// Transaction rows projected to time, name, success and duration (columns
/// 0, 3, 4, 7) within `window`, in block order, borrowing the dictionaries.
pub(super) fn read_transaction_ranges(ranges: &[(&Path, u64, u64)], window: std::ops::Range<i64>,
    consume: &mut impl FnMut(i64, Option<&[u8]>, Option<bool>, Option<i32>)) {
    parallel_blocks(ranges, &[0, 3, 4, 7], |block| {
        let Projected::Columns(mut columns, count) = block else {
            panic!("expected transaction columns");
        };
        let [times, names, outcomes, durations] = columns.as_mut_slice() else { unreachable!() };
        for _ in 0..count {
            let time = times.next_number().expect("missing transaction timestamp");
            if window.contains(&time) {
                let name = names.next_bytes();
                let ok = outcomes.next_bytes().map(|b| b[0] != 0);
                let duration = durations.next_number().map(|n| i32::try_from(n).unwrap());
                consume(time, name, ok, duration);
            } else {
                names.skip_cell();
                outcomes.skip_cell();
                durations.skip_cell();
            }
        }
        for column in columns { column.finished(); }
        true
    });
}

/// Process-wide budget of extra threads that load blocks for one query.
static SPARE_LOADERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(usize::MAX);
fn max_loaders() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from).saturating_sub(2).min(8)
}
struct Loaders(usize);
impl Loaders {
    fn acquire(want: usize) -> Self {
        use std::sync::atomic::Ordering;
        let _ = SPARE_LOADERS.compare_exchange(usize::MAX, max_loaders(), Ordering::Relaxed, Ordering::Relaxed);
        let mut got = 0;
        let _ = SPARE_LOADERS.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |spare| {
            got = spare.min(want);
            Some(spare - got)
        });
        Self(got)
    }
}
impl Drop for Loaders {
    fn drop(&mut self) {
        if self.0 > 0 {
            SPARE_LOADERS.fetch_add(self.0, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// Persistent worker pool for multi-block query scans. Lazily initialized only
/// when a scan is large enough to benefit from parallelism, keeping small
/// embedded runs free of extra thread stacks, allocator arenas and zstd contexts.
struct QueryPool {
    queue: std::sync::Mutex<std::collections::VecDeque<Box<dyn FnOnce() + Send + 'static>>>,
    ready: std::sync::Condvar,
}
fn query_pool() -> &'static QueryPool {
    static POOL: std::sync::OnceLock<&'static QueryPool> = std::sync::OnceLock::new();
    *POOL.get_or_init(|| {
        let pool: &'static QueryPool = Box::leak(Box::new(QueryPool {
            queue: Default::default(),
            ready: std::sync::Condvar::new(),
        }));
        let threads = max_loaders().max(1);
        for _ in 0..threads {
            std::thread::spawn(move || loop {
                let task = {
                    let mut q = pool.queue.lock().unwrap();
                    loop {
                        if let Some(t) = q.pop_front() { break t; }
                        q = pool.ready.wait(q).unwrap();
                    }
                };
                task();
            });
        }
        pool
    })
}

/// Run `bg` indexed background tasks (`0..bg`) on `query_pool()` concurrently
/// with `local` on the calling thread. Always waits for every background task
/// before returning, even if `local` or a background task panics.
pub(super) fn run_scoped<'a>(bg: usize, worker: &(dyn Fn(usize) + Sync + 'a), local: impl FnOnce()) {
    if bg == 0 {
        local();
        return;
    }
    struct Latch {
        state: std::sync::Mutex<(usize, Option<Box<dyn std::any::Any + Send>>)>,
        done: std::sync::Condvar,
    }
    struct WaitGuard<'l>(&'l Latch);
    impl Drop for WaitGuard<'_> {
        fn drop(&mut self) {
            let mut g = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            while g.0 > 0 {
                g = self.0.done.wait(g).unwrap_or_else(|e| e.into_inner());
            }
        }
    }
    let latch = Latch {
        state: std::sync::Mutex::new((bg, None)),
        done: std::sync::Condvar::new(),
    };
    // Pool startup can panic if the OS cannot create another thread. Never
    // wait for jobs that have not yet been submitted.
    let pool = query_pool();
    let guard;
    {
        let mut q = pool.queue.lock().unwrap();
        q.reserve(bg);
        guard = WaitGuard(&latch);
        for lane in 0..bg {
            // SAFETY: `WaitGuard` blocks until all `bg` tasks complete before
            // `run_scoped` returns (even on unwind), so `worker` and `latch`
            // strictly outlive every execution.
            let worker_ptr: *const (dyn Fn(usize) + Sync + 'a) = worker;
            let worker_static: &'static (dyn Fn(usize) + Sync + 'static) =
                unsafe { std::mem::transmute(worker_ptr) };
            let latch_ptr: *const Latch = &latch;
            let latch_static: &'static Latch = unsafe { &*latch_ptr };
            q.push_back(Box::new(move || {
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker_static(lane)));
                let mut g = latch_static.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Err(e) = res && g.1.is_none() {
                    g.1 = Some(e);
                }
                g.0 -= 1;
                if g.0 == 0 {
                    latch_static.done.notify_all();
                }
            }));
        }
    }
    pool.ready.notify_all();
    let local_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(local));
    drop(guard);
    if let Err(e) = local_res {
        std::panic::resume_unwind(e);
    }
    if let Some(e) = latch.state.into_inner().unwrap_or_else(|e| e.into_inner()).1 {
        std::panic::resume_unwind(e);
    }
}

// Each additional lane holds a scan-local decoder and projected blocks in flight.
// Scale the permits to the compressed work while keeping tiny (<128 KiB) bundles single-threaded.
const BYTES_PER_LOADER: u64 = 128 << 10;

fn parallel_lanes(ranges: &[(&Path, u64, u64)], max_want: usize) -> Loaders {
    if ranges.len() < 6 || max_want == 0 {
        return Loaders(0);
    }
    let total: u64 = ranges.iter().map(|&(_, a, b)| b.saturating_sub(a)).sum();
    if total < BYTES_PER_LOADER {
        return Loaders(0);
    }
    Loaders::acquire((ranges.len() - 1).min(max_want).min((total / BYTES_PER_LOADER) as usize))
}

/// Visit the projected blocks of several ranges in order on this thread. When
/// spare loaders are available, they read, decompress and verify the columns
/// of later ranges ahead of `consume` (at most two ranges each). `consume`
/// returns false to stop: ranges not yet loaded are then never read.
fn parallel_blocks(ranges: &[(&Path, u64, u64)], selected: &[usize], consume: impl FnMut(Projected) -> bool) {
    parallel_map(ranges, selected, |block| block, |block| block, consume);
}

/// `parallel_blocks` that also lets each loader `prepare` its blocks before
/// handing them over; blocks loaded on this thread go through `here`.
fn parallel_map<T: Send>(ranges: &[(&Path, u64, u64)], selected: &[usize],
    prepare: impl Fn(Projected) -> T + Sync, here: impl Fn(Projected) -> T,
    consume: impl FnMut(T) -> bool) {
    parallel_map_bounded(ranges, selected, usize::MAX, prepare, here, consume);
}

/// Run a parallel chunked loop over `0..total` using `query_pool()` when worthwhile.
pub(super) fn parallel_chunks<R: Send>(
    total: usize,
    min_chunk: usize,
    work: impl Fn(usize, usize) -> R + Sync,
) -> Vec<R> {
    if total < min_chunk * 2 {
        return vec![work(0, total)];
    }
    parallel_stripes(total / min_chunk, |lane, parts| {
        let chunk = total.div_ceil(parts);
        work((lane * chunk).min(total), ((lane + 1) * chunk).min(total))
    })
}

/// Assign one stripe to each available worker, including the caller.
pub(super) fn parallel_stripes<R: Send>(
    requested: usize,
    work: impl Fn(usize, usize) -> R + Sync,
) -> Vec<R> {
    let loaders = Loaders::acquire(requested - 1);
    if loaders.0 == 0 {
        return vec![work(0, 1)];
    }
    let parts = loaders.0 + 1;
    let slots: Vec<std::sync::Mutex<Option<R>>> = (0..loaders.0).map(|_| std::sync::Mutex::new(None)).collect();
    let mut first = None;
    let work = &work;
    run_scoped(loaders.0, &|lane| {
        *slots[lane].lock().unwrap() = Some(work(lane + 1, parts));
    }, || {
        first = Some(work(0, parts));
    });
    let mut out = Vec::with_capacity(parts);
    out.push(first.unwrap());
    for slot in slots {
        out.push(slot.into_inner().unwrap().unwrap());
    }
    out
}

fn parallel_map_bounded<T: Send>(ranges: &[(&Path, u64, u64)], selected: &[usize], max_lanes: usize,
    prepare: impl Fn(Projected) -> T + Sync, here: impl Fn(Projected) -> T,
    mut consume: impl FnMut(T) -> bool) {
    let loaders = parallel_lanes(ranges, max_lanes);
    if loaders.0 == 0 {
        let mut files = OpenSegments::default();
        for &(path, offset, end) in ranges {
            let mut more = true;
            files.blocks(path, offset, end, selected, |block| if more {more = consume(here(block));});
            if !more { return; }
        }
        return;
    }
    let lanes = loaders.0;
    let mut senders = Vec::with_capacity(lanes);
    let mut receivers = Vec::with_capacity(lanes);
    for _ in 0..lanes {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<T>>(1);
        senders.push(std::sync::Mutex::new(Some(tx)));
        receivers.push(rx);
    }
    let stopped = std::sync::atomic::AtomicBool::new(false);
    let senders = &senders;
    let prepare = &prepare;
    let stopped_ref = &stopped;
    run_scoped(lanes, &|lane| {
        let tx = senders[lane].lock().unwrap().take().unwrap();
        let mut files = OpenSegments::default();
        for &(path, offset, end) in ranges.iter().skip(lane).step_by(lanes) {
            if stopped_ref.load(std::sync::atomic::Ordering::Relaxed) { break; }
            let mut blocks = Vec::new();
            files.blocks(path, offset, end, selected, |block| blocks.push(prepare(block)));
            if tx.send(blocks).is_err() { break; }
        }
    }, move || {
        for i in 0..ranges.len() {
            for block in receivers[i % lanes].recv().expect("failed block load") {
                if !consume(block) {
                    stopped_ref.store(true, std::sync::atomic::Ordering::Relaxed);
                    return;
                }
            }
        }
    });
}

/// Work-stealing parallel block reduction across `ranges` on `query_pool()`.
/// Partitions contiguous slices of ranges per worker (good cache/time locality).
pub(super) fn parallel_reduce<R: Send>(
    ranges: &[(&Path, u64, u64)],
    selected: &[usize],
    init: impl Fn() -> R + Sync,
    fold: impl Fn(&mut R, usize, Projected) + Sync,
    mut merge: impl FnMut(R),
) {
    let loaders = parallel_lanes(ranges, usize::MAX);
    if loaders.0 == 0 {
        let mut acc = init();
        let mut files = OpenSegments::default();
        for (idx, &(path, offset, end)) in ranges.iter().enumerate() {
            files.blocks(path, offset, end, selected, |block| fold(&mut acc, idx, block));
        }
        merge(acc);
        return;
    }
    let bg = loaders.0;
    let workers = bg + 1;
    let chunk = ranges.len().div_ceil(workers);
    let results: Vec<std::sync::Mutex<Option<R>>> = (0..bg).map(|_| std::sync::Mutex::new(None)).collect();
    let mut local_acc = init();
    let work = |acc: &mut R, start_idx: usize, end_idx: usize| {
        let mut files = OpenSegments::default();
        for idx in start_idx..end_idx {
            let (path, offset, end) = ranges[idx];
            files.blocks(path, offset, end, selected, |block| fold(acc, idx, block));
        }
    };
    run_scoped(bg, &|lane| {
        let p = lane + 1;
        let a = (p * chunk).min(ranges.len());
        let b = ((p + 1) * chunk).min(ranges.len());
        let mut acc = init();
        work(&mut acc, a, b);
        *results[lane].lock().unwrap() = Some(acc);
    }, || work(&mut local_acc, 0, chunk.min(ranges.len())));
    merge(local_acc);
    for slot in results {
        if let Some(acc) = slot.into_inner().unwrap() {
            merge(acc);
        }
    }
}

/// Borrow dictionary cells only for the duration of a transaction sample.
/// Use the ordinary block reader so column hashes and memory limits still apply.
pub(super) fn read_transaction_timings(
    path: &Path, offset: u64, end: u64, window: std::ops::Range<i64>,
    consume: &mut impl FnMut(i64, Option<&str>, Option<bool>, Option<i32>),
) {
    projected_blocks(path, offset, end, &[0, 3, 4, 7], |block| {
        let Projected::Columns(mut columns, count) = block else {
            panic!("expected transaction columns");
        };
        let [times, names, outcomes, durations] = columns.as_mut_slice() else { unreachable!() };
        for _ in 0..count {
            crate::engine::memory::row();
            let time = times.next_number().expect("missing transaction timestamp");
            let name = names.next_bytes();
            let ok = outcomes.next_bytes();
            let duration = durations.next_number();
            if window.contains(&time) {
                consume(time, name.map(|n| std::str::from_utf8(n).unwrap()),
                        ok.map(|b| b[0] != 0), duration.map(|n| i32::try_from(n).unwrap()));
            }
        }
        for column in columns { column.finished(); }
    });
}

pub(super) fn checked_transaction_count(path:&Path, offset:u64, end:u64)->u64 {
    let mut total=0;
    projected_blocks(path,offset,end,&[0,2,3,4,7],|block| {
        let Projected::Columns(_, count)=block else {panic!("expected transaction columns");};
        total+=count as u64;
    });
    total
}

/// Decode the sealed transaction projection directly from the checked BTC3
/// column cursors. Both dictionary fields borrow their block for this call.
pub(super) fn read_transaction_summary(
    path: &Path,
    offset: u64,
    end: u64,
    mut consume: impl FnMut(i64, Option<&str>, Option<&str>, Option<bool>, Option<i32>),
) {
    projected_blocks(path, offset, end, &[0, 2, 3, 4, 7], |block| {
        let Projected::Columns(mut columns, count) = block else {
            panic!("expected transaction columns");
        };
        let [times, locations, names, outcomes, durations] = columns.as_mut_slice() else { unreachable!() };
        for _ in 0..count {
            crate::engine::memory::row();
            let t = times.next_number().expect("missing transaction timestamp");
            let location = locations.next_bytes();
            let name = names.next_bytes();
            let ok = outcomes.next_bytes();
            let duration = durations.next_number();
            if (0..i64::MAX).contains(&t) {
                consume(t, location.map(|b| std::str::from_utf8(b).unwrap()),
                        name.map(|b| std::str::from_utf8(b).unwrap()),
                        ok.map(|b| b[0] != 0), duration.map(|n| i32::try_from(n).unwrap()));
            }
        }
        for column in columns { column.finished(); }
    });
}

pub(super) enum Projected {
    Columns(Vec<ColumnCursor>, usize),
    Jvm(Vec<u8>),
}

fn projected_blocks(path:&Path,offset:u64,end:u64,selected:&[usize],consume:impl FnMut(Projected)) {
    let file=File::open(path).unwrap();let size=file.metadata().unwrap().len();
    projected_file_blocks(&file,size,offset,end,selected,&mut None,consume);
}

/// Segment files opened once per scan. Blocks of one run share a few
/// append-only segments; the length is taken when a file is first opened.
#[derive(Default)]
pub(in crate::engine) struct OpenSegments {
    files: Vec<(std::path::PathBuf, File, u64)>,
    decoder: FrameDecoder,
}
impl OpenSegments {
    /// `read_numeric_range` through this scan's open files.
    pub(in crate::engine) fn numeric(&mut self, path: &Path, offset: u64, end: u64, selected: &[usize], mut consume: impl FnMut(&[Option<i64>])) {
        self.blocks(path, offset, end, selected, |block| numeric_rows(block, &mut consume));
    }
    fn blocks(&mut self, path: &Path, offset: u64, end: u64, selected: &[usize], consume: impl FnMut(Projected)) {
        let i = match self.files.iter().position(|(p, ..)| p == path) {
            Some(i) => i,
            None => {
                if self.files.len() >= 16 { self.files.remove(0); }
                let file = File::open(path).unwrap();
                let size = file.metadata().unwrap().len();
                self.files.push((path.to_path_buf(), file, size));
                self.files.len() - 1
            }
        };
        let (_, file, size) = &self.files[i];
        projected_file_blocks(file, *size, offset, end, selected, &mut self.decoder, consume);
    }
}

fn projected_file_blocks(file:&File,size:u64,offset:u64,end:u64,selected:&[usize],decoder:&mut FrameDecoder,mut consume:impl FnMut(Projected)) {
    assert!(selected.windows(2).all(|w| w[0] < w[1]));
    assert!(offset<=end && end<=size);
    let mut f=BlockReader::new(file,offset,end);
    while f.pos<end {
        let h:[u8;4]=f.array();
        if &h == jvm::MAGIC {
            consume(Projected::Jvm(jvm::read(&mut f)));
            continue;
        }
        assert_eq!(&h,b"BTC3");
        let n=f.u32();assert!(n<=MAX_ROWS);
        let width=f.u32();assert!(width<128);
        assert!(selected.iter().all(|&i|i<width));
        let mut columns=Vec::with_capacity(selected.len());
        for i in 0..width {
            let raw=f.u32();
            let len=f.u32();
            let hash:[u8;32]=f.array();
            assert!(f.pos+len as u64<=end,"truncated column");
            if selected.binary_search(&i).is_err() {f.skip(len);continue;}
            crate::engine::memory::allocation(raw.saturating_mul(2).saturating_add(len).saturating_add(n.saturating_mul(16)));let mut z=vec![0;len];f.fill(&mut z);
            let admission = match cache::probe(&hash,raw,&z,true) {
                Ok(data) => {
                    columns.push(ColumnCursor::new(data,n));
                    continue;
                }
                Err(admit) => admit,
            };
            let b=decompress_exact(&z,raw,decoder);
            assert_eq!(Sha256::digest(&b).as_slice(),hash);
            let data=std::sync::Arc::new(b);
            if let Some(admit)=admission {admit.save_verified(data.clone());}
            columns.push(ColumnCursor::new(data,n));
        }
        consume(Projected::Columns(columns,n));
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn query_workers_finish_before_propagating_panics() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let finished = AtomicUsize::new(0);
        let worker = |_| { finished.fetch_add(1, Ordering::SeqCst); };
        assert!(std::panic::catch_unwind(|| run_scoped(2, &worker, || panic!("local"))).is_err());
        assert_eq!(finished.load(Ordering::SeqCst), 2);
        assert!(std::panic::catch_unwind(|| {
            run_scoped(1, &|_| panic!("worker"), || {});
        }).is_err());
        run_scoped(1, &worker, || {});
        assert_eq!(finished.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn null_dictionary_delta_extremes() {
        let cols: Vec<(String, String)> =
            vec![("i".into(), "bigint".into()), ("s".into(), "text".into())];
        let rows = vec![
            vec![Some(i64::MAX.to_be_bytes().to_vec()), Some(vec![])],
            vec![None, None],
            vec![
                Some(i64::MIN.to_be_bytes().to_vec()),
                Some(b"repeated".to_vec()),
            ],
            vec![
                Some(0i64.to_be_bytes().to_vec()),
                Some(b"repeated".to_vec()),
            ],
        ];
        let mut actual = vec![vec![]; rows.len()];
        for i in 0..2 {
            decode(&encode(&rows, i, &cols[i].1), &mut actual)
        }
        assert_eq!(rows, actual);
        let mut cursors:Vec<_>=(0..2).map(|i|ColumnCursor::new(encode(&rows,i,&cols[i].1),rows.len())).collect();
        let streamed:Vec<Row>=(0..rows.len()).map(|_|cursors.iter_mut().map(ColumnCursor::next).collect()).collect();
        assert_eq!(streamed,rows);for c in cursors {c.finished();}
    }
    #[test]
    fn window_keeps_delta_state_across_skipped_rows() {
        let path = std::env::temp_dir().join(format!("bt-window-{}.btc", std::process::id()));
        let cols = vec![
            ("time".into(), "timestamp with time zone".into()),
            ("name".into(), "text".into()),
            ("end".into(), "timestamp with time zone".into()),
            ("value".into(), "integer".into()),
        ];
        let rows: Vec<Row> = [0i64, 3, 5, 2, 1].into_iter().map(|t| vec![
            Some(t.to_be_bytes().to_vec()),
            (t != 3).then(|| b"test".to_vec()),
            Some((t + 13).to_be_bytes().to_vec()),
            (t != 2).then(|| (t as i32).to_be_bytes().to_vec()),
        ]).collect();
        write(&mut File::create(&path).unwrap(), &rows, &cols, 1);
        let end = fs::metadata(&path).unwrap().len();
        for range in [2..5, 0..6, 2..2, 8..10, 5..6] {
            let expected: Vec<_> = rows.iter()
                .filter(|row| range.contains(&int64(&row[0])))
                .cloned().collect();
            let mut actual = Vec::new();
            read_projected_window(&path, 0, end, &[0, 1, 2, 3], Some(range), |r| actual.push(r));
            assert_eq!(actual, expected);
        }
        fs::remove_file(path).unwrap();
    }
    #[test]
    #[cfg(any(feature = "breaktest", not(feature = "generic")))]
    fn compact_request_payloads_preserve_dense_and_nullable_numeric_projections() {
        let path = std::env::temp_dir().join(format!("bt-dense-{}.btc", std::process::id()));
        let cols = raw_columns();
        let data = [
            [
                Some(0),
                Some(17),
                Some(i32::MIN as i64),
                Some(8000),
                None,
                Some(8),
                Some(10),
            ],
            [
                Some(1),
                Some(19),
                Some(i32::MAX as i64),
                Some(1),
                None,
                None,
                Some(12),
            ],
            [
                Some(2),
                Some(21),
                Some(0),
                Some(0),
                Some(0),
                Some(9),
                Some(9),
            ],
        ];
        // Synthesize a legacy v0.5.0 DENSE_I32 block to verify read backwards compatibility.
        let mut bytes = Vec::new();
        bytes.extend(b"BTC3");
        bytes.extend(u32b(data.len()));
        bytes.extend(u32b(cols.len()));
        for (col, (_, kind)) in cols.iter().enumerate() {
            let delta = kind == "timestamp with time zone";
            let dense = matches!(col, 2 | 3 | 5) && data.iter().all(|r| r[col].is_some());
            let base = if delta { 0 } else { data.iter().filter_map(|r| r[col]).min().unwrap_or(0) };
            let mut b = Vec::new();
            b.push(if dense { DENSE_I32 } else if kind == "integer" { 4 } else if delta { 8 } else { 9 });
            if !delta { b.extend(base.to_be_bytes()); }
            let mut prev = 0i64;
            for r in &data {
                if dense {
                    put((r[col].unwrap() - base) as u64, &mut b);
                } else if let Some(x) = r[col] {
                    b.push(1);
                    put(if delta { zig(x.wrapping_sub(prev)) } else { (x as i128 - base as i128) as u64 }, &mut b);
                    prev = x;
                } else {
                    b.push(0);
                }
            }
            let z = zstd::encode_all(b.as_slice(), 3).unwrap();
            bytes.extend(u32b(b.len()));
            bytes.extend(u32b(z.len()));
            bytes.extend(Sha256::digest(&b));
            bytes.extend(z);
        }
        let mut frame = &bytes[12..];
        for expected in [8, 4, DENSE_I32, DENSE_I32, 4, 4, 4] {
            assert_eq!(read_column(&mut frame, &mut None)[0], expected);
        }
        let mut rows = vec![];
        read_stream(bytes.as_slice(), |row| rows.push(row));
        let legacy = encode_numeric(data.len(), &cols, 3, |r, c| data[r][c]);
        let mut reference = vec![];
        read_stream(legacy.as_slice(), |row| reference.push(row));
        assert_eq!(rows, reference);
        let mut mixed = legacy;
        mixed.extend(bytes);
        fs::write(&path, &mixed).unwrap();
        let mut projected = vec![];
        read_numeric_range(&path, 0, mixed.len() as u64, &[0, 1, 2, 3, 5], |row| {
            projected.push(row.to_vec())
        });
        assert_eq!(
            projected,
            data.iter()
                .cycle()
                .take(6)
                .map(|r| vec![r[0], r[1], r[2], r[3], r[5]])
                .collect::<Vec<_>>()
        );
        fs::remove_file(path).unwrap();
    }
    #[test]
    fn reused_workspaces_preserve_legacy_frames_and_projected_reads() {
        let mut decoder = None;
        let mut context = ColumnEncoder::create();
        for size in [1, 4096, 1 << 20, (1 << 20) + 1, 200] {
            let raw: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            for level in [3, 1, 3] {
                let frame = compress_column(&mut context, &raw, level);
                assert!(frame == zstd::encode_all(&raw[..], level).unwrap(), "changed frame at {size}");
                assert_eq!(zstd::decode_all(&frame[..]).unwrap(), raw);
                assert_eq!(decompress_exact(&frame, size, &mut decoder), raw);
            }
        }
    }

    #[test]
    fn direct_numeric_writer_preserves_btc3_bytes() {
        let columns=vec![("time".into(),"timestamp with time zone".into()),("value".into(),"integer".into()),("big".into(),"bigint".into())];
        let values=[[Some(i64::MAX),Some(i32::MIN as i64),Some(i64::MIN)],[Some(i64::MIN),None,Some(i64::MAX)],[Some(0),Some(i32::MAX as i64),None],[None,Some(0),Some(0)]];
        let values:Vec<_>=(0..65536).map(|i|values[i%values.len()]).collect();
        let rows:Vec<Row>=values.iter().map(|r|r.iter().enumerate().map(|(i,v)|v.map(|x|if i==1 {(x as i32).to_be_bytes().to_vec()} else {x.to_be_bytes().to_vec()})).collect()).collect();
        let root=std::env::temp_dir().join(format!("bt-numeric-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));fs::create_dir(&root).unwrap();
        let a=root.join("rows.btc");let b=root.join("packed.btc");
        write(&mut File::create(&a).unwrap(),&rows,&columns,3);
        write_numeric(&mut File::create(&b).unwrap(),values.len(),&columns,3,|r,c|values[r][c]);
        assert_eq!(fs::read(&a).unwrap(),fs::read(&b).unwrap());
        let mut actual=vec![];read(&b,|r|actual.push(r));assert_eq!(actual,rows);
        fs::remove_dir_all(root).unwrap();
    }
}

/// Project numeric columns directly into contiguous nullable integer arrays.
/// Omitted columns are skipped by seek; selected columns retain checksum validation.
#[cfg(any(test, feature = "experiments"))]
pub fn numeric_block(f: &mut File, selected: &[usize]) -> (Vec<Vec<Option<i64>>>, u64) {
    use std::io::{Seek,SeekFrom};
    let mut h=[0;4];f.read_exact(&mut h).unwrap();assert_eq!(&h,b"BTC3");
    f.read_exact(&mut h).unwrap();let n=u32::from_be_bytes(h) as usize;assert!(n<=MAX_ROWS);
    f.read_exact(&mut h).unwrap();let width=u32::from_be_bytes(h) as usize;assert!(width<128);
    let mut columns=vec![vec![];width];let mut bytes=12;
    for (i,column) in columns.iter_mut().enumerate() {
        f.read_exact(&mut h).unwrap();let raw=u32::from_be_bytes(h) as usize;
        f.read_exact(&mut h).unwrap();let len=u32::from_be_bytes(h) as usize;

        let mut hash=[0;32];f.read_exact(&mut hash).unwrap();bytes+=40;
        if !selected.contains(&i) {f.seek(SeekFrom::Current(len as i64)).unwrap();continue;}
        crate::engine::memory::allocation(raw.saturating_mul(2).saturating_add(len).saturating_add(n.saturating_mul(16)));let mut z=vec![0;len];f.read_exact(&mut z).unwrap();bytes+=len as u64;
        let decoded=decompress_exact(&z,raw,&mut None);assert_eq!(Sha256::digest(&decoded).as_slice(),hash);
        let mut cursor=ColumnCursor::new(decoded,n);
        column.reserve(n);
        for _ in 0..n {column.push(cursor.next_number());}
        cursor.finished();
    }
    (columns,bytes)
}

#[cfg(test)] mod projected_tests {
    use super::*;
    use std::io::Seek;
    #[test] fn projected_numeric_preserves_nulls_and_extremes() {
        let p=std::env::temp_dir().join(format!("bt-projected-{}",std::process::id()));
        let mut f=File::options().read(true).write(true).create_new(true).open(&p).unwrap();
        let rows=vec![vec![i64cell(i64::MIN),i32cell(-123),Some(b"skipped-text".to_vec())],vec![None,None,None],vec![i64cell(i64::MAX),i32cell(i32::MAX),Some(b"other-text".to_vec())]];
        write(&mut f,&rows,&columns(&[("t","timestamp with time zone"),("n","integer"),("text","text")]),3);
        f.rewind().unwrap();let (c,bytes)=numeric_block(&mut f,&[0,1]);
        assert_eq!(c[0],vec![Some(i64::MIN),None,Some(i64::MAX)]);assert_eq!(c[1],vec![Some(-123),None,Some(i32::MAX as i64)]);
        assert!(c[2].is_empty());assert!(bytes<f.metadata().unwrap().len());drop(f);
        let mut streamed=vec![];read_numeric_range(&p,0,fs::metadata(&p).unwrap().len(),&[0,1],|r|streamed.push(r.to_vec()));
        assert_eq!(streamed,vec![vec![Some(i64::MIN),Some(-123)],vec![None,None],vec![Some(i64::MAX),Some(i32::MAX as i64)]]);
        fs::remove_file(p).unwrap();
    }
}

#[cfg(test)] mod selective_tests {
    use super::*;
    #[test] fn mixed_projection_matches_full_scan_across_blocks() {
        let p=std::env::temp_dir().join(format!("bt-selective-{}",std::process::id()));
        let cols=vec![("t".into(),"bigint".into()),("body".into(),"text".into()),("name".into(),"text".into())];
        let rows=vec![vec![i64cell(i64::MIN),Some(vec![b'x';100_000]),None],vec![None,None,Some(vec![])],vec![i64cell(i64::MAX),Some(vec![]),Some(b"repeat".to_vec())]];
        let mut f=File::create(&p).unwrap();write(&mut f,&rows,&cols,1);write(&mut f,&rows,&cols,1);drop(f);
        let mut full=vec![];read(&p,|r|full.push(vec![r[0].clone(),r[2].clone()]));
        let mut selected=vec![];read_projected(&p,&[0,2],|r|selected.push(r));assert_eq!(selected,full);
        // Corrupt only the excluded body: projection must not decompress it.
        use std::io::{Seek,SeekFrom};
        let mut f=File::options().read(true).write(true).open(&p).unwrap();f.seek(SeekFrom::Start(16)).unwrap();let mut h=[0;4];f.read_exact(&mut h).unwrap();let len=u32::from_be_bytes(h) as u64;
        f.seek(SeekFrom::Start(12+40+len+40)).unwrap();f.write_all(&[0,0,0,0]).unwrap();drop(f);
        let mut selected=vec![];read_projected(&p,&[0,2],|r|selected.push(r));assert_eq!(selected,full);
        std::fs::remove_file(p).unwrap();
    }
}

/// Convert a native block to Arrow-compatible little-endian buffers in memory.
/// The existing column cursor decodes BTC3 and validates its checksum. No transfer files.
pub(super) fn arrow_buffers(
    source: impl Read,
    schema: &[(String, String)],
    projection: u128,
    out: &mut impl Write,
) -> std::io::Result<()> {
    let (n, columns) = arrow_columns(source, schema, projection)?;
    out.write_all(&(n as u32).to_le_bytes())?;
    for column in &columns {
        for buffer in column {
            out.write_all(&u32::try_from(buffer.len()).unwrap().to_le_bytes())?;
            out.write_all(buffer)?;
        }
    }
    Ok(())
}
/// The row count and, for each projected column in schema order, its validity
/// bitmap, 32-bit offsets (variable-width types only) and values.
pub(super) fn arrow_columns(
    mut source: impl Read,
    schema: &[(String, String)],
    projection: u128,
) -> std::io::Result<(usize, Vec<[Vec<u8>; 3]>)> {
    let mut columns = Vec::new();
    let read_u32 = |r: &mut dyn Read| -> std::io::Result<u32> {
        let mut b = [0; 4];
        r.read_exact(&mut b)?;
        Ok(u32::from_be_bytes(b))
    };
    let mut magic = [0; 4];
    source.read_exact(&mut magic)?;
    assert_eq!(&magic, b"BTC3");
    let n = read_u32(&mut source)? as usize;
    assert!(n <= MAX_ROWS);
    assert_eq!(read_u32(&mut source)? as usize, schema.len());
    for (idx, (_, kind)) in schema.iter().enumerate() {
        let raw = read_u32(&mut source)? as usize;
        let size = read_u32(&mut source)? as usize;
        let mut hash = [0; 32];
        source.read_exact(&mut hash)?;
        if projection & (1u128 << idx) == 0 {
            let skipped =
                std::io::copy(&mut (&mut source).take(size as u64), &mut std::io::sink())?;
            if skipped != size as u64 {
                return Err(std::io::Error::other("short monitoring column"));
            }
            continue;
        }
        let mut buf = Vec::with_capacity(raw.min(4 << 20));
        zstd::Decoder::new((&mut source).take(size as u64))?
            .take(raw as u64 + 1)
            .read_to_end(&mut buf)?;
        assert_eq!(buf.len(), raw);
        assert_eq!(Sha256::digest(&buf).as_slice(), hash);
        let mut c = ColumnCursor::new(buf, n);
        let mut valid = vec![0u8; n.div_ceil(8)];
        let mut data = if kind == "boolean" {
            vec![0; n.div_ceil(8)]
        } else {
            Vec::new()
        };
        let mut offsets = Vec::new();
        let variable = matches!(kind.as_str(), "text" | "bytea" | "numeric");
        if variable {
            offsets.extend(0u32.to_le_bytes());
        }
        for i in 0..n {
            let v = c.next();
            if v.is_some() {
                valid[i / 8] |= 1 << (i % 8);
            }
            let b = v.as_deref();
            match kind.as_str() {
                "integer" => data.extend(b.map_or(0, i32v).to_le_bytes()),
                "bigint" | "timestamp with time zone" | "double precision" => {
                    data.extend(b.map_or(0, i64v).to_le_bytes())
                }
                "boolean" => {
                    if b == Some(&[1]) {
                        data[i / 8] |= 1 << (i % 8);
                    }
                }
                _ => {
                    data.extend(b.unwrap_or(&[]));
                    offsets.extend(u32::try_from(data.len()).unwrap().to_le_bytes());
                }
            }
        }
        c.finished();
        columns.push([valid, offsets, data]);
    }
    Ok((n, columns))
}

mod projection;
