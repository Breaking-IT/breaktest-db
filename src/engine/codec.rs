//! v3: timestamp deltas, numeric frame-of-reference, dictionary byte columns; zstd 1/3.
use super::*;
pub(super) mod cache;
pub(super) mod jvm;
pub(super) mod adaptive;
mod requests;
pub(super) const MAX_ROWS: usize = 1_000_000;
fn put(mut x: u64, b: &mut Vec<u8>) {
    while x >= 128 {
        b.push((x as u8) | 128);
        x >>= 7;
    }
    b.push(x as u8);
}
fn get(b: &mut &[u8]) -> u64 {
    let mut x = 0;
    for shift in (0..=63).step_by(7) {
        let v = take(b, 1)[0];
        assert!(shift < 63 || v <= 1);
        x |= ((v & 127) as u64) << shift;
        if v < 128 {
            return x;
        }
    }
    panic!("varint overflow")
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
    if tag == 4 || tag == 8 || tag == 9 {
        let base = if tag == 8 { 0 } else { i64v(take(&mut b, 8)) };
        let mut previous = 0i64;
        for row in rows {
            let present = take(&mut b, 1)[0];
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
                Some(if tag == 4 {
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
struct ColumnCursor { data:std::sync::Arc<Vec<u8>>, pos:usize, tag:u8, base:i64, previous:i64, dictionary:Vec<Option<Vec<u8>>> }
impl ColumnCursor {
    fn new(data:impl Into<std::sync::Arc<Vec<u8>>>, rows:usize)->Self {
        let data=data.into();
        let mut b=data.as_slice();let tag=take(&mut b,1)[0];
        let mut base=0;let mut dictionary=vec![];
        if matches!(tag,4|8|9) {if tag!=8 {base=i64v(take(&mut b,8));}}
        else {assert_eq!(tag,0);let n=get(&mut b) as usize;assert!(n<=rows);dictionary.push(None);
            for _ in 0..n {let len=get(&mut b) as usize;dictionary.push(Some(take(&mut b,len).to_vec()));}}
        let pos=data.len()-b.len();Self{data,pos,tag,base,previous:0,dictionary}
    }
    fn next(&mut self)->Option<Vec<u8>> {
        let mut b=&self.data[self.pos..];
        let value=if self.tag==0 {self.dictionary[get(&mut b) as usize].clone()} else {
            let present=take(&mut b,1)[0];assert!(present<=1);
            if present==0 {None} else {let v=get(&mut b);let x=if self.tag==8 {self.previous.wrapping_add(unzig(v))} else {i64::try_from(self.base as i128+v as i128).unwrap()};self.previous=x;
                Some(if self.tag==4 {i32::try_from(x).unwrap().to_be_bytes().to_vec()} else {x.to_be_bytes().to_vec()})}
        };self.pos=self.data.len()-b.len();value
    }
    fn next_bytes(&mut self) -> Option<&[u8]> {
        assert_eq!(self.tag, 0);
        let mut input = &self.data[self.pos..];
        let index = get(&mut input) as usize;
        self.pos = self.data.len() - input.len();
        self.dictionary[index].as_deref()
    }
    fn skip_cell(&mut self) {
        if self.tag == 0 {
            let mut input = &self.data[self.pos..];
            let index = get(&mut input) as usize;
            assert!(index < self.dictionary.len());
            self.pos = self.data.len() - input.len();
        } else {
            self.next_number();
        }
    }
    fn next_number(&mut self)->Option<i64> {
        let mut input = &self.data[self.pos..];
        let value = requests::number(&mut input, self.tag, self.base, &mut self.previous);
        self.pos = self.data.len() - input.len();
        value
    }
    fn finished(&self) {assert_eq!(self.pos,self.data.len());}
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
    let encode=|col:usize| {
        let kind=&columns[col].1;
        assert!(matches!(kind.as_str(),"integer"|"bigint"|"timestamp with time zone"));
        let delta=kind=="timestamp with time zone";let mut b=vec![if kind=="integer" {4} else if delta {8} else {9}];
        let base=if delta {0} else {(0..n).filter_map(|r|value(r,col)).min().unwrap_or(0)};
        if !delta {b.extend(base.to_be_bytes());}let mut previous=0i64;
        for r in 0..n {match value(r,col) {None=>b.push(0),Some(x)=>{b.push(1);put(if delta {zig(x.wrapping_sub(previous))} else {(x as i128-base as i128) as u64},&mut b);previous=x;}}}
        let z=zstd::encode_all(b.as_slice(),level).unwrap();
        (b.len(),Sha256::digest(&b),z)
    };
    let mut emit=|(len,hash,z):(usize,_,Vec<u8>)| {out.extend(u32b(len));out.extend(u32b(z.len()));out.extend(hash);out.extend(z);};
    // Bound concurrent scratch buffers and preserve the exact ordered format.
    // Large packed blocks have independent numeric columns; use spare cores.
    let workers=if n>=65536 {std::thread::available_parallelism().map_or(1,|n|n.get()).min(4).min(columns.len())} else {1};
    if workers==1 {
        for col in 0..columns.len() {emit(encode(col));}
        return out;
    }
    for base in (0..columns.len()).step_by(workers) {
        let encoded=std::thread::scope(|scope| {
            let tasks:Vec<_>=(base..(base+workers).min(columns.len())).map(|col|scope.spawn(move || encode(col))).collect();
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
    for (i, (_, kind)) in columns.iter().enumerate() {
        let b = encode(rows, i, kind);
        let z = zstd::encode_all(b.as_slice(), level).unwrap();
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

/// Decompress one column frame whose decoded size is recorded in its header.
/// One call into a reused per-thread context, straight into an exact-size
/// buffer. A frame that decodes to more or fewer bytes than `raw` panics, as
/// the streaming reader's length check did.
pub(super) fn decompress_exact(z: &[u8], raw: usize) -> Vec<u8> {
    // Columns are small. Do not reserve an implausible header size up
    // front: stream such a frame and let the length check reject it.
    if raw > 64 << 20 {
        let mut b = Vec::new();
        zstd::stream::read::Decoder::with_buffer(z).unwrap()
            .take(raw as u64 + 1).read_to_end(&mut b).unwrap();
        assert_eq!(raw, b.len());
        return b;
    }
    thread_local! {
        static CONTEXT: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> =
            const { std::cell::RefCell::new(None) };
    }
    let mut b = Vec::with_capacity(raw);
    CONTEXT.with(|context| {
        let mut context = context.borrow_mut();
        let d = context.get_or_insert_with(|| zstd::bulk::Decompressor::new().unwrap());
        d.decompress_to_buffer(z, &mut b).expect("column frame does not match its size");
    });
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

fn read_column(f: &mut impl Read) -> Vec<u8> {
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
    let b = decompress_exact(&z, raw);
    assert_eq!(Sha256::digest(&b).as_slice(), hash);
    b
}
pub fn read_stream(mut f: impl Read, mut consume: impl FnMut(Row)) {
    loop {
        let mut h = [0; 4];
        match f.read(&mut h).unwrap() {
            0 => break,
            4 => {}
            _ => panic!("short header"),
        };
        if &h == b"BTC4" {
            adaptive::read(&mut f, &mut consume);
            continue;
        }
        if &h == jvm::MAGIC {
            jvm::expand(&jvm::read(&mut f), &[0,1,2,3,4,5,6,7,8], &mut consume);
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
            let b = read_column(&mut f);
            columns.push(ColumnCursor::new(b,n));
        }
        for _ in 0..n {crate::engine::memory::row();consume(columns.iter_mut().map(ColumnCursor::next).collect());}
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

/// Row predicate a loader may apply before handing rows over.
pub(in crate::engine) type Keep<'a> = &'a (dyn Fn(&[Option<i64>]) -> bool + Sync);

/// `read_numeric_range` over consecutive block ranges, rows in the same order.
/// Stops after the block in which `consume` first returns false. With `keep`,
/// rows it rejects may be left out: callers must not rely on seeing them.
pub(super) fn read_numeric_ranges(ranges: &[(&Path, u64, u64)], selected: &[usize], keep: Option<Keep>,
    mut consume: impl FnMut(&[Option<i64>]) -> bool) {
    // Loaders also decode small blocks (pre-aggregated streams), so the
    // consumer only merges. Large raw blocks stay lazily decoded, keeping
    // blocks in flight at their compressed-column footprint, unless a
    // selective `keep` shrinks them while decoding.
    enum Rows { Decoded(Vec<Option<i64>>, usize), Lazy(Projected) }
    const DECODE_VALUES: usize = 1 << 16;
    let mut more = true;
    parallel_map(ranges, selected, |block| match &block {
        Projected::Columns(columns, count) if !columns.is_empty()
            && (keep.is_some() || count * columns.len() <= DECODE_VALUES) => {
            let width = columns.len();
            let mut values = Vec::with_capacity(if keep.is_some() { 0 } else { count * width });
            numeric_rows(block, &mut |row| if keep.is_none_or(|keep| keep(row)) { values.extend_from_slice(row); });
            Rows::Decoded(values, width)
        }
        _ => Rows::Lazy(block),
    }, Rows::Lazy, |rows| {
        match rows {
            Rows::Decoded(values, width) => for row in values.chunks_exact(width) {
                if !more { break; }
                more = consume(row);
            },
            Rows::Lazy(block) => numeric_rows(block, &mut |values| if more {more = consume(values);}),
        }
        more
    });
}

fn numeric_rows(block: Projected, consume: &mut impl FnMut(&[Option<i64>])) {
    let Projected::Columns(mut columns, count) = block else {
        panic!("numeric projection requires numeric columns");
    };
    if requests::scan(&columns, count, consume) {
        return;
    }
    let mut values = vec![None; columns.len()];
    for _ in 0..count {
        crate::engine::memory::row();
        for (value, column) in values.iter_mut().zip(&mut columns) {
            *value = column.next_number();
        }
        consume(&values);
    }
    for column in columns {
        column.finished();
    }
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
struct Loaders(usize);
impl Loaders {
    fn acquire(want: usize) -> Self {
        use std::sync::atomic::Ordering;
        let _ = SPARE_LOADERS.compare_exchange(usize::MAX,
            std::thread::available_parallelism().map_or(1, usize::from).saturating_sub(2).min(8),
            Ordering::Relaxed, Ordering::Relaxed);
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
        SPARE_LOADERS.fetch_add(self.0, std::sync::atomic::Ordering::Relaxed);
    }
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
    mut consume: impl FnMut(T) -> bool) {
    // A loader costs a thread, a zstd context and a block in flight. Only
    // pay that when there is enough compressed data to keep it busy.
    const BYTES_PER_LOADER: u64 = 512 << 10;
    let bytes: u64 = ranges.iter().map(|&(_, offset, end)| end - offset).sum();
    let want = (ranges.len().saturating_sub(1)).min((bytes / BYTES_PER_LOADER) as usize);
    let loaders = if ranges.len() >= 3 && want > 0 { Loaders::acquire(want) } else { Loaders(0) };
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
    let prepare = &prepare;
    std::thread::scope(|scope| {
        let mut receivers = Vec::with_capacity(lanes);
        for lane in 0..lanes {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<T>>(1);
            receivers.push(rx);
            scope.spawn(move || {
                let mut files = OpenSegments::default();
                for &(path, offset, end) in ranges.iter().skip(lane).step_by(lanes) {
                    let mut blocks = Vec::new();
                    files.blocks(path, offset, end, selected, |block| blocks.push(prepare(block)));
                    if tx.send(blocks).is_err() { break; }
                }
            });
        }
        for i in 0..ranges.len() {
            // A loader that panicked drops its sender; fail this read the same way.
            for block in receivers[i % lanes].recv().expect("failed block load") {
                if !consume(block) { return; }
            }
        }
    });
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

enum Projected {
    Columns(Vec<ColumnCursor>, usize),
    Jvm(Vec<u8>),
}

fn projected_blocks(path:&Path,offset:u64,end:u64,selected:&[usize],consume:impl FnMut(Projected)) {
    let file=File::open(path).unwrap();let size=file.metadata().unwrap().len();
    projected_file_blocks(&file,size,offset,end,selected,consume);
}

/// Segment files opened once per scan. Blocks of one run share a few
/// append-only segments; the length is taken when a file is first opened.
#[derive(Default)]
pub(in crate::engine) struct OpenSegments(Vec<(std::path::PathBuf, File, u64)>);
impl OpenSegments {
    /// `read_numeric_range` through this scan's open files.
    pub(in crate::engine) fn numeric(&mut self, path: &Path, offset: u64, end: u64, selected: &[usize], mut consume: impl FnMut(&[Option<i64>])) {
        self.blocks(path, offset, end, selected, |block| numeric_rows(block, &mut consume));
    }
    fn blocks(&mut self, path: &Path, offset: u64, end: u64, selected: &[usize], consume: impl FnMut(Projected)) {
        let i = match self.0.iter().position(|(p, ..)| p == path) {
            Some(i) => i,
            None => {
                if self.0.len() >= 16 { self.0.remove(0); }
                let file = File::open(path).unwrap();
                let size = file.metadata().unwrap().len();
                self.0.push((path.to_path_buf(), file, size));
                self.0.len() - 1
            }
        };
        let (_, file, size) = &self.0[i];
        projected_file_blocks(file, *size, offset, end, selected, consume);
    }
}

fn projected_file_blocks(file:&File,size:u64,offset:u64,end:u64,selected:&[usize],mut consume:impl FnMut(Projected)) {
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
            let b=decompress_exact(&z,raw);
            assert_eq!(Sha256::digest(&b).as_slice(),hash);
            let data=std::sync::Arc::new(b);
            if let Some(admit)=admission {admit.save_live(data.clone());}
            columns.push(ColumnCursor::new(data,n));
        }
        consume(Projected::Columns(columns,n));
    }
}
#[cfg(test)]
mod tests {
    use super::*;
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
        let decoded=decompress_exact(&z,raw);assert_eq!(Sha256::digest(&decoded).as_slice(),hash);
        let mut b=decoded.as_slice();let tag=take(&mut b,1)[0];assert!([4,8,9].contains(&tag));
        let base=if tag==8 {0}else{i64v(take(&mut b,8))};let mut previous=0i64;
        column.reserve(n);
        for _ in 0..n {let present=take(&mut b,1)[0];assert!(present<=1);column.push(if present==0 {None}else{let v=get(&mut b);let x=if tag==8 {previous.wrapping_add(unzig(v))}else{i64::try_from(base as i128+v as i128).unwrap()};previous=x;Some(x)});}
        assert!(b.is_empty());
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
