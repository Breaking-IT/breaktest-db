//! Typed request batches for embedded and HTTP ingestion. This codec is never
//! used as the durable representation of a run.
use sha2::{Digest, Sha256};
use zstd::zstd_safe::{self, CParameter};

mod tags;
pub use tags::*;

pub const CONTENT_TYPE_V2: &str = "application/x-breaktest-binary-v2";
pub const CONTENT_TYPE: &str = "application/x-breaktest-binary-v1";
pub const MAX_WIRE: usize = 8 << 20;
pub const MAX_PLAIN: usize = 32 << 20;
pub const MAX_REQUESTS: usize = 262_144;
const MAX_SERIES: usize = 262_144;
const MAX_TABLES: usize = 128;
const MAX_ROWS: usize = 100_000;
const MAX_CELLS: usize = 1_000_000;
const MAGIC_V2: &[u8; 4] = b"BTI2";
const MAGIC: &[u8; 4] = b"BTI1";
const BLOCK: usize = 512;
const STRIDE: usize = 32;
const SIZE: &str = "413 native batch limit";
const BAD: &str = "400 invalid native batch";

pub type Row = Vec<Option<Vec<u8>>>;

pub type Batch = Decoded<TagSet>;

/// A native batch with the tag dictionary projected into the consumer's representation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Decoded<T> {
    /// One-based dictionary of sorted tag sets. Zero means no tags.
    pub tag_sets: Vec<T>,
    /// Sorted, sparse pairs of zero-based request index and metadata.
    pub metadata: Vec<(u32, TagSet)>,
    pub series: Vec<Series>,
    pub requests: Vec<Request>,
    pub tables: Vec<(String, Vec<Row>)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Series {
    pub run_id: String,
    pub location: String,
    pub transaction: Option<String>,
    pub sampler: String,
    pub success: bool,
    pub code: String,
    /// Batch-local reference into Batch::tag_sets. Zero means no tags.
    pub tag_set: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Request {
    pub time: i64,
    pub series: u32,
    pub sent: i32,
    pub received: i32,
    pub connect: Option<i32>,
    pub latency: i32,
    pub elapsed: i32,
}

fn bounded(value: usize, max: usize) -> Result<(), String> {
    if value > max {
        return Err(SIZE.into());
    }
    Ok(())
}

fn width(n: usize) -> Result<(), String> {
    if !(1..128).contains(&n) {
        return Err(BAD.into());
    }
    Ok(())
}

/// Check structural limits and dictionary references. The service must still
/// check run ownership and the schema of each auxiliary row.
pub fn validate(batch: &Batch) -> Result<(), String> {
    plain_len(batch).map(|_| ())
}

fn plain_len(batch: &Batch) -> Result<usize, String> {
    bounded(batch.series.len(), MAX_SERIES)?;
    bounded(batch.requests.len(), MAX_REQUESTS)?;
    bounded(batch.tables.len(), MAX_TABLES)?;
    if batch
        .requests
        .iter()
        .any(|r| r.series as usize >= batch.series.len())
    {
        return Err(BAD.into());
    }
    let mut total = 16 + STRIDE * batch.requests.len() + batch.annotation_len()?;
    bounded(total, MAX_PLAIN)?;
    let mut charge = |n: usize| {
        total = total.checked_add(n).ok_or(SIZE)?;
        bounded(total, MAX_PLAIN)
    };
    for s in &batch.series {
        if s.tag_set as usize > batch.tag_sets.len() {
            return Err(BAD.into());
        }
        charge(5 * 4 + 1)?;
        for n in [
            s.run_id.len(),
            s.location.len(),
            s.transaction.as_ref().map_or(0, String::len),
            s.sampler.len(),
            s.code.len(),
        ] {
            charge(n)?;
        }
    }
    let mut rows = 0;
    let mut cells = 0;
    for (name, data) in &batch.tables {
        charge(8)?;
        charge(name.len())?;
        rows += data.len();
        bounded(rows, MAX_ROWS)?;
        for row in data {
            width(row.len())?;
            cells += row.len();
            bounded(cells, MAX_CELLS)?;
            charge(1 + 4 * row.len())?;
            for cell in row.iter().flatten() {
                charge(cell.len())?;
            }
        }
    }
    Ok(total)
}

fn value(emit: &mut impl FnMut(&[u8]), data: Option<&[u8]>) {
    if let Some(bytes) = data {
        emit(&(bytes.len() as u32).to_le_bytes());
        emit(bytes);
    } else {
        emit(&u32::MAX.to_le_bytes());
    }
}

// One canonical representation for receipts and transport. Column blocks keep
// scratch bounded for direct ingestion and give Zstd long runs of like values.
fn emit_batch(b: &Batch, mut emit: impl FnMut(&[u8])) {
    emit(if b.has_annotations() { MAGIC_V2 } else { MAGIC });
    for count in [b.series.len(), b.requests.len(), b.tables.len()] {
        emit(&(count as u32).to_le_bytes());
    }
    for s in &b.series {
        value(&mut emit, Some(s.run_id.as_bytes()));
        value(&mut emit, Some(s.location.as_bytes()));
        value(&mut emit, s.transaction.as_deref().map(str::as_bytes));
        value(&mut emit, Some(s.sampler.as_bytes()));
        emit(&[s.success as u8]);
        value(&mut emit, Some(s.code.as_bytes()));
    }
    let mut scratch = [0u8; BLOCK * 8];
    for block in b.requests.chunks(BLOCK) {
        let mut previous = 0;
        for (r, slot) in block.iter().zip(scratch.as_chunks_mut::<8>().0) {
            slot.copy_from_slice(&r.time.wrapping_sub(previous).to_le_bytes());
            previous = r.time;
        }
        emit(&scratch[..block.len() * 8]);
        macro_rules! column {
            ($row:ident, $expr:expr) => {{
                let buf = &mut scratch[..block.len() * 4];
                for ($row, slot) in block.iter().zip(buf.as_chunks_mut::<4>().0) {
                    slot.copy_from_slice(&($expr).to_le_bytes());
                }
                emit(buf);
            }};
        }
        column!(r, r.series | ((r.connect.is_some() as u32) << 31));
        column!(r, r.sent);
        column!(r, r.received);
        column!(r, r.connect.unwrap_or(0));
        column!(r, r.latency);
        column!(r, r.elapsed);
    }
    for (name, rows) in &b.tables {
        value(&mut emit, Some(name.as_bytes()));
        emit(&(rows.len() as u32).to_le_bytes());
        for row in rows {
            emit(&[row.len() as u8]);
            for cell in row {
                value(&mut emit, cell.as_deref());
            }
        }
    }
    b.emit_annotations(emit);
}

/// SHA-256 of the uncompressed canonical batch without allocating a wire buffer.
pub fn digest(batch: &Batch) -> Result<[u8; 32], String> {
    validate(batch)?;
    let mut h = Sha256::new();
    emit_batch(batch, |part| h.update(part));
    Ok(h.finalize().into())
}

/// Scratch retained by one ordered source. A borrowed frame remains intact
/// across retries until the caller starts encoding its next batch.
#[derive(Default)]
pub struct Encoder {
    plain: Vec<u8>,
    wire: Vec<u8>,
    compressor: Option<zstd::bulk::Compressor<'static>>,
}

impl Encoder {
    fn prepare(&mut self, batch: &Batch) -> Result<(), String> {
        let len = plain_len(batch)?;
        self.plain.clear();
        self.plain.reserve(len);
        emit_batch(batch, |part| self.plain.extend_from_slice(part));
        debug_assert_eq!(self.plain.len(), len);
        Ok(())
    }

    /// Only for peers advertising native_v1_plain. Keep integrity protection
    /// without Zstd. The receiver also uses this hash as its retry identity.
    pub fn encode_plain(&mut self, batch: &Batch) -> Result<&[u8], String> {
        self.prepare(batch)?;
        bounded(self.plain.len() + 32, MAX_WIRE)?;
        let hash = Sha256::digest(&self.plain);
        self.plain.extend_from_slice(&hash);
        Ok(&self.plain)
    }

    pub fn encode(&mut self, batch: &Batch) -> Result<&[u8], String> {
        self.prepare(batch)?;
        let len = self.plain.len();
        if self.compressor.is_none() {
            let mut z = zstd::bulk::Compressor::new(1).map_err(|e| e.to_string())?;
            z.set_parameter(CParameter::WindowLog(18))
                .map_err(|e| e.to_string())?;
            z.set_parameter(CParameter::ChecksumFlag(true))
                .map_err(|e| e.to_string())?;
            self.compressor = Some(z);
        }
        self.wire.clear();
        self.wire.reserve(zstd_safe::compress_bound(len));
        self.compressor
            .as_mut()
            .unwrap()
            .compress_to_buffer(&self.plain, &mut self.wire)
            .map_err(|e| e.to_string())?;
        bounded(self.wire.len(), MAX_WIRE)?;
        Ok(&self.wire)
    }
}

pub fn encode(batch: &Batch) -> Result<Vec<u8>, String> {
    let mut encoder = Encoder::default();
    encoder.encode(batch)?;
    Ok(encoder.wire)
}

struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let (data, rest) = self.0.split_at_checked(n).ok_or(BAD)?;
        self.0 = rest;
        Ok(data)
    }
    fn count(&mut self) -> Result<usize, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
    }
    fn value(&mut self) -> Result<Option<&'a [u8]>, String> {
        let n = self.count()?;
        if n == u32::MAX as usize {
            return Ok(None);
        }
        self.take(n).map(Some)
    }
    fn text(&mut self) -> Result<Option<String>, String> {
        self.value()?
            .map(|bytes| {
                std::str::from_utf8(bytes)
                    .map(String::from)
                    .map_err(|_| BAD.into())
            })
            .transpose()
    }
    fn required(&mut self) -> Result<String, String> {
        self.text()?.ok_or_else(|| BAD.into())
    }
    fn requests(
        &mut self,
        out: &mut Vec<Request>,
        n: usize,
        dict_size: usize,
    ) -> Result<(), String> {
        let stamps = self.take(n * 8)?;
        let ids = self.take(n * 4)?;
        let sent = self.take(n * 4)?;
        let received = self.take(n * 4)?;
        let connect = self.take(n * 4)?;
        let latency = self.take(n * 4)?;
        let elapsed = self.take(n * 4)?;
        let mut time = 0i64;
        for i in 0..n {
            let col = |b: &[u8]| i32::from_le_bytes(b[i * 4..i * 4 + 4].try_into().unwrap());
            time = time.wrapping_add(i64::from_le_bytes(
                stamps[i * 8..i * 8 + 8].try_into().unwrap(),
            ));
            let tag = col(ids) as u32;
            let series = tag & 0x7fff_ffff;
            let present = tag >> 31 != 0;
            if series as usize >= dict_size || (!present && col(connect) != 0) {
                return Err(BAD.into());
            }
            out.push(Request {
                time,
                series,
                sent: col(sent),
                received: col(received),
                connect: present.then(|| col(connect)),
                latency: col(latency),
                elapsed: col(elapsed),
            });
        }
        Ok(())
    }
}

fn parse(bytes: &[u8]) -> Result<Batch, String> {
    parse_projected(bytes, tags::owned)
}
fn parse_projected<T>(
    bytes: &[u8],
    project: impl FnMut(&[(&str, &str)]) -> T,
) -> Result<Decoded<T>, String> {
    let mut c = Cursor(bytes);
    let magic = c.take(4)?;
    if magic != MAGIC && magic != MAGIC_V2 {
        return Err(BAD.into());
    }
    let ns = c.count()?;
    let nr = c.count()?;
    let nt = c.count()?;
    bounded(ns, MAX_SERIES)?;
    bounded(nr, MAX_REQUESTS)?;
    bounded(nt, MAX_TABLES)?;
    if c.0.len() < 21 * ns + nr * STRIDE + 8 * nt {
        return Err(BAD.into());
    }
    let mut series = Vec::with_capacity(ns);
    for _ in 0..ns {
        series.push(Series {
            run_id: c.required()?,
            location: c.required()?,
            transaction: c.text()?,
            sampler: c.required()?,
            success: match c.take(1)?[0] {
                0 => false,
                1 => true,
                _ => return Err(BAD.into()),
            },
            code: c.required()?,
            tag_set: 0,
        });
    }
    let mut requests = Vec::with_capacity(nr);
    let mut rem = nr;
    while rem > 0 {
        let chunk = rem.min(BLOCK);
        c.requests(&mut requests, chunk, ns)?;
        rem -= chunk;
    }
    let mut tables = Vec::with_capacity(nt);
    let mut rows_left = MAX_ROWS;
    let mut cells_left = MAX_CELLS;
    for _ in 0..nt {
        let name = c.required()?;
        let n = c.count()?;
        bounded(n, rows_left)?;
        rows_left -= n;
        if c.0.len() < 5 * n {
            return Err(BAD.into());
        }
        let mut rows = Vec::with_capacity(n);
        for _ in 0..n {
            let fields = c.take(1)?[0] as usize;
            width(fields)?;
            bounded(fields, cells_left)?;
            cells_left -= fields;
            let mut row = Vec::with_capacity(fields);
            for _ in 0..fields {
                row.push(c.value()?.map(<[u8]>::to_vec));
            }
            rows.push(row);
        }
        tables.push((name, rows));
    }
    let mut batch = Decoded {
        series,
        requests,
        tables,
        tag_sets: vec![],
        metadata: vec![],
    };
    if magic == MAGIC_V2 {
        c.annotations(&mut batch, project)?;
    } else if batch.has_annotations() {
        return Err(BAD.into());
    }
    if !c.0.is_empty() {
        return Err(BAD.into());
    }
    Ok(batch)
}

/// Accept a single bounded Zstd frame or a checksummed canonical batch.
pub fn decode(body: &[u8]) -> Result<Batch, String> {
    if body.starts_with(MAGIC) || body.starts_with(MAGIC_V2) {
        return decode_with_digest(body).map(|(batch, _)| batch);
    }
    parse(&decompress(body)?)
}

/// Decode and identify the same canonical bytes as [digest] with no second
/// columnization pass on HTTP. Parsing rejects noncanonical encodings.
pub fn decode_with_digest(body: &[u8]) -> Result<(Batch, [u8; 32]), String> {
    decode_projected(body, tags::owned)
}

/// Validate and project each tag set directly from borrowed wire strings.
/// The projection must be side-effect free: later bytes may still fail validation.
/// The returned receipt always covers the original canonical bytes.
pub fn decode_projected<T>(
    body: &[u8],
    project: impl FnMut(&[(&str, &str)]) -> T,
) -> Result<(Decoded<T>, [u8; 32]), String> {
    if body.starts_with(MAGIC) || body.starts_with(MAGIC_V2) {
        bounded(body.len(), MAX_WIRE)?;
        let (plain, checksum) = body.split_at(body.len().checked_sub(32).ok_or(BAD)?);
        let hash: [u8; 32] = Sha256::digest(plain).into();
        if checksum != hash {
            return Err(BAD.into());
        }
        return Ok((parse_projected(plain, project)?, hash));
    }
    let buf = decompress(body)?;
    let batch = parse_projected(&buf, project)?;
    Ok((batch, Sha256::digest(&buf).into()))
}

fn decompress(body: &[u8]) -> Result<Vec<u8>, String> {
    bounded(body.len(), MAX_WIRE)?;
    if zstd_safe::find_frame_compressed_size(body).map_err(|_| BAD)? != body.len() {
        return Err(BAD.into());
    }
    let size = zstd_safe::get_frame_content_size(body)
        .map_err(|_| BAD)?
        .ok_or(BAD)?;
    if size > MAX_PLAIN as u64 {
        return Err(SIZE.into());
    }
    thread_local! {
        static DECOMPRESSOR: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> =
            const { std::cell::RefCell::new(None) };
    }
    let mut buf = Vec::with_capacity(size as usize);
    DECOMPRESSOR.with(|cell| {
        let mut guard = cell.borrow_mut();
        let z = match guard.as_mut() {
            Some(z) => z,
            None => guard.insert(zstd::bulk::Decompressor::new().map_err(|_| BAD)?),
        };
        z.decompress_to_buffer(body, &mut buf).map_err(|_| BAD)?;
        Ok::<(), String>(())
    })?;
    if buf.len() as u64 != size {
        return Err(BAD.into());
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn plain_and_zstd_share_receipts_and_reject_corruption() {
        let mut encoder = Encoder::default();
        let mut b = Batch::default();
        b.tables
            .push(("events".into(), vec![vec![None, Some(vec![1, 2, 3])]]));
        let mut plain = encoder.encode_plain(&b).unwrap().to_vec();
        let compressed = encoder.encode(&b).unwrap();
        assert_eq!(
            decode_with_digest(&plain).unwrap(),
            decode_with_digest(compressed).unwrap()
        );
        assert_eq!(decode(&plain).unwrap(), b);
        for n in 0..plain.len() {
            assert!(decode(&plain[..n]).is_err());
        }
        plain[8] ^= 1;
        assert!(decode(&plain).is_err());
        plain.resize(MAX_WIRE + 1, 0);
        assert_eq!(decode(&plain).unwrap_err(), SIZE);
        b.tables[0].1[0][1] = Some(vec![1; MAX_WIRE]);
        assert_eq!(encoder.encode_plain(&b).unwrap_err(), SIZE);
        assert!(encoder.encode(&b).is_ok());
    }

    #[test]
    fn reusable_encoder_does_not_leak_prior_batches() {
        let mut encoder = Encoder::default();
        for n in [2049, 1, 0, 2049] {
            let b = fixture(n);
            let frame = encoder.encode(&b).unwrap();
            assert_eq!(decode(frame).unwrap(), b);
            assert_eq!(frame, encode(&b).unwrap());
        }
    }

    pub(super) fn fixture(n: usize) -> Batch {
        let first = Series {
            run_id: "run".into(),
            location: "test".into(),
            transaction: None,
            sampler: "api-λ".into(),
            success: true,
            code: "200".into(),
            tag_set: 0,
        };
        let second = Series {
            transaction: Some(String::new()),
            success: false,
            code: "503".into(),
            ..first.clone()
        };
        let requests = (0..n)
            .map(|i| Request {
                series: (i % 2) as u32,
                time: if i % 3 == 0 { i64::MIN } else { i64::MAX },
                sent: i as i32,
                received: 500,
                connect: if i % 3 == 0 { None } else { Some(i32::MIN) },
                latency: 31,
                elapsed: i32::MAX,
            })
            .collect();
        Batch {
            series: vec![first, second],
            requests,
            tables: vec![(
                "aux".into(),
                vec![vec![None, Some(vec![]), Some(vec![0, 255])]],
            )],
            ..Default::default()
        }
    }
    pub(super) fn plain(b: &Batch) -> Vec<u8> {
        let mut bytes = Vec::new();
        emit_batch(b, |x| bytes.extend_from_slice(x));
        bytes
    }
    #[test]
    fn exact_roundtrip_and_receipts() {
        for n in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 20_000] {
            let b = fixture(n);
            let wire = encode(&b).unwrap();
            let raw = plain(&b);
            assert_eq!(decode(&wire).unwrap(), b);
            assert_eq!(
                decode_with_digest(&wire).unwrap(),
                (b.clone(), digest(&b).unwrap())
            );
            assert_eq!(plain_len(&b).unwrap(), raw.len());
            assert_eq!(digest(&b).unwrap(), <[u8; 32]>::from(Sha256::digest(&raw)));
        }
        let b = fixture(2);
        let mut edit = b.clone();
        edit.requests[0].connect = Some(0);
        assert_ne!(digest(&edit), digest(&b));
        let mut edit = b.clone();
        edit.series[0].transaction = Some(String::new());
        assert_ne!(digest(&edit), digest(&b));
        let mut edit = b.clone();
        edit.tables[0].1[0][0] = Some(vec![]);
        assert_ne!(digest(&edit), digest(&b));
    }

    #[test]
    fn pinned_plain_encoding() {
        let b = Batch {
            series: vec![Series::default()],
            requests: vec![Request {
                time: 1,
                connect: Some(0),
                ..Default::default()
            }],
            tables: vec![],
            ..Default::default()
        };
        let reference = b"BTI1\x01\0\0\0\x01\0\0\0\0\0\0\0\
          \0\0\0\0\0\0\0\0\xff\xff\xff\xff\0\0\0\0\0\0\0\0\0\
          \x01\0\0\0\0\0\0\0\0\0\0\x80\
          \0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";
        assert_eq!(plain(&b), reference);
        assert_eq!(parse(reference).unwrap(), b);
    }

    #[test]
    fn truncation_trailing_bytes_corruption_and_counts() {
        let b = fixture(3);
        let mut bytes = plain(&b);
        for end in 0..bytes.len() {
            assert!(parse(&bytes[..end]).is_err());
        }
        bytes.push(0);
        assert!(parse(&bytes).is_err());
        bytes.pop();
        bytes[3] = b'2';
        assert!(parse(&bytes).is_err());
        for pos in [4, 8, 12] {
            let mut raw = plain(&b);
            raw[pos..pos + 4].fill(255);
            assert!(parse(&raw).is_err());
        }
        let mut wire = encode(&b).unwrap();
        assert!(decode(&wire[..wire.len() - 1]).is_err());
        assert!(decode(&[&wire[..], &wire[..]].concat()).is_err());
        *wire.last_mut().unwrap() ^= 1;
        assert!(decode(&wire).is_err());
    }

    #[test]
    fn structural_limits_match_input_paths() {
        let mut b = fixture(1);
        b.requests[0].series = 2;
        assert!(digest(&b).is_err());
        assert!(encode(&b).is_err());
        assert!(parse(&plain(&b)).is_err());
        let mut b = fixture(1);
        b.tables[0].1[0] = vec![None; 128];
        assert!(digest(&b).is_err());
        assert!(parse(&plain(&b)).is_err());
        let mut b = fixture(1);
        b.tables.clear();
        let mut raw = plain(&b);
        let request_start = raw.len() - STRIDE;
        raw[request_start + 20] = 1; // hidden payload in absent connect
        assert!(parse(&raw).is_err());
        assert!(decode(&vec![0; MAX_WIRE + 1]).is_err());
        let compressed = zstd::bulk::compress(&vec![0; MAX_PLAIN + 1], 1).unwrap();
        assert_eq!(decode(&compressed).unwrap_err(), SIZE);
    }

    #[test]
    fn canonical_decoding_rejects_noncanonical_values() {
        let series = Series {
            run_id: "r".into(),
            ..Default::default()
        };
        let b = Batch {
            series: vec![series],
            ..Default::default()
        };
        let mut bytes = plain(&b);
        bytes[20] = 0xff; // invalid run ID UTF-8
        assert!(parse(&bytes).is_err());
        bytes[20] = b'r';
        bytes[33] = 2; // invalid success flag
        assert!(parse(&bytes).is_err());
    }
}

#[cfg(test)]
mod tag_tests {
    use super::tests::{fixture, plain};
    use super::*;

    fn annotated(n: usize) -> Batch {
        let mut b = fixture(n);
        b.tag_sets.push(vec![
            ("device".into(), "mobile".into()),
            ("payload.type".into(), "utf8-λ".into()),
            ("service".into(), "checkout".into()),
        ]);
        b.series[0].tag_set = 1;
        b.metadata
            .push((1, vec![("request_id".into(), "unique".into())]));
        b
    }

    #[test]
    fn v2_receipts_and_dense_width() {
        let b = annotated(BLOCK + 2);
        let mut encoder = Encoder::default();
        let compressed = encoder.encode(&b).unwrap().to_vec();
        let frame = encoder.encode_plain(&b).unwrap();
        assert_eq!(b.content_type(), CONTENT_TYPE_V2);
        assert!(frame.starts_with(b"BTI2"));
        assert_eq!(frame.len() - 32, plain_len(&b).unwrap());
        assert_eq!(
            plain_len(&b).unwrap() - plain_len(&annotated(2)).unwrap(),
            32 * BLOCK
        );
        for bytes in [frame, &compressed] {
            assert_eq!(decode(bytes).unwrap(), b);
            assert_eq!(
                decode_with_digest(bytes).unwrap(),
                (b.clone(), digest(&b).unwrap())
            );
        }
        let mut edit = b.clone();
        edit.metadata[0].1[0].1.push('!');
        assert_ne!(digest(&edit), digest(&b));
        let mut edit = b.clone();
        edit.tag_sets[0][0].1.push('!');
        assert_ne!(digest(&edit), digest(&b));
        let mut edit = b.clone();
        edit.series[1].tag_set = 1;
        assert_ne!(digest(&edit), digest(&b));
        for only_metadata in [true, false] {
            let mut edit = b.clone();
            if only_metadata {
                edit.series[0].tag_set = 0;
                edit.tag_sets.clear();
            } else {
                edit.metadata.clear();
            }
            assert_eq!(decode(encoder.encode_plain(&edit).unwrap()).unwrap(), edit);
        }
        let mut b = b;
        b.series[0].tag_set = 0;
        b.tag_sets.clear();
        b.metadata.clear();
        assert_eq!(b.content_type(), CONTENT_TYPE);
        assert!(encoder.encode_plain(&b).unwrap().starts_with(b"BTI1"));
    }

    #[test]
    fn v2_truncation_and_invalid_mutations() {
        let b = annotated(3);
        let bytes = plain(&b);
        for n in 0..bytes.len() {
            assert!(parse(&bytes[..n]).is_err());
        }
        let trailer = bytes.len() - b.annotation_len().unwrap();
        for pos in [trailer, trailer + 4, trailer + 8, trailer + 16] {
            let mut buf = bytes.clone();
            buf[pos] = 255;
            assert!(parse(&buf).is_err());
        }
        let mut v1 = plain(&fixture(3));
        v1[3] = b'2';
        v1.extend_from_slice(&[0; 16]);
        assert!(parse(&v1).is_err());

        let invalid = |edit: fn(&mut Batch)| {
            let mut b = annotated(3);
            edit(&mut b);
            assert!(validate(&b).is_err());
            assert!(parse(&plain(&b)).is_err());
        };
        invalid(|b| b.series[1].tag_set = 2);
        invalid(|b| b.metadata[0].0 = 3);
        invalid(|b| b.metadata.push(b.metadata[0].clone()));
        invalid(|b| b.metadata[0].1.clear());
        invalid(|b| b.tag_sets[0].clear());
        invalid(|b| b.tag_sets[0].swap(0, 1));
        invalid(|b| b.tag_sets[0][0].0 = "payload.type".into());
        invalid(|b| b.tag_sets[0][0].0 = "location".into());
        invalid(|b| b.tag_sets[0][0].0 = "a".repeat(65));
        invalid(|b| b.tag_sets[0][0].0 = "0invalid".into());
        invalid(|b| b.metadata[0].1[0].1 = "a".repeat(1025));
        invalid(|b| {
            b.metadata[0].1 = (0..65)
                .map(|i| (format!("key{i:02}"), String::new()))
                .collect()
        });
        let mut b = fixture(2);
        b.series[1].tag_set = 1;
        assert!(validate(&b).is_err());
    }
}
