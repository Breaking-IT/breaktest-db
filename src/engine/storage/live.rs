//! Incremental publication of the shared column streams. Payloads are never rewritten.
//! A checkpoint syncs appended extents and publishes an immutable compressed delta.
//! A bounded stream/time index avoids re-reading checkpoint metadata per query.
mod reduce;
mod tags;
use super::*;
use std::io::{Seek, SeekFrom};

impl Files {
    pub(in crate::engine) fn write_packed(&mut self, name: &str, rows: &[PackedRaw]) {
        if rows.is_empty() {
            return;
        }
        let block = encode_packed(self.level, rows, (0..rows.len() as u32).collect());
        self.append_encoded(name, block);
    }
    /// Append a block encoded by `encode_packed` and publish its metadata.
    pub(in crate::engine) fn append_encoded(&mut self, name: &str, block: EncodedBlock) {
        self.append_columns(name, block, raw_columns());
    }
    pub(in crate::engine) fn append_columns(
        &mut self,
        name: &str,
        block: EncodedBlock,
        c: Vec<(String, String)>,
    ) {
        let _profile = crate::engine::profile::span("append_block");
        assert_eq!(self.mode, "breaktest-db");
        self.schemas.insert(name.into(), c.clone());
        self.ensure_open(name, &c);
        let key = if self.shared_segments {
            "segment"
        } else {
            name
        };
        let f = match self.open.get_mut(key).unwrap() {
            Writer::Columns(f) => f,
            #[cfg(feature = "experiments")]
            _ => unreachable!(),
        };
        let offset = f.metadata().unwrap().len();
        f.write_all(&block.bytes).unwrap();
        let end = offset + block.bytes.len() as u64;
        let path = &self.entries.iter().rev().find(|(n, _)| n == key).unwrap().1;
        self.blocks.push(json!({"stream":name,"file":path.file_name().unwrap().to_str().unwrap(),"offset":offset,"length":end-offset,"rows":block.rows,"min_time":block.min_time,"max_time":block.max_time,"ids":block.ids}));
        if end >= 128 * 1024 * 1024 {
            self.close(key);
        }
    }
}

pub(crate) const BLOCK_SECONDS: [i64; 4] = [1, 5, 10, 300];

// Metadata only: never cache decoded samples. Beyond the cap, retain the
// streaming reader, so endurance runs cannot grow this index without bound.
const INDEX_BUDGET: usize = 4 * 1024 * 1024;
#[derive(Clone)]
enum SeriesFilter {
    /// Exact shifted bitmask for blocks whose series ID span fits in 4096 IDs
    /// (zero false-positive block pruning for up to 4096 series per run).
    Bits { base_word: u32, words: std::sync::Arc<[u64]> },
    /// Fallback [lo, hi] range when the ID span exceeds 4096.
    Range(u32, u32),
}

#[derive(Clone)]
struct ReadBlock {
    file: std::sync::Arc<str>,
    offset: u64,
    length: u64,
    min: i64,
    max: i64,
    series: Option<SeriesFilter>,
}

// The existing ids field lists the series in each request block. Missing
// or unexpected metadata must always fall back to scanning the block.
fn series_filter(block: &Value) -> Option<SeriesFilter> {
    if block["stream"] != "requests_raw" { return None; }
    let ids = block["ids"].as_array()?;
    if ids.is_empty() || ids.len() > 4096 { return None; }
    let (mut lo, mut hi) = (u32::MAX, 0u32);
    for id in ids {
        let id = u32::try_from(id.as_u64()?).ok()?;
        lo = lo.min(id);
        hi = hi.max(id);
    }
    let base_word = lo >> 6;
    let end_word = hi >> 6;
    let n_words = (end_word - base_word) as usize + 1;
    if n_words <= 64 {
        let mut words = vec![0u64; n_words];
        for id in ids {
            let id = id.as_u64().unwrap() as u32;
            words[((id >> 6) - base_word) as usize] |= 1u64 << (id & 63);
        }
        Some(SeriesFilter::Bits { base_word, words: words.into() })
    } else {
        Some(SeriesFilter::Range(lo, hi))
    }
}

#[derive(Default)]
struct StreamIndex {
    blocks: Vec<ReadBlock>,
    filenames: BTreeMap<String, std::sync::Arc<str>>,
    bytes: usize,
}

#[derive(Default)]
struct ReadIndex {
    streams: BTreeMap<String, StreamIndex>,
    omitted: std::collections::BTreeSet<String>,
    bytes: usize,
    overflow: bool,
    // Coarsen adjacent inventory ranges in pairs at the cap. Even after
    // stream eviction, narrow queries can skip irrelevant persisted pages.
    pages: Vec<(i64, i64)>,
    stride: usize,
    generations: usize,
    has_error_blocks: bool,
    raw_bounds: Option<(i64,i64)>,
    raw_ids: std::collections::BTreeSet<u32>,
}
impl ReadIndex {
    fn needs_manifest(&self, name: &str) -> bool {
        self.overflow || self.omitted.contains(name)
    }

    fn candidates(&self, start: i64, end: i64) -> impl Iterator<Item = u64> + '_ {
        self.pages.iter().enumerate()
            .filter(move |(_, (lo, hi))| *lo < end && *hi >= start)
            .flat_map(|(i, _)| i * self.stride..((i + 1) * self.stride).min(self.generations))
            .map(|n| n as u64)
    }

    fn extend(&mut self, blocks: &[Value]) {
        self.stride = self.stride.max(1);
        if self.generations % self.stride == 0 {
            if self.pages.len() == 8192 {
                for i in 0..4096 {
                    let (a,b) = (self.pages[i*2], self.pages[i*2+1]);
                    self.pages[i] = (a.0.min(b.0), a.1.max(b.1));
                }
                self.pages.truncate(4096);
                self.stride *= 2;
            }
            self.pages.push((i64::MAX,i64::MIN));
        }
        self.generations += 1;
        let page = self.pages.last_mut().unwrap();
        for b in blocks {
            let lo = b["min_time"].as_i64().unwrap_or(i64::MIN);
            let hi = b["max_time"].as_i64().unwrap_or(i64::MAX);
            page.0 = page.0.min(lo);
            page.1 = page.1.max(hi);
            // Keep this even when the bounded stream index evicts descriptors.
            self.has_error_blocks |= b["stream"] == "requests_error";
            if b["stream"] == "requests_raw" {
                if lo != i64::MIN && hi != i64::MAX {
                    let (a,b) = self.raw_bounds.get_or_insert((lo,hi));
                    *a = (*a).min(lo);
                    *b = (*b).max(hi);
                }
                if let Some(ids) = b["ids"].as_array() {
                    self.raw_ids.extend(ids.iter().map(|id| u32::try_from(id.as_u64().unwrap()).unwrap()));
                }
            }
        }
        if self.overflow { return; }
        for block in blocks {
            let name = block["stream"].as_str().unwrap();
            if self.omitted.contains(name) { continue; }
            let file = block["file"].as_str().unwrap();
            let stream = self.streams.entry(name.to_owned()).or_default();
            // Charge Vec capacity headroom and intern segment names within the
            // stream, so evicting it also releases its filename allocations.
            let mut charge = 2 * std::mem::size_of::<ReadBlock>();
            if stream.blocks.is_empty() { charge += 256 + 2 * name.len(); }
            let shared = stream.filenames.get(file).cloned().unwrap_or_else(|| {
                charge += 256 + 2 * file.len();
                let shared: std::sync::Arc<str> = file.into();
                stream.filenames.insert(file.to_owned(), shared.clone());
                shared
            });
            let filter = series_filter(block);
            if let Some(SeriesFilter::Bits { ref words, .. }) = filter {
                charge += words.len() * 8;
            }
            stream.blocks.push(ReadBlock {
                series: filter,
                file: shared, offset: block["offset"].as_u64().unwrap(),
                length: block["length"].as_u64().unwrap(),
                min: block["min_time"].as_i64().unwrap_or(i64::MIN),
                max: block["max_time"].as_i64().unwrap_or(i64::MAX),
            });
            stream.bytes += charge;
            self.bytes += charge;
            if self.bytes > INDEX_BUDGET {
                let largest = self.streams.iter().max_by_key(|(_, s)| s.bytes).unwrap().0.clone();
                self.bytes -= self.streams.remove(&largest).unwrap().bytes;
                // Keep the name charged. This stream must use the complete
                // manifest on every subsequent query, including after appends.
                self.bytes += 128 + largest.len();
                self.omitted.insert(largest);
                if self.bytes > INDEX_BUDGET {
                    self.streams.clear();
                    self.omitted.clear();
                    self.overflow = true;
                    return;
                }
            }
        }
    }
}
// Fixed-width canonical request fields: avoid a heap allocation for every cell
// while a physical block is being assembled. Disk encoding/schema is unchanged.
#[derive(Clone, Copy)]
pub(crate) struct PackedRaw {
    pub(crate) time: i64,
    pub(crate) series: i32,
    // A bit per nullable integer keeps the full i32 range without storing five
    // separate Option discriminants in every buffered and in-flight request.
    values: [i32; 5],
    present: u8,
}
pub(crate) struct PreparedRaw {
    pub keys: Vec<Row>,
    pub hashes: Vec<u64>,
    pub rows: Vec<PackedRaw>,
    pub tag_values: BTreeMap<String, std::collections::HashSet<String>>,
    pub binding: Option<std::sync::Arc<std::sync::OnceLock<Vec<i32>>>>,
}
impl PackedRaw {
    pub(crate) fn new(time: i64, series: i32, cells: [Option<i32>; 5]) -> Self {
        let mut present = 0;
        let values = std::array::from_fn(|i| {
            present |= (cells[i].is_some() as u8) << i;
            cells[i].unwrap_or_default()
        });
        Self { time, series, values, present }
    }
    fn cell(&self, i: usize) -> Option<i32> {
        (self.present & (1 << i) != 0).then_some(self.values[i])
    }
    pub(super) fn value(&self, col: usize) -> Option<i64> {
        match col {
            0 => Some(self.time),
            1 => Some(self.series as i64),
            _ => self.cell(col - 2).map(i64::from),
        }
    }
    pub(crate) fn stats_values(&self) -> [Option<i32>; 5] {
        std::array::from_fn(|i| self.cell(4 - i))
    }
    // Time, series ID and nullable response time for scatter queries.
    fn timing(&self) -> [Option<i64>; 3] {
        [Some(self.time), Some(i64::from(self.series)), self.response().map(i64::from)]
    }
    pub(crate) fn response(&self) -> Option<i32> { self.cell(4) }
    pub(crate) fn from_borrowed(r: &[Option<&[u8]>], series: i32) -> Self {
        Self::new(i64::from_be_bytes(r[0].unwrap().try_into().unwrap()), series,
                  [6,7,9,10,11].map(|i| r[i].map(i32v)))
    }
    pub(crate) fn from_full(r: &Row, series: i32) -> Self {
        Self::new(int64(&r[0]), series, [6,7,9,10,11].map(|i| r[i].as_deref().map(i32v)))
    }
    pub(crate) fn from_row(r: &Row) -> Self {
        Self::new(int64(&r[0]), i32v(r[1].as_ref().unwrap()),
                  std::array::from_fn(|i| r[i+2].as_deref().map(i32v)))
    }
    fn row(&self, selected: Option<&[usize]>) -> Row {
        let len = selected.map_or(7, |v| v.last().unwrap() + 1);
        let mut r = vec![None; len];
        for (i, dst) in r.iter_mut().enumerate() {
            if selected.is_none_or(|v| v.contains(&i)) {
                *dst = match i {
                    0 => i64cell(self.time),
                    1 => i32cell(self.series),
                    _ => self.cell(i - 2).and_then(i32cell),
                };
            }
        }
        r
    }
}
// Doubled for Vec capacity growth; an accounting budget, not total process RSS.
/// Hash of a series key's cells, shared by decoding and series lookup.
pub(crate) fn key_hash<'a>(cells: impl Iterator<Item = Option<&'a [u8]>>) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = FxHasher::default();
    for c in cells {c.hash(&mut h);}
    h.finish()
}
pub(crate) use tags::SeriesDict;
// A live snapshot can outlast the arrival of new series. Share completed
// dictionary pages and copy at most the partial page on the next insertion.
const PAGE_ROWS: usize = 128;
#[derive(Clone, Default)]
pub(crate) struct SeriesRows {
    pub(crate) tag_index:std::sync::Arc<std::sync::OnceLock<crate::engine::live::tags::Index>>,
    pages: Vec<std::sync::Arc<Vec<Row>>>,
    len: usize,
}
impl SeriesRows {
    pub(crate) fn len(&self) -> usize { self.len }
    pub(crate) fn get(&self, id: usize) -> Option<&Row> {
        self.pages.get(id / PAGE_ROWS)?.get(id % PAGE_ROWS)
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Row> {
        self.from_id(0)
    }
    fn from_id(&self, first: usize) -> impl Iterator<Item = &Row> {
        self.pages[first / PAGE_ROWS..].iter().flat_map(|p| p.iter()).skip(first % PAGE_ROWS)
    }
}
impl std::ops::Index<usize> for SeriesRows {
    type Output = Row;
    fn index(&self, id: usize) -> &Row { self.get(id).unwrap() }
}
impl Extend<Row> for SeriesRows {
    fn extend<T: IntoIterator<Item = Row>>(&mut self, input: T) {
        // Append to an uncontended index. A reader pinning the previous
        // series pages must retain exactly its original postings and owners.
        if std::sync::Arc::get_mut(&mut self.tag_index).is_none() {
            self.tag_index = Default::default();
        }
        let mut index = std::sync::Arc::get_mut(&mut self.tag_index).unwrap().get_mut();
        for row in input {
            if let Some(idx) = index.as_mut() { idx.append(&row); }
            if self.len % PAGE_ROWS == 0 { self.pages.push(Default::default()); }
            std::sync::Arc::make_mut(self.pages.last_mut().unwrap()).push(row);
            self.len += 1;
        }
    }
}

// A read plan pins immutable chunks, not a copy of every matching sample.
// Only the final chunk can be partial. A concurrent append copies at most
// that chunk, preserving the original scan order and the reader's cut.
const CHUNK_ROWS: usize = 4096;
#[derive(Clone)]
struct Chunk {
    rows: Vec<PackedRaw>,
    min: i64,
    max: i64,
}
impl Chunk {
    fn overlaps(&self, start: i64, end: i64) -> bool {
        self.min < end && self.max >= start
    }
}
#[derive(Default)]
struct PackedRows {
    chunks: Vec<std::sync::Arc<Chunk>>,
    len: usize,
}
impl PackedRows {
    fn len(&self) -> usize { self.len }
    fn is_empty(&self) -> bool { self.len == 0 }
    fn iter(&self) -> impl Iterator<Item = &PackedRaw> {
        self.chunks.iter().flat_map(|c| &c.rows)
    }
    fn push(&mut self, row: PackedRaw) {
        if self.len % CHUNK_ROWS == 0 {
            self.chunks.push(std::sync::Arc::new(Chunk {
                rows: Vec::new(), min: row.time, max: row.time,
            }));
        }
        let chunk = std::sync::Arc::make_mut(self.chunks.last_mut().unwrap());
        chunk.min = chunk.min.min(row.time);
        chunk.max = chunk.max.max(row.time);
        chunk.rows.push(row);
        self.len += 1;
    }
    fn extend_slice(&mut self, mut slice: &[PackedRaw]) {
        while !slice.is_empty() {
            let rem = CHUNK_ROWS - (self.len % CHUNK_ROWS);
            let take = slice.len().min(rem);
            let (part, rest) = slice.split_at(take);
            slice = rest;
            let (mut lo, mut hi) = (part[0].time, part[0].time);
            for r in &part[1..] {
                lo = lo.min(r.time);
                hi = hi.max(r.time);
            }
            if self.len % CHUNK_ROWS == 0 {
                let cap = take.next_power_of_two().min(CHUNK_ROWS);
                let mut rows = Vec::with_capacity(cap);
                rows.extend_from_slice(part);
                self.chunks.push(std::sync::Arc::new(Chunk { rows, min: lo, max: hi }));
            } else {
                let chunk = std::sync::Arc::make_mut(self.chunks.last_mut().unwrap());
                chunk.min = chunk.min.min(lo);
                chunk.max = chunk.max.max(hi);
                let need = chunk.rows.len() + part.len();
                if need > chunk.rows.capacity() {
                    let cap = need.next_power_of_two().min(CHUNK_ROWS);
                    chunk.rows.reserve_exact(cap - chunk.rows.len());
                }
                chunk.rows.extend_from_slice(part);
            }
            self.len += take;
        }
    }
}
impl std::ops::Index<usize> for PackedRows {
    type Output = PackedRaw;
    fn index(&self, index: usize) -> &PackedRaw {
        &self.chunks[index / CHUNK_ROWS].rows[index % CHUNK_ROWS]
    }
}
/// Assign every series ID a unique dense rank grouped by its sampler name
/// (`row[0]`), so sub-block splits co-locate all generators of the same sampler
/// into one sub-block instead of scattering them across every sub-block.
fn sampler_ranks(series: &SeriesRows) -> Option<Vec<u32>> {
    let n = series.len();
    if n <= 1 || n > 4096 { return None; }
    let mut sampler_ids = HashMap::<Option<&[u8]>, u32, FxBuild>::default();
    let mut counts = Vec::<u32>::new();
    let mut groups = Vec::with_capacity(n);
    for row in series.iter() {
        let key = row.first().and_then(|c| c.as_deref());
        let g = *sampler_ids.entry(key).or_insert_with(|| {
            let id = counts.len() as u32;
            counts.push(0);
            id
        });
        counts[g as usize] += 1;
        groups.push(g);
    }
    let mut offsets = vec![0u32; counts.len()];
    let mut total = 0u32;
    for (slot, &c) in offsets.iter_mut().zip(&counts) {
        *slot = total;
        total += c;
    }
    let mut ranks = Vec::with_capacity(n);
    for g in groups {
        let slot = &mut offsets[g as usize];
        ranks.push(*slot);
        *slot += 1;
    }
    Some(ranks)
}

/// Row order by (rank(series), time). Series ids (and optional sampler-grouped
/// ranks) are dense, so group them with a counting sort; each series then
/// arrives from one producer almost in time order, which the run-aware stable
/// sort finishes in near-linear time.
fn series_time_order(rows: &PackedRows, ranks: Option<&[u32]>) -> Vec<u32> {
    let mut order: Vec<u32> = (0..rows.len() as u32).collect();
    if rows.is_empty() { return order; }
    let key_of = |s: i32| -> i64 {
        ranks.and_then(|r| usize::try_from(s).ok().and_then(|i| r.get(i).copied()))
            .map_or(s as i64, i64::from)
    };
    let (mut min, mut max) = (i64::MAX, i64::MIN);
    for r in rows.iter() {
        let k = key_of(r.series);
        min = min.min(k);
        max = max.max(k);
    }
    let span = (max - min + 1) as usize;
    if rows.len() < 4096 || span > rows.len() * 4 {
        order.sort_unstable_by_key(|&i| (key_of(rows[i as usize].series), rows[i as usize].time));
        return order;
    }
    let mut starts = vec![0usize; span + 1];
    for r in rows.iter() { starts[(key_of(r.series) - min) as usize + 1] += 1; }
    for i in 1..=span { starts[i] += starts[i - 1]; }
    let mut next = starts.clone();
    for (i, r) in rows.iter().enumerate() {
        let slot = &mut next[(key_of(r.series) - min) as usize];
        order[*slot] = i as u32;
        *slot += 1;
    }
    for w in starts.windows(2) { order[w[0]..w[1]].sort_by_key(|&i| rows[i as usize].time); }
    order
}
/// A raw block encoded in memory, ready to append to its segment.
pub(crate) struct EncodedBlock {
    pub(crate) bytes: Vec<u8>,
    pub(crate) rows: usize,
    pub(crate) min_time: Option<i64>,
    pub(crate) max_time: Option<i64>,
    pub(crate) ids: std::collections::BTreeSet<i32>,
}
/// Encode `rows` in `order` (at most `codec::MAX_ROWS`). Needs no run state.
pub(crate) fn encode_packed(level: i32, rows: &(impl std::ops::Index<usize, Output = PackedRaw> + Sync + ?Sized), order: Vec<u32>) -> EncodedBlock {
    let _profile = crate::engine::profile::span("encode_block");
    let c = raw_columns();
    let bytes = codec::encode_numeric(order.len(), &c, level, |r, col| rows[order[r] as usize].value(col));
    EncodedBlock {
        bytes, rows: order.len(),
        min_time: order.iter().map(|&i| rows[i as usize].time).min(),
        max_time: order.iter().map(|&i| rows[i as usize].time).max(),
        ids: order.iter().map(|&i| rows[i as usize].series).collect(),
    }
}
/// Sort and encode a whole raw buffer into decoder-bounded blocks.
fn encode_buffer(level: i32, rows: &PackedRows, ranks: Option<&[u32]>) -> Vec<EncodedBlock> {
    // Subdivide only large mixed buffers (>80k rows, keeping 75k-row pinned
    // benchmark payloads byte-identical). When subdividing, co-locate all
    // series of each sampler via `ranks` so sampler-filtered queries prune
    // unrelated sub-blocks.
    let split_candidate = rows.len() > 80_000;
    let order = series_time_order(rows, if split_candidate { ranks } else { None });
    if order.is_empty() { return Vec::new(); }
    const PART: usize = 16_000;
    let mixed = split_candidate
        && rows[order[0] as usize].series != rows[*order.last().unwrap() as usize].series;
    let size = if mixed { PART } else { codec::MAX_ROWS };
    if order.len() <= size { return vec![encode_packed(level, rows, order)]; }
    let lanes = if mixed { 6 } else { 1 };
    let mut blocks = Vec::new();
    for batch in order.chunks(size * lanes) {
        std::thread::scope(|scope| {
            let tasks: Vec<_> = batch.chunks(size)
                .map(|part| scope.spawn(move || encode_packed(level, rows, part.to_vec())))
                .collect();
            for task in tasks { blocks.push(task.join().unwrap()); }
        });
    }
    blocks
}
/// Raw rows encoded by a background thread, outside the run lock. Readers see
/// the rows until the blocks are appended; checkpoints wait for every job.
struct PackedJob {
    stream: String,
    rows: PackedRows,
    // The encoder normally sorts the block. A racing reader gets exactly
    // the same ordered view, even before the encoder has started.
    aux: std::sync::LazyLock<Vec<Row>, Box<dyn FnOnce() -> Vec<Row> + Send + Sync>>,
    columns: Vec<(String,String)>,
    charge: usize,
    blocks: std::sync::Mutex<Option<std::thread::Result<Vec<EncodedBlock>>>>,
    done: std::sync::Condvar,
}
impl PackedJob {
    fn ready(&self)->bool {self.blocks.lock().unwrap().is_some()}
    fn take(&self, wait: bool) -> Option<Vec<EncodedBlock>> {
        let mut blocks = self.blocks.lock().unwrap();
        while wait && blocks.is_none() {blocks = self.done.wait(blocks).unwrap();}
        // An encoder panic halts the run like a synchronous encode failure would.
        match blocks.take() {
            Some(Err(e))=>{drop(blocks);std::panic::resume_unwind(e)}
            other=>other.map(|r|r.unwrap()),
        }
    }
}
// Shared worker pool sized to the hardware: queued jobs retain their readable
// input buffers, but do not create one OS thread per stream or lagging block.
// Checkpoint publication is urgent: while it is pending, finished encodes cannot
// be appended, so it must not queue behind encode work submitted after its cut.
type Task=Box<dyn FnOnce()+Send>;
struct PoolQueue {
    urgent: std::collections::VecDeque<Task>,
    normal: std::collections::VecDeque<Task>,
    idle: usize,
    spawned: usize,
    max_threads: usize,
}
struct Pool {
    queue: std::sync::Mutex<PoolQueue>,
    ready: std::sync::Condvar,
}
impl Pool {
    fn start(threads: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Pool {
            queue: std::sync::Mutex::new(PoolQueue {
                urgent: Default::default(),
                normal: Default::default(),
                idle: 0,
                spawned: 0,
                max_threads: threads.max(1),
            }),
            ready: Default::default(),
        })
    }
    fn spawn_worker(pool: std::sync::Arc<Self>) {
        std::thread::spawn(move || loop {
            let task = {
                let mut q = pool.queue.lock().unwrap();
                loop {
                    if let Some(t) = q.urgent.pop_front().or_else(|| q.normal.pop_front()) {
                        break t;
                    }
                    q.idle += 1;
                    q = pool.ready.wait(q).unwrap();
                    q.idle -= 1;
                }
            };
            task();
        });
    }
    fn submit(self: &std::sync::Arc<Self>, urgent: bool, task: Task) {
        let spawn = {
            let mut q = self.queue.lock().unwrap();
            if urgent { q.urgent.push_back(task); } else { q.normal.push_back(task); }
            let pending = q.urgent.len() + q.normal.len();
            if q.idle < pending && q.spawned < q.max_threads {
                q.spawned += 1;
                true
            } else {
                false
            }
        };
        if spawn {
            Self::spawn_worker(self.clone());
        } else {
            self.ready.notify_one();
        }
    }
}
fn pool() -> &'static std::sync::Arc<Pool> {
    static POOL: std::sync::OnceLock<std::sync::Arc<Pool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let threads = std::env::var("BREAKTEST_DB_ENCODE_THREADS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(2, usize::from).min(8));
        Pool::start(threads)
    })
}
fn encode_later(task:impl FnOnce()+Send+'static) {pool().submit(false,Box::new(task));}
pub(crate) fn publish_later(task:impl FnOnce()+Send+'static) {pool().submit(true,Box::new(task));}
struct Publication {
    files:Files, hashes:BTreeMap<String,Sha256>, blocks:Vec<Value>, next_delta:u64,
    series_end:usize, labels:std::collections::BTreeSet<u32>,
}
struct PublishJob {
    result:std::sync::Mutex<Option<std::thread::Result<Publication>>>,
    done:std::sync::Condvar,
}
struct PendingCheckpoint {
    publishing:Option<std::sync::Arc<PublishJob>>,
    jobs:usize, state:Value, labels:Value, label_ids:Vec<u32>, series:Value, series_end:usize,
}
/// Synchronous writers wait at this threshold; asynchronous pressure flushes defer.
const MAX_INFLIGHT: usize = 4;
pub(crate) const PACKED_CHARGE:usize=2*std::mem::size_of::<PackedRaw>();
pub(crate) struct LiveFiles {
    read_index: ReadIndex,
    segment_hashes: BTreeMap<String,Sha256>,
    pub files: Files,
    pub block_seconds: i64,
    raw: BTreeMap<(i64, String), Vec<Row>>,
    // Charged bytes per `raw` key, so pressure and flushes do not walk every cell.
    raw_bytes: BTreeMap<(i64, String), usize>,
    packed: BTreeMap<(i64,String),PackedRows>,
    aggregates: BTreeMap<(i64, u32), Stats>,
    pub series: SeriesDict,
    pub(crate) tag_sets: HashMap<Vec<u8>,u32>,
    pub(crate) tag_values: BTreeMap<String,std::collections::HashSet<String>>,
    tag_projection: crate::engine::live::tags::Projection,
    pub(crate) tag_bytes: usize,
    // Chart readers can pin the immutable label dictionary while a producer
    // appends. Only a genuinely new label needs a private copy.
    pub labels: std::sync::Arc<BTreeMap<u32, Row>>,
    label_ids: HashMap<Row, u32, FxBuild>,
    published_labels: std::collections::BTreeSet<u32>,
    aux_schemas: BTreeMap<String, Vec<(String, String)>>,
    published_series: usize,
    pub next_delta: u64,
    pub buffered_bytes: usize,
    pub peak_buffered_bytes: usize,
    pub buffer_cap: usize,
    target: crate::engine::ingest_buffer::Target,
    inflight: Vec<std::sync::Arc<PackedJob>>,
    inflight_bytes: usize,
    pub asynchronous:bool,
    pending_checkpoint:Option<PendingCheckpoint>,
}
// Byte arrays represented as JSON numbers cost one Value allocation per byte.
// Keep checkpoint dictionaries compact in memory as well as on compressed disk.
fn encoded_row(row: &Row) -> Value {
    json!(
        row.iter()
            .map(|cell| cell.as_ref().map(hex::encode))
            .collect::<Vec<_>>()
    )
}
fn decoded_row(row: &Value, encoding: &Value) -> Row {
    if encoding == "hex-v1" {
        row.as_array()
            .unwrap()
            .iter()
            .map(|cell| cell.as_str().map(|s| hex::decode(s).unwrap()))
            .collect()
    } else {
        serde_json::from_value(row.clone()).unwrap()
    }
}
fn decoded_series(delta: &Value) -> Vec<Row> {
    delta["series"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| decoded_row(row, &delta["dictionary_encoding"]))
        .collect()
}
pub(crate) fn range_hash(path:&Path,start:u64,end:u64)->String {range_hash_update(path,start,end,None)}
fn range_hash_update(path:&Path,start:u64,end:u64,mut whole:Option<&mut Sha256>)->String {
    assert!(end>=start);
    let mut f=File::open(path).unwrap();f.seek(SeekFrom::Start(start)).unwrap();
    let mut remaining=end-start;let mut hash=Sha256::new();let mut buf=[0u8;65536];
    while remaining>0 {
        let n=(remaining as usize).min(buf.len());f.read_exact(&mut buf[..n]).unwrap();
        hash.update(&buf[..n]);if let Some(h)=whole.as_deref_mut(){h.update(&buf[..n]);}remaining-=n as u64;
    }
    hex::encode(hash.finalize())
}
fn writer(root: &Path) -> Files {
    Files {
        shared_segments: true,
        segment: None,
        out: root.into(),
        mode: "breaktest-db".into(),
        level: 3,
        open: BTreeMap::new(),
        entries: vec![],
        schemas: BTreeMap::new(),
        blocks: vec![],
    }
}
pub(crate) fn delta_path(root: &Path, n: u64) -> PathBuf {
    root.join(format!("delta-{n:012}.json.zstd"))
}
pub(in crate::engine) fn encode_delta(mut payload: Value) -> Vec<u8> {
    payload.sort_all_objects();
    // Serialize the canonical payload once, directly into its envelope.
    // Release the JSON tree before allocating compression scratch space.
    let mut wrapped = br#"{"payload":"#.to_vec();
    let start = wrapped.len();
    serde_json::to_writer(&mut wrapped, &payload).unwrap();
    drop(payload);
    let digest = hex::encode(Sha256::digest(&wrapped[start..]));
    wrapped.extend_from_slice(br#","sha256":""#);
    wrapped.extend_from_slice(digest.as_bytes());
    wrapped.extend_from_slice(br#""}"#);
    crate::engine::codec::compress_metadata(&wrapped).unwrap()
}

// The newer recovery head is already durable. A crash can leave this
// generation rolled even when the next checkpoint never became visible.
pub(in crate::engine) fn rotate_inventory(root: &Path, n: u64) -> std::io::Result<()> {
    let mut inventory = read_inventory(root, n);
    if inventory["rolled_v1"] == true {
        return Ok(());
    }
    inventory.as_object_mut().unwrap().remove("schemas");
    inventory["rolled_v1"] = json!(true);
    let path = delta_path(root, n);
    let tmp = path.with_extension("roll.tmp");
    let mut file = File::options().write(true).create_new(true).open(&tmp)?;
    file.write_all(&encode_delta(inventory))?;
    file.sync_all()?;
    drop(file);
    match crate::platform::publish(&tmp, &path) {
        // A Windows reader can deny replacement. The original, verified
        // checkpoint remains valid. Never suppress errors on the new head.
        #[cfg(windows)]
        Err(e) if matches!(e.raw_os_error(), Some(5 | 32)) && path.is_file() => {
            fs::remove_file(tmp)?;
            eprintln!("Skipped inventory rotation for generation {n}: {e}");
            Ok(())
        }
        result => result,
    }
}

pub(crate) fn read_delta(root: &Path, n: u64) -> Value {
    load_delta(root, n, true)
}

pub(crate) fn read_inventory(root: &Path, n: u64) -> Value {
    load_delta(root, n, false)
}

fn load_delta(root: &Path, n: u64, include_state: bool) -> Value {
    let _profile = crate::engine::profile::span("delta_decode");
    let bytes = if root.join(super::checkpoints::NAME).exists() {
        super::checkpoints::read(root, n)
    } else {
        fs::read(delta_path(root, n)).unwrap()
    };
    let raw = zstd::stream::decode_all(bytes.as_slice()).unwrap();
    crate::engine::memory::allocation(raw.len().saturating_mul(8));
    decode_delta(&raw, n, include_state)
}

pub(super) fn decode_delta(raw: &[u8], n: u64, include_state: bool) -> Value {
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        payload: &'a serde_json::value::RawValue,
        sha256: String,
    }

    // State is a cumulative snapshot. Only the last one is needed on restore,
    // but every generation contributes blocks, dictionaries and file extents.
    #[derive(serde::Deserialize)]
    struct Inventory {
        #[serde(rename = "state", default)]
        _state: serde::de::IgnoredAny,
        #[serde(flatten)]
        fields: serde_json::Map<String, Value>,
    }

    let envelope: Envelope = serde_json::from_slice(raw).unwrap();
    let payload = envelope.payload.get();
    // The writer embeds the canonical payload verbatim. Check the entire
    // snapshot even when the caller only needs its inventory.
    let delta = if hex::encode(Sha256::digest(payload.as_bytes())) != envelope.sha256 {
        // Older or reformatted envelopes may require canonical serialization.
        let mut full: Value = serde_json::from_str(payload).unwrap();
        assert_eq!(hex::encode(Sha256::digest(serde_json::to_vec(&full).unwrap())), envelope.sha256);
        if !include_state {
            full.as_object_mut().unwrap().remove("state");
        }
        full
    } else if include_state {
        serde_json::from_str(payload).unwrap()
    } else {
        Value::Object(serde_json::from_str::<Inventory>(payload).unwrap().fields)
    };
    assert_eq!(delta["generation"], n);
    delta
}
/// Series membership for a loader-side row filter, when it is selective
/// enough (at most a quarter of `series`) to shrink decoded blocks.
fn selective(ids: impl Iterator<Item = usize>, series: usize) -> Option<Vec<bool>> {
    let mut allowed = vec![false; series];
    let mut n = 0;
    for id in ids {
        if let Some(slot) = allowed.get_mut(id) { *slot = true; n += 1; }
    }
    (series > 0 && n * 4 <= series).then_some(allowed)
}

pub(crate) fn delta_count(root: &Path) -> u64 {
    super::checkpoints::validate_bundle_version(root);
    if let Some(n)=super::checkpoints::count(root){return n;}
    let mut n = 0;
    while delta_path(root, n).exists() {
        n += 1;
    }
    n
}
fn groups() -> Vec<Row> {
    (0..8192)
        .map(|g| {
            if g < 4096 {
                vec![Some(g.to_string().into_bytes()), None]
            } else {
                vec![None, Some((g - 4096).to_string().into_bytes())]
            }
        })
        .collect()
}
impl LiveFiles {
    pub fn new(root: &Path, seconds: i64, cap: usize) -> Self {
        assert!(BLOCK_SECONDS.contains(&seconds));
        Self {
            files: writer(root),
            read_index: ReadIndex::default(),
            segment_hashes: BTreeMap::new(),
            block_seconds: seconds,
            raw: BTreeMap::new(),
            raw_bytes: BTreeMap::new(),
            packed: BTreeMap::new(),
            aggregates: BTreeMap::new(),
            series: SeriesDict::default(),
            tag_projection: Default::default(),
            tag_sets: Default::default(),tag_values: Default::default(),tag_bytes:0,
            labels: Default::default(),
            label_ids: HashMap::default(),
            published_labels: Default::default(),
            aux_schemas: BTreeMap::new(),
            published_series: 0,
            next_delta: 0,
            buffered_bytes: 0,
            peak_buffered_bytes: 0,
            buffer_cap: cap,
            target: Default::default(),
            inflight: vec![],
            inflight_bytes: 0,
            asynchronous:false, pending_checkpoint:None,
        }
    }
    pub fn initialize(&self) {
        let p = self.files.out.join("manifest.json");
        if !p.exists() {
            let bytes=serde_json::to_vec(&json!({"version":3,"index_version":4,"mode":"breaktest-db","block_seconds":self.block_seconds,"timestamp_unit":"microseconds","timestamp_epoch":"2000-01-01T00:00:00Z","wire_scope":"canonical streams; schema and producer identity configured per run","publication":"immutable checkpoint deltas"})).unwrap();
            let mut f = File::options()
                .write(true)
                .create_new(true)
                .open(p)
                .unwrap();
            f.write_all(&bytes).unwrap();
            f.sync_all().unwrap();
            crate::platform::sync_directory(&self.files.out).unwrap();
        }
    }
    pub fn raw(
        &mut self,
        time: i64,
        group: u32,
        source: usize,
        value: Option<i32>,
        success: Option<bool>,
    ) {
        let d = if group < 4096 {
            vec![Some(group.to_string().into_bytes()), None]
        } else {
            vec![None, Some((group - 4096).to_string().into_bytes())]
        };
        let id = self.series.intern(vec![
            d[0].clone(),
            d[1].clone(),
            success.map(|x| vec![x as u8]),
            None,
            Some(source.to_string().into_bytes()),
        ]);
        let stream = if group < 4096 {
            "requests_raw"
        } else {
            "transactions_raw"
        };
        let row = vec![
            i64cell(time),
            i32cell(id as i32),
            None,
            None,
            None,
            None,
            value.and_then(i32cell),
        ];
        self.packed_insert(stream,&row);
    }
    fn packed_insert(&mut self,stream:&str,row:&Row) {
        self.packed_push(stream,PackedRaw::from_row(row));
    }
    fn packed_push(&mut self,stream:&str,r:PackedRaw) {
        self.packed.entry((r.time.div_euclid(self.block_seconds*1_000_000),stream.into())).or_default().push(r);
        self.buffered_bytes+=PACKED_CHARGE;
        self.peak_buffered_bytes=self.peak_buffered_bytes.max(self.buffered_bytes);
        self.pressure();
    }
    fn pressure(&mut self) {
        self.publish_encoded(false);
        let target = self.target.update(self.buffer_cap, self.buffered_bytes, self.inflight_bytes);
        while self.buffered_bytes >= target {
            // Never wait for compression while owning the run lock. Retained
            // inputs remain charged; process memory admission supplies backpressure.
            if self.asynchronous && self.inflight.len()>=MAX_INFLIGHT {break;}
            let _profile=crate::engine::profile::span("pressure_flush");
            let mut sizes=BTreeMap::<(i64,String),usize>::new();
            for (k,v) in &self.packed {sizes.insert(k.clone(),v.len()*PACKED_CHARGE);}
            for (k,&v) in &self.raw_bytes {sizes.insert(k.clone(),v);}
            for (&(sec,_),v) in &self.aggregates {*sizes.entry((sec.div_euclid(self.block_seconds),"__aggregates".into())).or_default()+=256+48*(v.all.len()+v.success.len());}
            let Some((key,_))=sizes.into_iter().max_by_key(|(_,size)|*size) else {break;};
            self.flush_selected(i64::MAX,Some(&key));
        }
    }

    pub fn aggregate(&mut self, second: i64, groups: &BTreeMap<u32, Stats>) {
        // Charge retained growth, not the full incoming histogram on every
        // correction. Repeated keys merge without allocating another entry.
        for (&id, s) in groups {
            let key=(second,id);
            let existed=self.aggregates.contains_key(&key);
            let target=self.aggregates.entry(key).or_default();
            let before=target.all.len()+target.success.len();
            target.merge(s);
            self.buffered_bytes += if existed {0} else {256};
            self.buffered_bytes += 48*(target.all.len()+target.success.len()-before);
        }
        self.peak_buffered_bytes = self.peak_buffered_bytes.max(self.buffered_bytes);
        self.pressure();
    }
    /// `aggregate` for groups the caller no longer needs: a group without an
    /// earlier correction for this second moves in without merging.
    pub fn aggregate_owned(&mut self, second: i64, groups: BTreeMap<u32, Stats>) {
        for (id, s) in groups {
            let size=s.all.len()+s.success.len();
            match self.aggregates.entry((second,id)) {
                std::collections::btree_map::Entry::Vacant(e)=>{e.insert(s);self.buffered_bytes+=256+48*size;}
                std::collections::btree_map::Entry::Occupied(mut e)=>{
                    let target=e.get_mut();let before=target.all.len()+target.success.len();
                    target.merge(&s);self.buffered_bytes+=48*(target.all.len()+target.success.len()-before);
                }
            }
        }
        self.peak_buffered_bytes = self.peak_buffered_bytes.max(self.buffered_bytes);
        self.pressure();
    }
    pub fn flush(&mut self, frontier: i64) {self.flush_selected(frontier,None);}
    pub(crate) fn has_error_blocks(&self) -> bool {
        self.read_index.has_error_blocks
    }
    /// Exact raw bounds and locations accumulated as block descriptors arrive.
    pub(crate) fn raw_inventory(&self) -> (Option<(i64,i64)>, impl Iterator<Item = u32> + '_) {
        (self.read_index.raw_bounds, self.read_index.raw_ids.iter().copied())
    }
    /// Raw rows still in memory or being encoded, outside the block index.
    pub(crate) fn raw_buffered(&self) -> bool {
        !self.inflight.is_empty() || self.packed.values().any(|rows| !rows.is_empty())
    }
    /// Append the blocks of finished background encodes; with `wait`, of all.
    pub fn publish_encoded(&mut self, wait: bool) {
        if self.pending_checkpoint.is_some() {return;}
        let mut i=0;
        while i<self.inflight.len() {
            match self.inflight[i].take(wait) {
                Some(blocks)=>{
                    let job=self.inflight.remove(i);
                    for block in blocks {self.files.append_columns(&job.stream,block,job.columns.clone());}
                    self.inflight_bytes-=job.charge;
                    self.target.reconcile(self.buffered_bytes, self.inflight_bytes);
                    Self::release_published(job);
                }
                None=>i+=1,
            }
        }
    }
    // Dropping a large transaction block can free millions of cells. Bound
    // pending cleanup across runs and fall back to inline cleanup under load.
    fn release_published(job: std::sync::Arc<PackedJob>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static RETIRING: AtomicUsize = AtomicUsize::new(0);
        if job.charge >= 1024 * 1024 && job.rows.is_empty()
            && RETIRING.fetch_update(Ordering::Relaxed, Ordering::Relaxed,
                |n| (n < MAX_INFLIGHT).then_some(n + 1)).is_ok()
        {
            encode_later(move || {
                drop(job);
                RETIRING.fetch_sub(1, Ordering::Relaxed);
            });
        }
    }
    fn publish_oldest(&mut self) {
        let job=self.inflight.remove(0);
        for block in job.take(true).unwrap() {self.files.append_columns(&job.stream,block,job.columns.clone());}
        self.inflight_bytes-=job.charge;
    }
    fn flush_selected(&mut self, frontier:i64, selected:Option<&(i64,String)>) {
        let _profile=crate::engine::profile::span("flush");
        let block_seconds=self.block_seconds;
        let ready =
            |block: i64| frontier == i64::MAX || (block + 1) * block_seconds <= frontier;
        // A full flush (checkpoint, seal) must publish everything it accepted.
        let synchronous=!self.asynchronous && frontier==i64::MAX && selected.is_none();
        self.publish_encoded(synchronous);
        let packed:Vec<_>=self.packed.keys().filter(|k|ready(k.0) && selected.is_none_or(|s|s==*k)).cloned().collect();
        for key in packed {
            // A full flush encodes every buffer in parallel, then waits below.
            if !synchronous && !self.asynchronous {while self.inflight.len()>=MAX_INFLIGHT {self.publish_oldest();}}
            let rows=self.packed.remove(&key).unwrap();let charge=rows.len()*PACKED_CHARGE;
            let ranks = (rows.len() > 80_000 && key.1 == "requests_raw")
                .then(|| sampler_ranks(&self.series.rows))
                .flatten();
            let job=std::sync::Arc::new(PackedJob {stream:key.1.clone(),rows,aux:std::sync::LazyLock::new(Box::new(Vec::new)),columns:raw_columns(),charge,blocks:Default::default(),done:Default::default()});
            self.inflight_bytes+=job.rows.len()*PACKED_CHARGE;
            let (worker,level)=(job.clone(),self.files.level);
            encode_later(move || {
                let result=std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| encode_buffer(level,&worker.rows,ranks.as_deref())));
                *worker.blocks.lock().unwrap()=Some(result);
                worker.done.notify_all();
            });
            self.inflight.push(job);
        }
        if synchronous {self.publish_encoded(true);}
        let keys: Vec<_> = self
            .raw
            .keys()
            .filter(|k| ready(k.0) && selected.is_none_or(|s|s==*k))
            .cloned()
            .collect();
        for k in keys {
            let mut rows = self.raw.remove(&k).unwrap();
            let charge = self.raw_bytes.remove(&k).expect("missing auxiliary byte count");
            let cols = self.aux_schemas[&k.1].clone();
            if self.asynchronous {
                self.queue_aux(k.1, rows, cols, Some(charge));
            } else {
                rows.sort_unstable_by_key(|r| int64(&r[0]));
                self.files.write(&k.1, &rows, cols);
            }
        }
        let mut states = BTreeMap::<(i64, String), Vec<Row>>::new();
        let keys: Vec<_> = self
            .aggregates
            .keys()
            .filter(|(sec, _)| ready(sec.div_euclid(self.block_seconds)) && selected.is_none_or(|s|s.1=="__aggregates" && s.0==sec.div_euclid(self.block_seconds)))
            .copied()
            .collect();
        // Percentiles are only ever computed over the whole test, from the
        // successful-request histogram: one additive row per group per block.
        // Each row takes its block's earliest second with data, so a whole-test
        // range starting mid-block still includes it.
        let mut block_histograms = BTreeMap::<(i64, u32), (i64, Stats)>::new();
        for k in keys {
            let s = self.aggregates.remove(&k).unwrap();
            let block = k.0.div_euclid(self.block_seconds);
            let prefix = if !self.labels.is_empty() || k.1 < 4096 { "" } else { "transaction_" };
            states
                .entry((block, format!("{prefix}aggregate_state")))
                .or_default()
                .push(s.row(k.0 * 1_000_000, k.1, false));
            let (first, h) = block_histograms.entry((block, k.1)).or_insert((k.0, Stats::default()));
            *first = (*first).min(k.0);
            h.success.merge(&s.success);
            h.successful += s.successful;
        }
        for ((block, id), (first, h)) in block_histograms {
            let prefix = if !self.labels.is_empty() || id < 4096 { "" } else { "transaction_" };
            states
                .entry((block, format!("{prefix}{SUCCESS_HISTOGRAMS}")))
                .or_default()
                .push(hist_row(first * 1_000_000, id, &h));
        }
        for ((_, name), mut rows) in states {
            rows.sort_unstable_by_key(|r| (i32v(r[1].as_ref().unwrap()), int64(&r[0])));
            let cols = if name.ends_with("aggregate_state") {
                stats::columns(false)
            } else {
                hist_columns()
            };
            if self.asynchronous {self.queue_aux(name,rows,cols,None);} else {self.files.write(&name,&rows,cols);}
        }
        self.buffered_bytes = self.packed.values().map(|v|v.len()*PACKED_CHARGE).sum::<usize>()
            + self.raw_bytes.values().sum::<usize>()
            + self
                .aggregates
                .values()
                .map(|s| 256 + 48 * (s.all.len() + s.success.len()))
                .sum::<usize>();
        self.target.reconcile(self.buffered_bytes, self.inflight_bytes);
    }
    fn queue_aux(&mut self, stream: String, mut rows: Vec<Row>, columns: Vec<(String,String)>,
                 timed_bytes: Option<usize>) {
        // Timed streams were charged at ingestion. Aggregate rows are already
        // sorted by group and time and do not have a buffered byte count.
        let charge = timed_bytes.unwrap_or_else(|| rows.iter()
            .map(|r| 24 + r.len()*24 + r.iter().flatten().map(Vec::len).sum::<usize>()).sum());
        let job = std::sync::Arc::new(PackedJob {
            stream, rows: PackedRows::default(), columns, charge,
            aux: std::sync::LazyLock::new(Box::new(move || {
                if timed_bytes.is_some() {
                    rows.sort_unstable_by_key(|r| int64(&r[0]));
                }
                rows
            })),
            blocks: Default::default(), done: Default::default(),
        });
        self.inflight_bytes+=charge;let (worker,level)=(job.clone(),self.files.level);
        encode_later(move || {
            let result=std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut blocks=vec![];
                // Keep aggregate group pruning as precise as the synchronous writer.
                let mut begin=0;
                while begin<worker.aux.len() {
                    let mut end=(begin+codec::MAX_ROWS).min(worker.aux.len());
                    if worker.stream=="aggregate_state" {
                        let group=i32v(worker.aux[begin][1].as_ref().unwrap())/32;
                        end=begin+worker.aux[begin..end].iter().take_while(|r|i32v(r[1].as_ref().unwrap())/32==group).count();
                    }
                    let rows=&worker.aux[begin..end];let mut bytes=vec![];
                    codec::write(&mut bytes,rows,&worker.columns,level);
                    let ids=if worker.columns.get(1).is_some_and(|c|c.0=="group_id"||c.0=="series_id") {rows.iter().map(|r|i32v(r[1].as_ref().unwrap())).collect()} else {Default::default()};
                    blocks.push(EncodedBlock {bytes,rows:rows.len(),min_time:rows.iter().map(|r|int64(&r[0])).min(),max_time:rows.iter().map(|r|int64(&r[0])).max(),ids});begin=end;
                }
                blocks
            }));
            *worker.blocks.lock().unwrap()=Some(result);worker.done.notify_all();
        });self.inflight.push(job);
    }
    /// Accepted bytes not yet in published blocks: buffered rows plus rows
    /// retained by queued or running encodes and a pending checkpoint.
    pub fn backlog_bytes(&self)->usize {self.buffered_bytes+self.inflight_bytes}
    pub fn begin_checkpoint(&mut self,state:Value)->bool {
        if self.pending_checkpoint.is_some() {return false;}
        self.initialize();
        self.pending_checkpoint=Some(PendingCheckpoint {
            publishing:None,jobs:self.inflight.len(),state,
            labels:json!(self.labels.iter().filter(|(id,_)|!self.published_labels.contains(id)).map(|(id,row)|json!([id,encoded_row(row)])).collect::<Vec<_>>()),
            label_ids:self.labels.keys().copied().collect(),
            series:json!(self.series.rows.from_id(self.published_series).map(encoded_row).collect::<Vec<_>>()),series_end:self.series.rows.len(),
        });
        self.flush(i64::MAX);
        self.pending_checkpoint.as_mut().unwrap().jobs=self.inflight.len();
        true
    }
    pub fn finish_checkpoint(&mut self,wait:bool)->bool {
        let Some(p)=self.pending_checkpoint.as_mut() else {return false;};
        let jobs=p.jobs;
        if p.publishing.is_none() {
            if !wait && !self.inflight[..p.jobs].iter().all(|j|j.ready()) {return false;}
            let mut batches=vec![];
            for job in &self.inflight[..p.jobs] {batches.push((job.stream.clone(),job.columns.clone(),job.take(wait).unwrap()));}
            let mut frozen=LiveFiles::new(&self.files.out,self.block_seconds,self.buffer_cap);
            // Readers retain the old immutable extents and frozen input rows.
            // Only the publication worker owns writable file handles.
            frozen.files.blocks=self.files.blocks.clone();frozen.files.schemas=self.files.schemas.clone();
            std::mem::swap(&mut frozen.files,&mut self.files);
            frozen.segment_hashes=std::mem::take(&mut self.segment_hashes);
            frozen.next_delta=self.next_delta;frozen.published_series=self.published_series;
            let cut=PendingCheckpoint {publishing:None,jobs:0,state:std::mem::take(&mut p.state),
                labels:std::mem::take(&mut p.labels),label_ids:std::mem::take(&mut p.label_ids),
                series:std::mem::take(&mut p.series),series_end:p.series_end};
            let output=std::sync::Arc::new(PublishJob {result:Default::default(),done:Default::default()});
            p.publishing=Some(output.clone());
            publish_later(move || {
                let result=std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _span=crate::engine::profile::span("checkpoint_background_publish");
                    for (stream,columns,blocks) in batches {for block in blocks {frozen.files.append_columns(&stream,block,columns.clone());}}
                    let blocks=frozen.files.blocks.clone();
                    frozen.publish_checkpoint(cut);
                    Publication {files:frozen.files,hashes:frozen.segment_hashes,blocks,next_delta:frozen.next_delta,
                        series_end:frozen.published_series,labels:frozen.published_labels}
                }));
                *output.result.lock().unwrap()=Some(result);output.done.notify_all();
            });
        }
        let output=p.publishing.as_ref().unwrap();let mut guard=output.result.lock().unwrap();
        while wait && guard.is_none() {guard=output.done.wait(guard).unwrap();}
        let Some(result)=guard.take() else {return false;};
        drop(guard);
        let result=match result {Ok(result)=>result,Err(error)=>{
            self.pending_checkpoint=None;std::panic::resume_unwind(error)
        }};
        self.files=result.files;self.segment_hashes=result.hashes;self.next_delta=result.next_delta;
        self.published_series=result.series_end;self.published_labels.extend(result.labels);
        self.read_index.extend(&result.blocks);
        let retired:Vec<_>=self.inflight.drain(..jobs).collect();
        self.inflight_bytes-=retired.iter().map(|j|j.charge).sum::<usize>();
        self.target.reconcile(self.buffered_bytes, self.inflight_bytes);
        // Releasing millions of cells is also work: do it outside the run lock.
        encode_later(move || drop(retired));
        self.pending_checkpoint=None;true
    }
    /// Administrative discard may race publication, but must never rename a
    /// directory while a worker still writes its checkpoint into that directory.
    pub fn wait_publication(&self) {
        if let Some(output)=self.pending_checkpoint.as_ref().and_then(|p|p.publishing.as_ref()) {
            let mut result=output.result.lock().unwrap();
            while result.is_none() {result=output.done.wait(result).unwrap();}
        }
    }
    pub fn checkpoint(&mut self, state: Value) {
        self.finish_checkpoint(true);
        let asynchronous=self.asynchronous;self.asynchronous=true;
        self.begin_checkpoint(state);self.finish_checkpoint(true);
        self.asynchronous=asynchronous;
    }
    fn publish_checkpoint(&mut self, p:PendingCheckpoint) {
        let sync_span=crate::engine::profile::span("checkpoint_sync_hash");
        if self.files.shared_segments {
            for writer in self.files.open.values() {
                match writer { Writer::Columns(f) => f.sync_all().unwrap(), #[cfg(feature = "experiments")] _ => {} }
            }
        } else {
            for n in self.files.open.keys().cloned().collect::<Vec<_>>() { self.files.close(&n); }
        }
        let deps:Vec<_>=self.files.entries.iter().map(|(stream,p)| {
            let name=p.file_name().unwrap().to_str().unwrap();
            let end=fs::metadata(p).unwrap().len();
            let offset=if self.files.shared_segments {
                self.files.blocks.iter().filter(|b|b["file"]==name).map(|b|b["offset"].as_u64().unwrap()).min().unwrap()
            } else {0};
            let whole=self.segment_hashes.entry(name.to_string()).or_default();
            let digest=range_hash_update(p,offset,end,Some(whole));
            let mut meta=json!({"stream":stream,"file":name,"bytes":end,"sha256":digest});
            if self.files.shared_segments {meta["extent_start"]=json!(offset);meta["full_sha256"]=json!(hex::encode(whole.clone().finalize()));}
            meta
        }).collect();
        drop(sync_span);
        let _encode_span=crate::engine::profile::span("checkpoint_encode_publish");
        let mut payload = json!({"generation":self.next_delta,"blocks":self.files.blocks,"files":deps,"schemas":self.files.schemas,"labels":p.labels,"series_base":self.published_series,"dictionary_encoding":"hex-v1","series":p.series,"state":p.state});
        // Each closed minute belongs to exactly one cut. Keep it with the
        // immutable inventory when the cumulative recovery state rotates.
        for key in ["overview_v1", "transaction_minutes_v1"] {
            if let Some(rows) = payload["state"].as_object_mut().and_then(|v| v.remove(key)) {
                payload[key] = rows;
            }
        }
        // The previous cut is already durable. Stage the preceding inventory
        // before syncing this cut, so both renames share directory barriers.
        // Either representation is valid after an interrupted rotation.
        // Skip on the final seal cut: bundle::publish immediately packs and
        // compacts all deltas into sealed-manifest.bin and removes delta files.
        if self.next_delta >= 2
            && p.state["config"]["run_id"].is_string()
            && p.state["sealed"] != true
        {
            rotate_inventory(&self.files.out, self.next_delta - 2).unwrap();
        }
        let compressed = encode_delta(payload);
        let dest = delta_path(&self.files.out, self.next_delta);
        let tmp = dest.with_extension("tmp");
        let mut f = File::options()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .unwrap();
        f.write_all(&compressed).unwrap();
        f.sync_all().unwrap();
        crate::platform::sync_directory(&self.files.out).unwrap();
        assert!(!dest.exists());
        crate::platform::publish(tmp, dest).unwrap();
        crate::platform::sync_directory(&self.files.out).unwrap();
        self.next_delta += 1;
        self.published_series = p.series_end;
        self.published_labels.extend(p.label_ids);
        self.label_ids = self
            .labels
            .iter()
            .map(|(&id, row)| (row.clone(), id))
            .collect();
        self.files.blocks.clear();
        self.files.entries.clear();
        let active=self.files.segment.as_ref().and_then(|p|p.file_name()).and_then(|p|p.to_str());
        self.segment_hashes.retain(|name,_|self.files.open.contains_key("segment") && Some(name.as_str())==active);
    }
    #[cfg(test)]
    pub fn restore(&mut self) -> Option<Value> {
        self.restore_checked(true)
    }
    #[cfg(any(test, feature="experiments", feature="histogram-bench"))]
    pub fn restore_checked(&mut self, writable: bool) -> Option<Value> {
        self.restore_with(writable, |_| {})
    }
    pub(crate) fn restore_with(&mut self, writable: bool, mut observe: impl FnMut(&Value)) -> Option<Value> {
        self.next_delta = delta_count(&self.files.out);
        let mut state = None;
        let mut referenced = std::collections::BTreeSet::new();
        let mut committed = BTreeMap::<String,u64>::new();
        self.read_index = ReadIndex::default();
        // Validate once on open, then retain bounded metadata for reads.
        for n in 0..self.next_delta {
            let mut d = load_delta(&self.files.out, n, n + 1 == self.next_delta);
            observe(&d);
            self.read_index.extend(d["blocks"].as_array().unwrap());
            assert_eq!(
                d["series_base"].as_u64().unwrap() as usize,
                self.series.rows.len()
            );
            for row in decoded_series(&d) {
                if let Some(Some(set))=row.get(7) {
                    if set.len()!=4 {self.record_tag_set(set);}
                }
                self.series.intern(row);
            }
            for f in d["files"].as_array().unwrap() {
                let name = f["file"].as_str().unwrap();
                assert_eq!(Path::new(name).components().count(), 1);
                let path = self.files.out.join(name);
                assert!(
                    !fs::symlink_metadata(&path)
                        .unwrap()
                        .file_type()
                        .is_symlink()
                );
                let end=f["bytes"].as_u64().unwrap();
                if let Some(start)=f["extent_start"].as_u64() {
                    assert_eq!(start,committed.get(name).copied().unwrap_or(0),"noncontiguous segment extent");
                    assert!(fs::metadata(&path).unwrap().len()>=end && end>=start,"truncated segment");
                    if writable {assert_eq!(range_hash(&path,start,end),f["sha256"]);}
                    committed.insert(name.into(),end);
                } else {
                    assert_eq!(fs::metadata(&path).unwrap().len(),end);
                    if writable {assert_eq!(range_hash(&path,0,end),f["sha256"]);}
                }
                referenced.insert(name.to_string());
            }
            if let Some(labels) = d["labels"].as_array() {
                for entry in labels {
                    std::sync::Arc::make_mut(&mut self.labels).insert(
                        entry[0].as_u64().unwrap() as u32,
                        decoded_row(&entry[1], &d["dictionary_encoding"]),
                    );
                }
            }
            if let Some(schemas) = d["schemas"].as_object() {
                for (name, c) in schemas {
                    self.files
                        .schemas
                        .insert(name.clone(), serde_json::from_value(c.clone()).unwrap());
                }
            }
            if n + 1 == self.next_delta {
                state = Some(d["state"].take());
            }
        }
        self.published_series = self.series.rows.len();
        self.published_labels.extend(self.labels.keys());
        self.label_ids = self
            .labels
            .iter()
            .map(|(&id, row)| (row.clone(), id))
            .collect();
        if !writable {
            return state;
        }
        // Unpublished appended tails are outside the checkpoint contract.
        // Read-only readers ignore them; recovery discards only those tails.
        for (name,end) in committed {
            let f=File::options().write(true).open(self.files.out.join(name)).unwrap();
            if f.metadata().unwrap().len()>end {f.set_len(end).unwrap();f.sync_all().unwrap();}
        }
        for e in fs::read_dir(&self.files.out).unwrap() {
            let e = e.unwrap();
            let n = e.file_name().to_string_lossy().to_string();
            if n.ends_with(".tmp") || (n.ends_with(".breaktest-db") && !referenced.contains(&n)) {
                let q = self.files.out.join("quarantine");
                fs::create_dir_all(&q).unwrap();
                crate::platform::publish(e.path(), q.join(n)).unwrap();
            }
        }
        state
    }
    pub fn groups(&self, second: i64) -> BTreeMap<u32, Stats> {
        let mut out = BTreeMap::<u32, Stats>::new();
        self.visit_groups(second..second + 1, |_, id, delta| {
            out.entry(id).or_default().merge(delta);
        });
        out
    }

    /// Visit each overlapping block once, including additive corrections and
    /// unpublished rows. A block histogram cannot reconstruct individual seconds.
    pub(in crate::engine) fn visit_groups(
        &self,
        seconds: std::ops::Range<i64>,
        mut visit: impl FnMut(i64, u32, &Stats),
    ) {
        // Scalar reads and recovery use the bounded block index. Late ingestion
        // writes additive deltas without reconstructing this historical state.
        // Pending extents and aggregate buffers still participate in reads.
        let window = seconds.start * 1_000_000..seconds.end * 1_000_000;
        let mut read = |name: &str, file: &str, offset: u64, length: u64| {
            let mut f = File::open(self.files.out.join(file)).unwrap();
            f.seek(SeekFrom::Start(offset)).unwrap();
            codec::read_stream(f.take(length), |r| {
                let time = int64(&r[0]);
                if !window.contains(&time) || time % 1_000_000 != 0 { return; }
                let delta = if name.ends_with("aggregate_state") {
                    Stats::from_row(&r, false)
                } else {
                    let mut s = Stats::default();
                    stats::visit_hist(r[2].as_ref().unwrap(), |k, v| s.all.add(k, v));
                    stats::visit_hist(r[3].as_ref().unwrap(), |k, v| s.success.add(k, v));
                    s
                };
                visit(time / 1_000_000, i32v(r[1].as_ref().unwrap()) as u32, &delta);
            });
        };
        // Block histograms are not per second; corrections never need histograms.
        let relevant = |name: &str| name.ends_with("aggregate_state") || name.ends_with("histograms_1s");
        let mut scan = |blocks: &[Value]| {
            for b in blocks {
                let name = b["stream"].as_str().unwrap();
                if relevant(name) && b["min_time"].as_i64().unwrap() < window.end && b["max_time"].as_i64().unwrap() >= window.start {
                    read(name, b["file"].as_str().unwrap(), b["offset"].as_u64().unwrap(), b["length"].as_u64().unwrap());
                }
            }
        };
        let fallback = self.read_index.overflow || self.read_index.omitted.iter().any(|s| relevant(s));
        if fallback {
            for n in self.read_index.candidates(window.start, window.end) {
                scan(read_inventory(&self.files.out, n)["blocks"].as_array().unwrap());
            }
        }
        scan(&self.files.blocks);
        if !fallback {
            for (name, blocks) in &self.read_index.streams {
                if relevant(name) {
                    for b in blocks.blocks.iter().filter(|b| b.min < window.end && b.max >= window.start) {
                        read(name, &b.file, b.offset, b.length);
                    }
                }
            }
        }
        for job in &self.inflight {
            if job.stream.ends_with("aggregate_state") {
                for r in job.aux.iter() {
                    let time = int64(&r[0]);
                    if window.contains(&time) && time % 1_000_000 == 0 {
                        visit(time / 1_000_000, i32v(r[1].as_ref().unwrap()) as u32,
                              &Stats::from_row(r, false));
                    }
                }
            }
        }
        for (&(sec, id), s) in self.aggregates.range((seconds.start, 0)..(seconds.end, 0)) {
            visit(sec, id, s);
        }
    }
}
/// The existing indexed reader consumes the same canonical aggregate blocks,
/// directly from copied delta bundles. No re-encoding, import or index rebuild.
pub(crate) fn reader_manifest(root: &Path, mut manifest: Value) -> (Value, Vec<Row>) {
    let mut blocks = vec![];
    let mut files = vec![];
    let mut labels = groups();
    for n in 0..delta_count(root) {
        let d = read_inventory(root, n);
        blocks.extend(d["blocks"].as_array().unwrap().iter().cloned());
        files.extend(d["files"].as_array().unwrap().iter().cloned());
        manifest["schemas"] = d["schemas"].clone();
        if let Some(defs) = d["labels"].as_array() {
            for entry in defs {
                let id=entry[0].as_u64().unwrap() as usize;
                if id>=labels.len() {labels.resize(id+1,vec![None,None]);}
                labels[id] =
                    decoded_row(&entry[1], &d["dictionary_encoding"]);
            }
        }
    }
    manifest["blocks"] = json!(blocks);
    let mut unique=BTreeMap::new();
    for f in files {unique.insert(f["file"].as_str().unwrap().to_string(),f);}
    manifest["files"] = json!(unique.into_values().collect::<Vec<_>>());
    (manifest, labels)
}

/// Independent persisted raw projection for the fixture harness. All fields
/// admitted by BTL1, including source identity and nulls, participate in the hash.
#[cfg(feature = "experiments")]
pub(crate) fn inspect(root: &Path) -> Value {
    let mut series = Vec::<Row>::new();
    let mut fingerprint = Finger::default();
    for n in 0..delta_count(root) {
        let d = read_inventory(root, n);
        let added: Vec<Row> = decoded_series(&d);
        series.extend(added);
        for b in d["blocks"].as_array().unwrap() {
            let kind = match b["stream"].as_str().unwrap() {
                "requests_raw" => 0,
                "transactions_raw" => 1,
                _ => continue,
            };
            let mut f = File::open(root.join(b["file"].as_str().unwrap())).unwrap();
            f.seek(SeekFrom::Start(b["offset"].as_u64().unwrap()))
                .unwrap();
            codec::read_stream(f.take(b["length"].as_u64().unwrap()), |r| {
                let s = &series[i32v(r[1].as_ref().unwrap()) as usize];
                let sampler = text(&s[if kind == 0 { 0 } else { 1 }])
                    .unwrap()
                    .parse::<i32>()
                    .unwrap();
                let source = text(&s[4]).unwrap().parse::<i32>().unwrap();
                fingerprint.add(&vec![
                    i32cell(kind),
                    r[0].clone(),
                    i32cell(sampler),
                    i32cell(source),
                    r[6].clone(),
                    s[2].clone(),
                ]);
            });
        }
    }
    fingerprint.value()
}

impl LiveFiles {
    /// Rebuild only unfinished seconds from the canonical compressed raw blocks.
    /// Checkpoints do not carry a duplicate raw payload/replay journal.
    /// Streams the rows to `consume` one at a time: a restart during a backlog
    /// must not hold every pending request in memory at once.
    pub fn open_rows(&self, frontier: i64, mut consume: impl FnMut(Row)) {
        // One lookup per row, not a scan of the whole dictionary.
        let label_ids: HashMap<(&Option<Vec<u8>>, &Option<Vec<u8>>), u32> =
            self.labels.iter().map(|(&id, g)| ((&g[0], &g[1]), id)).collect();
        for n in self.read_index.candidates(frontier * 1_000_000, i64::MAX) {
            let d = read_inventory(&self.files.out, n);
            for b in d["blocks"].as_array().unwrap() {
                let kind = match b["stream"].as_str().unwrap() {
                    "requests_raw" => 0,
                    "transactions_raw" => 1,
                    _ => continue,
                };
                if b["max_time"].as_i64().unwrap() < frontier * 1_000_000 {
                    continue;
                }
                let mut f = File::open(self.files.out.join(b["file"].as_str().unwrap())).unwrap();
                f.seek(SeekFrom::Start(b["offset"].as_u64().unwrap()))
                    .unwrap();
                codec::read_stream(f.take(b["length"].as_u64().unwrap()), |r| {
                    if int64(&r[0]) < frontier * 1_000_000 {
                        return;
                    }
                    let series = &self.series.rows[i32v(r[1].as_ref().unwrap()) as usize];
                    let full = series.len() > 5;
                    let source = text(&series[if full { 5 } else { 4 }])
                        .unwrap()
                        .parse::<i32>()
                        .unwrap();
                    let sampler = if full {
                        label_ids[&(&series[0], &series[1])]
                    } else {
                        text(&series[if kind == 0 { 0 } else { 1 }])
                            .unwrap()
                            .parse::<u32>()
                            .unwrap()
                    };
                    let mut record = vec![
                        i32cell(source),
                        i64cell(0),
                        i32cell(0),
                        i32cell(kind),
                        r[0].clone(),
                        i32cell(sampler as i32),
                        r[6].clone(),
                        series[2].clone(),
                    ];
                    if full {
                        let raw = vec![
                            r[0].clone(),
                            series[6].clone(),
                            series[4].clone(),
                            series[1].clone(),
                            series[0].clone(),
                            series[2].clone(),
                            r[2].clone(),
                            r[3].clone(),
                            series[3].clone(),
                            r[4].clone(),
                            r[5].clone(),
                            r[6].clone(),
                        ];
                        record.push(Some(serde_json::to_vec(&raw).unwrap()));
                    }
                    consume(record);
                });
            }
        }
    }
}

impl LiveFiles {
    pub fn label(&mut self, key: Row) -> std::result::Result<u32, String> {
        if let Some(&id) = self.label_ids.get(&key) {
            return Ok(id);
        }
        let id = self.labels.len() as u32;

        self.label_ids.insert(key.clone(), id);
        std::sync::Arc::make_mut(&mut self.labels).insert(id, key);
        Ok(id)
    }
    /// Prepared outside the run lock. Dictionary remapping is per distinct series,
    /// and insertion is batched while retaining the existing pressure-flush bound.
    pub(crate) fn prepared_raw(&mut self, raw:PreparedRaw, source:usize, config:&Value) {
        let PreparedRaw { keys, hashes, mut rows, tag_values, binding } = raw;
        for (key, values) in tag_values {
            self.tag_values.entry(key).or_default().extend(values);
        }
        self.publish_encoded(false);
        let source_cell=Some(source.to_string().into_bytes());
        // Producers repeat the same series every batch: find them by the hash
        // computed while decoding, comparing cells without building a key.
        // The native dictionary cache can supply already resolved IDs.
        let mut ids = Vec::with_capacity(keys.len());
        for (mut key,hash) in keys.into_iter().zip(hashes) {
            if key.len()==7 { self.intern_tags(&mut key,&source_cell); }
            let source_key = (source,hash);
            let found = self.series.find(source_key, |row| {
                row.len()==key.len()+1 && row[..5]==key[..5] && row[5]==source_cell && row[6..]==key[5..]
            });
            ids.push(found.unwrap_or_else(|| {
                key.insert(5,source_cell.clone());
                self.series.insert(source_key,key)
            }) as i32);
        }
        if rows.is_empty() { return; }
        let width = self.block_seconds * 1_000_000;
        let first_block = rows[0].time.div_euclid(width);
        let mut single_block = true;
        for row in &mut rows {
            if !ids.is_empty() {row.series = ids[row.series as usize];}
            if row.time.div_euclid(width) != first_block {
                single_block = false;
            }
        }
        // All admission checks passed and IDs are now append-only in this run.
        if let Some(binding) = binding { let _ = binding.set(ids); }
        if config["tag_rollups"]==true {self.tag_rollups(&rows,config);}
        if single_block {
            for chunk in rows.chunks(CHUNK_ROWS) {
                let dst = self.packed.entry((first_block, "requests_raw".into())).or_default();
                dst.extend_slice(chunk);
                self.buffered_bytes += chunk.len() * PACKED_CHARGE;
                self.peak_buffered_bytes = self.peak_buffered_bytes.max(self.buffered_bytes);
                self.pressure();
            }
            return;
        }
        let mut i = 0;
        while i < rows.len() {
            let block = rows[i].time.div_euclid(width);
            let mut j = i + 1;
            let cap = (i + CHUNK_ROWS).min(rows.len());
            while j < cap && rows[j].time.div_euclid(width) == block {
                j += 1;
            }
            let dst = self.packed.entry((block, "requests_raw".into())).or_default();
            dst.extend_slice(&rows[i..j]);
            self.buffered_bytes += (j - i) * PACKED_CHARGE;
            self.peak_buffered_bytes = self.peak_buffered_bytes.max(self.buffered_bytes);
            self.pressure();
            i = j;
        }
    }
    pub fn raw_full(&mut self, _group: u32, source: usize, r: &Row) {
        let id = self.series.intern(vec![
            r[4].clone(),
            r[3].clone(),
            r[5].clone(),
            r[8].clone(),
            r[2].clone(),
            Some(source.to_string().into_bytes()),
            r[1].clone(),
        ]);
        self.packed_push("requests_raw", PackedRaw::from_full(r, id as i32));
    }

    /// Fast path when all rows already have known min/max time and precomputed byte charge.
    pub(crate) fn auxiliary_prepared(&mut self, name: &str, mut rows: Vec<Row>, columns: Vec<(String, String)>, range: Option<(i64, i64)>, bytes: usize) {
        let width = self.block_seconds * 1_000_000;
        if let Some((lo, hi)) = range
            && lo.div_euclid(width) == hi.div_euclid(width)
        {
            self.aux_schemas.insert(name.into(), columns);
            let key = (lo.div_euclid(width), name.to_string());
            *self.raw_bytes.entry(key.clone()).or_default() += bytes;
            let dst = self.raw.entry(key).or_default();
            if dst.is_empty() {
                *dst = rows;
            } else {
                dst.append(&mut rows);
            }
            self.buffered_bytes += bytes;
            self.peak_buffered_bytes = self.peak_buffered_bytes.max(self.buffered_bytes);
            self.pressure();
            return;
        }
        self.auxiliary(name, rows, columns);
    }

    pub fn auxiliary(&mut self, name: &str, rows: Vec<Row>, columns: Vec<(String, String)>) {
        self.aux_schemas.insert(name.into(), columns);
        // A batch spans few blocks: insert per block, not per row.
        let mut blocks: Vec<(i64, Vec<Row>, usize)> = vec![];
        for row in rows {
            let block = int64(&row[0]).div_euclid(self.block_seconds * 1_000_000);
            let size = 24 + row.len() * 24 + row.iter().flatten().map(Vec::len).sum::<usize>();
            match blocks.iter_mut().find(|(b, _, _)| *b == block) {
                Some((_, rows, bytes)) => {rows.push(row);*bytes += size;}
                None => blocks.push((block, vec![row], size)),
            }
        }
        for (block, mut rows, bytes) in blocks {
            let key = (block, name.to_string());
            *self.raw_bytes.entry(key.clone()).or_default() += bytes;
            self.raw.entry(key).or_default().append(&mut rows);
            self.buffered_bytes += bytes;
            self.peak_buffered_bytes = self.peak_buffered_bytes.max(self.buffered_bytes);
            self.pressure();
        }
    }
}

impl LiveFiles {
    pub fn scan_range(&self, name: &str, start: i64, end: i64, consume: impl FnMut(Row)) {
        self.scan_selected(name,start,end,None,consume);
    }
    /// Physical projection; omitted cells are null placeholders at their original indices.
    /// Time is always selected, including for live buffers and the index-budget fallback.
    pub fn scan_projected(&self,name:&str,start:i64,end:i64,selected:&[usize],consume:impl FnMut(Row)) {
        assert_eq!(selected.first(),Some(&0));
        assert!(selected.windows(2).all(|w|w[0]<w[1]));
        self.scan_selected(name,start,end,Some(selected),consume);
    }
    /// Collects one projected scan under the run lock; `ScanPlan::scan` runs it
    /// after the lock is released. Disk ranges are published append-only bytes;
    /// buffered rows are copied, projected to the selected columns.
    /// A buffered row outside the newest K buffered errors cannot enter the
    /// global top K, even when disk blocks overlap it. Rank borrowed rows
    /// under the lock and only clone the winners. Match stream_rows' null-ID
    /// ordering and use the original scan ordinal to break exact ties.
    pub(crate) fn plan_latest_errors(&self, start: i64, end: i64, selected: &[usize], limit: usize) -> ScanPlan {
        use std::cmp::Reverse;
        let mut plan = self.plan_blocks("requests_error", start, end, selected);
        let pending = self.inflight.iter().filter(|j| j.stream == "requests_error")
            .flat_map(|j| j.aux.iter());
        let buffered = self.raw.iter().filter(|((_, name), _)| name == "requests_error")
            .flat_map(|(_, rows)| rows);
        let mut best = std::collections::BinaryHeap::new();
        for (ordinal, row) in pending.chain(buffered).enumerate() {
            let time = int64(&row[0]);
            if !(start..end).contains(&time) { continue; }
            let candidate = Reverse((time, row[15].is_none(), row[15].as_deref(), Reverse(ordinal), row));
            if best.len() < limit {
                best.push(candidate);
            } else if let Some(mut worst) = best.peek_mut() {
                if candidate < *worst { *worst = candidate; }
            }
        }
        // Restore encounter order before merging with the disk scan.
        let mut winners = best.into_vec();
        winners.sort_unstable_by_key(|Reverse((_, _, _, Reverse(i), _))| *i);
        for Reverse((_, _, _, _, row)) in winners {
            let mut projected = vec![None; selected.last().unwrap() + 1];
            for &i in selected { projected[i] = row[i].clone(); }
            plan.memory.push(projected);
        }
        plan
    }

    pub fn plan_projected(&self,name:&str,start:i64,end:i64,selected:&[usize])->ScanPlan {
        let mut plan = self.plan_blocks(name, start, end, selected);
        self.scan_aux(name, start, end, Some(selected), |r| plan.memory.push(r));
        plan
    }
    // A transaction scatter reads one named series with a result limit.
    // Copy only that bounded prefix of the buffered rows. The append-only
    // disk ranges can be decoded after releasing the read lock.
    pub(crate) fn plan_transaction_scatter(
        &self, start: i64, end: i64, selected: &[usize], name: &str, limit: u64,
    ) -> impl FnOnce() -> ScanPlan + Send + use<> {
        let mut plan = self.plan_blocks("transactions", start, end, selected);
        let pending: Vec<_> = self.inflight.iter().filter(|j| j.stream == "transactions")
            .cloned().collect();
        let name = name.as_bytes().to_owned();
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let matches = move |r: &&Row| (start..end).contains(&int64(&r[0]))
            && r[3].as_deref() == Some(name.as_slice());
        let buffered = self.raw.iter().filter(|((_, s), _)| s == "transactions")
            .flat_map(|(_, rows)| rows);
        let indices = selected.to_vec();
        let project = move |r: &Row| {
            let mut row = vec![None; indices.last().unwrap() + 1];
            for &i in &indices { row[i] = r[i].clone(); }
            row
        };
        plan.memory.extend(buffered.filter(&matches).take(limit).map(&project));
        move || {
            // Accessing a pending block may wait for its time sort. Do that
            // outside the lock and preserve disk, pending, then buffered order.
            if !pending.is_empty() {
                let mut prefix: Vec<_> = pending.iter().flat_map(|j| j.aux.iter())
                    .filter(matches).take(limit).map(project).collect();
                plan.memory.truncate(limit - prefix.len());
                prefix.append(&mut plan.memory);
                plan.memory = prefix;
            }
            plan
        }
    }
    fn plan_blocks(&self, name: &str, start: i64, end: i64, selected: &[usize]) -> ScanPlan {
        assert_eq!(selected.first(),Some(&0));
        assert!(selected.windows(2).all(|w|w[0]<w[1]));
        let mut disk=vec![];
        let mut add=|blocks:&[Value]| {
            for b in blocks {
                let (min,max)=(b["min_time"].as_i64().unwrap_or(i64::MIN),b["max_time"].as_i64().unwrap_or(i64::MAX));
                if b["stream"]!=name || max<start || min>=end {continue;}
                disk.push(ReadBlock {
                    file: b["file"].as_str().unwrap().into(), offset: b["offset"].as_u64().unwrap(),
                    length: b["length"].as_u64().unwrap(), min, max, series: series_filter(b),
                });
            }
        };
        if self.read_index.needs_manifest(name) {
            for n in self.read_index.candidates(start,end) {add(read_inventory(&self.files.out,n)["blocks"].as_array().unwrap());}
            add(&self.files.blocks);
        } else {
            add(&self.files.blocks);
            if let Some(blocks)=self.read_index.streams.get(name) {
                for b in blocks.blocks.iter().filter(|b|b.max>=start && b.min<end) {disk.push(b.clone());}
            }
        }
        let memory=vec![];
        let packed = self.packed_chunks(name, start, end).cloned().collect();
        ScanPlan {out:self.files.out.clone(),selected:selected.to_vec(),start,end,disk,packed,memory,samplers:Vec::new()}
    }
    /// Numeric projection without per-row or per-cell heap allocations on disk.
    pub fn scan_numeric(&self,name:&str,start:i64,end:i64,selected:&[usize],consume:impl FnMut(&[Option<i64>])) {
        self.scan_numeric_blocks(name, start, end, selected, None, consume);
    }

    /// Keep long saved runs streaming, even when the metadata index overflows.
    /// The visitor still tests individual IDs inside every candidate block.
    pub(crate) fn scan_series_timings(&self, start: i64, end: i64, picked: &[Option<bool>],
                                      consume: impl FnMut(&[Option<i64>])) {
        let ids = (picked.len() <= 4096).then(|| picked.iter().enumerate()
            .filter_map(|(id, status)| status.map(|_| id as u32)).collect::<Vec<_>>());
        self.scan_numeric_blocks("requests_raw", start, end, &[0, 1, 6], ids.as_deref(), consume);
    }

    /// All transaction buffers have been published before a saved run is read.
    pub(crate) fn scan_transaction_timings(
        &self, start: i64, end: i64,
        mut consume: impl FnMut(i64, Option<&str>, Option<bool>, Option<i32>),
    ) {
        self.visit_blocks("transactions", start, end, None, |file, offset, length| {
            crate::engine::memory::allocation(4 * 1024 * 1024);
            codec::read_transaction_timings(&self.files.out.join(file), offset, offset + length,
                                            start..end, &mut consume);
        });
    }

    fn visit_blocks(&self, name: &str, start: i64, end: i64, ids: Option<&[u32]>,
                    mut disk: impl FnMut(&str, u64, u64)) {
        let mut scan = |blocks: &[Value]| {
            for b in blocks {
                if b["stream"] != name
                    || ids.is_some_and(|ids| !may_match_series(series_filter(b).as_ref(), ids))
                    || b["max_time"].as_i64().is_some_and(|t| t < start)
                    || b["min_time"].as_i64().is_some_and(|t| t >= end)
                {
                    continue;
                }
                disk(b["file"].as_str().unwrap(),b["offset"].as_u64().unwrap(),b["length"].as_u64().unwrap());
            }
        };
        if self.read_index.needs_manifest(name) {
            for n in self.read_index.candidates(start,end) {
                let d = read_inventory(&self.files.out, n);
                scan(d["blocks"].as_array().unwrap());
            }
            scan(&self.files.blocks);
        } else {
            scan(&self.files.blocks);
            if let Some(blocks)=self.read_index.streams.get(name) {
                for b in blocks.blocks.iter().filter(|b| b.max>=start && b.min<end) {
                    if ids.is_some_and(|ids| !may_match_series(b.series.as_ref(), ids)) { continue; }
                    disk(&b.file,b.offset,b.length);
                }
            }
        }
    }

    pub(in crate::engine) fn scan_numeric_blocks(&self, name: &str, start: i64, end: i64, selected: &[usize],
                           ids: Option<&[u32]>, mut consume: impl FnMut(&[Option<i64>])) {
        self.scan_numeric_blocks_while(name, start, end, selected, ids, false, |values| {consume(values); true});
    }
    /// As `scan_numeric_blocks`, in the same order, but stops once `consume`
    /// returns false. The rest of a decoded block is skipped, unread blocks are
    /// never opened.
    pub(in crate::engine) fn scan_numeric_blocks_while(&self, name: &str, start: i64, end: i64, selected: &[usize],
                           ids: Option<&[u32]>, bounded_limit: bool, mut consume: impl FnMut(&[Option<i64>]) -> bool) {
        assert_eq!(selected.first(),Some(&0));
        let mut more = true;
        let mut paths = Vec::new();
        self.visit_blocks(name, start, end, ids, |file, offset, length| {
            paths.push((self.files.out.join(file), offset, offset + length));
        });
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        let allowed = ids.filter(|_| selected.get(1) == Some(&1)).and_then(|ids| selective(ids.iter().map(|&id| id as usize), self.series.rows.len()));
        codec::read_numeric_ranges(&ranges, selected, start..end, allowed.as_deref(), bounded_limit, |values| {
            let t=values[0].unwrap();if t>=start && t<end {more=consume(values);}
            more
        });
        // Preserve the same disk, packed, auxiliary order as scan_selected.
        // Packed requests are already numeric. Avoid materializing byte cells.
        if !more {return;}
        let mut values = Vec::with_capacity(selected.len());
        if selected == [0, 1, 6] {
            self.scan_packed(name, start, end, |row| if more {more=consume(&row.timing());});
        } else {
            self.scan_packed(name, start, end, |row| {
                if !more {return;}
                values.clear();
                values.extend(selected.iter().map(|&i| row.value(i)));
                more=consume(&values);
            });
        }
        if !more {return;}
        self.scan_aux(name, start, end, Some(selected), |row| {
            if !more {return;}
            values.clear();
            values.extend(selected.iter().map(|&i| row[i].as_ref().map(|b| {
                if b.len() == 4 { i64::from(i32v(b)) } else { i64v(b) }
            })));
            more=consume(&values);
        });
    }

    /// Work-stealing parallel numeric reduction across disk blocks, then in-memory tails.
    pub(in crate::engine) fn reduce_numeric<R: Send>(
        &self,
        name: &str,
        start: i64,
        end: i64,
        selected: &[usize],
        init: impl Fn() -> R + Sync,
        add: impl Fn(&mut R, &[Option<i64>]) + Sync,
        mut merge: impl FnMut(R),
    ) {
        assert_eq!(selected.first(), Some(&0));
        let mut paths = Vec::new();
        self.visit_blocks(name, start, end, None, |file, offset, length| {
            paths.push((self.files.out.join(file), offset, offset + length));
        });
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        codec::reduce_numeric_ranges(
            &ranges,
            selected,
            &init,
            |acc, values| {
                let t = values[0].unwrap();
                if t >= start && t < end {
                    add(acc, values);
                }
            },
            &mut merge,
        );
        let mut mem = init();
        let mut has_mem = false;
        let mut values = Vec::with_capacity(selected.len());
        self.scan_packed(name, start, end, |row| {
            values.clear();
            values.extend(selected.iter().map(|&i| row.value(i)));
            add(&mut mem, &values);
            has_mem = true;
        });
        self.scan_aux(name, start, end, Some(selected), |row| {
            values.clear();
            values.extend(selected.iter().map(|&i| row[i].as_ref().map(|b| {
                if b.len() == 4 { i64::from(i32v(b)) } else { i64v(b) }
            })));
            add(&mut mem, &values);
            has_mem = true;
        });
        if has_mem {
            merge(mem);
        }
    }

    /// Work-stealing parallel zero-allocation histogram reduction across disk blocks and in-memory tails.
    pub(in crate::engine) fn reduce_histograms<R: Send>(
        &self,
        name: &str,
        start: i64,
        end: i64,
        selected: &[usize],
        init: impl Fn() -> R + Sync,
        add: impl Fn(&mut R, i64, u32, Option<&[u8]>, Option<&[u8]>) + Sync,
        mut merge: impl FnMut(R),
    ) {
        let mut paths = Vec::new();
        self.visit_blocks(name, start, end, None, |file, offset, length| {
            paths.push((self.files.out.join(file), offset, offset + length));
        });
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        codec::reduce_histograms_ranges(&ranges, selected, start..end, &init, &add, &mut merge);
        let has_id = selected.get(1) == Some(&1);
        let has_all = selected.contains(&2);
        let mut mem = init();
        let mut has_mem = false;
        self.scan_aux(name, start, end, Some(selected), |row| {
            let t = int64(&row[0]);
            let id = if has_id { i32v(row[1].as_ref().unwrap()) as u32 } else { 0 };
            let all = if has_all { row[2].as_deref() } else { None };
            let success = row[3].as_deref();
            add(&mut mem, t, id, all, success);
            has_mem = true;
        });
        if has_mem {
            merge(mem);
        }
    }

    /// Work-stealing parallel zero-alloc reduction for error groups on disk + memory tail.
    pub(in crate::engine) fn reduce_error_groups(
        &self,
        name: &str,
        start: i64,
        end: i64,
        selected: &[usize],
        width: i64,
        has_count: bool,
        target: &mut codec::ErrorGroupAcc,
    ) {
        let mut paths = Vec::new();
        self.visit_blocks(name, start, end, None, |file, offset, length| {
            paths.push((self.files.out.join(file), offset, offset + length));
        });
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        codec::reduce_error_groups_ranges(&ranges, selected, start..end, width, has_count, target);
        let label_cols = &selected[1..selected.len() - usize::from(has_count)];
        let count_col = has_count.then(|| *selected.last().unwrap());
        self.scan_memory(name, start, end, Some(selected), |row| {
            let t = int64(&row[0]);
            let mut key = [None; 8];
            for (slot, &c) in key.iter_mut().zip(label_cols) {
                *slot = row[c].as_deref();
            }
            let id = target.intern(&key[..label_cols.len()]);
            let n = count_col.map_or(1, |c| row[c].as_ref().map_or(0, |v| i64v(v)));
            *target.groups.entry((t.div_euclid(width) * width, id)).or_default() += n;
        });
    }

    /// Format plain-table disk blocks + memory tail directly into wire chunks.
    pub(in crate::engine) fn format_wire(
        &self,
        name: &str,
        start: i64,
        end: i64,
        physical: &[usize],
        selected_pos: &[usize],
        kinds: &[&str],
        time_pos: Option<usize>,
        filters: &[codec::WireFilter<'_>],
        limit: usize,
    ) -> (Vec<codec::WireChunk>, Vec<Row>) {
        let mut paths = Vec::new();
        self.visit_blocks(name, start, end, None, |file, offset, length| {
            paths.push((self.files.out.join(file), offset, offset + length));
        });
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        let chunks = codec::format_wire_ranges(&ranges, physical, selected_pos, kinds, time_pos, start..end, filters, limit);
        let disk_rows: usize = chunks.iter().map(|c| c.rows.len()).sum();
        let mut mem_rows = Vec::new();
        if disk_rows < limit {
            let rem = limit - disk_rows;
            self.scan_memory(name, start, end, Some(physical), |row| {
                if mem_rows.len() < rem && (filters.is_empty() || codec::wire_filters_match_row(&row, filters)) {
                    mem_rows.push(row);
                }
            });
        }
        (chunks, mem_rows)
    }
    fn scan_selected(&self,name:&str,start:i64,end:i64,selected:Option<&[usize]>,mut consume:impl FnMut(Row)) {
        if let Some(indices)=selected {
            let mut paths=Vec::new();
            self.visit_blocks(name,start,end,None,|file,offset,length| paths.push((self.files.out.join(file),offset,offset+length)));
            let ranges:Vec<_>=paths.iter().map(|(p,a,b)|(p.as_path(),*a,*b)).collect();
            codec::read_projected_ranges(&ranges,indices,Some(start..end),|r| {
                let t=int64(&r[0]);
                if t>=start && t<end {
                    let mut full=vec![None;indices.last().unwrap()+1];
                    for (&i,value) in indices.iter().zip(r) {full[i]=value;}
                    consume(full);
                }
                true
            });
            self.scan_memory(name,start,end,selected,consume);
            return;
        }
        let mut disk=|file:&str,offset:u64,length:u64| {
            crate::engine::memory::allocation(4*1024*1024);
            let path=self.files.out.join(file);
            {
                let mut f=File::open(path).unwrap();f.seek(SeekFrom::Start(offset)).unwrap();
                codec::read_stream(f.take(length),|r| {let t=int64(&r[0]);if t>=start && t<end {consume(r);}});
            }
        };
        let mut scan = |blocks: &[Value]| {
            for b in blocks {
                if b["stream"] != name
                    || b["max_time"].as_i64().is_some_and(|t| t < start)
                    || b["min_time"].as_i64().is_some_and(|t| t >= end)
                {
                    continue;
                }
                disk(b["file"].as_str().unwrap(),b["offset"].as_u64().unwrap(),b["length"].as_u64().unwrap());
            }
        };
        if self.read_index.needs_manifest(name) {
            for n in self.read_index.candidates(start,end) {
                let d = read_inventory(&self.files.out, n);
                scan(d["blocks"].as_array().unwrap());
            }
            scan(&self.files.blocks);
        } else {
            scan(&self.files.blocks);
            if let Some(blocks)=self.read_index.streams.get(name) {
                for b in blocks.blocks.iter().filter(|b| b.max>=start && b.min<end) {
                    disk(&b.file,b.offset,b.length);
                }
            }
        }
        self.scan_memory(name,start,end,selected,consume);
    }
    fn scan_memory(&self,name:&str,start:i64,end:i64,selected:Option<&[usize]>,mut consume:impl FnMut(Row)) {
        self.scan_packed(name,start,end,|row|consume(row.row(selected)));
        self.scan_aux(name,start,end,selected,consume);
    }
    fn packed_chunks<'a>(&'a self, name: &'a str, start: i64, end: i64)
        -> impl Iterator<Item = &'a std::sync::Arc<Chunk>>
    {
        let buffered = self.packed.iter().filter(move |((_, stream), _)| stream == name)
            .map(|(_, rows)| rows);
        let pending = self.inflight.iter().filter(move |job| job.stream == name)
            .map(|job| &job.rows);
        buffered.chain(pending).flat_map(|rows| &rows.chunks)
            .filter(move |chunk| chunk.overlaps(start, end))
    }
    fn scan_packed(&self, name: &str, start: i64, end: i64, mut consume: impl FnMut(&PackedRaw)) {
        for chunk in self.packed_chunks(name, start, end) {
            for row in &chunk.rows {
                if row.time >= start && row.time < end { consume(row); }
            }
        }
    }
    fn scan_aux(&self,name:&str,start:i64,end:i64,selected:Option<&[usize]>,mut consume:impl FnMut(Row)) {
        let mut consume_pending=|r:&Row| {
            if let Some(indices)=selected {
                let mut row=vec![None;indices.last().unwrap()+1];
                for &i in indices {row[i]=r[i].clone();}consume(row);
            } else {consume(r.clone());}
        };
        for job in &self.inflight {
            if job.stream==name {for r in job.aux.iter() {let t=int64(&r[0]);if t>=start && t<end {consume_pending(r);}}}
        }
        for ((_, stream), rows) in &self.raw {
            if stream == name {
                for r in rows {
                    let t = int64(&r[0]);
                    if t >= start && t < end {
                        consume_pending(r);
                    }
                }
            }
        }
        for (&(second, id), s) in &self.aggregates {
            let t = second * 1_000_000;
            if (!self.labels.is_empty() || id < 4096) && t >= start && t < end {
                match name {
                    "aggregate_state" => consume_pending(&s.row(t, id, false)),
                    "histograms_1s" | SUCCESS_HISTOGRAMS => consume_pending(&hist_row(t, id, s)),
                    _ => {}
                }
            }
        }
    }
}

/// Successful-request response-time histograms, one additive row per group per
/// block (the all-request histogram is left empty). Runs written before this
/// stream existed keep per-second `histograms_1s` rows; readers sum both.
pub const SUCCESS_HISTOGRAMS: &str = "success_histograms";

pub struct ScanPlan {
    out: PathBuf,
    selected: Vec<usize>,
    start: i64,
    end: i64,
    disk: Vec<ReadBlock>,
    packed: Vec<std::sync::Arc<Chunk>>,
    memory: Vec<Row>,
    samplers: Vec<bool>,
}
// IDs are in dictionary order. Missing bounds must never suppress a read.
fn may_match_series(filter: Option<&SeriesFilter>, ids: &[u32]) -> bool {
    match filter {
        None => true,
        Some(SeriesFilter::Bits { base_word, words }) => ids.iter().any(|&id| {
            let word = id >> 6;
            word >= *base_word
                && words.get((word - *base_word) as usize)
                    .is_some_and(|w| (w & (1u64 << (id & 63))) != 0)
        }),
        Some(SeriesFilter::Range(lo, hi)) => {
            ids.get(ids.partition_point(|&id| id < *lo)).is_some_and(|&id| id <= *hi)
        }
    }
}

impl ScanPlan {
    /// A completed checkpoint drains all tails. Until then use the full scan.
    pub(crate) fn sealed_ranges(&self) -> Option<impl ExactSizeIterator<Item=(PathBuf, u64, u64)> + '_> {
        if !self.memory.is_empty() || !self.packed.is_empty() { return None; }
        Some(self.disk.iter().map(|ReadBlock { file, offset, length, .. }| {
            (self.out.join(&**file), *offset, offset + length)
        }))
    }


    /// Called after releasing the run lock. IDs are sorted by dictionary
    /// position. The row predicate still checks every candidate precisely.
    pub(crate) fn restrict_sampler(&mut self, series: &SeriesRows, name: &str) {
        if series.len() > 4096 { return; }
        // The request dictionary stores sampler first and parent transaction second.
        self.samplers = series.iter().map(|row| row[0].as_deref() == Some(name.as_bytes())).collect();
        self.prune();
    }
    pub(crate) fn restrict_tags(&mut self, matched:Vec<bool>) {
        self.samplers=matched;
        self.prune();
    }
    fn prune(&mut self) {
        if self.disk.is_empty() { return; }
        let ids: Vec<_> = self.samplers.iter().enumerate()
            .filter_map(|(i, yes)| yes.then_some(i as u32)).collect();
        self.disk.retain(|block| may_match_series(block.series.as_ref(), &ids));
    }

    /// Numeric counterpart of scan(). Disk blocks stay compressed until the
    /// reader has released the run lock. Memory rows use physical column IDs.
    pub(crate) fn scan_numeric(&self, mut consume: impl FnMut(&[Option<i64>])) {
        self.scan_numeric_while(false, |values| {consume(values); true});
    }

    /// As `scan_numeric`, in the same order, but stops once `consume` returns
    /// false. The rest of a decoded block is skipped, unread blocks are never opened.
    pub(crate) fn scan_numeric_while(&self, bounded_limit: bool, mut consume: impl FnMut(&[Option<i64>]) -> bool) {
        let mut more = true;
        let paths: Vec<_> = self.disk.iter().map(|b| (self.out.join(&*b.file), b.offset, b.offset + b.length)).collect();
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        let allowed = (self.selected.get(1) == Some(&1)).then(|| selective(
            self.samplers.iter().enumerate().filter_map(|(id, yes)| yes.then_some(id)), self.samplers.len())).flatten();
        codec::read_numeric_ranges(&ranges, &self.selected, self.start..self.end, allowed.as_deref(), bounded_limit, |values| {
            let t = values[0].unwrap();
            if t >= self.start && t < self.end { more = consume(values); }
            more
        });
        if !more { return; }
        let mut values = Vec::with_capacity(self.selected.len());
        for row in self.packed.iter().flat_map(|chunk| &chunk.rows) {
            if !more { return; }
            if row.time < self.start || row.time >= self.end { continue; }
            if !self.samplers.is_empty() && !self.samplers[row.series as usize] { continue; }
            if self.selected == [0, 1, 6] {
                more = consume(&row.timing());
            } else {
                values.clear();
                values.extend(self.selected.iter().map(|&i| row.value(i)));
                more = consume(&values);
            }
        }
        for row in &self.memory {
            if !more { return; }
            values.clear();
            values.extend(self.selected.iter().map(|&i| row[i].as_ref().map(|b| {
                if b.len() == 4 { i64::from(i32v(b)) } else { i64v(b) }
            })));
            more = consume(&values);
        }
    }

    pub(crate) fn scan_jvm(&self, mut consume: impl FnMut(codec::JvmRow<'_>)) {
        for ReadBlock { file, offset, length, .. } in &self.disk {
            codec::read_jvm_range(&self.out.join(&**file), *offset, offset+length, &mut |row| {
                let time = match &row {
                    codec::JvmRow::Packed(time,..) => *time,
                    codec::JvmRow::Named(row) => int64(&row[0]),
                };
                if time >= self.start && time < self.end {consume(row);}
            });
        }
        for row in &self.memory {
            consume(codec::JvmRow::Named(row));
        }
    }

    /// The rows of `scan` for a transactions plan projected to columns
    /// 0, 3, 4 and 7, as time, name, success and duration, without
    /// allocating cells. Same order.
    pub(crate) fn scan_transactions(&self, left: i64, right: i64,
        mut consume: impl FnMut(i64, Option<&[u8]>, Option<bool>, Option<i32>)) {
        assert_eq!(self.selected, [0, 3, 4, 7]);
        let (left, right) = (left.max(self.start), right.min(self.end));
        let paths: Vec<_> = self.disk.iter().filter(|b| b.max >= left && b.min < right)
            .map(|b| (self.out.join(&*b.file), b.offset, b.offset + b.length)).collect();
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        codec::read_transaction_ranges(&ranges, left..right, &mut consume);
        let mut emit = |r: &Row| {
            let t = int64(&r[0]);
            if t >= left && t < right {
                consume(t, r[3].as_deref(), r[4].as_ref().map(|v| v[0] != 0), r[7].as_ref().map(|v| i32v(v)));
            }
        };
        for row in self.packed.iter().flat_map(|chunk| &chunk.rows) {
            emit(&row.row(Some(&self.selected)));
        }
        for r in &self.memory { emit(r); }
    }

    /// Work-stealing parallel zero-alloc error-group reduction for a deferred plan.
    pub(crate) fn reduce_error_groups(
        &self,
        left: i64,
        right: i64,
        width: i64,
        has_count: bool,
        target: &mut codec::ErrorGroupAcc,
    ) {
        let (left, right) = (left.max(self.start), right.min(self.end));
        let paths: Vec<_> = self.disk.iter().filter(|b| b.max >= left && b.min < right)
            .map(|b| (self.out.join(&*b.file), b.offset, b.offset + b.length)).collect();
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        codec::reduce_error_groups_ranges(&ranges, &self.selected, left..right, width, has_count, target);
        let label_cols = &self.selected[1..self.selected.len() - usize::from(has_count)];
        let count_col = has_count.then(|| *self.selected.last().unwrap());
        let mut emit = |r: &Row| {
            let t = int64(&r[0]);
            if t >= left && t < right {
                let mut key = [None; 8];
                for (slot, &c) in key.iter_mut().zip(label_cols) {
                    *slot = r[c].as_deref();
                }
                let id = target.intern(&key[..label_cols.len()]);
                let n = count_col.map_or(1, |c| r[c].as_ref().map_or(0, |v| i64v(v)));
                *target.groups.entry((t.div_euclid(width) * width, id)).or_default() += n;
            }
        };
        for row in self.packed.iter().flat_map(|chunk| &chunk.rows) {
            emit(&row.row(Some(&self.selected)));
        }
        for r in &self.memory { emit(r); }
    }

    /// Format plain-table disk blocks + memory tail of a deferred plan into wire chunks.
    pub(crate) fn format_wire(
        &self,
        selected_pos: &[usize],
        kinds: &[&str],
        time_pos: Option<usize>,
        filters: &[codec::WireFilter<'_>],
        limit: usize,
    ) -> (Vec<codec::WireChunk>, Vec<Row>) {
        let paths: Vec<_> = self.disk.iter()
            .map(|b| (self.out.join(&*b.file), b.offset, b.offset + b.length)).collect();
        let ranges: Vec<_> = paths.iter().map(|(p, a, b)| (p.as_path(), *a, *b)).collect();
        let chunks = codec::format_wire_ranges(&ranges, &self.selected, selected_pos, kinds, time_pos, self.start..self.end, filters, limit);
        let disk_rows: usize = chunks.iter().map(|c| c.rows.len()).sum();
        let mut mem_rows = Vec::new();
        if disk_rows < limit {
            let rem = limit - disk_rows;
            for row in self.packed.iter().flat_map(|chunk| &chunk.rows) {
                if mem_rows.len() >= rem { break; }
                if row.time >= self.start && row.time < self.end {
                    let full = row.row(Some(&self.selected));
                    if filters.is_empty() || codec::wire_filters_match_row(&full, filters) {
                        mem_rows.push(full);
                    }
                }
            }
            for r in &self.memory {
                if mem_rows.len() >= rem { break; }
                let t = int64(&r[0]);
                if t >= self.start && t < self.end
                    && (filters.is_empty() || codec::wire_filters_match_row(r, filters))
                {
                    mem_rows.push(r.clone());
                }
            }
        }
        (chunks, mem_rows)
    }

    /// Same rows and order as `scan_projected` over [left,right) within the plan.
    pub fn scan(&self,left:i64,right:i64,mut consume:impl FnMut(Row)) {
        let (left,right)=(left.max(self.start),right.min(self.end));
        let width=self.selected.last().unwrap()+1;
        let paths:Vec<_>=self.disk.iter().filter(|b|b.max>=left && b.min<right)
            .map(|b|(self.out.join(&*b.file),b.offset,b.offset+b.length)).collect();
        let ranges:Vec<_>=paths.iter().map(|(p,a,b)|(p.as_path(),*a,*b)).collect();
        codec::read_projected_ranges(&ranges,&self.selected,Some(left..right),|r| {
            let t=int64(&r[0]);
            if t>=left && t<right {
                let mut full=vec![None;width];
                for (&i,value) in self.selected.iter().zip(r) {full[i]=value;}
                consume(full);
            }
            true
        });
        for row in self.packed.iter().flat_map(|chunk| &chunk.rows) {
            if row.time>=left && row.time<right {consume(row.row(Some(&self.selected)));}
        }
        for r in &self.memory {
            let t=int64(&r[0]);
            if t>=left && t<right {consume(r.clone());}
        }
    }
}

pub(crate) fn sealed_config(root: &Path) -> Value {
    let n = delta_count(root);
    assert!(n > 0, "no checkpoint");
    let bytes = if root.join(super::checkpoints::NAME).exists() {
        super::checkpoints::read(root, n - 1)
    } else {
        fs::read(delta_path(root, n - 1)).unwrap()
    };
    let raw = zstd::stream::decode_all(bytes.as_slice()).unwrap();
    // The final state can carry a multi-megabyte transaction index. Verify
    // the same canonical payload as read_delta, but materialize only the
    // two fields needed here.
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        payload: &'a serde_json::value::RawValue,
        sha256: String,
    }
    #[derive(serde::Deserialize)]
    struct Payload { generation: Value, state: Sealed }
    #[derive(serde::Deserialize)]
    struct Sealed { #[serde(default)] sealed: Value, #[serde(default)] config: Value }
    let envelope: Envelope = serde_json::from_slice(&raw).unwrap();
    let payload = envelope.payload.get();
    let state = if hex::encode(Sha256::digest(payload.as_bytes())) == envelope.sha256 {
        let p: Payload = serde_json::from_str(payload).unwrap();
        assert_eq!(p.generation, n - 1);
        p.state
    } else {
        // Older or reformatted envelopes need the canonical re-serialization check.
        let mut d = decode_delta(&raw, n - 1, true);
        Sealed { sealed: d["state"]["sealed"].take(), config: d["state"]["config"].take() }
    };
    assert_eq!(
        state.sealed, true,
        "read-only inspection requires a sealed bundle"
    );
    state.config
}

#[cfg(test)]
mod read_index_tests {
    use super::*;

    #[test]
    fn endurance_index_compacts_time_ranges_and_keeps_late_writes() {
        let mut index = ReadIndex::default();
        for n in 0..35_000 {
            let time = if n == 33_000 { 5 } else { n };
            index.extend(&[json!({"stream":"requests_raw","file":"a","offset":n,"length":1,
                                  "min_time":time,"max_time":time})]);
        }
        assert!(index.needs_manifest("requests_raw"));
        assert!(index.pages.len() <= 8192);
        let matching: Vec<_> = index.candidates(5,6).collect();
        assert!(matching.contains(&5) && matching.contains(&33_000));
        assert!(matching.len() <= 16);
        assert_eq!(index.candidates(0,35_000).count(),35_000);
    }

    #[test]
    fn inventory_checks_skipped_state_and_accepts_reformatted_checkpoints() {
        let payload = json!({
            "generation": 7, "files": [], "blocks": [{"offset": 42}],
            "labels": [[1, ["ab", null]]], "series_base": 3,
            "state": {"receipts": [{"seq": 123, "source": 2}]}
        });
        let digest = hex::encode(Sha256::digest(serde_json::to_vec(&payload).unwrap()));
        let mut envelope = json!({"payload": payload, "sha256": digest});
        let encoded = encode_delta(payload.clone());
        assert_eq!(zstd::decode_all(encoded.as_slice()).unwrap(), serde_json::to_vec(&envelope).unwrap());
        let mut expected = payload.clone();
        expected.as_object_mut().unwrap().remove("state");
        for raw in [serde_json::to_vec(&envelope).unwrap(), serde_json::to_vec_pretty(&envelope).unwrap()] {
            assert_eq!(decode_delta(&raw, 7, true), payload);
            assert_eq!(decode_delta(&raw, 7, false), expected);
            assert!(std::panic::catch_unwind(|| decode_delta(&raw, 8, false)).is_err());
        }
        envelope["payload"]["state"]["receipts"][0]["seq"] = json!(124);
        let corrupt = serde_json::to_vec(&envelope).unwrap();
        assert!(std::panic::catch_unwind(|| decode_delta(&corrupt, 7, false)).is_err());
    }

    #[test]
    fn correction_groups_index_matches_streaming_and_block_histograms_sum_exactly() {
        let root=std::env::temp_dir().join(format!("bt-group-index-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&root).unwrap();
        let mut f=LiveFiles::new(&root,10,1024*1024);
        let mut expected=BTreeMap::<u32,Stats>::new();
        for n in 0..24 {
            let mut delta=BTreeMap::new();
            for id in [0,4096] {
                let mut s=Stats::default();s.add_values([Some(n),Some(2),Some(-1),None,Some(4)],Some(n%3!=0));
                expected.entry(id).or_default().merge(&s);delta.insert(id,s);
            }
            f.aggregate(7,&delta);f.checkpoint(json!({}));
        }
        let mut restored=LiveFiles::new(&root,10,1024*1024);restored.restore_checked(false);
        // Corrections read per-second counts and sums; histograms are kept per block.
        let fingerprint=|g:BTreeMap<u32,Stats>| g.into_iter().map(|(id,s)|s.row(7_000_000,id,false)).collect::<Vec<_>>();
        let want=fingerprint(expected.clone());
        for files in [&mut f,&mut restored] {
            // The successful-request histograms over all block rows equal the originals exactly.
            for (stream,id) in [(SUCCESS_HISTOGRAMS.to_string(),0u32),(format!("transaction_{SUCCESS_HISTOGRAMS}"),4096)] {
                let mut success=BTreeMap::<i32,u64>::new();let mut rows=0;
                files.scan_range(&stream,0,i64::MAX,|r| {rows+=1;assert!(stats::hist_decode(r[2].as_ref().unwrap()).is_empty(),"no all-request histogram");
                    for (k,n) in stats::hist_decode(r[3].as_ref().unwrap()) {*success.entry(k).or_default()+=n;}});
                assert_eq!(Hist::from(success),expected[&id].success,"{stream}");
                assert_eq!(rows,24,"one additive row per checkpoint write");
            }
            assert_eq!(fingerprint(files.groups(7)),want);
            files.read_index.overflow=true;
            assert_eq!(fingerprint(files.groups(7)),want);
            files.read_index.overflow=false;
            let mut extra=Stats::default();extra.add_values([Some(99),None,None,None,None],Some(true));
            files.aggregate(7,&BTreeMap::from([(0,extra)]));
            let pending=fingerprint(files.groups(7));
            files.read_index.overflow=true;assert_eq!(fingerprint(files.groups(7)),pending);
            assert!(files.groups(8).is_empty());
        }
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn indexed_pending_checkpoint_restore_and_budget_fallback_match() {
        let root=std::env::temp_dir().join(format!("bt-read-index-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&root).unwrap();
        let mut files=LiveFiles::new(&root,1,1024*1024);
        files.raw(100,0,0,Some(7),Some(true));
        files.checkpoint(json!({}));
        files.raw(1_000_100,0,0,Some(9),Some(false));
        let scan=|f:&LiveFiles| {let mut rows=vec![];f.scan_range("requests_raw",0,2_000_000,|r|rows.push(r));rows.sort();rows};
        let expected=scan(&files);
        let check_projection=|f:&LiveFiles| {
            for (start,end) in [(0,2_000_000),(100,1_000_100),(1_000_100,2_000_000)] {
                let mut full=vec![];f.scan_range("requests_raw",start,end,|mut r| {for i in [2,3,4,5] {r[i]=None;}full.push(r);});full.sort();
                let mut projected=vec![];f.scan_projected("requests_raw",start,end,&[0,1,6],|r|projected.push(r));projected.sort();
                assert_eq!(full,projected);
                let mut numeric=vec![];f.scan_numeric("requests_raw",start,end,&[0,1,6],|r|numeric.push(r.to_vec()));numeric.sort();
                let mut expected:Vec<_>=full.iter().map(|r|vec![r[0].as_ref().map(|v|i64v(v)),r[1].as_ref().map(|v|i32v(v) as i64),r[6].as_ref().map(|v|i32v(v) as i64)]).collect();expected.sort();
                assert_eq!(numeric,expected);
            }
        };
        check_projection(&files);
        files.checkpoint(json!({}));
        assert_eq!(scan(&files),expected);
        let mut restored=LiveFiles::new(&root,1,1024*1024);
        restored.restore_checked(false);
        assert_eq!(scan(&restored),expected);check_projection(&restored);
        restored.read_index.overflow=true;
        assert_eq!(scan(&restored),expected);check_projection(&restored);
        let mut index=ReadIndex::default();
        let block=json!({"stream":"requests_raw","file":"test.breaktest-db","offset":0,"length":1});
        for _ in 0..100000 {index.extend(std::slice::from_ref(&block));}
        assert!(index.needs_manifest("requests_raw") && index.streams.is_empty());
        let error = json!({"stream":"requests_error","file":"test.breaktest-db","offset":5,"length":6});
        index.extend(&[error]);
        assert!(!index.needs_manifest("requests_error"));
        assert_eq!(index.streams["requests_error"].blocks.len(),1);
        let mut compact=ReadIndex::default();
        for _ in 0..22000 {compact.extend(std::slice::from_ref(&block));}
        assert!(!compact.overflow && compact.bytes<INDEX_BUDGET);
        assert_eq!(compact.streams["requests_raw"].filenames.len(),1);
        let entries=&compact.streams["requests_raw"].blocks;
        assert!(std::sync::Arc::ptr_eq(&entries[0].file,&entries[21999].file));
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)] mod packing_tests {
    use super::*;
    #[test]
    fn borrowed_requests_reuse_the_wire_values_in_stats_order() {
        let mut row = vec![None; 12];
        row[0] = i64cell(123456789);
        for (i, n) in [(6, i32::MAX), (7, 0), (9, -1), (10, 4), (11, 12)] {
            row[i] = i32cell(n);
        }
        for i in [8, 6, 11, 9, 7, 10] {
            row[i] = None;
            let cells: Vec<_> = row.iter().map(Option::as_deref).collect();
            let packed = PackedRaw::from_borrowed(&cells, 0);
            let expected = [11, 10, 9, 7, 6].map(|i| cells[i].map(i32v));
            assert_eq!(packed.stats_values(), expected);
        }
    }
    #[test]
    fn packed_null_masks_round_trip_all_request_fields() {
        assert!(std::mem::size_of::<PackedRaw>() <= 40);
        for mask in 0u8..32 {
            let cells = std::array::from_fn(|i| {
                (mask & (1 << i) != 0).then_some([i32::MIN, 0, -1, 42, i32::MAX][i])
            });
            let packed = PackedRaw::new(123, 7, cells);
            let restored = PackedRaw::from_row(&packed.row(None));
            assert_eq!(restored.response(), cells[4]);
            for i in 0..5 {
                assert_eq!(restored.value(i + 2), cells[i].map(i64::from));
                assert_eq!(restored.stats_values()[4 - i], cells[i]);
            }
        }
    }
    #[test] fn packed_cells_and_projection_preserve_null_zero_and_extremes() {
        let row=vec![i64cell(123456789),i32cell(42),None,i32cell(0),i32cell(i32::MIN),i32cell(-1),i32cell(i32::MAX)];
        let packed=PackedRaw::from_row(&row);assert_eq!(packed.row(None),row);
        let projected=packed.row(Some(&[0,1,6]));assert_eq!(projected[6],row[6]);assert!(projected[2..6].iter().all(Option::is_none));
    }
    #[test] fn pressure_does_not_flush_unrelated_one_second_aggregates() {
        let root=std::env::temp_dir().join(format!("bt-pressure-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));fs::create_dir(&root).unwrap();
        let mut f=LiveFiles::new(&root,10,2048);let mut stats=Stats::default();let mut row=vec![None;7];row[6]=i32cell(7);stats.add(&row,Some(true));
        f.aggregate(0,&BTreeMap::from([(0,stats)]));
        for i in 0..30 {f.raw(i,0,0,Some(i as i32),Some(true));}
        // Pressure hands raw rows to background encoders; they stay readable meanwhile.
        let mut count=0;f.scan_range("requests_raw",0,1_000_000,|_|count+=1);assert_eq!(count,30);
        f.publish_encoded(true);assert!(f.inflight.is_empty());
        assert!(!f.files.blocks.is_empty());assert!(f.files.blocks.iter().all(|b|b["stream"]!="aggregate_state"));
        assert!(f.aggregates.contains_key(&(0,0)));
        let mut count=0;f.scan_range("requests_raw",0,1_000_000,|_|count+=1);assert_eq!(count,30);
        f.checkpoint(json!({}));let mut restored=LiveFiles::new(&root,10,2048);restored.restore_checked(false);
        let mut count=0;restored.scan_range("requests_raw",0,1_000_000,|_|count+=1);assert_eq!(count,30);assert_eq!(restored.groups(0)[&0].count,1);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod segment_tests {
    use super::*;
    #[test]
    fn rotated_segments_in_one_checkpoint_remain_readable() {
        let root=std::env::temp_dir().join(format!("bt-rotate-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&root).unwrap();let mut f=LiveFiles::new(&root,1,1024*1024);
        f.raw(0,0,0,Some(1),Some(true));f.flush(i64::MAX);f.files.close("segment");
        f.raw(1_000_000,0,0,Some(2),Some(true));f.checkpoint(json!({}));drop(f);
        assert_eq!(read_delta(&root,0)["files"].as_array().unwrap().len(),2);
        let mut restored=LiveFiles::new(&root,1,1024*1024);restored.restore();
        let mut rows=vec![];restored.scan_range("requests_raw",0,2_000_000,|r|rows.push(r));assert_eq!(rows.len(),2);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn shared_extents_preserve_prefixes_streams_and_recover_unpublished_tail() {
        let root=std::env::temp_dir().join(format!("bt-segments-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&root).unwrap();
        let mut f=LiveFiles::new(&root,1,1024*1024);
        let schema=vec![("time".into(),"timestamp with time zone".into()),("value".into(),"integer".into())];
        for n in 0..20 {
            f.raw(n*1_000_000,0,0,Some(n as i32),Some(true));
            f.auxiliary("aux",vec![vec![i64cell(n*1_000_000),i32cell(n as i32)]],schema.clone());
            f.checkpoint(json!({"n":n}));
        }
        let segments:Vec<_>=fs::read_dir(&root).unwrap().flatten().filter(|e|e.path().extension().is_some_and(|x|x=="breaktest-db")).collect();
        assert_eq!(segments.len(),1);

        let path=segments[0].path();let published=fs::read(&path).unwrap();
        assert_eq!(read_delta(&root,19)["files"][0]["full_sha256"],hex::encode(Sha256::digest(&published)));
        let mut reader=LiveFiles::new(&root,1,1024*1024);reader.restore_checked(false);
        for stream in ["requests_raw","aux"] {
            let mut rows=vec![];reader.scan_range(stream,0,20_000_000,|r|rows.push(r));assert_eq!(rows.len(),20);
            for (n,row) in rows.iter().enumerate() {assert_eq!(int64(&row[0]),n as i64*1_000_000);}
        }
        f.raw(21_000_000,0,0,Some(99),Some(false));f.flush(i64::MAX);
        assert!(fs::metadata(&path).unwrap().len()>published.len() as u64);
        assert_eq!(&fs::read(&path).unwrap()[..published.len()],published.as_slice());
        drop(f);drop(reader);
        let mut read_only=LiveFiles::new(&root,1,1024*1024);read_only.restore_checked(false);
        let mut read_only_count=0;read_only.scan_range("requests_raw",0,30_000_000,|_|read_only_count+=1);
        assert_eq!(read_only_count,20);assert!(fs::metadata(&path).unwrap().len()>published.len() as u64);
        drop(read_only);
        let mut recovered=LiveFiles::new(&root,1,1024*1024);assert_eq!(recovered.restore(),Some(json!({"n":19})));
        assert_eq!(fs::read(&path).unwrap(),published);
        recovered.raw(22_000_000,0,0,Some(22),Some(true));recovered.checkpoint(json!({"n":22}));
        let mut count=0;recovered.scan_range("requests_raw",0,30_000_000,|_|count+=1);assert_eq!(count,21);
        drop(recovered);
        // Corruption of committed bytes must fail recovery, not be treated as a tail.
        let mut bytes=published;bytes[0]^=1;fs::write(&path,bytes).unwrap();
        assert!(std::panic::catch_unwind(||LiveFiles::new(&root,1,1024*1024).restore()).is_err());
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)] mod async_checkpoint_tests {
    use super::*;
    #[test]
    fn urgent_publication_runs_before_queued_encodes() {
        let pool=Pool::start(1);
        let (gate,blocked)=std::sync::mpsc::channel::<()>();
        let (done,finished)=std::sync::mpsc::channel();
        let order=std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        pool.submit(false,Box::new(move||{blocked.recv().unwrap();}));
        for (urgent,name) in [(false,"encode-1"),(false,"encode-2"),(true,"publish")] {
            let (order,done)=(order.clone(),done.clone());
            pool.submit(urgent,Box::new(move||{order.lock().unwrap().push(name);done.send(()).unwrap();}));
        }
        gate.send(()).unwrap();
        for _ in 0..3 {finished.recv_timeout(std::time::Duration::from_secs(10)).unwrap();}
        assert_eq!(*order.lock().unwrap(),["publish","encode-1","encode-2"]);
    }
    #[test]
    fn encoder_panic_keeps_its_original_message() {
        let job=PackedJob {stream:"s".into(),rows:PackedRows::default(),aux:std::sync::LazyLock::new(Box::new(Vec::new)),columns:vec![],charge:0,blocks:Default::default(),done:Default::default()};
        *job.blocks.lock().unwrap()=Some(std::panic::catch_unwind(||->Vec<EncodedBlock>{panic!("disk full while encoding")}));
        let Err(payload)=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||job.take(true))) else {panic!("encoder failure was swallowed")};
        assert_eq!(payload.downcast_ref::<&str>().copied(),Some("disk full while encoding"));
    }
    #[test]
    fn failed_publication_does_not_strand_administrative_discard() {
        let root=std::env::temp_dir().join(format!("bt-async-fail-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));fs::create_dir(&root).unwrap();
        let moved=root.with_extension("moved");
        let mut f=LiveFiles::new(&root,10,usize::MAX);f.asynchronous=true;
        f.raw(100,0,0,Some(7),Some(true));f.begin_checkpoint(json!({}));
        // Real I/O failure: the destination disappears before publication.
        crate::platform::publish(&root,&moved).unwrap();
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(||f.finish_checkpoint(true))).is_err());
        assert!(f.pending_checkpoint.is_none());f.wait_publication();
        fs::remove_dir_all(moved).unwrap();
    }
    #[test]
    fn checkpoint_cut_keeps_live_tail_visible_and_recovery_exact() {
        let root=std::env::temp_dir().join(format!("bt-async-cut-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));fs::create_dir(&root).unwrap();
        let mut f=LiveFiles::new(&root,10,usize::MAX);f.asynchronous=true;
        f.raw(100,0,0,Some(7),Some(true));
        let mut stats=Stats::default();stats.add_values([Some(7),None,None,None,None],Some(true));
        f.aggregate(0,&BTreeMap::from([(0,stats)]));
        f.begin_checkpoint(json!({"cut":1}));
        // Hold a job's ready result back deterministically. Polling must not wait.
        let job=f.inflight[0].clone();let held=job.take(true).unwrap();
        assert!(!f.finish_checkpoint(false));
        f.raw(1_000_100,1,1,Some(9),Some(false));
        let scan=|f:&LiveFiles|{let mut rows=vec![];f.scan_range("requests_raw",0,2_000_000,|r|rows.push(r));rows.sort();rows};
        assert_eq!(scan(&f).len(),2);assert_eq!(f.groups(0)[&0].count,1);
        *job.blocks.lock().unwrap()=Some(Ok(held));job.done.notify_all();
        f.finish_checkpoint(true);
        assert_eq!(scan(&f).len(),2);assert_eq!(f.groups(0)[&0].count,1);
        // Read-only reopening sees precisely the cut, not the newer accepted row.
        let mut old=LiveFiles::new(&root,10,usize::MAX);
        assert_eq!(old.restore_checked(false).unwrap()["cut"],1);
        assert_eq!(scan(&old).len(),1);assert_eq!(old.series.rows.len(),1);
        f.checkpoint(json!({"cut":2}));
        let mut new=LiveFiles::new(&root,10,usize::MAX);
        assert_eq!(new.restore_checked(false).unwrap()["cut"],2);
        assert_eq!(scan(&new),scan(&f));assert_eq!(new.series.rows.len(),2);
        fs::remove_dir_all(root).unwrap();
    }
}
#[cfg(test)]

#[test]
fn asynchronous_time_order_and_charge_survive_publication() {
    let dir = std::env::temp_dir().join(format!("bt-aux-sort-{}",
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
    fs::create_dir(&dir).unwrap();
    let mut store = LiveFiles::new(&dir, 1, usize::MAX);
    store.asynchronous = true;
    let cols = vec![("time".into(), "timestamp with time zone".into()), ("n".into(), "integer".into())];
    let mut rows: Vec<_> = (0..16000).rev()
        .map(|n| vec![i64cell((n / 3) as i64), i32cell(n)]).collect();
    store.auxiliary("aux", rows.clone(), cols);
    let bytes = store.backlog_bytes();
    rows.sort_unstable_by_key(|r| int64(&r[0]));
    store.flush(1);
    assert_eq!(store.backlog_bytes(), bytes);
    let check = |store: &LiveFiles| {
        let mut actual = vec![];
        store.scan_range("aux", 0, 1_000_000, |r| actual.push(r));
        assert_eq!(actual, rows);
    };
    check(&store);
    store.publish_encoded(true);
    assert_eq!(store.backlog_bytes(), 0);
    check(&store);
    store.checkpoint(json!({}));
    drop(store);
    let mut reopened = LiveFiles::new(&dir, 1, usize::MAX);
    reopened.restore().unwrap();
    check(&reopened);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(test)]
#[test]
fn filtered_request_blocks_preserve_scan_order_and_manifest_fallback() {
    let dir = std::env::temp_dir().join(format!("bt-series-cut-{}",
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
    fs::create_dir(&dir).unwrap();
    let mut store = LiveFiles::new(&dir, 10, usize::MAX);
    for n in 0..180_000 {
        store.raw(n, (n % 3) as u32, 0, Some(n as i32), Some(true));
    }
    let check = |store: &LiveFiles, disk: bool| {
        let mut plan = store.plan_projected("requests_raw", 10, 170_000, &[0, 1, 6]);
        if disk { assert_eq!(plan.disk.len(), 12); }
        plan.restrict_sampler(&store.series.rows, "0");
        if disk { assert_eq!(plan.disk.len(), 4); }
        let mut times = Vec::new();
        plan.scan_numeric(|r| {
            if r[1] == Some(0) { times.push(r[0].unwrap()); }
        });
        let mut saved = Vec::new();
        let mut scanned = 0;
        store.scan_series_timings(10, 170_000, &[Some(false), None, None], |r| {
            scanned += 1;
            if r[1] == Some(0) { saved.push(r[0].unwrap()); }
        });
        if disk { assert!(scanned <= 64_000); }
        assert_eq!(saved, times);
        assert_eq!(times, (12..170_000).step_by(3).collect::<Vec<_>>());
    };
    check(&store, false);
    store.checkpoint(json!({}));
    check(&store, true);
    store.read_index.overflow = true;
    check(&store, true);
    let mut plan = store.plan_projected("requests_raw", 0, 180_000, &[0, 1, 6]);
    plan.disk[0].series = None;
    plan.restrict_sampler(&store.series.rows, "absent");
    assert_eq!(plan.disk.len(), 1);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature="run-sql")]
impl LiveFiles {
    pub(in crate::engine) fn snapshot_projected<const LIMITED: bool>(
        &self, name: &str, start: i64, end: i64, selected: &[usize],
        series: Option<&dyn Fn(usize) -> bool>, mut budget: usize,
    ) -> Option<ScanPlan> {
        let mut plan = self.plan_blocks(name,start,end,selected);
        if LIMITED {
            budget = budget.checked_sub(plan.disk.capacity()*size_of::<ReadBlock>())?;
            budget = budget.checked_sub(plan.packed.capacity()*64)?;
        }
        if let Some(accept) = series && self.series.rows.len() <= 4096 {
            let ids: Vec<_> = (0..self.series.rows.len()).filter(|&i|accept(i)).map(|i|i as u32).collect();
            plan.disk.retain(|b| may_match_series(b.series.as_ref(), &ids));
        }
        self.scan_aux(name,start,end,Some(selected),|row|{
            if LIMITED {
                budget = budget.saturating_sub(64+row.capacity()*size_of::<Option<Vec<u8>>>()+row.iter().flatten().map(Vec::capacity).sum::<usize>());
                if budget==0{return}
            }
            plan.memory.push(row);
        });
        (budget>0).then_some(plan)
    }
}
