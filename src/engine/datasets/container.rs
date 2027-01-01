//! Append-only payloads with immutable, time-pruned index pages. The catalog
//! names committed prefixes. Its atomic replacement publishes all streams at once.
use crate::engine::selection::{Match as TimeMatch, TimeRange};
use super::buffer::Chunk;
use super::text_skip;
use super::{Buffer, Dataset, Groups, Plan, Result, Row, segments, storage};
use crate::engine::codec;
use crate::platform::{private_options, publish, sync_directory};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{Arc, mpsc},
    thread,
};

pub(super) mod totals;

const MAGIC: &[u8; 8] = b"BTCONT01";
const CATALOG: &str = "catalog.bt";
const PENDING: &str = ".catalog.pending";
const FANOUT: usize = 16;
const HEADER: u64 = 40;
const MAX_FRAME: u64 = 128 << 20;

// Roots form a base-16 counter. Carrying writes one immutable page containing
// the last 16 equally tall subtrees. No previous block or page is rewritten.
#[derive(Clone, Serialize, Deserialize)]
struct Node {
    lo: i64,
    hi: i64,
    at: u64,
    len: u64,
    depth: u8,
    digest: String,
    #[serde(default, rename = "h", skip_serializing_if = "Option::is_none")]
    header: Option<String>,
    #[serde(default, rename = "s", skip_serializing_if = "Option::is_none")]
    totals: Option<String>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Part {
    len: u64,
    trees: BTreeMap<String, Vec<Node>>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Index {
    schema: String,
    pub commits: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<super::wal::Checkpoint>,
    partitions: BTreeMap<u32, Vec<Part>>,
    #[serde(skip)]
    tails: super::rollup::Tails,
}

// Keep leaf bytes private until their integrity has been checked. The
// parallel reader can move a frame to a worker before paying for SHA-256.
pub(super) struct Frame {
    data: Vec<u8>,
    checked: bool,
    // The full time extent when every row satisfies the text pruner
    // (including the case of no pruner). Check other predicates separately.
    pub match_bounds: Option<(i64, i64)>,
    // Leaf time extent independent of the predicate verdict.
    pub time_bounds: Option<(i64, i64)>,
    pub location: Location,
}

// A latest-by query holds one location per winning block, never its payload.
// Published extents are immutable for the lifetime of the read snapshot.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Location {
    period: u32,
    shard: usize,
    at: u64,
    pub(super) len: usize,
    pub(super) digest: String,
    header: Option<String>,
    pub(super) totals: Option<String>,
}

impl Location {
    // Match storage traversal when two observations have the same timestamp.
    // Leaf offsets increase in append order within each shard.
    pub(super) fn storage_rank(&self) -> u128 {
        (u128::from(self.period) << 96) | ((self.shard as u128) << 64) | u128::from(self.at)
    }

    pub fn read(&self, root: &Path) -> Result<Frame> {
        let mut f = File::open(root.join(file_name(self.period, self.shard))).map_err(storage)?;
        self.clone().read_from(&mut f)
    }
    pub(super) fn read_from(self, f: &mut File) -> Result<Frame> {
        f.seek(SeekFrom::Start(self.at)).map_err(storage)?;
        let mut data = vec![0; self.len];
        f.read_exact(&mut data).map_err(storage)?;
        Ok(Frame {
            data,
            checked: false,
            match_bounds: None,
            time_bounds: None,
            location: self,
        })
    }
}

impl Frame {
    pub(super) fn digest(&self) -> &str {
        &self.location.digest
    }

    pub(super) fn len(&self) -> usize {
        self.data.len()
    }

    // Segment mode verifies every decoded column. The header hash binds
    // column order, lengths and those checksums to the immutable index.
    pub(super) fn projected(&self) -> Result<codec::adaptive::project::Block<'_>> {
        use codec::adaptive::project::Block;
        if !self.checked
            && let Some(expected) = &self.location.header
        {
            if header_digest(&self.data).as_ref() != Some(expected) {
                return Err(storage("container header checksum mismatch"));
            }
            return Ok(Block::Segment(&self.data));
        }
        Ok(Block::VerifiedContainer(self.verified()?))
    }

    pub(super) fn verified(&self) -> Result<&[u8]> {
        if !self.checked && hex::encode(Sha256::digest(&self.data)) != self.location.digest {
            return Err(storage("container checksum mismatch"));
        }
        Ok(&self.data)
    }
}

pub(super) fn read_rows(
    data: &[u8],
    columns: &segments::Schema,
    start: i64,
    end: Option<i64>,
    mut visit: impl FnMut(&Row) -> Result<()>,
) -> Result<()> {
    read_matching(data, columns, start, end, &[], |row| visit(&row))
}

// An empty mask means no predicate. For filtered frames, only construct
// JSON values for qualifying rows, retaining the original storage order.
pub(super) fn read_matching(
    data: &[u8],
    columns: &segments::Schema,
    start: i64,
    end: Option<i64>,
    hits: &[bool],
    mut visit: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    if !hits.is_empty() && !hits.contains(&true) {
        return Ok(());
    }
    if let Some(rows) = late::gather(data, columns, TimeRange::new(start, end), hits)? {
        for row in rows {
            visit(row)?;
        }
        return Ok(());
    }
    let mut ordinal = 0;
    let mut result = Ok(());
    let keep = || {
        let i = ordinal;
        ordinal += 1;
        hits.is_empty() || hits[i]
    };
    codec::read_selected(data, keep, |raw| {
        if result.is_err() {
            return;
        }
        if raw.len() != columns.len() {
            result = Err(storage("invalid block schema"));
            return;
        }
        let time = crate::i64v(raw[0].as_ref().unwrap());
        if !TimeRange::new(start, end).contains(time) {
            return;
        }
        let r = raw
            .into_iter()
            .zip(columns)
            .map(|(v, (_, k))| segments::value(v, k))
            .collect();
        result = visit(r);
    });
    result
}

fn file_name(period: u32, shard: usize) -> String {
    format!("period-{period:06}-{shard:04}.breaktest-db")
}

fn fingerprint(profile: &super::Profile) -> Result<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(profile).map_err(storage)?,
    )))
}
fn header(schema: &str) -> Result<Vec<u8>> {
    let mut bytes = MAGIC.to_vec();
    bytes.extend(hex::decode(schema).map_err(storage)?);
    Ok(bytes)
}
impl Index {
    pub fn init(root: &Path, profile: &super::Profile) -> Result<()> {
        Self {
            schema: fingerprint(profile)?,
            ..Self::default()
        }
        .publish(root)
    }
    fn publish(&self, root: &Path) -> Result<()> {
        let mut data = vec![0; HEADER as usize];
        serde_json::to_writer(&mut data, self).map_err(storage)?;
        let (prefix, body) = data.split_at_mut(HEADER as usize);
        prefix[..8].copy_from_slice(MAGIC);
        prefix[8..].copy_from_slice(&Sha256::digest(body));
        let tmp = root.join(PENDING);
        let mut f = private_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(storage)?;
        f.write_all(&data)
            .and_then(|_| f.sync_all())
            .map_err(storage)?;
        drop(f);
        publish(tmp, root.join(CATALOG)).map_err(storage)?;
        // The checkpoint must survive a restart before any writer is told
        // its sequence is durable, or the previous WAL prefix is retired.
        sync_directory(root).map_err(storage)
    }
    fn read_catalog(root: &Path, schema: &str) -> Result<Self> {
        let bytes = fs::read(root.join(CATALOG)).map_err(storage)?;
        if bytes.len() < 40
            || &bytes[..8] != MAGIC
            || Sha256::digest(&bytes[40..]).as_slice() != &bytes[8..40]
        {
            return Err(storage("invalid container catalog"));
        }
        let index: Self = serde_json::from_slice(&bytes[40..]).map_err(storage)?;
        if index.schema != schema {
            return Err(storage("container schema mismatch"));
        }
        Ok(index)
    }

    pub fn open(root: &Path, profile: &super::Profile, readonly: bool) -> Result<Self> {
        let index = Self::read_catalog(root, &fingerprint(profile)?)?;
        let expected = header(&index.schema)?;
        let mut tails = Vec::new();
        for (&period, parts) in &index.partitions {
            for (shard, part) in parts.iter().enumerate() {
                let file = root.join(file_name(period, shard));
                let mut f = private_options()
                    .read(true)
                    .write(!readonly)
                    .open(&file)
                    .map_err(storage)?;
                let len = f.metadata().map_err(storage)?.len();
                let mut h = [0; HEADER as usize];
                f.read_exact(&mut h).map_err(storage)?;
                if len < part.len || part.len < HEADER || h.as_slice() != expected {
                    return Err(storage("invalid committed container"));
                }
                if !readonly && len > part.len {
                    tails.push((file, part.len));
                }
            }
        }
        if !readonly {
            // Validate every committed prefix first. Pin the observed catalog
            // before reclaiming bytes if the last writer died during rename.
            sync_directory(root).map_err(storage)?;
            for (file, len) in tails {
                let f = private_options().write(true).open(file).map_err(storage)?;
                f.set_len(len).and_then(|_| f.sync_all()).map_err(storage)?;
            }
            index.discard_unpublished(root)?;
        }
        Ok(index)
    }

    fn discard_unpublished(&self, root: &Path) -> Result<()> {
        let mut changed = false;
        for item in fs::read_dir(root).map_err(storage)? {
            let item = item.map_err(storage)?;
            let name = item.file_name();
            let Some(name) = name.to_str() else { continue };
            if name != PENDING {
                let Some((period, shard)) = name
                    .strip_prefix("period-")
                    .and_then(|s| s.strip_suffix(".breaktest-db"))
                    .and_then(|s| s.split_once('-'))
                else {
                    continue;
                };
                let (Ok(period), Ok(shard)) = (period.parse::<u32>(), shard.parse::<usize>())
                else {
                    continue;
                };
                if name != file_name(period, shard)
                    || self
                        .partitions
                        .get(&period)
                        .is_some_and(|p| shard < p.len())
                {
                    continue;
                }
            }
            if item.file_type().map_err(storage)?.is_file() {
                fs::remove_file(item.path()).map_err(storage)?;
                changed = true;
            }
        }
        if changed {
            sync_directory(root).map_err(storage)?;
        }
        Ok(())
    }
    pub fn files(&self) -> usize {
        self.partitions.values().map(Vec::len).sum()
    }
    pub fn bytes(&self) -> u64 {
        self.partitions.values().flatten().map(|p| p.len).sum()
    }
    pub fn scan(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        plan: &Plan,
        start: i64,
        end: Option<i64>,
        mut visit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        let summary = summary_columns();
        let columns = if width == 0 { &plan.columns } else { &summary };
        self.frames(root, table, width, start, end, |frame| {
            let bytes = frame.verified()?;
            if width == 0 && frame.time_bounds.is_some_and(|(lo, hi)| {
                TimeRange::new(start, end).classify(lo, hi) == TimeMatch::Some
            }) {
                let hits = late::time_mask(bytes, columns.len(), TimeRange::new(start, end))?;
                return read_matching(bytes, columns, start, end, &hits, |row| visit(&row));
            }
            read_rows(bytes, columns, start, end, &mut visit)
        })
    }

    // Aim for at least two 16-leaf pages per worker. A complete depth-two
    // subtree already covers sixteen pages. Memory admission caps the grant.
    pub(super) fn scan_lanes(&self, table: &str, start: i64, end: i64) -> usize {
        let key = format!("{table}/0");
        let mut pages = 0;
        for part in self.partitions.values().flatten() {
            if let Some(nodes) = part.trees.get(&key) {
                for node in nodes.iter().filter(|n| n.overlaps(start, Some(end))) {
                    if node.depth >= 2 && node.lo >= start && node.hi < end {
                        return 8;
                    }
                    pages += usize::from(node.depth == 1);
                    if pages >= 16 {
                        return 8;
                    }
                }
            }
        }
        (pages / 2).max(1)
    }

    pub(super) fn parallel_candidate(&self, table: &str, start: i64, end: i64) -> bool {
        let key = format!("{table}/0");
        let mut frames = 0;
        for part in self.partitions.values().flatten() {
            if let Some(nodes) = part.trees.get(&key) {
                for node in nodes.iter().filter(|n| n.overlaps(start, Some(end))) {
                    frames += 1;
                    if frames >= 8 || (node.depth > 0 && node.lo >= start && node.hi < end) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Traverse the same time-pruned, checksummed frames for row and column readers.
    pub(super) fn blocks(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: i64,
        mut visit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        self.frames(root, table, width, start, end, |frame| {
            visit(frame.verified()?)
        })
    }

    pub(super) fn frames(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: impl Into<Option<i64>>,
        mut visit: impl FnMut(Frame) -> Result<()>,
    ) -> Result<()> {
        self.filtered_frames(root, table, width, start, end.into(), None, &mut visit)
    }

    pub(super) fn filtered_frames(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        pruner: Option<&mut text_skip::Pruner<'_>>,
        mut visit: impl FnMut(Frame) -> Result<()>,
    ) -> Result<()> {
        self.walk_frames(
            root,
            table,
            width,
            start,
            end,
            FrameOrder::Storage,
            pruner,
            |frame, _, _| {
                visit(frame)?;
                Ok(None)
            },
        )
    }

    // Only a filled SQL top-N heap can tighten the range. Recheck every
    // pending subtree because late writes can overlap earlier blocks.
    pub(super) fn walk_frames(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        order: FrameOrder,
        mut pruner: Option<&mut text_skip::Pruner<'_>>,
        mut visit: impl FnMut(Frame, i64, Option<i64>) -> Result<Option<i64>>,
    ) -> Result<()> {
        self.walk_leaves(root, table, width, start, end, order, |location, f, bounds, start, end| {
            let mut frame = if let Some(filter) = pruner.as_deref_mut()
            {
                let loaded = std::cell::OnceCell::new();
                let verdict = filter.check(&location.digest, || {
                    if loaded.get().is_none() {
                        let mut frame = location.clone().read_from(f)?;
                        frame.verified()?;
                        frame.checked = true;
                        let _ = loaded.set(frame);
                    }
                    Ok(&loaded.get().unwrap().data)
                })?;
                if verdict == text_skip::Match::None {
                    return Ok(None);
                }
                let mut frame = match loaded.into_inner() {
                    Some(frame) => frame,
                    None => location.read_from(f)?,
                };
                frame.match_bounds =
                    (verdict == text_skip::Match::All).then_some(bounds);
                frame
            } else {
                let mut frame = location.read_from(f)?;
                frame.match_bounds = Some(bounds);
                frame
            };
            frame.time_bounds = Some(bounds);
            visit(frame, start, end)
        })
    }

    // A cached dictionary answers a whole-block lookup without opening the
    // leaf. The caller only invokes load on a miss.
    #[cfg(feature = "sql")]
    pub(super) fn raw_leaves(
        &self,
        root: &Path,
        table: &str,
        mut visit: impl FnMut(&str, &mut dyn FnMut() -> Result<Frame>) -> Result<()>,
    ) -> Result<()> {
        self.walk_leaves(root, table, 0, 0, None, FrameOrder::Storage, |location, f, _, _, _| {
            visit(&location.digest, &mut || location.clone().read_from(f))?;
            Ok(None)
        })
    }

    pub(super) fn walk_leaves(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        order: FrameOrder,
        visit: impl FnMut(Location, &mut File, (i64, i64), i64, Option<i64>) -> Result<Option<i64>>,
    ) -> Result<()> {
        self.walk_lane(root, table, width, start, end, order, 0, 1, visit)
    }

    // Only independent, unordered reductions may use more than one lane.
    // Share upper pages by immutable snapshot, assign each leaf page to
    // exactly one reader, and stripe any unpaged roots individually.
    pub(super) fn walk_lane(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        order: FrameOrder,
        lane: usize,
        lanes: usize,
        mut visit: impl FnMut(Location, &mut File, (i64, i64), i64, Option<i64>) -> Result<Option<i64>>,
    ) -> Result<()> {
        debug_assert!(lane < lanes && (lanes == 1 || matches!(order, FrameOrder::Storage)));
        let mut page = 0usize;
        let mut leaf = 0usize;
        // None means a whole-table snapshot, including the final i64 tick.
        let mut plan = ScanPlan::new(start, end, order);
        let key = format!("{table}/{width}");
        for (&period, parts) in order.iter(self.partitions.iter()) {
            for (shard, part) in order.iter(parts.iter().enumerate()) {
                let Some(trees) = part.trees.get(&key) else {
                    continue;
                };
                if !trees.iter().any(|n| n.overlaps(plan.start, plan.end)) {
                    continue;
                }
                let mut f = File::open(root.join(file_name(period, shard))).map_err(storage)?;
                let mut stack = trees.to_vec();
                if lanes > 1 {
                    stack.retain(|node| {
                        if node.depth != 0 {
                            return true;
                        }
                        let take = leaf % lanes == lane;
                        leaf += 1;
                        take
                    });
                }
                order.stack(&mut stack);
                let more = plan.execute(
                    &mut stack,
                    Vec::pop,
                    |node| Some((node.lo, node.hi)),
                    |stack, node, _, scan| {
                        if node.depth == 1 && lanes > 1 {
                            let take = page % lanes == lane;
                            page += 1;
                            if !take {
                                return Ok(Flow::Next);
                            }
                        }
                        if node.at < HEADER
                            || node.len > MAX_FRAME
                            || node.at.checked_add(node.len).is_none_or(|x| x > part.len)
                        {
                            return Err(storage("invalid container extent"));
                        }
                        let location = Location {
                            period,
                            shard,
                            at: node.at,
                            len: node.len as usize,
                            digest: node.digest,
                            header: node.header,
                            totals: node.totals,
                        };
                        if node.depth > 0 {
                            let frame = location.read_from(&mut f)?;
                            let mut children: Vec<Node> =
                                serde_json::from_slice(frame.verified()?).map_err(storage)?;
                            if children.len() != FANOUT
                                || children
                                    .iter()
                                    .any(|n| n.depth != node.depth - 1 || n.at >= node.at)
                            {
                                return Err(storage("invalid container index page"));
                            }
                            order.stack(&mut children);
                            stack.extend(children);
                        } else if let Some(cutoff) =
                            visit(location, &mut f, (node.lo, node.hi), scan.start, scan.end)?
                        {
                            return Ok(Flow::Cutoff(cutoff));
                        }
                        Ok(Flow::Next)
                    },
                )?;
                if !more {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

pub(super) use crate::engine::scan::Order as FrameOrder;
use crate::engine::scan::{Plan as ScanPlan, Flow};

impl FrameOrder {
    fn iter<T>(self, mut it: impl DoubleEndedIterator<Item = T>) -> impl Iterator<Item = T> {
        std::iter::from_fn(move || match self {
            Self::Descending => it.next_back(),
            _ => it.next(),
        })
    }

    // The stack is popped from the end. Prefer the most promising bounds
    // within each small index page, without collecting the entire index.
    fn stack(self, nodes: &mut [Node]) {
        match self {
            Self::Storage => nodes.reverse(),
            Self::Ascending => nodes.sort_unstable_by_key(|n| std::cmp::Reverse(n.lo)),
            Self::Descending => nodes.sort_unstable_by_key(|n| n.hi),
        }
    }
}

fn metadata_enabled(name: &str) -> bool {
    std::env::var_os(name).is_none_or(|value| value == "1")
}

fn header_digest(data: &[u8]) -> Option<String> {
    use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
    codec::adaptive::project::header_digest(data).map(|hash| STANDARD_NO_PAD.encode(hash))
}

impl Node {
    fn overlaps(&self, start: i64, end: Option<i64>) -> bool {
        TimeRange::new(start, end).classify(self.lo, self.hi) != TimeMatch::None
    }
    fn write(
        f: &mut BufWriter<File>,
        at: u64,
        lo: i64,
        hi: i64,
        depth: u8,
        data: &[u8],
    ) -> Result<Self> {
        if data.len() as u64 > MAX_FRAME {
            return Err(storage("oversized frame"));
        }
        f.write_all(data).map_err(storage)?;
        Ok(Self {
            lo,
            hi,
            at,
            len: data.len() as u64,
            depth,
            digest: hex::encode(Sha256::digest(data)),
            header: None,
            totals: None,
        })
    }
}
pub(super) fn summary_columns() -> segments::Schema {
    crate::engine::columns(&[
        ("time", "timestamp with time zone"),
        ("key", "text"),
        ("sum", "double precision"),
        ("count", "bigint"),
        ("min", "double precision"),
        ("max", "double precision"),
    ])
}

struct Transaction<'a> {
    root: &'a Path,
    limit: u64,
    next: Index,
    active: Option<((u32, usize), BufWriter<File>)>,
    new_shard: bool,
}
impl Transaction<'_> {
    fn summaries(
        &mut self,
        period: u32,
        key: &str,
        schema: &segments::Schema,
        groups: Groups,
    ) -> Result<()> {
        let mut rows = Vec::with_capacity(groups.len());
        for ((time, dim), a) in groups {
            let values = [
                json!(time),
                json!(dim),
                json!(a.sum),
                json!(a.count),
                json!(a.min),
                json!(a.max),
            ];
            let row = values
                .iter()
                .zip(schema)
                .map(|(v, (_, k))| segments::cell(v, k))
                .collect::<Result<_>>()?;
            rows.push(row);
        }
        self.block(period, key, &rows, schema)
    }
    fn close(&mut self) -> Result<()> {
        if let Some((_, mut f)) = self.active.take() {
            // Drain the coalesced writes before the durability barrier. A failed
            // flush leaves only an unpublished suffix for recovery to truncate.
            f.flush().map_err(storage)?;
            f.get_ref().sync_all().map_err(storage)?;
        }
        Ok(())
    }
    fn block(
        &mut self,
        period: u32,
        key: &str,
        rows: &[crate::Row],
        columns: &segments::Schema,
    ) -> Result<()> {
        let mut data = vec![];
        codec::adaptive::write_block(&mut data, rows, columns, 3, true);
        let mut min = i64::MAX;
        let mut max = i64::MIN;
        for r in rows {
            let time = crate::i64v(r[0].as_ref().unwrap());
            min = min.min(time);
            max = max.max(time);
        }
        self.append_block(period, key, min, max, &data, None)
    }

    fn append_block(
        &mut self,
        period: u32,
        key: &str,
        min: i64,
        max: i64,
        data: &[u8],
        totals: Option<String>,
    ) -> Result<()> {
        let parts = self.next.partitions.entry(period).or_default();
        if parts
            .last()
            .is_none_or(|p| p.len + data.len() as u64 > self.limit)
        {
            parts.push(Part::default());
        }
        let shard = (period, parts.len() - 1);
        if self.active.as_ref().is_none_or(|(id, _)| *id != shard) {
            self.close()?;
            let path = self.root.join(file_name(period, shard.1));
            let part = self
                .next
                .partitions
                .get_mut(&period)
                .unwrap()
                .last_mut()
                .unwrap();
            let mut f = private_options()
                .write(true)
                .create(part.len == 0)
                .truncate(false)
                .open(&path)
                .map_err(storage)?;
            let len = f.metadata().map_err(storage)?.len();
            if len < part.len {
                return Err(storage("short container"));
            }
            if len > part.len {
                f.set_len(part.len).map_err(storage)?;
            }
            f.seek(SeekFrom::Start(part.len)).map_err(storage)?;
            let mut f = BufWriter::with_capacity(256 << 10, f);
            if part.len == 0 {
                self.new_shard = true;
                f.write_all(&header(&self.next.schema)?).map_err(storage)?;
                part.len = HEADER;
            }
            self.active = Some((shard, f));
        }
        let part = self
            .next
            .partitions
            .get_mut(&period)
            .unwrap()
            .last_mut()
            .unwrap();
        let f = &mut self.active.as_mut().unwrap().1;
        // The transaction's logical offset includes bytes still in the writer.
        // Querying the file cursor here would force a flush for every frame.
        let trees = if let Some(trees) = part.trees.get_mut(key) {
            trees
        } else {
            part.trees.entry(key.to_owned()).or_default()
        };
        let mut node = Node::write(f, part.len, min, max, 0, data)?;
        node.totals = totals;
        static HEADERS: std::sync::LazyLock<bool> =
            std::sync::LazyLock::new(|| metadata_enabled("BREAKTEST_DB_COLUMN_INTEGRITY"));
        if *HEADERS && key.ends_with("/0") {
            node.header = header_digest(data);
        }
        part.len = node.at + node.len;
        while trees.len() >= FANOUT - 1 && trees[trees.len() - (FANOUT - 1)].depth == node.depth {
            let mut children = trees.split_off(trees.len() - (FANOUT - 1));
            children.push(node);
            let lo = children.iter().map(|n| n.lo).min().unwrap();
            let hi = children.iter().map(|n| n.hi).max().unwrap();
            let encoded = serde_json::to_vec(&children).map_err(storage)?;
            node = Node::write(f, part.len, lo, hi, children[0].depth + 1, &encoded)?;
            part.len = node.at + node.len;
        }
        trees.push(node);
        Ok(())
    }
}

// The flush thread owns lane zero. Reserve one CPU for ingestion by default.
// This is an execution setting only, independent of the stored profile.
fn compression_workers() -> usize {
    let cpus = thread::available_parallelism().map_or(1, usize::from);
    std::env::var("BREAKTEST_DB_CONTINUOUS_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or_else(|| cpus.saturating_sub(1).min(3))
        .clamp(1, cpus.min(8))
}

fn compress(chunk: &Chunk, columns: &segments::Schema) -> Vec<u8> {
    let ticks: Vec<_> = chunk.times().iter().map(|t| t.to_be_bytes()).collect();
    let mut data = vec![];
    codec::adaptive::write_projected(&mut data, chunk.len(), columns, 3, true, |col, values| {
        if col == 0 {
            values.extend(ticks.iter().map(|t| Some(t.as_slice())));
        } else {
            // Null cells contribute no bytes. Only a complete fixed-width
            // column can bypass the offset and nullable reference vectors.
            if chunk.len() >= 512 && columns[col].1 == "bigint" {
                let (words, tail) = chunk.packed_column(col).as_chunks::<8>();
                if tail.is_empty() && words.len() == chunk.len() {
                    return Some(words);
                }
            }
            values.extend((0..chunk.len()).map(|i| chunk.cell(col, i)));
        }
        None
    });
    data
}

pub(super) mod late;
mod prepare;
pub(super) use prepare::prepare_blocks;

// Each helper owns a stripe of blocks. A rendezvous channel limits it to
// one outstanding result. Only the caller writes, in original block order.
// Dropping receivers on any write error also releases all blocked helpers.
fn compress_ordered(
    chunks: &[Arc<Chunk>],
    columns: &segments::Schema,
    workers: usize,
    mut write: impl FnMut(&Chunk, &[u8]) -> Result<()>,
) -> Result<()> {
    // A group may mix producer-prepared blocks with ordinary small appends.
    // Keep the original order and never recompress a staged block on retry.
    if chunks.iter().any(|chunk| chunk.encoded.get().is_some()) {
        for chunk in chunks {
            if let Some(data) = chunk.encoded.get() {
                write(chunk, data)?;
            } else {
                write(chunk, &compress(chunk, columns))?;
            }
        }
        return Ok(());
    }
    let lanes = workers.min(chunks.len());
    if lanes <= 1 {
        for chunk in chunks {
            write(chunk, &compress(chunk, columns))?;
        }
        return Ok(());
    }
    thread::scope(|scope| {
        let mut receivers = Vec::with_capacity(lanes - 1);
        for lane in 1..lanes {
            let (tx, rx) = mpsc::sync_channel(0);
            thread::Builder::new()
                .spawn_scoped(scope, move || {
                    for chunk in chunks[lane..].iter().step_by(lanes) {
                        if tx.send(compress(chunk, columns)).is_err() {
                            break;
                        }
                    }
                })
                .map_err(storage)?;
            receivers.push(rx);
        }
        for batch in chunks.chunks(lanes) {
            write(&batch[0], &compress(&batch[0], columns))?;
            for (chunk, rx) in batch[1..].iter().zip(&receivers) {
                write(chunk, &rx.recv().map_err(storage)?)?;
            }
        }
        Ok(())
    })
}

pub(super) fn commit(
    dataset: &Dataset,
    index: &Index,
    buffer: &Buffer,
    retry: bool,
) -> Result<Index> {
    if retry {
        // Directory sync can fail *after* replacement. A retry owns the
        // same frozen buffer under the flush lock. Never truncate the bytes
        // already reachable from the new catalog, even transiently.
        let disk = Index::read_catalog(&dataset.root, &index.schema)?;
        if disk.commits != index.commits {
            if Some(disk.commits) != index.commits.checked_add(1)
                || disk.checkpoint.as_ref().map(|m| m.seq)
                    != buffer
                        .checkpoint
                        .as_ref()
                        .or(index.checkpoint.as_ref())
                        .map(|m| m.seq)
            {
                return Err(storage("unexpected container checkpoint"));
            }
            sync_directory(&dataset.root).map_err(storage)?;
            return Ok(disk);
        }
    }
    let s = &dataset.profile.settings;
    let mut tx = Transaction {
        root: &dataset.root,
        limit: s.max_file_bytes,
        next: index.clone(),
        active: None,
        new_shard: false,
    };
    let mut tails = std::mem::take(&mut tx.next.tails);
    for (name, chunks) in &buffer.chunks {
        let plan = &dataset.plans[name];
        let key = format!("{name}/0");
        for section in chunks.chunk_by(|a, b| a.period == b.period) {
            let period = section[0].period;
            let workers = if section.len() > 1
                && section[0].encoded.get().is_none()
                && section.iter().map(|c| c.len()).sum::<usize>() >= 8192
            {
                compression_workers()
            } else {
                1
            };
            compress_ordered(section, &plan.columns, workers, |chunk, data| {
                tx.append_block(
                    period,
                    &key,
                    chunk.min,
                    chunk.max,
                    data,
                    totals::encode(chunk, &plan.columns),
                )
            })?;
            if let Some(levels) = &plan.summaries {
                levels.write(
                    name,
                    section,
                    s.max_block_rows,
                    &mut tails,
                    |key, rows, columns| tx.block(period, key, rows, columns),
                )?;
            }
            if let Some(grouped) = &plan.grouped {
                grouped.write(name, section, s.max_block_rows, |key, rows, columns| {
                    tx.block(period, key, rows, columns)
                })?;
            }
            if let Some((dim, val, levels)) = &plan.rollup {
                let schema = summary_columns();
                for &width in levels {
                    let stream = format!("{name}/{width}");
                    let mut groups = Groups::new();
                    let mut weight = 0;
                    for chunk in section {
                        chunk.metrics(*dim, *val, &plan.columns[*val].1, |t, label, value| {
                            let before = groups.len();
                            let a = groups.entry((t - t % width, label.into())).or_default();
                            if let Some(x) = value {
                                a.merge(x, 1, Some(x), Some(x));
                            }
                            if groups.len() != before {
                                weight += 64 + label.len();
                            }
                            if groups.len() >= s.max_block_rows || weight >= 4 << 20 {
                                tx.summaries(
                                    period,
                                    &stream,
                                    &schema,
                                    std::mem::take(&mut groups),
                                )?;
                                weight = 0;
                            }
                            Ok(())
                        })?;
                    }
                    if !groups.is_empty() {
                        tx.summaries(period, &stream, &schema, groups)?;
                    }
                }
            }
        }
    }
    tx.close()?;
    // Existing names are already durable. New ones must reach disk before
    // replacing a catalog that would otherwise point to missing files.
    if tx.new_shard {
        sync_directory(&dataset.root).map_err(storage)?;
    }
    tx.next.tails = tails;
    tx.next.commits = index
        .commits
        .checked_add(1)
        .ok_or("503 container commit overflow")?;
    if let Some(mark) = &buffer.checkpoint {
        tx.next.checkpoint = Some(mark.clone());
    }
    tx.next.publish(&dataset.root)?;
    Ok(tx.next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::datasets::buffer;

    #[test]
    fn parallel_blocks_are_byte_identical_and_release_helpers_on_write_failure() {
        let schema =
            crate::engine::columns(&[("time", "timestamp with time zone"), ("label", "text")]);
        let mut chunks = vec![];
        let profile: super::super::Profile = serde_json::from_value(json!({
            "version":1,"lifecycle":"continuous",
            "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608},
            "tables":{"check":[["time","timestamp_us",false],["label","text",true]]}
        }))
        .unwrap();
        let plans = profile.compile().unwrap();
        let rows = (0..10001)
            .map(|i| {
                vec![
                    json!(i * 31 % 10001),
                    json!((i % 5 != 0).then(|| format!("key-{}", i % 71))),
                ]
            })
            .collect();
        let batch = buffer::prepare(&plans["check"], rows, false).unwrap();
        buffer::append(&mut chunks, batch, 512);
        let encode = |workers| {
            let mut blocks = vec![];
            compress_ordered(&chunks, &schema, workers, |chunk, data| {
                blocks.push((chunk.min, chunk.max, data.to_vec()));
                Ok(())
            })
            .unwrap();
            blocks
        };
        let serial = encode(1);
        assert_eq!(serial.len(), 20);
        for workers in [2, 3, 8] {
            let mut count = 0;
            let error = compress_ordered(&chunks, &schema, workers, |_, _| {
                count += 1;
                if count == 2 {
                    return Err("write failure".into());
                }
                Ok(())
            })
            .unwrap_err();
            assert_eq!(error, "write failure");
            assert_eq!(count, 2);
            assert_eq!(encode(workers), serial);
        }
        prepare_blocks(&chunks[..19], &schema).unwrap();
        assert_eq!(encode(3), serial);
        prepare_blocks(&chunks[19..], &schema).unwrap();
        assert_eq!(encode(3), serial);
        // Even a partially filled encoded tail must remain immutable.
        let more =
            buffer::prepare(&plans["check"], vec![vec![json!(1), json!("extra")]], false).unwrap();
        buffer::append(&mut chunks, more, 512);
        assert_eq!(chunks.len(), 21);
        assert_eq!(chunks.last().unwrap().len(), 1);
    }
}

#[cfg(test)]
mod recovery;
