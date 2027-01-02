//! Append-only payloads with immutable, time-pruned index pages. The catalog
//! names committed prefixes. Its atomic replacement publishes all streams at once.
use super::buffer::Chunk;
use super::rollup::endpoints;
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
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread,
};

use codec::adaptive::project;
#[cfg(feature = "server")]
mod automatic;
#[cfg(feature = "server")]
mod bulk;
mod delta;
mod evolution;
mod historical;
pub(super) mod totals;
#[cfg(feature = "server")]
pub(crate) use bulk::bulk_import;
const EVOLVED: &[u8; 8] = b"BTCONT06";
const INCREMENTAL: &[u8; 8] = b"BTCONT04";
const DEFERRED: &[u8; 8] = b"BTCONT05";
const MAGIC: &[u8; 8] = b"BTCONT01";
// Older binaries must fail closed instead of silently ignoring deletion masks.
const LEGACY_MASKS: &[u8; 8] = b"BTCONT02";
const MAINTAINED: &[u8; 8] = b"BTCONT03";
pub(super) type Address = (u32, usize, u64);
#[derive(Default, Clone, Copy)]
pub(super) struct Deleted<'a>(&'a [u8]);
impl Deleted<'_> {
    pub fn has(self, i: usize) -> bool {
        self.0.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0)
    }
    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }
    pub fn hide(self, times: &mut [i64]) {
        if !self.is_empty() {
            for (i, t) in times.iter_mut().enumerate() {
                if self.has(i) {
                    *t = -1;
                }
            }
        }
    }
}
const PENDING: &str = ".catalog.pending";
const CATALOG: &str = "catalog.bt";
const FANOUT: usize = 16;
const HEADER: u64 = 40;
const MAX_FRAME: u64 = 128 << 20;

// Roots form a base-16 counter. Carrying writes one immutable page containing
// the last 16 equally tall subtrees. No previous block or page is rewritten.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Node {
    lo: i64,
    hi: i64,
    at: u64,
    len: u64,
    depth: u8,
    digest: String,
    // Optional raw leaf metadata. Legacy readers still check the full digest.
    #[serde(default, rename = "h", skip_serializing_if = "Option::is_none")]
    header: Option<String>,
    #[serde(default, rename = "s", skip_serializing_if = "Option::is_none")]
    totals: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoints: Option<(u64, String)>,
}
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Part {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    // An empty mask denotes an entirely dead leaf. Skip before seek and decode.
    deleted: BTreeMap<u64, Vec<u8>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    waste: BTreeMap<u64, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement: Option<String>,
    len: u64,
    trees: BTreeMap<String, Vec<Node>>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Index {
    // Shared by snapshots. Only partially deleted leaves need re-encoding.
    #[serde(skip)]
    analytic_schemas: Arc<BTreeMap<String,Arc<segments::Schema>>>,
    #[serde(skip)]
    link: Option<delta::Link>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred: Option<super::rollup::Deferred>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub audit: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retired: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    dirty: BTreeMap<String, (i64, i64)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retained: BTreeMap<String, Vec<(i64, i64)>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    changes: Vec<evolution::Alter>,
    #[serde(skip)]
    widths: BTreeMap<String, Vec<u32>>,
    schema: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    publications: BTreeMap<u32, u64>,
    pub commits: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<super::wal::Checkpoint>,
    partitions: BTreeMap<u32, Vec<Part>>,
    #[serde(skip)]
    tails: super::rollup::Tails,
}

fn file_name(period: u32, shard: usize) -> String {
    format!("period-{period:06}-{shard:04}.breaktest-db")
}

fn replacement_name(commits: u64, period: u32, shard: usize) -> String {
    format!("new-{commits}-{period}-{shard}.breaktest-db")
}

// Recognize only the exact names a transaction creates.
fn is_transaction_shard(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".breaktest-db") else {
        return false;
    };
    let parts: Vec<_> = stem.split('-').collect();
    match parts[..] {
        ["period", period, shard] => period
            .parse()
            .ok()
            .zip(shard.parse().ok())
            .is_some_and(|(p, s)| name == file_name(p, s)),
        ["new", commits, period, shard] => commits
            .parse()
            .ok()
            .zip(period.parse().ok())
            .zip(shard.parse().ok())
            .is_some_and(|((c, p), s)| name == replacement_name(c, p, s)),
        _ => false,
    }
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
pub(super) fn checkpoint(dataset: &Dataset, index: &Index) -> Result<Index> {
    if index.deferred.is_some() {
        return consolidate::consolidate(dataset, index);
    }
    let mut next = index.clone();
    next.link = None;
    next.publish(&dataset.root)?;
    Ok(next)
}

#[derive(Clone, Copy, PartialEq)]
enum ReadMode {
    Full,
    Grouped,
    Striped,
}

impl Node {
    fn projection<'a>(&self, data: &'a [u8]) -> project::Block<'a> {
        if self.header.is_some() {
            project::Block::VerifiedHeaders(data)
        } else {
            project::Block::VerifiedContainer(data)
        }
    }
}

impl Index {
    // Pre-counter catalogs have no per-period commit history. Use the
    // largest raw stream's leaf count as an initial fragmentation estimate.
    fn publications(&self, period: u32) -> u64 {
        self.publications.get(&period).copied().unwrap_or_else(|| {
            let mut leaves = BTreeMap::new();
            for part in self.partitions.get(&period).into_iter().flatten() {
                for (key, nodes) in &part.trees {
                    if key.ends_with("/0") {
                        let count = leaves.entry(key).or_insert(0u64);
                        for node in nodes {
                            *count = count
                                .saturating_add((FANOUT as u64).saturating_pow(node.depth as u32));
                        }
                    }
                }
            }
            leaves.into_values().max().unwrap_or(0)
        })
    }

    fn record_publication(&mut self, period: u32) {
        self.publications
            .insert(period, self.publications(period).saturating_add(1));
    }

    pub fn needs_checkpoint(&self) -> bool {
        self.link.is_some() || self.deferred.is_some()
    }

    pub fn init(root: &Path, profile: &super::Profile) -> Result<()> {
        Self {
            schema: fingerprint(profile)?,
            ..Self::default()
        }
        .publish(root)
    }
    fn publish(&self, root: &Path) -> Result<()> {
        self.stage(root)?;
        publish(root.join(PENDING), root.join(CATALOG)).map_err(storage)
    }
    fn stage(&self, root: &Path) -> Result<()> {
        self.write_pending(root)?.sync_all().map_err(storage)
    }
    fn write_pending(&self, root: &Path) -> Result<File> {
        let (magic, data) = self.catalog_bytes()?;
        let tmp = root.join(PENDING);
        let mut f = private_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(storage)?;
        f.write_all(magic)
            .and_then(|_| f.write_all(&Sha256::digest(&data)))
            .and_then(|_| f.write_all(&data))
            .map_err(storage)?;
        Ok(f)
    }
    fn catalog_bytes(&self) -> Result<(&'static [u8; 8], Vec<u8>)> {
        if let Some(data) = delta::encode(self)? {
            return Ok((INCREMENTAL, data));
        }
        let data = serde_json::to_vec(self).map_err(storage)?;
        Ok(if !self.changes.is_empty() {
            (EVOLVED, zstd::bulk::compress(&data, 1).map_err(storage)?)
        } else if self.deferred.is_some() {
            (DEFERRED, zstd::bulk::compress(&data, 1).map_err(storage)?)
        } else if self.audit.is_empty() {
            (MAGIC, data)
        } else {
            (
                MAINTAINED,
                zstd::encode_all(data.as_slice(), 1).map_err(storage)?,
            )
        })
    }
    fn read_catalog(root: &Path, schema: &str) -> Result<Self> {
        let bytes = fs::read(root.join(CATALOG)).map_err(storage)?;
        if bytes.len() < 40
            || (&bytes[..8] != MAGIC
                && &bytes[..8] != MAINTAINED
                && &bytes[..8] != LEGACY_MASKS
                && &bytes[..8] != INCREMENTAL
                && &bytes[..8] != EVOLVED
                && &bytes[..8] != DEFERRED)
            || Sha256::digest(&bytes[40..]).as_slice() != &bytes[8..40]
        {
            return Err(storage("invalid container catalog"));
        }
        let index: Self = if &bytes[..8] == INCREMENTAL {
            delta::read(root, &bytes[40..], schema)?
        } else if &bytes[..8] != MAGIC {
            serde_json::from_reader(zstd::Decoder::new(&bytes[40..]).map_err(storage)?)
                .map_err(storage)?
        } else {
            serde_json::from_slice(&bytes[40..]).map_err(storage)?
        };
        if index.changes.is_empty() == (&bytes[..8] == EVOLVED) {
            return Err(storage("unexpected schema metadata"));
        }
        if index.deferred.is_some()
            && &bytes[..8] != EVOLVED
            && &bytes[..8] != INCREMENTAL
            && &bytes[..8] != DEFERRED
        {
            return Err(storage("unexpected deferred rollup metadata"));
        }
        if index.schema != schema {
            return Err(storage("container schema mismatch"));
        }
        Ok(index)
    }
    pub fn open(root: &Path, profile: &super::Profile, readonly: bool) -> Result<Self> {
        let mut index = Self::read_catalog(root, &fingerprint(profile)?)?;
        if !index.changes.is_empty() {
            let mut tables = profile.tables.clone();
            for change in &index.changes {
                for (name, fields) in &change.add_columns {
                    let before = tables.get(name).ok_or("503 invalid schema")?.len();
                    let widths = index
                        .widths
                        .entry(format!("{name}/0"))
                        .or_insert_with(|| vec![before as u32]);
                    widths.push((before + fields.len()) as u32);
                }
                change.apply(&mut tables)?;
            }
        }
        index.validate_deferred(profile)?;
        let mut tails = Vec::new();
        let valid_file = |name: &str| {
            (name.starts_with("period-")
                || name.starts_with("compact-")
                || name.starts_with("new-"))
                && name.ends_with(".breaktest-db")
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        };
        let mut names = std::collections::BTreeSet::new();
        for name in &index.retired {
            if !valid_file(name) || !names.insert(name.clone()) {
                return Err(storage("invalid retired shard"));
            }
        }
        let expected = header(&index.schema)?;
        for (&period, parts) in &index.partitions {
            for (shard, part) in parts.iter().enumerate() {
                let name = part.name(period, shard);
                if !valid_file(&name) || !names.insert(name.clone()) {
                    return Err(storage("invalid shard name"));
                }
                let file = root.join(name);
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
            Self::discard_unpublished(root, &names)?;
        }
        Ok(index)
    }

    fn discard_unpublished(root: &Path, names: &std::collections::BTreeSet<String>) -> Result<()> {
        let mut changed = false;
        for item in fs::read_dir(root).map_err(storage)? {
            let item = item.map_err(storage)?;
            let name = item.file_name();
            let Some(name) = name.to_str() else { continue };
            // The names include every referenced and retired shard.
            if name != PENDING && (!is_transaction_shard(name) || names.contains(name)) {
                continue;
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
    // Inspect at most 256 sets of stream roots. A Node length at depth >0
    // describes an index page, so summing lengths would undercount bytes.
    pub(super) fn storage_stats(&self) -> crate::StorageStats {
        let mut streams = vec![];
        let mut truncated = false;
        'catalog: for (&period, parts) in &self.partitions {
            for (shard, part) in parts.iter().enumerate() {
                for (stream, nodes) in &part.trees {
                    if streams.len() == 256 {
                        truncated = true;
                        break 'catalog;
                    }
                    streams.push(crate::StorageStream {
                        period,
                        shard,
                        stream: stream.clone(),
                        shard_bytes: part.len,
                        shard_masked_blocks: part.deleted.len(),
                        blocks: nodes
                            .iter()
                            .map(|n| (FANOUT as u64).saturating_pow(n.depth.into()))
                            .sum(),
                        first: nodes.iter().map(|n| n.lo).min(),
                        last: nodes.iter().map(|n| n.hi).max(),
                    });
                }
            }
        }
        let mut recommendations = vec![];
        if self.deferred.is_some() {
            recommendations.push("Inspect deferred rollup backlog before expiring raw data".into());
        }
        if !self.dirty.is_empty() {
            recommendations.push("Verify rollup repair coverage before retention".into());
        }
        if streams.iter().any(|s| s.shard_masked_blocks > 0) {
            recommendations.push("Preview adaptive maintenance to estimate rewrite cost".into());
        }
        if !self.retired.is_empty() {
            recommendations.push("Check reader lifetimes before reclaiming retired files".into());
        }
        crate::StorageStats {
            partitions: self.partitions.len(),
            shards: self.files(),
            committed_bytes: self.bytes(),
            retired_files: self.retired.len(),
            dirty_tables: self.dirty.len(),
            retained_tables: self.retained.len(),
            streams,
            truncated,
            recommendations,
        }
    }
    // A catalog-only preview. Retired files can still be pinned by other
    // processes, so neither their lengths nor their availability are assumed.
    pub(super) fn maintenance_plan(&self) -> serde_json::Value {
        let mut candidates = Vec::new();
        let mut eligible = 0usize;
        let mut rewrite = 0u64;
        let mut drop_bytes = 0u64;
        let mut waste = 0u64;
        for (&period, parts) in &self.partitions {
            let drop = Part::drop_partition(parts);
            let mut input = 0u64;
            let mut estimated = 0u64;
            for part in parts {
                if drop || part.adaptive_candidate() {
                    input += part.len;
                    estimated += part.waste.values().sum::<u64>();
                }
            }
            if input == 0 {
                continue;
            }
            if drop {
                drop_bytes += input;
            } else {
                rewrite += input;
            }
            waste += estimated;
            eligible += 1;
            if candidates.len() < 128 {
                candidates.push(
                    json!({"period":period,"operation":if drop {"retire"} else {"rewrite"},
                    "shard_bytes":input,"estimated_deleted_bytes":estimated}),
                );
            }
        }
        json!({"period_publications":self.publications,"commits":self.commits,"partitions":self.partitions.len(),"retired_files":self.retired.len(),
            "deferred":self.deferred.as_ref().map(|d|json!({"table":d.table,"rows":d.rows,"blocks":d.blocks,"bytes":d.bytes})),
            "adaptive":{"eligible_partitions":eligible,"rewrite_input_bytes":rewrite,"retire_only_bytes":drop_bytes,
            "estimated_deleted_bytes":waste,"truncated":eligible>candidates.len(),"candidates":candidates}})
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
        end: i64,
        mut visit: impl FnMut(Row) -> Result<()>,
    ) -> Result<()> {
        let summary = summary_columns();
        let columns = if width == 0 { &plan.columns } else { &summary };
        self.blocks(root, table, width, start, end, |data, deleted, _| {
            let mut i = 0;
            let mut result = Ok(());
            codec::read_stream(data, |raw| {
                let skip = deleted.has(i);
                i += 1;
                if skip || result.is_err() {
                    return;
                }
                if raw.len() != columns.len() {
                    result = Err(storage("invalid block schema"));
                    return;
                }
                let time = crate::i64v(raw[0].as_ref().unwrap());
                if time < start || time >= end {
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
        })
    }

    /// Catalog roots bound the search. An overlap is a planning hint only.
    pub(super) fn overlaps_stream(&self, key: &str, start: i64, end: i64) -> bool {
        self.partitions.values().flatten().any(|part| {
            part.trees
                .get(key)
                .is_some_and(|roots| roots.iter().any(|node| node.intersects(start, end)))
        })
    }

    /// Approximate the number of blocks and time span for parallel scans.
    pub(super) fn scan_size(&self, table: &str, start: i64, end: i64) -> (i64, i64, usize) {
        let key = format!("{table}/0");
        let (mut lo, mut hi, mut blocks) = (end, start, 0.0);
        for part in self.partitions.values().flatten() {
            if let Some(nodes) = part.trees.get(&key) {
                for n in nodes.iter().filter(|n| n.intersects(start, end)) {
                    let a = start.max(n.lo);
                    let b = end.min(n.hi.saturating_add(1));
                    lo = lo.min(a);
                    hi = hi.max(b);
                    blocks += (FANOUT as f64).powi(n.depth.into()) * (b as i128 - a as i128) as f64
                        / (n.hi as i128 + 1 - n.lo as i128) as f64;
                }
            }
        }
        (lo, hi, blocks as usize)
    }

    /// Traverse the same time-pruned, checksummed frames for row and column readers.
    pub(super) fn blocks(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: i64,
        mut visit: impl FnMut(&[u8], Deleted, Address) -> Result<()>,
    ) -> Result<()> {
        self.walk(
            root,
            &format!("{table}/{width}"),
            start,
            end,
            None,
            false,
            ReadMode::Full,
            None,
            |_, _, _| true,
            |data, deleted, addr, _, _| visit(data, deleted, addr),
        )
    }

    /// All lanes visit the same upper index. Assign complete leaf pages and
    /// any loose leaves to lanes in traversal order, even for overlapping times.
    pub(super) fn aggregate_blocks(
        &self,
        root: &Path,
        table: &str,
        range: std::ops::Range<i64>,
        lanes: std::ops::Range<usize>,
        parts: usize,
        consume: Option<&mut dyn FnMut(&str) -> Result<bool>>,
        mut visit: impl FnMut(project::Block<'_>, Deleted, i64, i64) -> Result<()>,
    ) -> Result<()> {
        let mut ordinal = 0;
        self.walk(
            root,
            &format!("{table}/0"),
            range.start,
            range.end,
            None,
            false,
            ReadMode::Striped,
            consume,
            |_, _, _| {
                let selected = lanes.contains(&(ordinal % parts));
                ordinal += 1;
                selected
            },
            |data, deleted, _, node, _| visit(node.projection(data), deleted, node.lo, node.hi),
        )
    }

    // A replay can contain thousands of disjoint time spans. Select leaves
    // before payload I/O and visit each once, even if it crosses many gaps.
    pub(super) fn replay_blocks(
        &self,
        root: &Path,
        table: &str,
        range: std::ops::Range<i64>,
        spans: &[(i64, i64)],
        mut visit: impl FnMut(project::Block<'_>, Deleted, i64, i64) -> Result<()>,
    ) -> Result<()> {
        self.walk(
            root,
            &format!("{table}/0"),
            range.start,
            range.end,
            None,
            false,
            ReadMode::Grouped,
            None,
            |_, lo, hi| {
                let i = spans.partition_point(|&(_, end)| end <= lo.max(range.start));
                spans
                    .get(i)
                    .is_some_and(|&(start, _)| start <= hi && start < range.end)
            },
            |data, deleted, _, node, _| visit(node.projection(data), deleted, node.lo, node.hi),
        )
    }

    pub(super) fn selected_blocks(
        &self,
        root: &Path,
        table: &str,
        start: i64,
        end: i64,
        select: impl Fn(Address, i64, i64) -> bool,
        mut visit: impl FnMut(&[u8], Deleted, Address) -> Result<()>,
    ) -> Result<()> {
        self.walk(
            root,
            &format!("{table}/0"),
            start,
            end,
            None,
            false,
            ReadMode::Full,
            None,
            select,
            |data, deleted, addr, _, _| visit(data, deleted, addr),
        )
    }

    pub(super) fn page_blocks(
        &self,
        root: &Path,
        table: &str,
        start: i64,
        end: i64,
        page: &super::raw::TimePage,
        mut visit: impl FnMut(&[u8], Deleted) -> Result<()>,
    ) -> Result<()> {
        self.walk(
            root,
            &format!("{table}/0"),
            start,
            end,
            Some(page),
            false,
            ReadMode::Full,
            None,
            |_, _, _| true,
            |data, deleted, _, _, _| visit(data, deleted),
        )
    }

    pub(super) fn summary_blocks(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: i64,
        endpoints: bool,
        mut visit: impl FnMut(&[u8], Deleted, &[u8]) -> Result<()>,
    ) -> Result<()> {
        self.walk(
            root,
            &format!("{table}/{width}"),
            start,
            end,
            None,
            endpoints,
            ReadMode::Full,
            None,
            |_, _, _| true,
            |data, deleted, _, _, extra| visit(data, deleted, extra),
        )
    }

    fn walk(
        &self,
        root: &Path,
        key: &str,
        start: i64,
        end: i64,
        page: Option<&super::raw::TimePage>,
        endpoints: bool,
        mode: ReadMode,
        mut consume: Option<&mut dyn FnMut(&str) -> Result<bool>>,
        mut select: impl FnMut(Address, i64, i64) -> bool,
        mut visit: impl FnMut(&[u8], Deleted, Address, &Node, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let reverse = page.is_some_and(|p| p.reverse);
        let mut periods = self.partitions.iter();
        while let Some((&period, parts)) = if reverse {
            periods.next_back()
        } else {
            periods.next()
        } {
            let mut shards = parts.iter().enumerate();
            while let Some((shard, part)) = if reverse {
                shards.next_back()
            } else {
                shards.next()
            } {
                let Some(trees) = part.trees.get(key) else {
                    continue;
                };
                if !trees
                    .iter()
                    .any(|n| n.intersects(start, end) && page.is_none_or(|p| p.accepts(n.lo, n.hi)))
                {
                    continue;
                }
                let mut f = File::open(root.join(part.name(period, shard))).map_err(storage)?;
                let mut stack = trees.clone();
                if !reverse {
                    stack.reverse();
                }
                // Only striped scans assign whole pages. Grouped replay must
                // still test individual leaves against disjoint time spans.
                // A depth-one page contains exactly FANOUT contiguous leaves on
                // the stack. Its owner decodes it once and owns every child,
                // including pruned and deleted ones. Loose leaves stripe singly.
                let mut buffer = Vec::new();
                let mut owned = 0usize;
                while let Some(node) = stack.pop() {
                    let assigned = owned != 0;
                    owned = owned.saturating_sub(1);
                    if !node.intersects(start, end)
                        || page.is_some_and(|p| !p.accepts(node.lo, node.hi))
                    {
                        continue;
                    }
                    if node.at < HEADER
                        || node.len > MAX_FRAME
                        || node.at.checked_add(node.len).is_none_or(|x| x > part.len)
                    {
                        return Err(storage("invalid container extent"));
                    }
                    if node.depth == 0 && part.deleted.get(&node.at).is_some_and(Vec::is_empty) {
                        continue;
                    }
                    if !assigned
                        && (node.depth == 0 || (mode == ReadMode::Striped && node.depth == 1))
                        && !select((period, shard, node.at), node.lo, node.hi)
                    {
                        continue;
                    }
                    // The catalog or a verified parent page covers the leaf
                    // totals. Partial ranges and deletion masks require rows.
                    if node.depth == 0
                        && start <= node.lo
                        && node.hi < end
                        && !part.deleted.contains_key(&node.at)
                        && let Some(totals) = &node.totals
                        && let Some(accept) = &mut consume
                        && accept(totals)?
                    {
                        continue;
                    }
                    f.seek(SeekFrom::Start(node.at)).map_err(storage)?;
                    // Reuse ordinary leaf storage within this shard, without
                    // retaining exceptional allocations for the rest of a scan.
                    let len = node.len as usize;
                    let mut large;
                    let data = if len > 1024 * 1024 {
                        large = vec![0; len];
                        large.as_mut_slice()
                    } else {
                        if buffer.len() < len {
                            buffer.resize(len, 0);
                        }
                        &mut buffer[..len]
                    };
                    f.read_exact(data).map_err(storage)?;
                    node.verify(data, mode != ReadMode::Full)?;
                    if node.depth > 0 {
                        let children: Vec<Node> = serde_json::from_slice(data).map_err(storage)?;
                        if children.len() != FANOUT
                            || children
                                .iter()
                                .any(|n| n.depth != node.depth - 1 || n.at >= node.at)
                        {
                            return Err(storage("invalid container index page"));
                        }
                        if mode == ReadMode::Striped && node.depth == 1 {
                            owned = children.len();
                        }
                        if reverse {
                            stack.extend(children);
                        } else {
                            stack.extend(children.into_iter().rev());
                        }
                    } else {
                        let mut extra = vec![];
                        if endpoints && let Some((len, digest)) = &node.endpoints {
                            if *len == 0 || *len > MAX_FRAME || *len > part.len - node.at - node.len
                            {
                                return Err(storage("invalid rollup endpoint extent"));
                            }
                            extra.resize(*len as usize, 0);
                            f.read_exact(&mut extra).map_err(storage)?;
                            if &hex::encode(Sha256::digest(&extra)) != digest {
                                return Err(storage("rollup endpoint checksum mismatch"));
                            }
                        }
                        let extended = self.extend_block(key, data)?;
                        visit(
                            extended.as_deref().unwrap_or(data),
                            Deleted(part.deleted.get(&node.at).map_or(&[], Vec::as_slice)),
                            (period, shard, node.at),
                            &node,
                            &extra,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}
impl Part {
    fn drop_partition(parts: &[Self]) -> bool {
        parts.iter().all(|p| p.expired() || p.trees.is_empty())
    }
    fn adaptive_candidate(&self) -> bool {
        !self.deleted.is_empty()
            && (self.expired() || self.waste.values().sum::<u64>() >= self.len.div_ceil(10))
    }
    fn expired(&self) -> bool {
        let leaves: u64 = self
            .trees
            .values()
            .flatten()
            .map(|n| (FANOUT as u64).saturating_pow(n.depth.into()))
            .sum();
        leaves > 0 && self.deleted.values().filter(|v| v.is_empty()).count() as u64 == leaves
    }
    fn name(&self, period: u32, shard: usize) -> String {
        self.replacement
            .clone()
            .unwrap_or_else(|| file_name(period, shard))
    }
}
impl Index {
    pub fn clean(&self, table: &str, start: i64, end: i64) -> bool {
        self.dirty
            .get(table)
            .is_none_or(|&(lo, hi)| start > hi || end <= lo)
    }
    pub fn retained_ranges(&self, table: &str) -> &[(i64, i64)] {
        self.retained.get(table).map_or(&[], Vec::as_slice)
    }
    pub fn retained(&self, table: &str, start: i64, end: i64) -> bool {
        self.retained
            .get(table)
            .is_some_and(|ranges| ranges.iter().any(|&(lo, hi)| start <= hi && end > lo))
    }
    pub fn retain(&mut self, table: &str, lo: i64, hi: i64) {
        let ranges = self.retained.entry(table.into()).or_default();
        ranges.push((lo, hi));
        ranges.sort_unstable();
        ranges.dedup_by(|b, a| {
            if b.0 <= a.1.saturating_add(1) {
                a.1 = a.1.max(b.1);
                true
            } else {
                false
            }
        });
    }
    pub fn remove(&mut self, (period, shard, at): Address, mask: &[u8], rows: usize, len: u64) {
        let part = &mut self.partitions.get_mut(&period).unwrap()[shard];
        let bits = part.deleted.entry(at).or_default();
        bits.resize(mask.len().max(bits.len()), 0);
        for (dst, src) in bits.iter_mut().zip(mask) {
            *dst |= *src;
        }
        let n: usize = bits.iter().map(|b| b.count_ones() as usize).sum();
        if n == rows {
            bits.clear();
        }
        part.waste.insert(at, len * n as u64 / rows as u64);
    }
    pub fn reset_tails(&mut self, table: &str) {
        // Do not continue a float accumulator that includes deleted samples.
        let prefix = format!("@{table}/");
        self.tails.retain(|stream, _| !stream.starts_with(&prefix));
    }
}
// Keep the previous behavior for explicit settings. Only an unset flag
// changes from disabled to enabled. Values are cached on first use.
fn metadata_enabled(name: &str) -> bool {
    std::env::var_os(name).is_none_or(|value| value == "1")
}

fn header_digest(data: &[u8]) -> Option<String> {
    use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
    codec::adaptive::project::header_digest(data).map(|hash| STANDARD_NO_PAD.encode(hash))
}

impl Node {
    fn verify(&self, data: &[u8], projection: bool) -> Result<()> {
        if projection
            && self.depth == 0
            && let Some(expected) = &self.header
        {
            if header_digest(data).as_ref() != Some(expected) {
                return Err(storage("container header checksum mismatch"));
            }
        } else if hex::encode(codec::frame_digest(data)) != self.digest {
            return Err(storage("container checksum mismatch"));
        }
        Ok(())
    }

    fn intersects(&self, start: i64, end: i64) -> bool {
        self.hi >= start && (self.lo < end || end == i64::MAX)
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
            digest: hex::encode(codec::frame_digest(data)),
            header: None,
            totals: None,
            endpoints: None,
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
    active: Option<pipeline::Writer>,
    parked: Option<Vec<pipeline::Writer>>,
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
        self.block(period, key, &rows, schema, &[])
    }
    fn close(&mut self) -> Result<()> {
        if let Some((_, mut f)) = self.active.take() {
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
        edges: &[u8],
    ) -> Result<()> {
        let (min, max, data) = Self::encode_block(rows, columns);
        self.append_frame(period, key, min, max, &data, &endpoints::pack(edges)?)
    }

    fn encode_block(rows: &[crate::Row], columns: &segments::Schema) -> (i64, i64, Vec<u8>) {
        let mut data = vec![];
        codec::adaptive::write_block(&mut data, rows, columns, 3, true);
        let mut min = i64::MAX;
        let mut max = i64::MIN;
        for r in rows {
            let time = crate::i64v(r[0].as_ref().unwrap());
            min = min.min(time);
            max = max.max(time);
        }
        (min, max, data)
    }

    #[cfg(test)]
    fn append_block(
        &mut self,
        period: u32,
        key: &str,
        min: i64,
        max: i64,
        data: &[u8],
    ) -> Result<()> {
        self.append_frame(period, key, min, max, data, &[])
    }

    fn append_frame(
        &mut self,
        period: u32,
        key: &str,
        min: i64,
        max: i64,
        data: &[u8],
        edges: &[u8],
    ) -> Result<()> {
        self.append_indexed(period, key, min, max, data, edges, None)
    }

    fn append_indexed(
        &mut self,
        period: u32,
        key: &str,
        min: i64,
        max: i64,
        data: &[u8],
        edges: &[u8],
        totals: Option<String>,
    ) -> Result<()> {
        let parts = self.next.partitions.entry(period).or_default();
        if parts
            .last()
            .is_none_or(|p| p.len + (data.len() + edges.len()) as u64 > self.limit)
        {
            let mut part = Part::default();
            // Reusing a period before purge must not overwrite an old snapshot.
            if self.next.retired.contains(&file_name(period, parts.len())) {
                part.replacement = Some(replacement_name(self.next.commits, period, parts.len()));
            }
            parts.push(part);
        }
        let path = self
            .root
            .join(parts.last().unwrap().name(period, parts.len() - 1));
        if self.active.as_ref().is_none_or(|(p, _)| p != &path) {
            self.switch(&path)?;
        }
        if self.active.is_none() {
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
            self.active = Some((path, f));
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
        static COLUMN_INTEGRITY: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
            metadata_enabled("BREAKTEST_DB_COLUMN_INTEGRITY")
        });
        if key.ends_with("/0") && *COLUMN_INTEGRITY {
            node.header = header_digest(data);
        }
        part.len = node.at + node.len;
        if !edges.is_empty() {
            f.write_all(edges).map_err(storage)?;
            node.endpoints = Some((edges.len() as u64, hex::encode(Sha256::digest(edges))));
            part.len += edges.len() as u64;
        }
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

fn compress(chunk: &Chunk, columns: &segments::Schema) -> (Vec<u8>, Option<String>) {
    let ticks: Vec<_> = chunk.times().iter().map(|t| t.to_be_bytes()).collect();
    let mut data = vec![];
    codec::adaptive::write_projected(&mut data, chunk.len(), columns, 3, true, |col, values| {
        if col == 0 {
            values.extend(ticks.iter().map(|t| Some(t.as_slice())));
        } else {
            if columns[col].1 == "bigint"
                && let Some(words) = chunk.bigint_words(col)
            {
                return Some(words);
            }
            values.extend((0..chunk.len()).map(|i| chunk.cell(col, i)));
        }
        None
    });
    (data, totals::encode(chunk, columns))
}

mod consolidate;
mod pipeline;
mod prepare;
mod small;
pub(super) use prepare::prepare_blocks;

// Each helper owns a stripe of blocks. A rendezvous channel limits it to
// one outstanding result. Only the caller writes, in original block order.
// Dropping receivers on any write error also releases all blocked helpers.
fn compress_ordered(
    chunks: &[Arc<Chunk>],
    columns: &segments::Schema,
    workers: usize,
    mut write: impl FnMut(&Chunk, &(Vec<u8>, Option<String>)) -> Result<()>,
) -> Result<()> {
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
        let mut disk = Index::read_catalog(&dataset.root, &index.schema)?;
        disk.widths.clone_from(&index.widths);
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
    let next = write_commit(dataset, index.clone(), buffer, &[], Some(index))?;
    sync_directory(&dataset.root).map_err(storage)?;
    Ok(next)
}
pub(super) fn commit_repaired(
    dataset: &Dataset,
    index: Index,
    buffer: &Buffer,
    repairs: &[super::repair::Frame],
) -> Result<Index> {
    write_commit(dataset, index, buffer, repairs, None)
}

fn write_batches(
    dataset: &Dataset,
    tx: &mut Transaction<'_>,
    buffer: &Buffer,
    deferred: bool,
    small: bool,
) -> Result<()> {
    let s = &dataset.profile.settings;
    let mut tails = std::mem::take(&mut tx.next.tails);
    for (name, chunks) in &buffer.chunks {
        let plan = &dataset.plans[name];
        let key = format!("{name}/0");
        for section in chunks.chunk_by(|a, b| a.period == b.period) {
            let period = section[0].period;
            if !deferred && small && tx.append_small(name, &key, plan, section, s.max_block_rows)? {
                continue;
            }
            let workers =
                if section.len() > 1 && section.iter().map(|c| c.len()).sum::<usize>() >= 8192 {
                    compression_workers()
                } else {
                    1
                };
            compress_ordered(section, &plan.columns, workers, |chunk, (data, totals)| {
                tx.append_indexed(
                    period,
                    &key,
                    chunk.min,
                    chunk.max,
                    data,
                    &[],
                    totals.clone(),
                )
            })?;
            if let Some(levels) = &plan.summaries {
                levels.write(
                    name,
                    section,
                    s.max_block_rows,
                    &mut tails,
                    |key, rows, columns, edges| tx.block(period, key, rows, columns, edges),
                )?;
            }
            if !deferred && let Some(grouped) = &plan.grouped {
                grouped.write(
                    name,
                    section,
                    s.max_block_rows,
                    |key, rows, columns, edges| tx.block(period, key, rows, columns, edges),
                )?;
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
    tx.next.tails = tails;
    Ok(())
}

fn write_commit(
    dataset: &Dataset,
    mut index: Index,
    buffer: &Buffer,
    repairs: &[super::repair::Frame],
    previous: Option<&Index>,
) -> Result<Index> {
    // Every non-incremental transaction must start a fresh chain. In
    // particular, maintenance can change masks and retire old shards.
    index.link = None;
    let s = &dataset.profile.settings;
    let small = dataset.direct_commit && repairs.is_empty() && small::enabled(buffer);
    let mut tx = Transaction {
        root: &dataset.root,
        limit: s.max_file_bytes,
        next: index,
        active: None,
        parked: (dataset.direct_commit && pipeline::enabled()).then(Vec::new),
        new_shard: false,
    };
    let deferred = tx.defer_grouped(dataset, buffer, previous.is_some())?;
    for frame in repairs {
        tx.append_frame(
            frame.period,
            &frame.key,
            frame.lo,
            frame.hi,
            &frame.bytes,
            &frame.endpoints,
        )?;
    }
    for period in buffer
        .chunks
        .values()
        .flatten()
        .map(|chunk| chunk.period)
        .collect::<std::collections::BTreeSet<_>>()
    {
        tx.next.record_publication(period);
    }
    write_batches(dataset, &mut tx, buffer, deferred, small)?;
    tx.next.commits = tx
        .next
        .commits
        .checked_add(1)
        .ok_or("503 container commit overflow")?;
    if let Some(mark) = &buffer.checkpoint {
        tx.next.checkpoint = Some(mark.clone());
    }
    if dataset.direct_commit
        && buffer.count <= 16_384
        && let Some(old) = previous
        && tx.next.changes.is_empty()
        && dataset.direct_delta
    {
        delta::append(old, &mut tx)?;
    }
    tx.finish(small)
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
                blocks.push((chunk.min, chunk.max, data.clone()));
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
    }
}

// A compacted shard gets a new name. Readers holding the old catalog can
// complete even after publication. Only an explicit offline purge unlinks it.
impl Dataset {
    pub(super) fn compact(&self, index: &Index, bytes: &[u8]) -> Result<serde_json::Value> {
        let q: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| "400 JSON")?;
        if q.get("consolidate_grouped").is_some() {
            return self.consolidate_grouped(index, bytes);
        }
        if q == json!({"purge_retired":true,"readers_stopped":true}) {
            if index.retired.is_empty() {
                return Ok(json!({"unlinked_bytes":0}));
            }
            let mut next = index.clone();
            // A retry after a failed directory sync must make the new catalog
            // durable before removing any file referenced by its predecessor.
            sync_directory(&self.root).map_err(storage)?;
            let mut removed = 0;
            for name in next.retired.drain(..) {
                let path = self.root.join(name);
                if path.try_exists().map_err(storage)? {
                    removed += path.metadata().map_err(storage)?.len();
                    fs::remove_file(path).map_err(storage)?;
                }
            }
            self.publish_compaction(next)?;
            return Ok(json!({"unlinked_bytes":removed}));
        }
        let adaptive = q == json!({"confirm":true,"adaptive":true});
        if !adaptive && q != json!({"confirm":true}) {
            return Err("400 compact confirmation required".into());
        }
        let mut next = index.clone();
        let mut written = 0;
        let mut retired = 0;
        let mut skipped = 0;
        let mut dropped = Vec::new();
        let mut attempted = 0u64;
        let mut repacker = (!adaptive)
            .then(codec::adaptive::project::Repacker::new)
            .transpose()
            .map_err(storage)?;
        let mut saved = 0u64;
        for (&period, parts) in &index.partitions {
            if Part::drop_partition(parts) {
                for (i, p) in parts.iter().enumerate() {
                    next.retired.push(p.name(period, i));
                    retired += p.len;
                }
                next.partitions.remove(&period);
                next.publications.remove(&period);
                dropped.push(period);
                continue;
            }
            for (shard, old) in parts
                .iter()
                .enumerate()
                .filter(|(_, part)| !part.deleted.is_empty())
            {
                if adaptive && !old.adaptive_candidate() {
                    skipped += 1;
                    continue;
                }
                let name = old.name(period, shard);
                let mut source = old.clone();
                source.replacement = Some(name.clone());
                let view = Index {
                    partitions: BTreeMap::from([(period, vec![source])]),
                    widths: index.widths.clone(),
                    ..Default::default()
                };
                let replacement =
                    format!("compact-{}-{period}-{shard}.breaktest-db", index.commits);
                let path = self.root.join(&replacement);
                let mut f = private_options()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&path)
                    .map_err(storage)?;
                f.write_all(&header(&index.schema)?).map_err(storage)?;
                let part = Part {
                    len: HEADER,
                    replacement: Some(replacement),
                    ..Default::default()
                };
                let mut tx = Transaction {
                    root: &self.root,
                    limit: u64::MAX,
                    next: Index {
                        schema: index.schema.clone(),
                        partitions: BTreeMap::from([(period, vec![part])]),
                        ..Default::default()
                    },
                    active: Some((path.clone(), BufWriter::with_capacity(256 << 10, f))),
                    parked: None,
                    new_shard: false,
                };
                let mut shard_saved = 0;
                for key in old.trees.keys() {
                    let (table, _) = key.split_once('/').ok_or("503 invalid stream")?;

                    view.walk(
                        &self.root,
                        key,
                        0,
                        i64::MAX,
                        None,
                        true,
                        ReadMode::Full,
                        None,
                        |_, _, _| true,
                        |data, deleted, _, node, edges| {
                            let filtered;
                            let edges = if !edges.is_empty() && !deleted.is_empty() {
                                let plan = &self.plans[table.trim_start_matches(['@', '#'])];
                                let fields = if table.starts_with('#') {
                                    plan.grouped.as_ref().unwrap().measures.fields.len()
                                } else {
                                    plan.summaries.as_ref().unwrap().fields.len()
                                };
                                let n = codec::adaptive::project::verified_rows(data)?;
                                let raw = endpoints::unpack(edges, n, fields)?;
                                let retained: Vec<_> = raw
                                    .chunks_exact(fields * endpoints::SIZE)
                                    .enumerate()
                                    .filter(|(i, _)| !deleted.has(*i))
                                    .flat_map(|(_, v)| v.iter().copied())
                                    .collect();
                                filtered = endpoints::pack(&retained)?;
                                &filtered[..]
                            } else {
                                edges
                            };
                            let encoded;
                            let (lo, hi, block) = if deleted.is_empty() {
                                (node.lo, node.hi, data)
                            } else {
                                let mut rows = vec![];
                                let mut i = 0;
                                codec::read_stream(data, |row| {
                                    if !deleted.has(i) {
                                        rows.push(row)
                                    }
                                    i += 1;
                                });
                                if rows.is_empty() {
                                    return Ok(());
                                }
                                let schema = super::repair::schema(
                                    &self.plans[table.trim_start_matches(['@', '#'])],
                                    key,
                                )?;
                                let (lo, hi, bytes) = Transaction::encode_block(&rows, &schema);
                                encoded = bytes;
                                (lo, hi, encoded.as_slice())
                            };
                            let block = if let Some(pack) = &mut repacker {
                                let packed = pack.repack(block)?;
                                shard_saved += (block.len() - packed.len()) as u64;
                                packed
                            } else {
                                block
                            };
                            tx.append_indexed(
                                period,
                                key,
                                lo,
                                hi,
                                block,
                                edges,
                                if deleted.is_empty() {
                                    node.totals.clone()
                                } else {
                                    None
                                },
                            )
                        },
                    )?;
                }
                tx.close()?;
                let new = tx.next.partitions.remove(&period).unwrap().pop().unwrap();
                attempted += new.len;
                // Sparse deletion can destroy regular strides and repeated sequences.
                // Discard a losing candidate without retiring its masks or offsets.
                let smaller = new.len < old.len;
                #[cfg(unix)]
                let smaller = smaller && {
                    use std::os::unix::fs::MetadataExt;
                    path.metadata().map_err(storage)?.blocks()
                        <= self.root.join(&name).metadata().map_err(storage)?.blocks()
                };
                if !smaller {
                    fs::remove_file(path).map_err(storage)?;
                    skipped += 1;
                    continue;
                }
                saved += shard_saved;
                written += new.len;
                retired += old.len;
                next.partitions.get_mut(&period).unwrap()[shard] = new;
                next.retired.push(name);
            }
        }
        if retired > 0 {
            self.publish_compaction(next)?;
        }
        Ok(
            json!({"recompressed_bytes_saved":saved,"net_shard_bytes":retired-written,"bytes_written":attempted,"bytes_published":written,"bytes_retired":retired,"partitions_dropped":dropped,"shards_skipped":skipped}),
        )
    }
    fn publish_compaction(&self, mut next: Index) -> Result<()> {
        next.link = None;
        next.commits += 1;
        sync_directory(&self.root).map_err(storage)?;
        next.publish(&self.root)?;
        self.state.lock().unwrap().index = Some(Arc::new(next));
        sync_directory(&self.root).map_err(storage)
    }
}

#[cfg(test)]
mod recovery;

#[cfg(feature = "server")]
impl Index {
    // Count raw leaves without decoding values. Cache immutable subtree totals
    // by digest only when there are no deletion masks in the shard.
    pub(super) fn live_rows(&self, root: &Path, cache: &mut BTreeMap<String, u64>) -> Result<u64> {
        fn count(
            f: &mut File,
            part: &Part,
            node: &Node,
            cache: &mut BTreeMap<String, u64>,
        ) -> Result<u64> {
            if node.at < HEADER
                || node.len > MAX_FRAME
                || node.at.checked_add(node.len).is_none_or(|n| n > part.len)
                || node.depth > 16
            {
                return Err(storage("invalid metrics extent"));
            }
            if part.deleted.is_empty()
                && let Some(n) = cache.get(&node.digest)
            {
                return Ok(*n);
            }
            f.seek(SeekFrom::Start(node.at)).map_err(storage)?;
            let n = if node.depth == 0 {
                if part.deleted.get(&node.at).is_some_and(Vec::is_empty) {
                    return Ok(0);
                }
                let mut header = [0; 8];
                f.read_exact(&mut header).map_err(storage)?;
                let n = codec::adaptive::project::verified_rows(&header)?;
                let hidden: usize = part
                    .deleted
                    .get(&node.at)
                    .into_iter()
                    .flatten()
                    .map(|b| b.count_ones() as usize)
                    .sum();
                n.checked_sub(hidden).ok_or("503 invalid metrics mask")? as u64
            } else {
                let mut data = vec![0; node.len as usize];
                f.read_exact(&mut data).map_err(storage)?;
                if hex::encode(Sha256::digest(&data)) != node.digest {
                    return Err(storage("invalid index checksum"));
                }
                let children: Vec<Node> = serde_json::from_slice(&data).map_err(storage)?;
                if children.len() != FANOUT
                    || children
                        .iter()
                        .any(|c| c.depth != node.depth - 1 || c.at >= node.at)
                {
                    return Err(storage("invalid metrics index"));
                }
                let mut sum = 0;
                for child in children {
                    sum += count(f, part, &child, cache)?;
                }
                sum
            };
            if part.deleted.is_empty() {
                if cache.len() >= 65536 {
                    cache.clear();
                }
                cache.insert(node.digest.clone(), n);
            }
            Ok(n)
        }
        let mut rows = 0;
        for (&period, parts) in &self.partitions {
            for (shard, part) in parts.iter().enumerate() {
                let mut f = File::open(root.join(part.name(period, shard))).map_err(storage)?;
                for (key, nodes) in &part.trees {
                    if key.ends_with("/0") {
                        for node in nodes {
                            rows += count(&mut f, part, node, cache)?;
                        }
                    }
                }
            }
        }
        Ok(rows)
    }
}

include!("container/analytical.rs");

pub(super) mod late;
