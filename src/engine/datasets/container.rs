//! Append-only payloads with immutable, time-pruned index pages. The catalog
//! names committed prefixes. Its atomic replacement publishes all streams at once.
use super::buffer::Chunk;
use super::{Buffer, Dataset, Groups, Plan, Result, Row, segments, storage};
use crate::engine::codec;
use crate::platform::{private_options, publish, sync_directory};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread,
};

const MAGIC: &[u8; 8] = b"BTCONT01";
const CATALOG: &str = "catalog.bt";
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
        let data = serde_json::to_vec(self).map_err(storage)?;
        let tmp = root.join(".catalog.pending");
        let mut f = private_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(storage)?;
        f.write_all(MAGIC)
            .and_then(|_| f.write_all(&Sha256::digest(&data)))
            .and_then(|_| f.write_all(&data))
            .and_then(|_| f.sync_all())
            .map_err(storage)?;
        drop(f);
        publish(tmp, root.join(CATALOG)).map_err(storage)
    }
    pub fn open(root: &Path, profile: &super::Profile, readonly: bool) -> Result<Self> {
        let bytes = fs::read(root.join(CATALOG)).map_err(storage)?;
        if bytes.len() < 40
            || &bytes[..8] != MAGIC
            || Sha256::digest(&bytes[40..]).as_slice() != &bytes[8..40]
        {
            return Err(storage("invalid container catalog"));
        }
        let index: Self = serde_json::from_slice(&bytes[40..]).map_err(storage)?;
        if index.schema != fingerprint(profile)? {
            return Err(storage("container schema mismatch"));
        }
        let expected = header(&index.schema)?;
        for (&period, parts) in &index.partitions {
            for (shard, part) in parts.iter().enumerate() {
                let file = root.join(file_name(period, shard));
                let mut f = private_options()
                    .read(true)
                    .write(!readonly)
                    .open(file)
                    .map_err(storage)?;
                let len = f.metadata().map_err(storage)?.len();
                let mut h = [0; HEADER as usize];
                f.read_exact(&mut h).map_err(storage)?;
                if len < part.len || part.len < HEADER || h.as_slice() != expected {
                    return Err(storage("invalid committed container"));
                }
                if !readonly && len > part.len {
                    f.set_len(part.len).map_err(storage)?;
                }
            }
        }
        // Interrupted rotation may have created a file with no published prefix.
        // Leave it invisible. A retry reinitializes that exact shard.
        Ok(index)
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
        mut visit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        let summary = summary_columns();
        let columns = if width == 0 { &plan.columns } else { &summary };
        self.blocks(root, table, width, start, end, |data| {
            let mut result = Ok(());
            codec::read_stream(data, |raw| {
                if result.is_err() {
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
                result = visit(&r);
            });
            result
        })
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
        let key = format!("{table}/{width}");
        for (&period, parts) in &self.partitions {
            for (shard, part) in parts.iter().enumerate() {
                let Some(trees) = part.trees.get(&key) else {
                    continue;
                };
                if !trees.iter().any(|n| n.intersects(start, end)) {
                    continue;
                }
                let mut f = File::open(root.join(file_name(period, shard))).map_err(storage)?;
                let mut stack: Vec<_> = trees.iter().rev().cloned().collect();
                while let Some(node) = stack.pop() {
                    if !node.intersects(start, end) {
                        continue;
                    }
                    if node.at < HEADER
                        || node.len > MAX_FRAME
                        || node.at.checked_add(node.len).is_none_or(|x| x > part.len)
                    {
                        return Err(storage("invalid container extent"));
                    }
                    f.seek(SeekFrom::Start(node.at)).map_err(storage)?;
                    let mut data = vec![0; node.len as usize];
                    f.read_exact(&mut data).map_err(storage)?;
                    if hex::encode(Sha256::digest(&data)) != node.digest {
                        return Err(storage("container checksum mismatch"));
                    }
                    if node.depth > 0 {
                        let children: Vec<Node> = serde_json::from_slice(&data).map_err(storage)?;
                        if children.len() != FANOUT
                            || children
                                .iter()
                                .any(|n| n.depth != node.depth - 1 || n.at >= node.at)
                        {
                            return Err(storage("invalid container index page"));
                        }
                        stack.extend(children.into_iter().rev());
                    } else {
                        visit(&data)?;
                    }
                }
            }
        }
        Ok(())
    }
}
impl Node {
    fn intersects(&self, start: i64, end: i64) -> bool {
        self.hi >= start && self.lo < end
    }
    fn write(f: &mut File, lo: i64, hi: i64, depth: u8, data: &[u8]) -> Result<Self> {
        let at = f.stream_position().map_err(storage)?;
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
    active: Option<(PathBuf, File)>,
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
        if let Some((_, f)) = self.active.take() {
            f.sync_all().map_err(storage)?;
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
        self.append_block(period, key, min, max, &data)
    }

    fn append_block(
        &mut self,
        period: u32,
        key: &str,
        min: i64,
        max: i64,
        data: &[u8],
    ) -> Result<()> {
        let parts = self.next.partitions.entry(period).or_default();
        if parts
            .last()
            .is_none_or(|p| p.len + data.len() as u64 > self.limit)
        {
            parts.push(Part::default());
        }
        let path = self.root.join(file_name(period, parts.len() - 1));
        if self.active.as_ref().is_none_or(|(p, _)| p != &path) {
            self.close()?;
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
            if f.metadata().map_err(storage)?.len() < part.len {
                return Err(storage("short container"));
            }
            f.set_len(part.len).map_err(storage)?;
            f.seek(SeekFrom::Start(part.len)).map_err(storage)?;
            if part.len == 0 {
                f.write_all(&header(&self.next.schema)?).map_err(storage)?;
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
        let trees = part.trees.entry(key.to_string()).or_default();
        let mut node = Node::write(f, min, max, 0, data)?;
        while trees.len() >= FANOUT - 1 && trees[trees.len() - (FANOUT - 1)].depth == node.depth {
            let mut children = trees.split_off(trees.len() - (FANOUT - 1));
            children.push(node);
            let lo = children.iter().map(|n| n.lo).min().unwrap();
            let hi = children.iter().map(|n| n.hi).max().unwrap();
            let encoded = serde_json::to_vec(&children).map_err(storage)?;
            node = Node::write(f, lo, hi, children[0].depth + 1, &encoded)?;
        }
        part.len = node.at + node.len;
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
            values.extend((0..chunk.len()).map(|i| chunk.cell(col, i)));
        }
    });
    data
}

// Each helper owns a stripe of blocks. A rendezvous channel limits it to
// one outstanding result. Only the caller writes, in original block order.
// Dropping receivers on any write error also releases all blocked helpers.
fn compress_ordered(
    chunks: &[Arc<Chunk>],
    columns: &segments::Schema,
    workers: usize,
    mut write: impl FnMut(&Chunk, &[u8]) -> Result<()>,
) -> Result<()> {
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

pub(super) fn commit(dataset: &Dataset, index: &Index, buffer: &Buffer) -> Result<Index> {
    let s = &dataset.profile.settings;
    let mut tx = Transaction {
        root: &dataset.root,
        limit: s.max_file_bytes,
        next: index.clone(),
        active: None,
    };
    let mut tails = std::mem::take(&mut tx.next.tails);
    for (name, chunks) in &buffer.chunks {
        let plan = &dataset.plans[name];
        let key = format!("{name}/0");
        for section in chunks.chunk_by(|a, b| a.period == b.period) {
            let period = section[0].period;
            let workers =
                if section.len() > 1 && section.iter().map(|c| c.len()).sum::<usize>() >= 8192 {
                    compression_workers()
                } else {
                    1
                };
            compress_ordered(section, &plan.columns, workers, |chunk, data| {
                tx.append_block(period, &key, chunk.min, chunk.max, data)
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
    sync_directory(&dataset.root).map_err(storage)?;
    tx.next.tails = tails;
    tx.next.commits += 1;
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
    }
}
