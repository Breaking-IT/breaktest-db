//! The atomic catalog points to the last checksummed frame in a shard.
//! A bounded chain is entirely inside committed shard prefixes. No extra
//! file, write barrier or replay of an uncommitted suffix is required.
use super::super::{rollup::Deferred, wal::Checkpoint};
use super::*;

const DEPTH: u8 = 64;
const CAP: usize = 256 << 10;
const BASE: u8 = 0;
const PATCH: u8 = 1;

// Only ordinary period shards can host a frame. Decode numeric identifiers,
// never a file name supplied by the catalog.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Link {
    period: u32,
    shard: usize,
    at: u64,
    len: usize,
    digest: String,
    depth: u8,
}

#[derive(Serialize, Deserialize)]
struct Patch {
    #[serde(default)]
    publications: BTreeMap<u32, u64>,
    prev: Link,
    commits: u64,
    // Preserve this many of the most recent retry keys and add the suffix.
    mark: Option<(u64, usize, Vec<String>)>,
    deferred: Option<Deferred>,
    parts: Vec<Change>,
}

#[derive(Serialize, Deserialize)]
struct Change(u32, usize, u64, Vec<Roots>);

// Replace the suffix after the common roots. A carry may consume every root.
#[derive(Serialize, Deserialize)]
struct Roots(String, usize, Vec<Node>);

pub(super) fn encode(index: &Index) -> Result<Option<Vec<u8>>> {
    index
        .link
        .as_ref()
        .map(serde_json::to_vec)
        .transpose()
        .map_err(storage)
}

fn patch(old: &Index, next: &Index, prev: &Link) -> Option<Patch> {
    if old.audit != next.audit
        || old.dirty != next.dirty
        || old.retained != next.retained
        || old.retired != next.retired
        || old.schema != next.schema
        || old.commits.checked_add(1) != Some(next.commits)
        || old
            .partitions
            .iter()
            .any(|(k, v)| next.partitions.get(k).is_none_or(|p| p.len() < v.len()))
    {
        return None;
    }
    let empty = Part::default();
    let mut changes = vec![];
    for (&period, parts) in &next.partitions {
        let previous = old.partitions.get(&period);
        for (shard, part) in parts.iter().enumerate() {
            let from = previous.and_then(|v| v.get(shard)).unwrap_or(&empty);
            if from == part {
                continue;
            }
            if from.len > part.len
                || from.deleted != part.deleted
                || from.waste != part.waste
                || from.replacement != part.replacement
                || from.trees.keys().any(|k| !part.trees.contains_key(k))
            {
                return None;
            }
            let mut roots = vec![];
            for (key, nodes) in &part.trees {
                let prior = from.trees.get(key);
                let keep = prior
                    .into_iter()
                    .flatten()
                    .zip(nodes)
                    .take_while(|(a, b)| a == b)
                    .count();
                if keep != nodes.len() || prior.is_none_or(|v| v.len() != keep) {
                    roots.push(Roots(key.clone(), keep, nodes[keep..].to_vec()));
                }
            }
            changes.push(Change(period, shard, part.len, roots));
        }
    }
    let mark = next.checkpoint.as_ref().map(|m| {
        let last = old
            .checkpoint
            .as_ref()
            .map_or(&[][..], |v| v.recent.as_slice());
        let keep = (0..=last.len().min(m.recent.len()))
            .rev()
            .find(|&n| last[last.len() - n..] == m.recent[..n])
            .unwrap_or(0);
        (m.seq, keep, m.recent[keep..].to_vec())
    });
    Some(Patch {
        publications: next
            .publications
            .iter()
            .filter(|(k, v)| old.publications.get(k) != Some(*v))
            .map(|(&k, &v)| (k, v))
            .collect(),
        prev: prev.clone(),
        commits: next.commits,
        mark,
        deferred: next.deferred.clone(),
        parts: changes,
    })
}

pub(super) fn append(old: &Index, tx: &mut Transaction<'_>) -> Result<()> {
    tx.next.link = None;
    let Some((path, writer)) = &mut tx.active else {
        return Ok(());
    };
    let Some((period, shard, at)) = tx.next.partitions.iter().find_map(|(&k, v)| {
        let p = v.last()?;
        let i = v.len() - 1;
        (p.replacement.is_none() && *path == tx.root.join(file_name(k, i))).then_some((k, i, p.len))
    }) else {
        return Ok(());
    };
    let (kind, depth, data) = if let Some(prev) = old.link.as_ref().filter(|l| l.depth < DEPTH) {
        let Some(change) = patch(old, &tx.next, prev) else {
            return Ok(());
        };
        (
            PATCH,
            prev.depth + 1,
            serde_json::to_vec(&change).map_err(storage)?,
        )
    } else {
        (BASE, 1, serde_json::to_vec(&tx.next).map_err(storage)?)
    };
    if data.len() > CAP {
        return Ok(());
    }
    let mut frame = vec![kind];
    frame.extend(zstd::bulk::compress(&data, 1).map_err(storage)?);
    let len = frame.len();
    let Some(end) = at
        .checked_add(len as u64)
        .filter(|&end| end <= tx.limit && len <= CAP)
    else {
        return Ok(());
    };
    let digest = hex::encode(Sha256::digest(&frame));
    writer.write_all(&frame).map_err(storage)?;
    tx.next.partitions.get_mut(&period).unwrap()[shard].len = end;
    tx.next.link = Some(Link {
        period,
        shard,
        at,
        len,
        digest,
        depth,
    });
    Ok(())
}

fn invalid() -> String {
    storage("invalid incremental catalog")
}

fn apply(mut patch: Patch, index: &mut Index) -> Result<()> {
    if index.commits.checked_add(1) != Some(patch.commits) {
        return Err(invalid());
    }
    index.publications.extend(patch.publications);
    for Change(period, shard, len, roots) in patch.parts {
        let parts = index.partitions.entry(period).or_default();
        if shard == parts.len() {
            parts.push(Part::default())
        }
        let part = parts.get_mut(shard).ok_or_else(invalid)?;
        if len < part.len || len < HEADER {
            return Err(invalid());
        }
        part.len = len;
        for Roots(key, keep, nodes) in roots {
            let v = part.trees.entry(key).or_default();
            if keep > v.len()
                || nodes.iter().any(|n| {
                    n.at < HEADER
                        || n.len > MAX_FRAME
                        || n.at.checked_add(n.len).is_none_or(|end| end > len)
                })
            {
                return Err(invalid());
            }
            v.truncate(keep);
            v.extend(nodes);
        }
    }
    index.checkpoint = match patch.mark.take() {
        Some((seq, keep, suffix)) => {
            let mut recent = index.checkpoint.take().unwrap_or_default().recent;
            if keep > recent.len() || keep + suffix.len() > 128 {
                return Err(invalid());
            }
            recent.drain(..recent.len() - keep);
            recent.extend(suffix);
            Some(Checkpoint { seq, recent })
        }
        None => None,
    };
    index.deferred = patch.deferred;
    index.commits = patch.commits;
    Ok(())
}

fn pin(index: &mut Index, link: &Link) -> Result<()> {
    let part = index
        .partitions
        .get_mut(&link.period)
        .and_then(|v| v.get_mut(link.shard))
        .ok_or_else(invalid)?;
    if part.replacement.is_some() || part.len != link.at {
        return Err(invalid());
    }
    part.len = link.at.checked_add(link.len as u64).ok_or_else(invalid)?;
    Ok(())
}

pub(super) fn read(root: &Path, bytes: &[u8], schema: &str) -> Result<Index> {
    let head: Link = serde_json::from_slice(bytes).map_err(storage)?;
    let mut cursor = head.clone();
    let mut patches = vec![];
    let mut index: Index = loop {
        if !(1..=DEPTH).contains(&cursor.depth)
            || !(2..=CAP).contains(&cursor.len)
            || cursor.at < HEADER
        {
            return Err(invalid());
        }
        let mut f =
            File::open(root.join(file_name(cursor.period, cursor.shard))).map_err(storage)?;
        f.seek(SeekFrom::Start(cursor.at)).map_err(storage)?;
        let mut frame = vec![0; cursor.len];
        f.read_exact(&mut frame).map_err(storage)?;
        if hex::encode(Sha256::digest(&frame)) != cursor.digest {
            return Err(invalid());
        }
        let data = zstd::bulk::decompress(&frame[1..], CAP).map_err(storage)?;
        match frame[0] {
            BASE if cursor.depth == 1 => break serde_json::from_slice(&data).map_err(storage)?,
            PATCH if cursor.depth > 1 => {
                let patch: Patch = serde_json::from_slice(&data).map_err(storage)?;
                if patch.prev.depth != cursor.depth - 1 {
                    return Err(invalid());
                }
                let prev = patch.prev.clone();
                patches.push((cursor, patch));
                cursor = prev;
            }
            _ => return Err(invalid()),
        }
    };
    if index.schema != schema {
        return Err(invalid());
    }
    pin(&mut index, &cursor)?;
    for (link, patch) in patches.into_iter().rev() {
        apply(patch, &mut index)?;
        pin(&mut index, &link)?;
    }
    index.link = Some(head);
    Ok(index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replays_only_published_prefix_and_detects_corrupt_ancestors() {
        let path = std::env::temp_dir().join(format!("bt-delta-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        struct Temp(PathBuf);
        impl Drop for Temp {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let dir = Temp(path);
        let root = &dir.0;
        let mut prior = Index {
            schema: "11".repeat(32),
            ..Default::default()
        };
        let mut anchors = vec![];
        for n in 1..=usize::from(DEPTH) + 3 {
            let mut tx = Transaction {
                root,
                limit: 1 << 24,
                next: prior.clone(),
                active: None,
                parked: None,
                new_shard: false,
            };
            tx.next.commits = n as u64;
            // Carries and a root replacement while the chain switches targets.
            for period in [202501, 202502] {
                if n == 21 {
                    tx.next.partitions.get_mut(&period).unwrap()[0]
                        .trees
                        .get_mut("a/1")
                        .unwrap()
                        .clear();
                }
                for k in ["a/0", "a/1"] {
                    tx.append_block(period, k, n as i64, n as i64, b"data")
                        .unwrap();
                }
            }
            if n % 2 == 0 {
                tx.append_block(202501, "b/0", 0, 1, b"more").unwrap();
            }
            let m = tx.next.checkpoint.get_or_insert_default();
            m.seq += 3;
            m.recent.extend((0..3).map(|i| format!("{n}-{i}")));
            m.recent.drain(..m.recent.len().saturating_sub(128));
            append(&prior, &mut tx).unwrap();
            tx.close().unwrap();
            let next = tx.next;
            let link = next.link.clone().unwrap();
            assert_eq!(usize::from(link.depth), 1 + (n - 1) % usize::from(DEPTH));
            anchors.push(link);
            // The previous root stays usable after appending the new frame.
            if let Some(head) = encode(&prior).unwrap() {
                let read_back = read(root, &head, &prior.schema).unwrap();
                assert_eq!(
                    serde_json::to_value(&prior).unwrap(),
                    serde_json::to_value(read_back).unwrap()
                );
            }
            prior = next;
        }
        let head = encode(&prior).unwrap().unwrap();
        let recovered = read(root, &head, &prior.schema).unwrap();
        assert_eq!(
            serde_json::to_value(&prior).unwrap(),
            serde_json::to_value(&recovered).unwrap()
        );
        assert!(read(root, &head, &"22".repeat(32)).is_err());

        let corrupt = |l: &Link| {
            let mut f = File::options()
                .write(true)
                .open(root.join(file_name(l.period, l.shard)))
                .unwrap();
            f.seek(SeekFrom::Start(l.at)).unwrap();
            f.write_all(&[255]).unwrap();
        };
        // A rotated-out chain is irrelevant. An intermediate frame in the
        // new chain is required, even if the head is still intact.
        corrupt(&anchors[0]);
        assert!(read(root, &head, &prior.schema).is_ok());
        corrupt(&anchors[anchors.len() - 2]);
        assert!(read(root, &head, &prior.schema).is_err());
    }
}
