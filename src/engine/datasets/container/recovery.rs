use super::*;
use std::path::PathBuf;

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("bt-container-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn profile() -> super::super::Profile {
    serde_json::from_value(json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,
            "partition":"year","durable_writes":true},
        "tables":{"check":[["time","timestamp_us",false],["v","int64",false]]}
    }))
    .unwrap()
}

#[test]
fn interrupted_rotation_reclaims_only_unpublished_files_after_validation() {
    let dir = Temp::new("rotation");
    let root = &dir.0;
    let profile = profile();
    Index::init(root, &profile).unwrap();
    let mut tx = Transaction {
        root,
        limit: HEADER + 4,
        next: Index::open(root, &profile, false).unwrap(),
        active: None,
        parked: None,
        new_shard: false,
    };
    tx.append_block(202500, "check/0", 0, 1, b"one").unwrap();
    tx.append_block(202600, "check/0", 2, 3, b"two").unwrap();
    tx.close().unwrap();
    tx.next.publish(root).unwrap();
    // Death after extending a committed file and rotating a new shard, but
    // before renaming the pending catalog. Only the prior catalog is valid.
    tx.append_block(202500, "check/0", 4, 5, b"!").unwrap();
    tx.append_block(202500, "check/0", 6, 7, b"new").unwrap();
    tx.close().unwrap();
    let pending = root.join(PENDING);
    fs::write(&pending, b"incomplete").unwrap();
    let old = root.join(file_name(202500, 0));
    let orphan = root.join(file_name(202500, 1));
    let other = root.join("period-202500-001.breaktest-db");
    fs::write(&other, b"other").unwrap();
    let view = Index::open(root, &profile, true).unwrap();
    assert_eq!(view.bytes(), 2 * (HEADER + 3));
    assert_eq!(fs::metadata(&old).unwrap().len(), HEADER + 4);
    assert!(pending.is_file() && orphan.is_file());

    let second = root.join(file_name(202600, 0));
    let bytes = fs::read(&second).unwrap();
    fs::write(&second, &bytes[..bytes.len() - 1]).unwrap();
    assert!(Index::open(root, &profile, false).is_err());
    assert_eq!(fs::metadata(&old).unwrap().len(), HEADER + 4);
    assert!(pending.is_file() && orphan.is_file());

    fs::write(&second, bytes).unwrap();
    let reopened = Index::open(root, &profile, false).unwrap();
    assert_eq!(fs::metadata(&old).unwrap().len(), HEADER + 3);
    assert!(!pending.exists() && !orphan.exists());
    assert_eq!(fs::read(other).unwrap(), b"other");
    let mut data = Vec::new();
    reopened
        .blocks(root, "check", 0, 0, 10, |block, _, _| {
            data.extend_from_slice(block);
            Ok(())
        })
        .unwrap();
    assert_eq!(data, b"onetwo");
}

#[test]
fn reopen_keeps_live_and_retired_replacements_and_reclaims_orphans() {
    let dir = Temp::new("replacements");
    let root = &dir.0;
    let profile = profile();
    Index::init(root, &profile).unwrap();
    let mut next = Index::open(root, &profile, false).unwrap();
    let retired = replacement_name(1, 202500, 0);
    next.commits = 2;
    next.retired = vec![file_name(202500, 0), retired.clone()];
    let mut tx = Transaction {
        root,
        limit: 1 << 20,
        next,
        active: None,
        parked: None,
        new_shard: false,
    };
    tx.append_block(202500, "check/0", 0, 1, b"live").unwrap();
    tx.close().unwrap();
    tx.next.publish(root).unwrap();
    let live = tx.next.partitions[&202500][0].name(202500, 0);
    assert_eq!(live, replacement_name(2, 202500, 0));
    let orphan = replacement_name(3, 202500, 0);
    // Not a name that a transaction can produce.
    let other = "new-03-202500-0.breaktest-db".to_owned();
    for name in [&retired, &orphan, &other] {
        fs::write(root.join(name), b"data").unwrap();
    }
    Index::open(root, &profile, true).unwrap();
    assert!(root.join(&orphan).exists());
    Index::open(root, &profile, false).unwrap();
    assert!(!root.join(&orphan).exists());
    for name in [&live, &retired, &other] {
        assert!(root.join(name).exists(), "{name}");
    }
}

#[test]
fn retry_after_rename_reuses_published_checkpoint() {
    let dir = Temp::new("retry");
    let root = &dir.0;
    let mut profile = profile();
    profile.stamp();
    fs::write(
        root.join("profile.json"),
        serde_json::to_vec(&profile).unwrap(),
    )
    .unwrap();
    Index::init(root, &profile).unwrap();
    let dataset = Dataset::open_with_direct(root.clone(), false, true).unwrap();
    let old = Index::open(root, &profile, true).unwrap();
    let mut rows = Buffer::default();
    let plan = &dataset.plans["check"];
    let data = super::super::buffer::prepare(plan, vec![vec![json!(1), json!(17)]], false).unwrap();
    super::super::buffer::append(rows.chunks.entry("check".into()).or_default(), data, 1024);
    let mut mark = super::super::wal::Checkpoint::default();
    mark.seq = 42;
    rows.checkpoint = Some(mark);
    let published = commit(&dataset, &old, &rows, false).unwrap();

    // Simulate a failed final directory sync. The writer still sees the old
    // state while read-only clients can already observe the published prefix.
    fs::create_dir(root.join(PENDING)).unwrap();
    let retry = commit(&dataset, &old, &rows, true).unwrap();
    assert_eq!(retry.commits, 1);
    assert_eq!(retry.bytes(), published.bytes());
    assert_eq!(retry.checkpoint.unwrap().seq, 42);
    rows.checkpoint.as_mut().unwrap().seq = 41;
    assert!(commit(&dataset, &old, &rows, true).is_err());
}

#[test]
fn buffered_offsets_match_legacy_frames_across_publications() {
    let dir = Temp::new("offsets");
    let root = &dir.0;
    let profile = profile();
    Index::init(root, &profile).unwrap();
    let mut index = Index::open(root, &profile, false).unwrap();
    let mut expected = header(&index.schema).unwrap();
    let mut roots: Vec<Node> = Vec::new();
    // Independently rebuild the old byte stream, including multi-level carries.
    for range in [0..31, 31..257] {
        let mut tx = Transaction {
            root,
            limit: 1 << 30,
            next: index,
            active: None,
            parked: None,
            new_shard: false,
        };
        for time in range {
            let bytes = vec![time as u8; if time == 42 { 300_000 } else { 31 }];
            tx.append_block(202500, "check/0", time, time, &bytes)
                .unwrap();
            let mut node = Node {
                lo: time,
                hi: time,
                at: expected.len() as u64,
                len: bytes.len() as u64,
                depth: 0,
                digest: hex::encode(Sha256::digest(&bytes)),
                header: None,
                totals: None,
                endpoints: None,
            };
            expected.extend(bytes);
            while roots.len() >= FANOUT - 1 && roots[roots.len() + 1 - FANOUT].depth == node.depth {
                let mut children = roots.split_off(roots.len() + 1 - FANOUT);
                children.push(node);
                let page = serde_json::to_vec(&children).unwrap();
                node = Node {
                    lo: children[0].lo,
                    hi: time,
                    at: expected.len() as u64,
                    len: page.len() as u64,
                    depth: children[0].depth + 1,
                    digest: hex::encode(Sha256::digest(&page)),
                    header: None,
                    totals: None,
                    endpoints: None,
                };
                expected.extend(page);
            }
            roots.push(node);
        }
        tx.close().unwrap();
        tx.next.publish(root).unwrap();
        index = Index::open(root, &profile, false).unwrap();
        assert_eq!(fs::read(root.join(file_name(202500, 0))).unwrap(), expected);
        assert_eq!(index.bytes(), expected.len() as u64);
    }
    let mut seen = 0;
    index
        .blocks(root, "check", 0, 0, 257, |data, _, _| {
            assert_eq!(data[0], seen as u8);
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 257);
}

#[test]
fn parallel_and_serial_interleaved_shards_are_byte_identical() {
    fn publication(root: &Path, parallel: bool) -> BTreeMap<String, Vec<u8>> {
        let profile = profile();
        Index::init(root, &profile).unwrap();
        for round in 0..2 {
            let mut tx = Transaction {
                root,
                limit: HEADER + 32,
                next: Index::open(root, &profile, false).unwrap(),
                active: None,
                parked: parallel.then(Vec::new),
                new_shard: false,
            };
            // Both revisit still-buffered writers and evict older ones. A
            // rotation in one period must leave all other offsets intact.
            let periods = [1, 2, 1, 3, 4, 1, 5, 6, 2, 4, 1];
            for i in 0..44 {
                let t = round * 44 + i;
                let period = 202500 + periods[(i % 11) as usize];
                tx.append_block(period, "check/0", t, t, &[t as u8; 3])
                    .unwrap();
            }
            tx.finish(round == 1).unwrap();
            sync_directory(root).unwrap();
        }
        let index = Index::open(root, &profile, false).unwrap();
        let mut values = Vec::new();
        index
            .blocks(root, "check", 0, 0, 100, |block, _, _| {
                values.push(block[0]);
                Ok(())
            })
            .unwrap();
        values.sort_unstable();
        assert_eq!(values, (0..88u8).collect::<Vec<_>>());
        fs::read_dir(root)
            .unwrap()
            .map(|item| {
                let item = item.unwrap();
                (
                    item.file_name().into_string().unwrap(),
                    fs::read(item.path()).unwrap(),
                )
            })
            .collect()
    }
    let serial = Temp::new("serial");
    let parallel = Temp::new("parallel");
    assert_eq!(
        publication(&serial.0, false),
        publication(&parallel.0, true)
    );
}

#[test]
fn failed_staging_keeps_previous_catalog_and_retries_once() {
    let dir = Temp::new("stage-retry");
    let root = &dir.0;
    let profile = profile();
    Index::init(root, &profile).unwrap();
    let append = |early| {
        let mut tx = Transaction {
            root,
            limit: 1 << 20,
            next: Index::open(root, &profile, true).unwrap(),
            active: None,
            parked: Some(Vec::new()),
            new_shard: false,
        };
        for period in [202501, 202502, 202501] {
            tx.append_block(period, "check/0", 0, 0, b"immutable")
                .unwrap();
        }
        tx.finish(early)?;
        sync_directory(root).map_err(storage)
    };
    fs::create_dir(root.join(PENDING)).unwrap();
    assert!(append(false).is_err());
    assert!(append(true).is_err());
    assert_eq!(Index::open(root, &profile, true).unwrap().bytes(), 0);
    fs::remove_dir(root.join(PENDING)).unwrap();
    append(true).unwrap();
    let index = Index::open(root, &profile, false).unwrap();
    assert_eq!(index.bytes(), 2 * HEADER + 3 * 9);
}

#[cfg(unix)]
#[test]
fn failed_shard_sync_never_publishes_staged_catalog() {
    fail_shard_sync(false);
    fail_shard_sync(true);
}

#[cfg(unix)]
fn fail_shard_sync(early: bool) {
    use std::os::{fd::OwnedFd, unix::net::UnixStream};
    let dir = Temp::new("sync-error");
    let root = &dir.0;
    let profile = profile();
    Index::init(root, &profile).unwrap();
    let mut tx = Transaction {
        root,
        limit: 1 << 20,
        next: Index::open(root, &profile, false).unwrap(),
        active: None,
        parked: Some(Vec::new()),
        new_shard: false,
    };
    tx.append_block(202501, "check/0", 0, 0, b"immutable")
        .unwrap();
    // A socket accepts writes but cannot complete a file sync. Force one
    // failure alongside a real shard sync and a writable staging path.
    let (a, _b) = UnixStream::pair().unwrap();
    let invalid = File::from(OwnedFd::from(a));
    tx.parked
        .as_mut()
        .unwrap()
        .push((root.join("socket"), BufWriter::new(invalid)));
    assert!(tx.finish(early).is_err());
    let index = Index::open(root, &profile, false).unwrap();
    assert_eq!(index.bytes(), 0);
    assert!(!root.join(PENDING).exists());
    assert!(!root.join(file_name(202501, 0)).exists());
}

#[cfg(feature = "server")]
#[test]
fn historical_repack_rechecks_the_pinned_period_before_publish() {
    let dir = Temp::new("reblock");
    let mut profile = profile();
    profile.settings.partition = Some("month".into());
    profile.settings.durable_writes = false;
    profile.stamp();
    fs::write(
        dir.0.join("profile.json"),
        serde_json::to_vec(&profile).unwrap(),
    )
    .unwrap();
    Index::init(&dir.0, &profile).unwrap();
    let dataset = Dataset::open_with_direct(dir.0.clone(), false, false).unwrap();
    let append = |t: i64| {
        dataset
            .append("check", vec![vec![json!(t), json!(17)]], 32)
            .unwrap();
        dataset.persist(false).unwrap();
    };
    for t in 0..18 {
        append(t)
    }
    let view = dataset.snapshot("check").index.unwrap();
    append(19);
    let stage = dir.0.join("stage");
    fs::create_dir(&stage).unwrap();
    dataset.reblock(&view, 197001, &stage).unwrap();
    let current = Index::open(&dir.0, &profile, true).unwrap();
    assert_eq!(current.publications(197001), 19);
    assert!(current.retired.is_empty());
    let mut count = 0;
    current
        .scan(&dir.0, "check", 0, &dataset.plans["check"], 0, 21, |_| {
            count += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 19);
}

#[test]
fn projected_reads_verify_headers_and_selected_columns_after_reopen() {
    let dir = Temp::new("column-integrity");
    let root = &dir.0;
    let profile = profile();
    Index::init(root, &profile).unwrap();
    let mut tx = Transaction {
        root,
        limit: 1 << 30,
        next: Index::open(root, &profile, false).unwrap(),
        active: None,
        parked: None,
        new_shard: false,
    };
    let schema = crate::engine::columns(&[("time", "timestamp with time zone"), ("v", "bigint")]);
    let mut rows = vec![vec![
        Some(1i64.to_be_bytes().to_vec()),
        Some(2i64.to_be_bytes().to_vec()),
    ]];
    let (_, _, mut bytes) = Transaction::encode_block(&rows, &schema);
    tx.append_block(202500, "check/0", 1, 1, &bytes).unwrap();
    tx.close().unwrap();
    // Exercise both reader modes without mutating process-wide settings.
    let part = &mut tx.next.partitions.get_mut(&202500).unwrap()[0];
    let node = &mut part.trees.get_mut("check/0").unwrap()[0];
    node.header = None;
    let legacy: Node = serde_json::from_slice(&serde_json::to_vec(node).unwrap()).unwrap();
    node.header = Some(header_digest(&bytes).unwrap());
    for i in [0, 7, 11, 12, 16, 20] {
        bytes[i] ^= 1;
        assert!(node.verify(&bytes, true).is_err());
        bytes[i] ^= 1;
    }
    let at = node.at;
    tx.next.publish(root).unwrap();
    let index = Index::open(root, &profile, false).unwrap();
    let scan = |mask| {
        let mut decoder = project::Decoder::new().unwrap();
        index.aggregate_blocks(root, "check", 0..2, 0..1, 1, None, |block, _, _, _| {
            assert!(matches!(block, project::Block::VerifiedHeaders(_)));
            decoder.scan(block, 2, mask, |_, _, _| Ok(()))
        })
    };
    scan(3).unwrap();
    // Substitute another valid compressed value, keeping all headers.
    // The projected decoder must check its decoded bytes even though zstd
    // succeeds. The first column is still independently usable.
    let second = 12 + 40 + u32::from_be_bytes(bytes[16..20].try_into().unwrap()) as usize + 40;
    rows[0][1] = Some(3i64.to_be_bytes().to_vec());
    let (_, _, changed) = Transaction::encode_block(&rows, &schema);
    bytes[second..].copy_from_slice(&changed[second..]);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(root.join(file_name(202500, 0)))
        .unwrap();
    file.seek(SeekFrom::Start(at)).unwrap();
    file.write_all(&bytes).unwrap();
    scan(1).unwrap();
    assert!(scan(2).unwrap_err().contains("column checksum mismatch"));
    let replay = |mask| {
        let mut decoder = project::Decoder::new().unwrap();
        index.replay_blocks(root, "check", 0..2, &[(0, 2)], |block, _, _, _| {
            assert!(matches!(block, project::Block::VerifiedHeaders(_)));
            decoder.scan(block, 2, mask, |_, _, _| Ok(()))
        })
    };
    replay(1).unwrap();
    assert!(replay(2).unwrap_err().contains("column checksum mismatch"));
    assert!(legacy.verify(&bytes, true).is_err());
    assert!(
        index
            .blocks(root, "check", 0, 0, 2, |_, _, _| Ok(()))
            .is_err()
    );
}
