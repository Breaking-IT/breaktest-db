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
        new_shard: false,
    };
    tx.append_block(202500, "check/0", 0, 1, b"one", None).unwrap();
    tx.append_block(202600, "check/0", 2, 3, b"two", None).unwrap();
    tx.close().unwrap();
    tx.next.publish(root).unwrap();
    // Death after extending a committed file and rotating a new shard, but
    // before renaming the pending catalog. Only the prior catalog is valid.
    tx.append_block(202500, "check/0", 4, 5, b"!", None).unwrap();
    tx.append_block(202500, "check/0", 6, 7, b"new", None).unwrap();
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
        .blocks(root, "check", 0, 0, 10, |block| {
            data.extend_from_slice(block);
            Ok(())
        })
        .unwrap();
    assert_eq!(data, b"onetwo");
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
    let dataset = Dataset::open(root.clone(), false).unwrap();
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
            new_shard: false,
        };
        for time in range {
            let bytes = vec![time as u8; if time == 42 { 300_000 } else { 31 }];
            tx.append_block(202500, "check/0", time, time, &bytes, None)
                .unwrap();
            let mut node = Node {
                header: None, totals: None,
                lo: time,
                hi: time,
                at: expected.len() as u64,
                len: bytes.len() as u64,
                depth: 0,
                digest: hex::encode(Sha256::digest(&bytes)),
            };
            expected.extend(bytes);
            while roots.len() >= FANOUT - 1 && roots[roots.len() + 1 - FANOUT].depth == node.depth {
                let mut children = roots.split_off(roots.len() + 1 - FANOUT);
                children.push(node);
                let page = serde_json::to_vec(&children).unwrap();
                node = Node {
                header: None, totals: None,
                    lo: children[0].lo,
                    hi: time,
                    at: expected.len() as u64,
                    len: page.len() as u64,
                    depth: children[0].depth + 1,
                    digest: hex::encode(Sha256::digest(&page)),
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
        .blocks(root, "check", 0, 0, 257, |data| {
            assert_eq!(data[0], seen as u8);
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 257);
}
