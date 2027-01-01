//! Sealed metadata container: indexed compressed checkpoint records, no payload rewrite.
use super::*;
pub(crate) const NAME:&str="sealed-manifest.bin";
const MAGIC:&[u8;8]=b"BTMETA02";
fn header(root:&Path)->(File,u64) {
    let p=root.join(NAME);let meta=fs::symlink_metadata(&p).unwrap();assert!(meta.is_file()&&!meta.file_type().is_symlink());
    let mut f=File::open(p).unwrap();let mut magic=[0;8];f.read_exact(&mut magic).unwrap();assert_eq!(&magic,MAGIC,"unsupported sealed manifest version");
    let mut b=[0;8];f.read_exact(&mut b).unwrap();let n=u64::from_be_bytes(b);assert!(n>0);assert!(n.checked_mul(16).and_then(|v|v.checked_add(16)).is_some_and(|v|v<=meta.len()));(f,n)
}
/// Historical v1 markers can omit the number. Explicit identifiers must agree.
pub(crate) fn bundle_version(marker: &Value) -> Option<u32> {
    match marker["format"].as_str()? {
        "breaktest-run-bundle-v1" if marker.get("storage_format_version").is_none_or(|v| v == 1) => Some(1),
        "breaktest-run-bundle-v2" if marker["storage_format_version"] == 2 => Some(2),
        "breaktest-run-bundle-v3" if marker["storage_format_version"] == 3 => Some(3),
        "breaktest-run-bundle-v4" if marker["storage_format_version"] == 4 => Some(4),
        "breaktest-run-bundle-v5" if marker["storage_format_version"] == 5 => Some(5),
        _ => None,
    }
}

pub(crate) fn validate_bundle_version(root:&Path) {
    let path=root.join("bundle.json");
    if path.exists(){
        let marker:Value=serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert!(bundle_version(&marker).is_some(), "unsupported bundle storage format version");
    }
}
pub(crate) fn count(root:&Path)->Option<u64>{root.join(NAME).exists().then(||header(root).1)}
pub(crate) fn read(root:&Path,n:u64)->Vec<u8> {
    let (mut f,count)=header(root);assert!(n<count);f.seek(SeekFrom::Start(16+16*n)).unwrap();
    let mut b=[0;8];f.read_exact(&mut b).unwrap();let offset=u64::from_be_bytes(b);f.read_exact(&mut b).unwrap();let len=u64::from_be_bytes(b);
    assert!(offset>=16+16*count && offset.checked_add(len).unwrap()<=f.metadata().unwrap().len());
    f.seek(SeekFrom::Start(offset)).unwrap();let mut bytes=vec![0;len as usize];f.read_exact(&mut bytes).unwrap();bytes
}
/// Assemble the transfer container and latest segment extents in a single
/// pass. A retry after pack publication reads the committed pack instead.
pub(crate) fn publish(root: &Path, n: u64) -> BTreeMap<String, Value> {
    let mut files = BTreeMap::new();
    let mut observe = |d: &Value| {
        for f in d["files"].as_array().unwrap() {
            files.insert(f["file"].as_str().unwrap().to_string(), f.clone());
        }
    };
    if let Some(count) = count(root) {
        assert_eq!(count,n);
        for i in 0..n { observe(&live::read_inventory(root,i)); }
    } else {
        let tmp = root.join("sealed-manifest.tmp");
        if tmp.exists() { fs::remove_file(&tmp).unwrap(); }
        pack(root, &tmp, n, &mut observe);
        crate::platform::publish(tmp,root.join(NAME)).unwrap();
        crate::platform::sync_directory(root).unwrap();
    }
    files
}

pub(crate) fn compact(source: &Path, dest: &Path, n: u64) {
    pack(source, dest, n, |_| {});
}

/// Preserve generation numbers and BTMETA02. Check every SHA, including
/// already rolled frames, before copying their compressed bytes unchanged.
fn pack(source: &Path, dest: &Path, n: u64, mut observe: impl FnMut(&Value)) {
    assert!(n > 0 && live::delta_count(source) == n);
    let sealed = count(source).is_some();
    let mut f = File::options().write(true).create_new(true).open(dest).unwrap();
    f.write_all(MAGIC).unwrap();
    f.write_all(&n.to_be_bytes()).unwrap();
    let mut offset = 16 + 16 * n;
    f.seek(SeekFrom::Start(offset)).unwrap();
    let mut index = Vec::new();
    let mut schemas = Value::Null;
    for i in 0..n {
        let frame = if sealed { read(source,i) } else { fs::read(live::delta_path(source,i)).unwrap() };
        let raw = zstd::stream::decode_all(frame.as_slice()).unwrap();
        crate::engine::memory::allocation(raw.len().saturating_mul(8));
        // Never materialize `state`: `decode_delta` still verifies the full
        // payload SHA-256, and `i + 1 == n` copies the verified `frame` verbatim.
        let mut d = live::decode_delta(&raw, i, false);
        observe(&d);
        let bytes = if i+1 == n || d["rolled_v1"] == true {
            frame
        } else {
            if d["schemas"] == schemas {
                d.as_object_mut().unwrap().remove("schemas");
            } else if d["schemas"].is_object() {
                schemas = d["schemas"].clone();
            }
            live::encode_delta(d)
        };
        let len = bytes.len() as u64;
        index.extend_from_slice(&offset.to_be_bytes());
        index.extend_from_slice(&len.to_be_bytes());
        f.write_all(&bytes).unwrap();
        offset += len;
    }
    f.seek(SeekFrom::Start(16)).unwrap();
    f.write_all(&index).unwrap();
    f.sync_all().unwrap();
}
pub(crate) fn cleanup(root:&Path,n:u64) {
    // Only called after the versioned bundle marker is committed. Interrupted
    // cleanup leaves harmless extra files; the inventory names the sealed pack.
    for i in 0..n {let p=live::delta_path(root,i);if p.exists(){fs::remove_file(p).unwrap();}}
    crate::platform::sync_directory(root).unwrap();
}
#[cfg(test)] mod tests {
    use super::*;
    #[test] fn compact_pack_keeps_inventory_and_restarts_before_cleanup(){
        let root=std::env::temp_dir().join(format!("bt-pack-{}",std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));fs::create_dir(&root).unwrap();
        let mut f=live::LiveFiles::new(&root,1,1024*1024);
        for i in 0..20 {f.raw(i*1_000_000,0,0,Some(i as i32),Some(true));f.checkpoint(json!({"n":i}));}
        let want:Vec<_>=(0..20).map(|i|live::read_delta(&root,i)).collect();publish(&root,20);
        publish(&root,20);
        for i in 0..20 {
            let got = live::read_delta(&root, i);
            let mut expected = want[i as usize].clone();
            if i < 19 {
                expected.as_object_mut().unwrap().remove("state");
                if i > 0 && expected["schemas"] == want[i as usize - 1]["schemas"] {
                    expected.as_object_mut().unwrap().remove("schemas");
                }
            }
            assert_eq!(got, expected);
        }
        cleanup(&root,20);assert_eq!(live::delta_count(&root),20);
        let mut reopened=live::LiveFiles::new(&root,1,1024*1024);assert_eq!(reopened.restore_checked(false),Some(json!({"n":19})));
        let mut rows=0;reopened.scan_range("requests_raw",0,20_000_000,|_|rows+=1);assert_eq!(rows,20);
        fs::remove_dir_all(root).unwrap();
    }
}
