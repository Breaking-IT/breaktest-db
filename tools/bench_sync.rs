//! Measure immutable WAL publication directly on a Unix filesystem.
//!
//!     rustc -O tools/bench_sync.rs -o /tmp/bench_sync
//!     /tmp/bench_sync --dir /path/on/the/database/filesystem
//!
//! Each line is a separate JSON object. Timings are in microseconds. The
//! rename interval includes closing the synced file. Directory sync includes
//! opening and closing its descriptor, just like the server. No database or
//! service is needed. The benchmark only writes into a fresh subdirectory.

use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

struct Scratch(PathBuf);

impl Scratch {
    fn new(parent: &Path) -> io::Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = parent.join(format!("bt-sync-{}-{}", process::id(), nonce));
        fs::create_dir(&dir)?;
        let scratch = Self(dir);
        File::open(parent)?.sync_all()?;
        Ok(scratch)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(e) = fs::remove_dir_all(&self.0) {
            eprintln!("cleanup failed for {} ({e})", self.0.display());
        }
    }
}

// SplitMix64 produces deterministic, distinct bytes for each write. Generate
// before starting the timer so no compression or generator costs are included.
fn fill(bytes: &mut [u8], state: &mut u64) {
    for chunk in bytes.chunks_mut(8) {
        *state = state.wrapping_add(0x9e3779b97f4a7c15);
        let mut v = *state;
        v = (v ^ (v >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        v = (v ^ (v >> 27)).wrapping_mul(0x94d049bb133111eb);
        chunk.copy_from_slice(&(v ^ (v >> 31)).to_le_bytes()[..chunk.len()]);
    }
}

const PHASES: [&str; 5] = [
    "create_write",
    "file_sync",
    "rename",
    "directory_sync",
    "total",
];
type Sample = [f64; PHASES.len()];

fn measure(dir: &Path, seq: usize, payload: &[u8]) -> io::Result<Sample> {
    let pending = dir.join(".write.pending");
    let target = dir.join(format!("write-{seq:020}.wal"));
    let start = Instant::now();
    let mut file = OpenOptions::new()
        .mode(0o600)
        .write(true)
        .create_new(true)
        .open(&pending)?;
    file.write_all(payload)?;
    let written = Instant::now();
    file.sync_all()?;
    let synced = Instant::now();
    drop(file);
    fs::rename(pending, &target)?;
    let renamed = Instant::now();
    File::open(dir)?.sync_all()?;
    let end = Instant::now();
    // Bound disk use to one record and charge cleanup to no measured phase.
    fs::remove_file(target)?;
    Ok([
        written - start,
        synced - written,
        renamed - synced,
        end - renamed,
        end - start,
    ]
    .map(|d| d.as_secs_f64() * 1e6))
}

fn report(samples: &[Sample], size: usize, group: usize) {
    let n = samples.len();
    print!(
        r#"{{"trials":{n},"payload_bytes":{size},"payloads_per_file":{group},"file_bytes":{},"unit":"us""#,
        size * group
    );
    for (i, key) in PHASES.iter().enumerate() {
        let mut times: Vec<_> = samples.iter().map(|s| s[i]).collect();
        times.sort_unstable_by(f64::total_cmp);
        let mean = times.iter().sum::<f64>() / n as f64;
        let median = (times[(n - 1) / 2] + times[n / 2]) * 0.5;
        let p95 = times[(95 * n).div_ceil(100) - 1];
        print!(r#","{key}":{{"mean":{mean:.3},"median":{median:.3},"p95":{p95:.3}}}"#);
    }
    println!("}}");
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut parent = env::temp_dir();
    let mut trials = 160usize;
    let mut size = 496usize * 1024;
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => parent = args.next().ok_or("missing --dir")?.into(),
            "--trials" => trials = args.next().ok_or("missing --trials")?.parse()?,
            "--payload-bytes" => size = args.next().ok_or("missing --payload-bytes")?.parse()?,
            "--help" | "-h" => {
                println!("bench_sync [--dir PATH] [--trials 160] [--payload-bytes 507904]");
                return Ok(());
            }
            _ => return Err(format!("unknown option {arg}").into()),
        }
    }
    if !(1..=1_000_000).contains(&trials) || !(1..=64 << 20).contains(&size) {
        return Err("expected 1..=1000000 trials and 1..=67108864 payload bytes".into());
    }
    let scratch = Scratch::new(&parent)?;
    let mut data = vec![0u8; size * 4];
    let mut seed = 0;
    let mut samples = [Vec::new(), Vec::new(), Vec::new()];
    let groups = [1, 2, 4];
    // Rotate the order so a change in filesystem load affects all sizes.
    for round in 0..trials {
        for offset in 0..groups.len() {
            let i = (round + offset) % groups.len();
            let payload = &mut data[..size * groups[i]];
            fill(payload, &mut seed);
            samples[i].push(measure(&scratch.0, round * groups.len() + offset, payload)?);
        }
    }
    for (i, group) in groups.iter().enumerate() {
        report(&samples[i], size, *group);
    }
    Ok(())
}
