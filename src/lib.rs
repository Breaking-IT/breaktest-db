//! Time-series storage and aggregation. Use [Database] for application-defined datasets.
#![cfg_attr(
    any(not(feature = "server"), all(feature = "generic", not(feature = "breaktest"))),
    allow(dead_code)
)]
pub use engine::{Database, Embedded, schema};
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub use engine::RequestTiming;
#[cfg(feature = "experiments")]
use parquet::{
    basic::{Compression, ZstdLevel},
    data_type::{BoolType, ByteArray, ByteArrayType, DoubleType, Int32Type, Int64Type},
    file::{
        properties::WriterProperties,
        reader::{FileReader, SerializedFileReader},
        writer::SerializedFileWriter,
    },
    record::Field,
    schema::parser::parse_message_type,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};
#[cfg(any(feature = "server", feature = "breaktest", not(feature = "generic")))]
use std::{sync::Arc, time::Instant};
type Row = Vec<Option<Vec<u8>>>;
#[cfg(any(test, feature = "experiments"))]
const CAP: usize = 128 * 1024 * 1024;
fn u32b(v: usize) -> [u8; 4] {
    u32::try_from(v).unwrap().to_be_bytes()
}
fn take<'a>(b: &mut &'a [u8], n: usize) -> &'a [u8] {
    assert!(n <= b.len());
    let (a, c) = b.split_at(n);
    *b = c;
    a
}
fn i32v(b: &[u8]) -> i32 {
    i32::from_be_bytes(b.try_into().unwrap())
}
fn i64v(b: &[u8]) -> i64 {
    i64::from_be_bytes(b.try_into().unwrap())
}
fn canon(row: &Row) -> Vec<u8> {
    let mut v = (row.len() as i16).to_be_bytes().to_vec();
    for x in row {
        match x {
            Some(x) => {
                v.extend(u32b(x.len()));
                v.extend(x)
            }
            None => v.extend((-1i32).to_be_bytes()),
        }
    }
    v
}
#[derive(Default, Clone)]
struct Finger {
    rows: u64,
    sum: [u8; 32],
}
impl Finger {
    fn add(&mut self, row: &Row) {
        self.rows += 1;
        let h = Sha256::digest(canon(row));
        let mut c = 0u16;
        for i in (0..32).rev() {
            c += self.sum[i] as u16 + h[i] as u16;
            self.sum[i] = c as u8;
            c >>= 8;
        }
    }
    fn value(&self) -> Value {
        json!({"rows":self.rows,"sha256_multiset_sum":hex::encode(self.sum)})
    }
}
#[cfg(feature = "experiments")]
fn decode_multipart(bytes: &[u8], boundary: &str, groups: &mut BTreeMap<String, Vec<Row>>) {
    let marker = format!("--{boundary}");
    let mut b = bytes;
    loop {
        assert!(b.starts_with(marker.as_bytes()));
        take(&mut b, marker.len());
        if b.starts_with(b"--\r\n") {
            take(&mut b, 4);
            assert!(b.is_empty());
            break;
        }
        assert_eq!(take(&mut b, 2), b"\r\n");
        let end = b.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let h = std::str::from_utf8(take(&mut b, end)).unwrap().to_owned();
        take(&mut b, 4);
        let table = h
            .lines()
            .find_map(|l| l.strip_prefix("X-Table: public."))
            .unwrap()
            .trim()
            .to_owned();
        assert!(
            table
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        );
        assert!(
            h.contains("X-Format: binary"),
            "Lab input requires binary parts; runtime CSV needs a separate adapter"
        );
        assert_eq!(take(&mut b, 19), b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0");
        let rows = groups.entry(table).or_default();
        loop {
            crate::engine::memory::row();
            let n = i16::from_be_bytes(take(&mut b, 2).try_into().unwrap());
            if n == -1 {
                break;
            }
            assert!((1..128).contains(&n));
            let mut row = Vec::with_capacity(n as usize);
            for _ in 0..n {
                let len = i32v(take(&mut b, 4));
                assert!(len >= -1 && len < (CAP as i32));
                row.push(if len == -1 {
                    None
                } else {
                    Some(take(&mut b, len as usize).to_vec())
                });
            }
            rows.push(row);
        }
        assert_eq!(take(&mut b, 2), b"\r\n");
    }
}
fn cols(man: &Value, t: &str) -> Vec<(String, String)> {
    man["fixture_manifest"]["tables"][t]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["column_name"].as_str().unwrap().into(),
                c["data_type"].as_str().unwrap().into(),
            )
        })
        .collect()
}
#[cfg(feature = "experiments")]
include!("experiments/codecs.rs");
mod platform;
#[cfg(windows)]
pub use platform::windows::host_memory_bytes;
#[cfg(windows)]
use platform::windows::usage;
#[cfg(unix)]
fn usage() -> Value {
    let mut u = std::mem::MaybeUninit::<libc::rusage>::uninit();
    assert_eq!(
        unsafe { libc::getrusage(libc::RUSAGE_SELF, u.as_mut_ptr()) },
        0
    );
    let u = unsafe { u.assume_init() };
    let cpu = u.ru_utime.tv_sec as f64
        + u.ru_stime.tv_sec as f64
        + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) as f64 / 1e6;
    let peak = if cfg!(target_os = "macos") {
        u.ru_maxrss as u64
    } else {
        u.ru_maxrss as u64 * 1024
    };
    json!({"cpu_seconds":cpu,"peak_rss_bytes":peak,"in_blocks":u.ru_inblock,"out_blocks":u.ru_oublock})
}
#[cfg(feature = "server")]
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod monitoring;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod wire;
mod numeric;
mod engine;
#[cfg(feature = "experiments")]
#[path = "experiments/checkpoint/mod.rs"]
mod checkpoint_experiment;
#[cfg(feature = "experiments")]
#[path = "experiments/codec_lab.rs"]
mod codec_experiment;
#[cfg(feature = "parquet-export")]
mod parquet_output;
#[cfg(feature = "csv")]
mod csv_output;
#[cfg(feature = "sql-cli")]
mod sql_cli;

#[cfg(feature = "studio")]
#[doc(hidden)]
pub use sql_cli::studio::run as run_studio;

/// Compatibility entry point for the original breaktest-db command.
#[cfg(feature = "server")]
pub fn run_cli() {
    match std::env::args().nth(1).as_deref() {
        Some("serve" | "service" | "sealed-reader" | "healthcheck" | "service-probe") => run_server(),
        Some("--help" | "-h") => {
            println!("BreakTest DB\nUsage: btdb serve ROOT ADDRESS | serve --config FILE | healthcheck");
            run_client();
        }
        _ => run_client(),
    }
}

/// Foreground service, daemon lifecycle and health probes.
#[cfg(feature = "server")]
pub fn run_server() {
    let args: Vec<String> = std::env::args().collect();
    if engine::btdb(&args[1..]) {
        return;
    }
    match args.get(1).map(String::as_str) {
        #[cfg(all(feature = "generic", not(feature = "breaktest")))]
        Some("serve") | Some("service") if args.len() == 4 => engine::serve_generic(&args[1..]),
        Some("serve") if args.len() == 5 && args[4] == "--generic" => {
            engine::serve_generic(&args[1..4])
        }
        #[cfg(any(feature = "breaktest", not(feature = "generic")))]
        Some("sealed-reader") | Some("serve") | Some("service") => engine::serve(&args[1..]),
        Some("healthcheck") | Some("service-probe") => engine::probe(),
        _ => {
            eprintln!("Unknown server command. Try btdb --help or btdb-cli --help for client commands.");
            std::process::exit(2);
        }
    }
}

/// Interactive shell, data transfer and offline administration.
#[cfg(feature = "server")]
pub fn run_client() {
    let args: Vec<String> = std::env::args().collect();
    let usage = "Usage: btdb-cli COMMAND [options]\n  btdb-cli influx inspect|import FILE [options]\n  btdb-cli bulk-import ROOT DATASET PERIOD < batches";
    match args.get(1).map(String::as_str) {
        Some("--version" | "-V" | "version") => println!("BreakTest DB {}", env!("CARGO_PKG_VERSION")),
        Some("--help" | "-h" | "help") => {
            println!("{usage}");
            #[cfg(any(feature = "breaktest", not(feature = "generic")))]
            println!("  btdb-cli backup ROOT [--offline-include-host-metrics] | inspect RUN_DIRECTORY | compact ROOT RUN_ID | optimize-copy ...");
            #[cfg(feature = "sql-cli")]
            println!("{}", sql_cli::HELP);
            #[cfg(all(feature = "parquet-export", feature = "sql-cli"))]
            println!("  btdb-cli export TABLE -d DATABASE --format parquet --file FILE");
            #[cfg(feature = "pgwire")]
            println!("{}", sql_cli::pgwire::HELP);
        }
        #[cfg(feature = "pgwire")]
        Some("pgwire") => {
            if let Err(e) = sql_cli::pgwire::run(&args[2..]) {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
        #[cfg(feature = "sql-cli")]
        Some("shell" | "query" | "sql" | "import" | "export" | "create" | "databases" | "tables" | "describe") => {
            if let Err(e) = sql_cli::run(&args[1..]) {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }

        Some("bulk-import") => {
            match engine::bulk_import(&args[2..], std::io::stdin().lock()) {
                Ok(result) => println!("{result}"),
                Err(error) => {
                    eprintln!("bulk-import: {error}");
                    std::process::exit(2);
                }
            }
        }
        Some("influx") => {
            if let Err(message) = engine::influx_cli::run(&args[2..]) {
                eprintln!("influx: {message}");
                std::process::exit(2);
            }
        }
        #[cfg(any(feature = "breaktest", not(feature = "generic")))]
        Some("monitor-segment") => {
            if let Err(e) = engine::monitor_segments::run(&args[2..]) {
                eprintln!("monitor segment: {e}");
                std::process::exit(1);
            }
        }
        #[cfg(any(feature = "breaktest", not(feature = "generic")))]
        Some("backup") => {
            if let Err(e) = engine::monitor_backup::run(&args[2..]) {
                eprintln!("backup: {e}");
                std::process::exit(1);
            }
        }
        #[cfg(feature = "histogram-bench")]
        Some("histogram-replay") => engine::histogram_replay(&args[2..]),
        #[cfg(feature = "histogram-bench")]
        Some("histogram-prepare-cardinality") => engine::histogram_prepare_cardinality(&args[2..]),
        #[cfg(feature = "histogram-bench")]
        Some("histogram-cardinality") => engine::histogram_cardinality(&args[2..]),
        #[cfg(any(feature = "breaktest", not(feature = "generic")))]
        Some("inspect") if args.len() == 3 => {
            println!("{}", engine::inspect(Path::new(&args[2])));
        }
        #[cfg(any(feature = "breaktest", not(feature = "generic")))]
        Some("compact") if args.len() == 4 => {
            match Embedded::compact(Path::new(&args[2]), &args[3]) {
                Ok(report) => println!("{report}"),
                Err(error) => {
                    eprintln!("compact: {error}");
                    std::process::exit(1);
                }
            }
        }
        #[cfg(any(feature = "breaktest", not(feature = "generic")))]
        Some("optimize-copy") => engine::optimize(&args[1..]),
        #[cfg(feature = "experiments")]
        Some("v2") => checkpoint_experiment::main(),
        #[cfg(feature = "experiments")]
        Some("v3") => engine::experiment::main(),
        #[cfg(feature = "experiments")]
        Some(_) => codec_experiment::main(),
        _ => {
            eprintln!("{usage}");
            std::process::exit(2);
        }
    }
}

#[cfg(all(test, feature = "experiments"))]
mod tests {
    use super::*;
    fn rows() -> Vec<Row> {
        vec![
            vec![
                Some((-3i32).to_be_bytes().to_vec()),
                None,
                Some(b"".to_vec()),
                Some(vec![1]),
                Some(1.25f64.to_bits().to_be_bytes().to_vec()),
            ],
            vec![
                None,
                Some(b"a\n\"b".to_vec()),
                Some("é".as_bytes().to_vec()),
                Some(vec![0]),
                None,
            ],
        ]
    }
    fn temp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("bt-lab-{}-{name}", std::process::id()))
    }
    #[test]
    fn custom_roundtrip_and_corruption() {
        let p = temp("blocks");
        let rs = rows();
        let mut f = File::create(&p).unwrap();
        columns_write(&mut f, &rs);
        drop(f);
        let mut actual = Vec::new();
        columns_read(&p, |r| actual.push(r));
        assert_eq!(actual, rs);
        let mut b = fs::read(&p).unwrap();
        b[20] ^= 1;
        fs::write(&p, b).unwrap();
        assert!(std::panic::catch_unwind(|| columns_read(&p, |_| {})).is_err());
        fs::remove_file(p).unwrap();
    }
    #[test]
    fn parquet_null_empty_unicode_and_numeric_roundtrip() {
        let p = temp("parquet");
        let rs = rows();
        let cols = [
            ("number", "integer"),
            ("nullable", "text"),
            ("string", "text"),
            ("flag", "boolean"),
            ("float", "double precision"),
        ]
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect::<Vec<_>>();
        let mut w = parquet_new(&p, &cols);
        parquet_append(&mut w, &rs, &cols);
        parquet_append(&mut w, &rs, &cols);
        w.close().unwrap();
        let mut expected = rs.clone();
        expected.extend(rs);
        assert_eq!(parquet_read(&p), expected);
        fs::remove_file(p).unwrap();
    }
    #[test]
    fn aggregates_preserve_null_counts_and_exact_histograms() {
        let columns = [
            ("response_time", "integer"),
            ("success", "boolean"),
            ("request_size", "integer"),
            ("response_size", "integer"),
        ]
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect::<Vec<_>>();
        let int = |v: i32| Some(v.to_be_bytes().to_vec());
        let rows = vec![
            vec![int(100), Some(vec![1]), None, int(30)],
            vec![int(200), Some(vec![0]), None, int(40)],
            vec![None, None, None, None],
        ];
        let mut a = Aggregate::default();
        for r in &rows {
            a.add(r, &columns);
        }
        let v = a.value();
        assert_eq!(v["count"], 3);
        assert_eq!(v["errors"], 1);
        assert_eq!(v["response_samples"], 2);
        assert_eq!(v["response_sum"], 300);
        assert_eq!(v["response_sum_squares"], "50000");
        assert_eq!(v["request_samples"], 0);
        assert_eq!(v["request_bytes"], 0);
        assert_eq!(v["exact_integer_histogram"]["200"], 1);
        assert_eq!(v["successful_integer_histogram"]["100"], 1);
        assert!(v["successful_integer_histogram"].get("200").is_none());
        let p = temp("aggregates");
        let mut f = File::create(&p).unwrap();
        let mut integrity = Sha256::new();
        aggregate_write(&mut f, &mut integrity, "requests_raw", 1., &rows, &columns);
        drop(f);
        let (totals, digest) = aggregate_read(&p);
        assert_eq!(totals["requests_raw"], json!([3, 1, 300, 0, 70, 2, 0, 2]));
        assert_eq!(digest, hex::encode(integrity.finalize()));
        fs::remove_file(p).unwrap();
    }
    #[test]
    fn fingerprint_keeps_duplicates() {
        let r = rows();
        let mut f = Finger::default();
        f.add(&r[0]);
        let first = f.sum;
        f.add(&r[0]);
        assert_eq!(f.rows, 2);
        assert_ne!(f.sum, first);
        assert_ne!(f.sum, [0; 32]);
    }
}

/// Bounded catalog snapshot of committed container data, including masked blocks.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct StorageStats {
    pub partitions: usize,
    pub shards: usize,
    pub committed_bytes: u64,
    pub retired_files: usize,
    pub dirty_tables: usize,
    pub retained_tables: usize,
    pub truncated: bool,
    pub streams: Vec<StorageStream>,
    pub recommendations: Vec<String>,
}

/// One stream in one shard. Shard totals repeat across its streams.
/// Bounds are inclusive physical timestamps, not live coverage guarantees.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct StorageStream {
    pub period: u32,
    pub shard: usize,
    pub shard_bytes: u64,
    pub shard_masked_blocks: usize,
    pub stream: String,
    pub blocks: u64,
    pub first: Option<i64>,
    pub last: Option<i64>,
}
