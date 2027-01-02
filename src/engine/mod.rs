//! Shared time-series storage and optional workload modules.
pub(crate) mod memory;
mod ingest_buffer;
// Maximum encoded body before allocation. Configured Influx limits may be lower.
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
use super::*;
mod codec;
// Existing clients use --no-default-features to embed the run service.
// An explicit generic build omits it unless another dependency enables breaktest.
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
pub(crate) mod host_metrics;
mod datasets;
mod selection;
mod scan;
mod aggregate;
#[cfg(feature = "pgwire")]
pub(crate) use datasets::postgres;
#[cfg(feature = "studio")]
pub(crate) use datasets::studio_projection;

#[cfg(feature="server")]
pub(crate) use datasets::bulk_import;
mod database;
mod operations;
#[cfg(feature = "server")]
mod http;
#[cfg(feature = "server")]
pub(crate) mod influx_cli;
pub use database::Database;
#[cfg(all(feature = "generic", not(feature = "breaktest")))]
pub use database::Database as Embedded;
pub(crate) mod monitor_segments;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
pub(crate) mod monitor_store;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
mod monitor_hourly;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
mod monitor_ingest;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
pub(crate) mod monitor_native;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
mod monitor_records;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
mod monitor_series;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
pub(crate) mod monitor_backup;
#[cfg(test)]
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
mod monitor_tests;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
#[cfg(feature = "server")]
pub(crate) mod monitor_trend;
mod profile;
#[cfg(feature = "experiments")]
#[path = "../experiments/jmeter.rs"]
mod jmeter;
pub mod schema;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod run_profile;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod live;
#[cfg(feature = "server")]
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(crate) use live::btdb;
#[cfg(feature = "server")]
#[cfg(all(feature = "generic", not(feature = "breaktest")))]
pub(crate) use http::btdb;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub use live::{Embedded, RequestTiming};
mod storage;
use storage::Files;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod stats;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod hist;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(crate) use hist::Hist;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
mod indexed;
#[cfg(feature = "experiments")]
#[path = "../experiments/summary.rs"]
mod summary;
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
use stats::Stats;
fn i64cell(x: i64) -> Option<Vec<u8>> {
    Some(x.to_be_bytes().to_vec())
}
fn i32cell(x: i32) -> Option<Vec<u8>> {
    Some(x.to_be_bytes().to_vec())
}
fn int64(x: &Option<Vec<u8>>) -> i64 {
    i64v(x.as_ref().unwrap())
}
fn text(x: &Option<Vec<u8>>) -> Option<String> {
    x.as_ref().map(|v| String::from_utf8(v.clone()).unwrap())
}
fn columns(names: &[(&str, &str)]) -> Vec<(String, String)> {
    names
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
fn raw_columns() -> Vec<(String, String)> {
    columns(&[
        ("time", "timestamp with time zone"),
        ("series_id", "integer"),
        ("request_size", "integer"),
        ("response_size", "integer"),
        ("connect", "integer"),
        ("latency", "integer"),
        ("response_time", "integer"),
    ])
}
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
fn hist_columns() -> Vec<(String, String)> {
    columns(&[
        ("bucket", "timestamp with time zone"),
        ("group_id", "integer"),
        ("all_hist", "bytea"),
        ("success_hist", "bytea"),
        ("successful", "bigint"),
    ])
}
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
fn hist_row(t: i64, g: u32, s: &Stats) -> Row {
    vec![
        i64cell(t),
        i32cell(g as i32),
        Some(stats::hist_encode(&s.all)),
        Some(stats::hist_encode(&s.success)),
        i64cell(s.successful),
    ]
}
#[cfg(feature = "experiments")]
fn parquet_level(p: &Path, c: &[(String, String)], level: i32) -> SerializedFileWriter<File> {
    let mut schema = "message samples {".to_string();
    for (n, k) in c {
        let typ = match k.as_str() {
            "integer" => "INT32",
            "bigint" | "timestamp with time zone" => "INT64",
            "double precision" => "DOUBLE",
            "boolean" => "BOOLEAN",
            _ => "BYTE_ARRAY",
        };
        schema += &format!(" OPTIONAL {typ} {n};")
    }
    schema += " }";
    SerializedFileWriter::new(
        File::options()
            .write(true)
            .create_new(true)
            .open(p)
            .unwrap(),
        Arc::new(parse_message_type(&schema).unwrap()),
        Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(level).unwrap()))
                .build(),
        ),
    )
    .unwrap()
}
enum Writer {
    Columns(File),
    #[cfg(feature = "experiments")]
    Parquet(SerializedFileWriter<File>),
}
/// FxHash for in-process dictionaries keyed by producer bytes: SipHash showed
/// up as ~3% of ingest CPU. Keys are still compared, so collisions only cost
/// time, and only an authenticated producer of the same run can cause them.
#[derive(Default, Clone, Copy)]
pub(crate) struct FxHasher(u64);
impl FxHasher {
    fn add(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    }
}
impl std::hash::Hasher for FxHasher {
    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for c in &mut chunks {self.add(u64::from_le_bytes(c.try_into().unwrap()));}
        let rest = chunks.remainder();
        if !rest.is_empty() {let mut b = [0u8; 8];b[..rest.len()].copy_from_slice(rest);self.add(u64::from_le_bytes(b));}
    }
    fn write_u8(&mut self, n: u8) {self.add(n as u64);}
    fn write_u32(&mut self, n: u32) {self.add(n as u64);}
    fn write_u64(&mut self, n: u64) {self.add(n);}
    fn write_usize(&mut self, n: usize) {self.add(n as u64);}
    fn finish(&self) -> u64 {self.0}
}
pub(crate) type FxBuild = std::hash::BuildHasherDefault<FxHasher>;
#[cfg(feature = "experiments")]
#[derive(Default)]
struct Dict<R = Vec<Row>> {
    ids: HashMap<Row, u32, FxBuild>,
    rows: R,
}
#[cfg(feature = "experiments")]
impl<R: Extend<Row>> Dict<R> {
    fn intern(&mut self, r: Row) -> u32 {
        if let Some(id) = self.ids.get(&r) {
            return *id;
        }
        let id = u32::try_from(self.ids.len()).unwrap();
        assert!(id < i32::MAX as u32);
        self.ids.insert(r.clone(), id);
        self.rows.extend([r]);
        id
    }
}
#[cfg(any(test, feature = "experiments"))]
fn dict_write(p: &Path, rows: &[Row], level: i32) {
    let mut e = zstd::stream::write::Encoder::new(
        File::options()
            .write(true)
            .create_new(true)
            .open(p)
            .unwrap(),
        level,
    )
    .unwrap();
    for r in rows {
        e.write_all(&canon(r)).unwrap()
    }
    e.finish().unwrap().sync_all().unwrap()
}
#[cfg(any(test, feature = "experiments"))]
fn dict_read(p: &Path) -> Vec<Row> {
    let b = zstd::decode_all(File::open(p).unwrap()).unwrap();
    let mut b = b.as_slice();
    let mut rows = vec![];
    while !b.is_empty() {
        let n = i16::from_be_bytes(take(&mut b, 2).try_into().unwrap());
        assert!(n > 0 && n < 128);
        let mut r = vec![];
        for _ in 0..n {
            let l = i32v(take(&mut b, 4));
            assert!(l >= -1);
            r.push(if l < 0 {
                None
            } else {
                Some(take(&mut b, l as usize).to_vec())
            })
        }
        rows.push(r)
    }
    rows
}
#[cfg(feature = "experiments")]
fn flush(
    files: &mut Files,
    pending: &mut BTreeMap<String, Vec<Row>>,
    man: &Value,
    series: &Dict,
    groups: &mut Dict,
    totals: &mut BTreeMap<u32, Stats>,
) {
    for (table, mut rows) in std::mem::take(pending) {
        if table != "requests_raw" {
            rows.sort_by(|a, b| a[0].cmp(&b[0]));
            files.write(&table, &rows, cols(man, &table));
            continue;
        }
        rows.sort_unstable_by_key(|r| (i32v(r[1].as_ref().unwrap()), int64(&r[0])));
        let mut agg = BTreeMap::<(i64, u32), Stats>::new();
        for r in &rows {
            let d = &series.rows[i32v(r[1].as_ref().unwrap()) as usize];
            let g = groups.intern(vec![d[0].clone(), d[1].clone()]);
            let t = int64(&r[0]).div_euclid(1_000_000) * 1_000_000;
            agg.entry((t, g))
                .or_default()
                .add(r, d[2].as_ref().map(|x| x[0] != 0));
        }
        files.write(&table, &rows, raw_columns());
        drop(rows);
        let mut state = vec![];
        let mut hist = vec![];
        let mut chart = BTreeMap::<i64, (i64, i64, f64, bool, i64, i64)>::new();
        for ((t, g), s) in agg {
            state.push(s.row(t, g, false));
            hist.push(hist_row(t, g, &s));
            let x = chart.entry(t).or_default();
            x.0 += s.count;
            x.1 += s.errors;
            if s.n[0] > 0 {
                x.2 += s.sum[0] as f64 / s.n[0] as f64 * s.count as f64;
                x.3 = true
            }
            x.4 += s.sum[0];
            x.5 += s.n[0];
            totals.entry(g).or_default().merge(&s);
        }
        files.write("aggregate_state", &state, stats::columns(false));
        files.write("histograms_1s", &hist, hist_columns());
        let chart: Vec<Row> = chart
            .into_iter()
            .map(|(t, (n, e, sum, has, s, c))| {
                vec![
                    i64cell(t),
                    i64cell(n),
                    i64cell(e),
                    if has {
                        Some(sum.to_be_bytes().to_vec())
                    } else {
                        None
                    },
                    i64cell(s),
                    i64cell(c),
                ]
            })
            .collect();
        files.write(
            "chart_index",
            &chart,
            columns(&[
                ("bucket", "timestamp with time zone"),
                ("count", "bigint"),
                ("errors", "bigint"),
                ("legacy_weighted_sum", "double precision"),
                ("rt_sum", "bigint"),
                ("rt_n", "bigint"),
            ]),
        );
    }
}
#[cfg(any(test, feature = "experiments"))]
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
fn query(files: &Files, groups: &[Row], name: &str) -> Value {
    match name {
        "full_chart" => {
            let mut chart = BTreeMap::<i64, (i64, i64, f64, bool)>::new();
            files.scan("chart_index", |r| {
                let x = chart.entry(int64(&r[0])).or_default();
                x.0 += int64(&r[1]);
                x.1 += int64(&r[2]);
                if let Some(v) = &r[3] {
                    x.2 += f64::from_be_bytes(v.as_slice().try_into().unwrap());
                    x.3 = true
                }
            });
            json!(
                chart
                    .into_iter()
                    .map(|(t, (n, e, s, h))| json!([
                        t,
                        n,
                        e,
                        if h { Some(s / n as f64) } else { None }
                    ]))
                    .collect::<Vec<_>>()
            )
        }
        "filtered_summary" => {
            let key = groups.iter().filter_map(|g| g[0].as_ref()).min().cloned();
            let mut s = Stats::default();
            files.scan("run_state", |r| {
                if groups[i32v(r[1].as_ref().unwrap()) as usize][0] == key {
                    s.merge(&Stats::from_row(&r, false))
                }
            });
            json!(if s.count > 0 {
                vec![json!([
                    text(&key),
                    s.count,
                    if s.n[0] > 0 { Some(s.sum[0]) } else { None },
                    s.errors
                ])]
            } else {
                vec![]
            })
        }
        "successful_percentiles" => {
            let mut result = BTreeMap::new();
            files.scan("run_histograms", |r| {
                let n = int64(&r[4]);
                if n > 0 {
                    let g = &groups[i32v(r[1].as_ref().unwrap()) as usize];
                    result.insert(
                        g.clone(),
                        json!([
                            text(&g[0]),
                            text(&g[1]),
                            n,
                            stats::percentiles(&stats::hist_decode(r[3].as_ref().unwrap()))
                        ]),
                    );
                }
            });
            json!(result.into_values().collect::<Vec<_>>())
        }
        _ => panic!("query"),
    }
}
#[cfg(feature = "experiments")]
fn current_memory() -> Value {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let read = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|v| v.split_whitespace().next())
            .and_then(|n| n.parse::<u64>().ok())
            .map(|n| n * 1024)
    };
    json!({"rss_bytes":read("VmRSS:"),"anonymous_bytes":read("RssAnon:")})
}
#[cfg(feature = "experiments")]
#[path = "../experiments/series.rs"]
pub(crate) mod experiment;
#[cfg(feature = "server")]
pub(crate) fn serve_generic(args: &[String]) {
    http::generic(args);
}
#[cfg(feature = "server")]
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(crate) fn serve(args: &[String]) { live::service(args); }
pub(crate) fn probe() { operations::probe(); }
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(crate) fn inspect(path: &Path) -> Value { live::inspect_full(path) }
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
pub(crate) fn optimize(args: &[String]) { live::optimize(args); }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn oversized_physical_block_splits_and_roundtrips_boundary_rows() {
        let out=std::env::temp_dir().join(format!("bt-db-row-bound-{}",std::process::id()));
        fs::create_dir(&out).unwrap();
        let mut files=Files{shared_segments:false,segment:None,out:out.clone(),mode:"breaktest-db".into(),level:3,open:BTreeMap::new(),entries:vec![],schemas:BTreeMap::new(),blocks:vec![]};
        let mut rows=vec![vec![None];codec::MAX_ROWS+1];
        rows[codec::MAX_ROWS-1][0]=i64cell(i64::MAX);
        rows[codec::MAX_ROWS][0]=i64cell(i64::MIN);
        files.write("values",&rows,columns(&[("value","bigint")]));
        files.close("values");
        assert_eq!(files.blocks.iter().map(|b|b["rows"].as_u64().unwrap()).collect::<Vec<_>>(),vec![codec::MAX_ROWS as u64,1]);
        let mut n=0;
        files.scan("values",|row|{assert_eq!(row,rows[n]);n+=1;});
        assert_eq!(n,rows.len());
        let mut f=File::open(&files.entries[0].1).unwrap();
        let first=codec::numeric_block(&mut f,&[0]);assert_eq!(first.0[0].len(),codec::MAX_ROWS);assert_eq!(first.0[0].last(),Some(&Some(i64::MAX)));
        let second=codec::numeric_block(&mut f,&[0]);assert_eq!(second.0[0],vec![Some(i64::MIN)]);
        fs::remove_dir_all(out).unwrap();
    }
    #[test]
    #[cfg(any(feature = "breaktest", not(feature = "generic")))]
    fn aggregate_queries_reopen_files_and_preserve_null_semantics() {
        for mode in if cfg!(feature = "experiments") { vec!["breaktest-db", "parquet"] } else { vec!["breaktest-db"] } {
            for level in [1, 3] {
                let out = std::env::temp_dir()
                    .join(format!("bt-db-query-{}-{mode}-{level}", std::process::id()));
                fs::create_dir(&out).unwrap();
                let mut files = Files {
                    shared_segments: false,
                    segment: None,
                    out: out.clone(),
                    mode: mode.into(),
                    level,
                    open: BTreeMap::new(),
                    entries: vec![],
                    schemas: BTreeMap::new(),
        blocks: vec![],
                };
                let groups = vec![
                    vec![Some(b"a".to_vec()), None],
                    vec![Some(b"a".to_vec()), Some(b"transaction".to_vec())],
                ];
                let mut a = Stats::default();
                let mut b = Stats::default();
                a.add(
                    &vec![i64cell(-1), i32cell(0), None, None, None, None, i32cell(1)],
                    Some(true),
                );
                a.add(&vec![None; 7], Some(true));
                b.add(
                    &vec![i64cell(1), i32cell(1), None, None, None, None, i32cell(100)],
                    Some(false),
                );
                files.write(
                    "run_state",
                    &[a.row(0, 0, false), b.row(0, 1, false)],
                    stats::columns(false),
                );
                files.write(
                    "run_histograms",
                    &[hist_row(0, 0, &a), hist_row(0, 1, &b)],
                    hist_columns(),
                );
                for n in files.open.keys().cloned().collect::<Vec<_>>() {
                    files.close(&n)
                }
                assert_eq!(
                    query(&files, &groups, "filtered_summary"),
                    json!([["a", 3, 101, 1]])
                );
                assert_eq!(
                    query(&files, &groups, "successful_percentiles"),
                    json!([["a", null, 2, [1., 1., 1., 1., 1.]]])
                );
                dict_write(&out.join("groups.zstd"), &groups, level);
                assert_eq!(dict_read(&out.join("groups.zstd")), groups);
                fs::remove_dir_all(out).unwrap();
            }
        }
    }
}

#[cfg(feature = "histogram-bench")]
pub fn histogram_replay(a:&[String]) {live::histogram_bench::run(a);}

#[cfg(feature = "histogram-bench")]
pub fn histogram_prepare_cardinality(a:&[String]) {live::histogram_cardinality::prepare(a);}
#[cfg(feature = "histogram-bench")]
pub fn histogram_cardinality(a:&[String]) {live::histogram_cardinality::run(a);}
