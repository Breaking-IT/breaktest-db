//! Isolated v2 experiment. Payload files are compressed and immutable after checkpoint.
use super::*;
pub(super) mod aggregate;
mod compact;
mod service;
#[derive(Clone)]
struct Entry {
    table: String,
    path: PathBuf,
    first: i64,
    last: i64,
    bytes: u64,
    sha256: String,
}
struct Store {
    out: PathBuf,
    mode: String,
    man: Value,
    entries: Vec<Entry>,
    active: HashMap<
        String,
        (
            i64,
            i64,
            PathBuf,
            Option<File>,
            Option<SerializedFileWriter<File>>,
        ),
    >,
    generation: u64,
    coverage: Value,
    incarnation: String,
    gaps: Vec<Value>,
    live: BTreeMap<i64, (i64, f64, i64)>,
}
impl Store {
    fn new(out: &Path, mode: &str, man: Value) -> Self {
        assert!(mode == "breaktest-db" || mode == "parquet");
        fs::create_dir_all(out).unwrap();
        Self {
            out: out.into(),
            mode: mode.into(),
            man,
            entries: vec![],
            active: HashMap::new(),
            generation: 0,
            coverage: json!({}),
            incarnation: format!(
                "{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ),
            gaps: vec![],
            live: BTreeMap::new(),
        }
    }
    fn live_add(&mut self, rows: &[Row]) {
        for r in rows {
            let t = i64v(r[0].as_ref().unwrap());
            let a = self.live.entry(t).or_default();
            a.0 += i64v(r[7].as_ref().unwrap());
            if let Some(v) = &r[4] {
                a.1 += std::str::from_utf8(v).unwrap().parse::<f64>().unwrap();
                a.2 += 1;
            }
        }
        while self.live.len() > 10 {
            self.live.pop_first();
        }
    }
    fn live_snapshot(&self) -> Value {
        json!({"incarnation":self.incarnation,"generation":self.generation.checked_sub(1),"gaps":self.gaps,"rows":self.live.iter().map(|(t,(n,sum,groups))|json!([t,n,if *groups>0{Some(sum/(*groups as f64))}else{None}])).collect::<Vec<_>>()})
    }
    fn columns(&self, t: &str) -> Vec<(String, String)> {
        if t == "requests_aggregated_1s" {
            aggregate::columns()
        } else {
            cols(&self.man, t)
        }
    }
    fn append(&mut self, t: &str, second: i64, rows: &[Row]) {
        if rows.is_empty() {
            return;
        }
        let columns = self.columns(t);
        let mode = self.mode.clone();
        let out = self.out.clone();
        let generation = self.generation;
        let a = self.active.entry(t.into()).or_insert_with(|| {
            let p = out.join(format!(
                "{t}-{generation}.{}",
                if mode == "breaktest-db" { "btc" } else { "parquet" }
            ));
            let (f, w) = if mode == "breaktest-db" {
                (
                    Some(
                        File::options()
                            .write(true)
                            .create_new(true)
                            .open(&p)
                            .unwrap(),
                    ),
                    None,
                )
            } else {
                (None, Some(parquet_new(&p, &columns)))
            };
            (second, second, p, f, w)
        });
        a.1 = a.1.max(second);
        a.0 = a.0.min(second);
        if mode == "breaktest-db" {
            compact::write(a.3.as_mut().unwrap(), rows, &columns)
        } else {
            parquet_append(a.4.as_mut().unwrap(), rows, &columns)
        }
    }
    fn second(&mut self, groups: BTreeMap<String, Vec<Row>>, second: i64) {
        if let Some(raw) = groups.get("requests_raw") {
            let agg = aggregate::rows(raw, &self.columns("requests_raw"));
            self.live_add(&agg);
            self.append("requests_aggregated_1s", second, &agg);
        }
        for (t, rows) in groups {
            self.append(&t, second, &rows)
        }
    }
    fn checkpoint(&mut self) {
        for (t, (first, last, path, f, w)) in self.active.drain() {
            drop(f);
            if let Some(w) = w {
                w.close().unwrap();
            }
            File::open(&path).unwrap().sync_all().unwrap();
            let bytes = fs::metadata(&path).unwrap().len();
            let sha256 = file_hash(&path);
            self.entries.push(Entry {
                bytes,
                sha256,
                table: t,
                path,
                first,
                last,
            });
        }
        File::open(&self.out).unwrap().sync_all().unwrap();
        crash_point("dependencies", self.generation);
        let files:Vec<_>=self.entries.iter().map(|e|json!({"table":e.table,"file":e.path.file_name().unwrap().to_str().unwrap(),"first":e.first,"last":e.last,"bytes":e.bytes,"sha256":e.sha256})).collect();
        let v = json!({"format":2,"generation":self.generation,"mode":self.mode,"files":files,"coverage":self.coverage,"incarnation":self.incarnation,"gaps":self.gaps,"columns":self.man["fixture_manifest"]["tables"],"aggregate_columns":aggregate::columns(),"timestamp":"PG microseconds since 2000-01-01 UTC","numeric":"PostgreSQL integer AVG decimal text, stored as typed numeric logical values"});
        let tmp = self.out.join(format!("checkpoint-{}.tmp", self.generation));
        let mut manifest = File::options()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .unwrap();
        manifest
            .write_all(&serde_json::to_vec(&v).unwrap())
            .unwrap();
        manifest.sync_all().unwrap();
        drop(manifest);
        crash_point("manifest", self.generation);
        let dst = self
            .out
            .join(format!("checkpoint-{}.json", self.generation));
        fs::rename(tmp, dst).unwrap();
        crash_point("publish", self.generation);
        File::open(&self.out).unwrap().sync_all().unwrap();
        self.generation += 1;
    }
    fn scan(&self, table: &str, mut consume: impl FnMut(Row)) {
        for e in self.entries.iter().filter(|e| e.table == table) {
            if self.mode == "breaktest-db" {
                compact::read(&e.path, &mut consume)
            } else {
                for row in parquet_read(&e.path) {
                    consume(row)
                }
            }
        }
    }
    fn recover(out: &Path, mode: &str, man: Value) -> Self {
        let mut s = Self::new(out, mode, man);
        let mut checkpoints: Vec<_> = fs::read_dir(out)
            .unwrap()
            .filter_map(|e| {
                let p = e.unwrap().path();
                if p.extension().and_then(|x| x.to_str()) != Some("json") {
                    return None;
                }
                let n = p
                    .file_stem()?
                    .to_str()?
                    .strip_prefix("checkpoint-")?
                    .parse::<u64>()
                    .ok()?;
                Some((n, p))
            })
            .collect();
        checkpoints.sort_by_key(|x| std::cmp::Reverse(x.0));
        let mut retained = false;
        for (_, p) in &checkpoints {
            let Ok(v) = serde_json::from_slice::<Value>(&fs::read(p).unwrap()) else {
                continue;
            };
            if v["format"] != 2
                || !v["files"].is_array()
                || !v["gaps"].is_array()
                || !v["coverage"].is_object()
            {
                continue;
            }
            if v["mode"] != mode {
                panic!("mode mismatch")
            };
            let valid = v["files"].as_array().unwrap().iter().all(|f| {
                let Some(name) = f["file"].as_str() else {
                    return false;
                };
                if !f["bytes"].is_u64()
                    || !f["sha256"].is_string()
                    || !f["table"].is_string()
                    || !f["first"].is_i64()
                    || !f["last"].is_i64()
                {
                    return false;
                }
                if Path::new(name).file_name().and_then(|n| n.to_str()) != Some(name) {
                    return false;
                }
                let p = out.join(name);
                p.exists()
                    && fs::metadata(&p).unwrap().len() == f["bytes"].as_u64().unwrap()
                    && file_hash(&p) == f["sha256"]
            });
            if !valid {
                continue;
            }
            for f in v["files"].as_array().unwrap() {
                s.entries.push(Entry {
                    bytes: f["bytes"].as_u64().unwrap(),
                    sha256: f["sha256"].as_str().unwrap().into(),
                    table: f["table"].as_str().unwrap().into(),
                    path: out.join(f["file"].as_str().unwrap()),
                    first: f["first"].as_i64().unwrap(),
                    last: f["last"].as_i64().unwrap(),
                })
            }
            s.coverage = v["coverage"].clone();
            s.gaps = v["gaps"].as_array().unwrap().clone();
            s.generation = checkpoints[0].0 + 1;
            retained = true;
            break;
        }
        // No tail salvage. A new incarnation cannot infer absent accepted receipts: unknown until reconciliation.
        if !retained {
            panic!("No usable checkpoint; unrecoverable")
        };
        s.gaps.push(json!({"kind":"unknown","reason":"restart: accepted tail may be absent; reconcile source receipts","scope":"run"}));
        // Preserve old generations and their files; choose fresh generation names above all previous files.
        for e in fs::read_dir(out).unwrap() {
            let p = e.unwrap().path();
            if let Some(n) = p
                .file_stem()
                .and_then(|x| x.to_str())
                .and_then(|x| x.rsplit('-').next())
                .and_then(|x| x.parse::<u64>().ok())
            {
                s.generation = s.generation.max(n + 1)
            }
        }
        let mut live = BTreeMap::<i64, (i64, f64, i64)>::new();
        s.scan("requests_aggregated_1s", |r| {
            let t = i64v(r[0].as_ref().unwrap());
            let a = live.entry(t).or_default();
            a.0 += i64v(r[7].as_ref().unwrap());
            if let Some(v) = &r[4] {
                a.1 += std::str::from_utf8(v).unwrap().parse::<f64>().unwrap();
                a.2 += 1;
            }
            while live.len() > 10 {
                live.pop_first();
            }
        });
        s.live = live;
        s
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn null_aggregates_location_and_percentile_semantics() {
        let p = std::env::temp_dir().join(format!("bt-null-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        let names = [
            ("time", "timestamp with time zone"),
            ("run_id", "text"),
            ("location", "text"),
            ("transaction_name", "text"),
            ("sampler_name", "text"),
            ("success", "boolean"),
            ("request_size", "integer"),
            ("response_size", "integer"),
            ("response_connect_time", "integer"),
            ("response_latency", "integer"),
            ("response_time", "integer"),
        ];
        let columns: Vec<_> = names
            .iter()
            .map(|(n, t)| (n.to_string(), t.to_string()))
            .collect();
        let man = json!({"fixture_manifest":{"tables":{"requests_raw":{"columns":names.iter().map(|(n,t)|json!({"column_name":n,"data_type":t})).collect::<Vec<_>>()}}}});
        let r = vec![
            Some((-1i64).to_be_bytes().to_vec()),
            Some(b"run".to_vec()),
            Some(b"a".to_vec()),
            None,
            Some(b"sampler".to_vec()),
            Some(vec![1]),
            None,
            None,
            None,
            None,
            None,
        ];
        let mut r2 = r.clone();
        r2[2] = Some(b"other location".to_vec());
        let rs = vec![r, r2];
        let a = aggregate::rows(&rs, &columns);
        assert_eq!(a.len(), 1);
        assert_eq!(i64v(a[0][0].as_ref().unwrap()), -1000000);
        assert_eq!(i64v(a[0][7].as_ref().unwrap()), 2);
        assert!(a[0][4].is_none() && a[0][9].is_none());
        let mut store = Store::new(&p, "breaktest-db", man);
        store.append("requests_raw", 1, &rs);
        store.checkpoint();
        assert!(query(&store, "successful_percentiles")[0][3].is_null());
        fs::remove_dir_all(p).unwrap();
    }
    #[test]
    fn coherent_recovery_discards_tail_and_falls_back() {
        for mode in ["breaktest-db", "parquet"] {
            let p = std::env::temp_dir().join(format!("bt-v2-{}-{mode}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            let man = json!({"fixture_manifest":{"tables":{"requests_raw":{"columns":[{"column_name":"time","data_type":"timestamp with time zone"}]}}}});
            let mut s = Store::new(&p, mode, man.clone());
            s.append(
                "requests_raw",
                1,
                &[vec![Some(1i64.to_be_bytes().to_vec())]],
            );
            s.coverage = json!({"lanes":[1]});
            s.checkpoint();
            let original = file_hash(&s.entries[0].path);
            s.append(
                "requests_raw",
                2,
                &[vec![Some(2i64.to_be_bytes().to_vec())]],
            );
            s.coverage = json!({"lanes":[2]});
            s.checkpoint();
            fs::write(p.join("checkpoint-1.json"), b"torn manifest").unwrap();
            let recovered = Store::recover(&p, mode, man);
            assert_eq!(recovered.coverage["lanes"], json!([1]));
            let mut kept = vec![];
            recovered.scan("requests_raw", |r| kept.push(r));
            assert_eq!(kept.len(), 1);
            assert_eq!(file_hash(&recovered.entries[0].path), original);
            assert!(!recovered.gaps.is_empty());
            fs::remove_dir_all(p).unwrap();
        }
    }
}
fn crash_point(stage: &str, generation: u64) {
    if std::env::var("BT_LAB_CRASH_STAGE").ok().as_deref() == Some(stage)
        && std::env::var("BT_LAB_CRASH_GENERATION")
            .ok()
            .and_then(|x| x.parse().ok())
            == Some(generation)
    {
        std::process::abort();
    }
}
fn file_hash(p: &Path) -> String {
    let mut f = File::open(p).unwrap();
    let mut h = Sha256::new();
    let mut b = [0; 65536];
    loop {
        let n = f.read(&mut b).unwrap();
        if n == 0 {
            break;
        }
        h.update(&b[..n]);
    }
    hex::encode(h.finalize())
}
fn query(s: &Store, name: &str) -> Value {
    match name {
        "full_chart" => {
            let mut g = BTreeMap::<i64, (i64, i64, f64, bool)>::new();
            s.scan("requests_aggregated_1s", |r| {
                let x = g.entry(i64v(r[0].as_ref().unwrap())).or_default();
                let n = i64v(r[7].as_ref().unwrap());
                x.0 += n;
                x.1 += i64v(r[8].as_ref().unwrap());
                if let Some(v) = &r[4] {
                    x.2 += std::str::from_utf8(v).unwrap().parse::<f64>().unwrap() * n as f64;
                    x.3 = true
                }
            });
            json!(
                g.into_iter()
                    .map(|(t, (n, e, sum, has))| json!([
                        t,
                        n,
                        e,
                        if has { Some(sum / n as f64) } else { None }
                    ]))
                    .collect::<Vec<_>>()
            )
        }
        "successful_percentiles" => {
            let c = s.columns("requests_raw");
            let idx = |n: &str| c.iter().position(|(x, _)| x == n).unwrap();
            let (si, tr, rt, su) = (
                idx("sampler_name"),
                idx("transaction_name"),
                idx("response_time"),
                idx("success"),
            );
            let mut g = BTreeMap::<Row, (i64, Vec<i32>)>::new();
            s.scan("requests_raw", |r| {
                if r[su].as_deref() == Some(&[1]) {
                    let a = g.entry(vec![r[si].clone(), r[tr].clone()]).or_default();
                    a.0 += 1;
                    if let Some(v) = &r[rt] {
                        a.1.push(i32v(v))
                    }
                }
            });
            json!(
                g.into_iter()
                    .map(|(k, (n, mut v))| {
                        v.sort_unstable();
                        let p: Vec<_> = [0.5, 0.75, 0.90, 0.95, 0.99]
                            .iter()
                            .map(|q| {
                                if v.is_empty() {
                                    None
                                } else {
                                    let x = q * (v.len() - 1) as f64;
                                    let lo = x.floor() as usize;
                                    let hi = x.ceil() as usize;
                                    Some(
                                        v[lo] as f64
                                            + (x - lo as f64) * (v[hi] as f64 - v[lo] as f64),
                                    )
                                }
                            })
                            .collect();
                        json!([
                            text_cell(&k[0]),
                            text_cell(&k[1]),
                            n,
                            if v.is_empty() { Value::Null } else { json!(p) }
                        ])
                    })
                    .collect::<Vec<_>>()
            )
        }
        "filtered_summary" => {
            let c = s.columns("requests_raw");
            let idx = |n: &str| c.iter().position(|(x, _)| x == n).unwrap();
            let (si, rt, su) = (idx("sampler_name"), idx("response_time"), idx("success"));
            let mut groups = BTreeMap::<Vec<u8>, (i64, i64, i64, bool)>::new();
            s.scan("requests_raw", |r| {
                let a = groups.entry(r[si].clone().unwrap()).or_default();
                a.0 += 1;
                if let Some(v) = &r[rt] {
                    a.1 += i32v(v) as i64;
                    a.3 = true
                }
                if r[su].as_deref() == Some(&[0]) {
                    a.2 += 1
                }
            });
            json!(
                groups
                    .into_iter()
                    .take(1)
                    .map(|(k, (n, sum, e, has))| json!([
                        String::from_utf8(k).unwrap(),
                        n,
                        if has { Some(sum) } else { None },
                        e
                    ]))
                    .collect::<Vec<_>>()
            )
        }
        "errors" => {
            let c = s.columns("requests_error");
            let code = c.iter().position(|(n, _)| n == "response_code").unwrap();
            let data = c.iter().position(|(n, _)| n == "response_data").unwrap();
            let mut g = BTreeMap::<Option<Vec<u8>>, (i64, i64, bool)>::new();
            s.scan("requests_error", |r| {
                let a = g.entry(r[code].clone()).or_default();
                a.0 += 1;
                if let Some(v) = &r[data] {
                    a.1 += std::str::from_utf8(v).unwrap().chars().count() as i64;
                    a.2 = true
                }
            });
            json!(
                g.into_iter()
                    .map(|(k, (n, len, has))| json!([
                        text_cell(&k),
                        n,
                        if has { Some(len) } else { None }
                    ]))
                    .collect::<Vec<_>>()
            )
        }
        _ => panic!("Unknown query"),
    }
}
fn text_cell(v: &Option<Vec<u8>>) -> Option<String> {
    v.as_ref().map(|v| String::from_utf8(v.clone()).unwrap())
}
fn fingerprints(s: &Store) -> Value {
    let mut f = BTreeMap::new();
    for t in s.man["fingerprints"].as_object().unwrap().keys() {
        let mut a = Finger::default();
        s.scan(t, |r| a.add(&r));
        f.insert(t.clone(), a.value());
    }
    let mut a = Finger::default();
    s.scan("requests_aggregated_1s", |r| a.add(&r));
    json!({"raw":f,"aggregate":a.value()})
}
fn verify(s: &Store) -> Value {
    let v = fingerprints(s);
    for (t, f) in s.man["fingerprints"].as_object().unwrap() {
        assert_eq!(v["raw"][t], *f, "{t}")
    }
    v
}
fn queries(s: &Store) -> Value {
    let mut q = serde_json::Map::new();
    for name in [
        "full_chart",
        "successful_percentiles",
        "filtered_summary",
        "errors",
    ] {
        let mut times = vec![];
        let mut result = Value::Null;
        for _ in 0..3 {
            let t = Instant::now();
            result = query(s, name);
            times.push(t.elapsed().as_secs_f64());
        }
        q.insert(name.into(), json!({"seconds":times,"result":result}));
    }
    Value::Object(q)
}
use crate::wire::{decode, decode_limit};
pub fn main() {
    let a: Vec<_> = std::env::args().collect();
    if a[2] == "serve" {
        service::main(&a[3..]);
        return;
    }
    assert_eq!(a.len(), 6, "v2 offline prepared out mode");
    let input = Path::new(&a[3]);
    let out = Path::new(&a[4]);
    assert!(!out.exists());
    let man: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    let mut s = Store::new(out, &a[5], man.clone());
    let mut items: Vec<_> = man["items"].as_array().unwrap().iter().collect();
    items.sort_by(|a, b| {
        a["due_seconds"]
            .as_f64()
            .unwrap()
            .total_cmp(&b["due_seconds"].as_f64().unwrap())
    });
    let before = usage();
    let start = Instant::now();
    let mut second = -1i64;
    let mut groups = BTreeMap::<String, Vec<Row>>::new();
    let mut memory = 0;
    for item in items {
        let next = item["due_seconds"].as_f64().unwrap() as i64;
        if second >= 0 && next != second {
            s.second(std::mem::take(&mut groups), second);
            memory = 0;
            if second / 30 != next / 30 {
                s.checkpoint()
            }
        }
        second = next;
        let path = input.join(item["file"].as_str().unwrap());
        assert_eq!(file_hash(&path), item["sha256"]);
        for (t, rows) in decode(&fs::read(path).unwrap(), &man) {
            memory += service::charge(&rows);
            assert!(memory <= service::BUDGET);
            groups.entry(t).or_default().extend(rows);
        }
    }
    s.second(groups, second);
    s.checkpoint();
    let elapsed = start.elapsed().as_secs_f64();
    let encoded = usage();
    let validation = verify(&s);
    let q = queries(&s);
    let mut sizes = BTreeMap::<String, u64>::new();
    for e in &s.entries {
        *sizes.entry(e.table.clone()).or_default() += fs::metadata(&e.path).unwrap().len();
    }
    use std::os::unix::fs::MetadataExt;
    let allocated: u64 = fs::read_dir(out)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().blocks() * 512)
        .sum();
    let metadata: u64 = fs::read_dir(out)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "json")
        })
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum();
    let report = json!({"mode":s.mode,"encode_wall_seconds":elapsed,"encode_cpu_seconds":encoded["cpu_seconds"].as_f64().unwrap()-before["cpu_seconds"].as_f64().unwrap(),"encode_usage":encoded,"logical_bytes":sizes,"metadata_bytes":metadata,"allocated_bytes":allocated,"files":s.entries.len(),"validation":validation,"queries":q,"scope":"Offline exact CAGG schema probe; decimal means; full-scan warm queries; checkpoint metadata included; not production parity"});
    fs::write(
        out.join("report.json"),
        serde_json::to_vec_pretty(&report).unwrap(),
    )
    .unwrap();
    println!(
        "{}",
        json!({"status":"passed","encode_wall_seconds":elapsed,"logical_bytes":sizes})
    );
}
