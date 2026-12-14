//! Direct Java writer interoperability experiment. Single producer, final barrier only.
//! Separate from v2 recovery and from future sequence-backed live watermarks.
use super::*;
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
const WIRE_LIMIT: usize = 8 * 1024 * 1024;
const DECODE_LIMIT: usize = 32 * 1024 * 1024;
struct State {
    files: Files,
    man: Value,
    token: String,
    series: Dict,
    groups: Dict,
    stats: BTreeMap<(i64, u32), Stats>,
    raw: BTreeMap<String, Vec<Row>>,
    counts: BTreeMap<String, u64>,
    expected: BTreeMap<String, Finger>,
    seq: u64,
    last_hash: String,
    sealed: bool,
    wire: u64,
    pending_charge: usize,
    peak_charge: usize,
    bins: usize,
    dict_charge: usize,
    last_flush: Instant,
    accepted_samples: u64,
    connections: u64,
    start: Instant,
}
impl State {
    fn flush_raw(&mut self) {
        for (t, mut rows) in std::mem::take(&mut self.raw) {
            let c = if t == "requests_raw" {
                rows.sort_unstable_by_key(|r| (i32v(r[1].as_ref().unwrap()), int64(&r[0])));
                raw_columns()
            } else {
                cols(&self.man, &t)
            };
            self.files.write(&t, &rows, c);
        }
        self.pending_charge = 0;
        self.last_flush = Instant::now();
    }
    fn accept(&mut self, seq: u64, boundary: &str, body: &[u8]) -> Result<(), (u16, String)> {
        let hash = hex::encode(Sha256::digest([boundary.as_bytes(), body].concat()));
        if seq == self.seq && hash == self.last_hash {
            return Ok(());
        }
        if self.sealed || seq != self.seq + 1 {
            return Err((409, "sequence mismatch or sealed run".into()));
        }
        let mut man = self.man.clone();
        man["boundary"] = json!(boundary);
        let decoded = std::panic::catch_unwind(|| {
            crate::wire::decode_window(body, &man, DECODE_LIMIT, 18)
        })
        .map_err(|_| (400, "invalid binary batch".into()))?;
        let raw_n = decoded.get("requests_raw").map_or(0, Vec::len);
        let bytes: usize = decoded
            .values()
            .flatten()
            .flat_map(|r| r.iter().flatten())
            .map(Vec::len)
            .sum();
        // Conservative admission: reject the entire request before any changes.
        if self.stats.len() + raw_n > 100_000
            || self.bins + raw_n * 2 > 1_000_000
            || self.dict_charge + bytes + raw_n * 512 > 64 * 1024 * 1024
        {
            return Err((
                429,
                "interoperability-probe state budget; no samples accepted".into(),
            ));
        }
        for (t, rows) in decoded {
            for r in rows {
                self.expected.entry(t.clone()).or_default().add(&r);
                *self.counts.entry(t.clone()).or_default() += 1;
                let r = if t == "requests_raw" {
                    let key = [4, 3, 5, 8, 2].map(|i| r[i].clone()).to_vec();
                    if !self.series.ids.contains_key(&key) {
                        self.dict_charge += key.iter().flatten().map(Vec::len).sum::<usize>() + 256;
                    }
                    let id = self.series.intern(key);
                    let g = self.groups.intern(vec![r[4].clone(), r[3].clone()]);
                    let success = r[5].as_ref().map(|x| x[0] != 0);
                    let row = vec![
                        r[0].clone(),
                        i32cell(id as i32),
                        r[6].clone(),
                        r[7].clone(),
                        r[9].clone(),
                        r[10].clone(),
                        r[11].clone(),
                    ];
                    let st = self
                        .stats
                        .entry((int64(&r[0]).div_euclid(1_000_000) * 1_000_000, g))
                        .or_default();
                    let before = st.all.len() + st.success.len();
                    st.add(&row, success);
                    self.bins += st.all.len() + st.success.len() - before;
                    self.accepted_samples += 1;
                    row
                } else {
                    r
                };
                self.pending_charge +=
                    24 + r.len() * 24 + r.iter().flatten().map(Vec::len).sum::<usize>();
                self.peak_charge = self.peak_charge.max(self.pending_charge);
                self.raw.entry(t.clone()).or_default().push(r);
                if self.pending_charge >= 32 * 1024 * 1024 {
                    self.flush_raw();
                }
            }
        }
        if self.last_flush.elapsed().as_secs() >= 10 {
            self.flush_raw();
        }
        self.seq = seq;
        self.last_hash = hash;
        self.wire += body.len() as u64;
        Ok(())
    }
    fn status(&self) -> Value {
        json!({"accepted_sequence":self.seq,"sealed":self.sealed,"counts":self.counts,"wire_bytes":self.wire,"aggregate_record_updates":self.accepted_samples,"pending_row_charge":self.pending_charge,"peak_pending_row_charge":self.peak_charge,"histogram_bins":self.bins,"connections":self.connections,"usage":usage(),"elapsed_seconds":self.start.elapsed().as_secs_f64(),"watermark_mode":"final producer barrier only; per-second live completeness unavailable"})
    }
    fn finish(&mut self, seq: u64) -> Result<(), (u16, String)> {
        if seq != self.seq {
            return Err((409, "finish sequence mismatch".into()));
        }
        if self.sealed {
            return Ok(());
        }
        self.flush_raw();
        let state: Vec<_> = self
            .stats
            .iter()
            .map(|(&(t, g), s)| s.row(t, g, false))
            .collect();
        // Bounded state probe; chunk output to keep per-column codec buffers small.
        for chunk in state.chunks(10_000) {
            self.files
                .write("aggregate_state", chunk, stats::columns(false));
        }
        let hist: Vec<_> = self
            .stats
            .iter()
            .map(|(&(t, g), s)| hist_row(t, g, s))
            .collect();
        for chunk in hist.chunks(10_000) {
            self.files.write("histograms_1s", chunk, hist_columns());
        }
        let mut totals = BTreeMap::<u32, Stats>::new();
        for (&(t, g), s) in &self.stats {
            let _ = t;
            totals.entry(g).or_default().merge(s);
        }
        self.files.write(
            "run_state",
            &totals
                .iter()
                .map(|(&g, s)| s.row(0, g, false))
                .collect::<Vec<_>>(),
            stats::columns(false),
        );
        self.files.write(
            "run_histograms",
            &totals
                .iter()
                .map(|(&g, s)| hist_row(0, g, s))
                .collect::<Vec<_>>(),
            hist_columns(),
        );
        for name in self.files.open.keys().cloned().collect::<Vec<_>>() {
            self.files.close(&name)
        }
        let out = &self.files.out;
        dict_write(&out.join("series.zstd"), &self.series.rows, 3);
        dict_write(&out.join("groups.zstd"), &self.groups.rows, 3);
        let entries:Vec<_>=self.files.entries.iter().map(|(t,p)|json!({"stream":t,"file":p.file_name().unwrap().to_str().unwrap(),"bytes":fs::metadata(p).unwrap().len()})).collect();
        let manifest = json!({"version":"jmeter-probe-1","timestamp_epoch":"2000-01-01T00:00:00Z","timestamp_unit":"microseconds","index_version":3,"block_index":self.files.persist_index(),"run_id":self.man["fixture_manifest"]["run_id"],"schemas":self.files.schemas,"files":entries,"counts":self.counts,"fingerprints":self.expected.iter().map(|(t,f)|(t.clone(),f.value())).collect::<BTreeMap<_,_>>(),"accepted_sequence":self.seq,"scope":"single producer; final barrier; no crash-resume contract"});
        fs::write(
            out.join("manifest.json"),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
        File::open(out.join("manifest.json"))
            .unwrap()
            .sync_all()
            .unwrap();
        File::open(out).unwrap().sync_all().unwrap();
        self.sealed = true;
        fs::write(
            out.join("ingestion-report.json"),
            serde_json::to_vec_pretty(&self.status()).unwrap(),
        )
        .unwrap();
        Ok(())
    }
}
fn header<'a>(h: &'a HashMap<String, String>, k: &str) -> Result<&'a str, (u16, String)> {
    h.get(k)
        .map(String::as_str)
        .ok_or((400, format!("missing {k}")))
}
fn handle(
    s: &mut State,
    path: &str,
    h: &HashMap<String, String>,
    body: &[u8],
) -> Result<Vec<u8>, (u16, String)> {
    if header(h, "authorization")? != format!("Bearer {}", s.token) {
        return Err((403, "token".into()));
    }
    if path == "/status" {
        return Ok(serde_json::to_vec(&s.status()).unwrap());
    }
    if header(h, "x-run-id")? != s.man["fixture_manifest"]["run_id"].as_str().unwrap() {
        return Err((409, "run id mismatch".into()));
    }
    let seq = header(h, "x-sequence")?
        .parse::<u64>()
        .map_err(|_| (400, "sequence".into()))?;
    match path {
        "/ingest/batch" => {
            if header(h, "content-encoding")? != "zstd" {
                return Err((415, "zstd required".into()));
            }
            let boundary = header(h, "content-type")?
                .strip_prefix("multipart/mixed; boundary=")
                .ok_or((400, "multipart boundary".into()))?;
            if boundary.len() > 128
                || !boundary
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return Err((400, "boundary".into()));
            }
            s.accept(seq, boundary, body)?;
        }
        "/finish" => {
            if !body.is_empty() {
                return Err((400, "finish body".into()));
            }
            s.finish(seq)?;
        }
        _ => return Err((404, "path".into())),
    }
    Ok(b"OK".to_vec())
}
fn connection(mut stream: TcpStream, state: Arc<Mutex<State>>) -> std::io::Result<()> {
    stream.set_read_timeout(Some(std::time::Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(std::time::Duration::from_secs(15)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let mut line = String::new();
        if reader.by_ref().take(8193).read_line(&mut line)? == 0 {
            return Ok(());
        }
        if line.len() > 8192 {
            return Ok(());
        }
        let parts: Vec<_> = line.split_whitespace().collect();
        if parts.len() != 3 || !(parts[0] == "POST" || parts[0] == "GET") {
            return Ok(());
        }
        let path = parts[1].to_owned();
        let mut headers = HashMap::new();
        let mut size = 0;
        loop {
            let mut line = String::new();
            if reader.by_ref().take(8193).read_line(&mut line)? == 0 {
                return Ok(());
            }
            size += line.len();
            if size > 16384 {
                return Ok(());
            }
            if line == "\r\n" {
                break;
            }
            let Some((k, v)) = line.split_once(':') else {
                return Ok(());
            };
            if headers
                .insert(k.trim().to_lowercase(), v.trim().to_owned())
                .is_some()
            {
                return Ok(());
            }
        }
        if headers.contains_key("transfer-encoding") {
            return Ok(());
        }
        let n = headers
            .get("content-length")
            .map_or(Ok(0), |v| v.parse::<usize>())
            .unwrap_or(usize::MAX);
        if n > WIRE_LIMIT {
            return Ok(());
        }
        let mut body = vec![0; n];
        reader.read_exact(&mut body)?;
        let result = handle(&mut state.lock().unwrap(), &path, &headers, &body);
        let (code, body) = match result {
            Ok(v) => (200, v),
            Err((c, m)) => (c, m.into_bytes()),
        };
        write!(
            stream,
            "HTTP/1.1 {code} Result\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: keep-alive\r\n\r\n",
            body.len()
        )?;
        stream.write_all(&body)?;
        stream.flush()?;
        if headers
            .get("connection")
            .is_some_and(|s| s.eq_ignore_ascii_case("close"))
        {
            return Ok(());
        }
    }
}
fn inspect(out: &Path) -> Value {
    let man: Value = serde_json::from_slice(&fs::read(out.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(man["version"], "jmeter-probe-1");
    let run = man["run_id"].as_str().unwrap();
    let series = dict_read(&out.join("series.zstd"));
    let groups = dict_read(&out.join("groups.zstd"));
    let entries = man["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| {
            let name = x["file"].as_str().unwrap();
            assert_eq!(Path::new(name).file_name().unwrap(), name);
            let p = out.join(name);
            assert_eq!(
                fs::metadata(&p).unwrap().len(),
                x["bytes"].as_u64().unwrap()
            );
            (x["stream"].as_str().unwrap().to_string(), p)
        })
        .collect();
    let files = Files {
        shared_segments: false,
        segment: None,
        out: out.into(),
        mode: "breaktest-db".into(),
        level: 3,
        open: BTreeMap::new(),
        entries,
        schemas: BTreeMap::new(),
        blocks: vec![],
    };
    let mut raw = BTreeMap::new();
    for (t, want) in man["fingerprints"].as_object().unwrap() {
        let mut f = Finger::default();
        files.scan(t, |r| {
            if t == "requests_raw" {
                let d = &series[i32v(r[1].as_ref().unwrap()) as usize];
                f.add(&vec![
                    r[0].clone(),
                    Some(run.as_bytes().to_vec()),
                    d[4].clone(),
                    d[1].clone(),
                    d[0].clone(),
                    d[2].clone(),
                    r[2].clone(),
                    r[3].clone(),
                    d[3].clone(),
                    r[4].clone(),
                    r[5].clone(),
                    r[6].clone(),
                ]);
            } else {
                f.add(&r)
            }
        });
        assert_eq!(f.value(), *want, "stored stream {t}");
        raw.insert(t.clone(), f.value());
    }
    let mut sums = Stats::default();
    files.scan("run_state", |r| sums.merge(&Stats::from_row(&r, false)));
    let mut agg = Finger::default();
    files.scan("aggregate_state", |r| {
        agg.add(&Stats::from_row(&r, false).sql_row(
            int64(&r[0]),
            &groups[i32v(r[1].as_ref().unwrap()) as usize],
            run,
        ))
    });
    json!({"raw":raw,"aggregate":agg.value(),"request_count":sums.count,"errors":sums.errors,"response_time_sum":sums.sum[0],"response_time_n":sums.n[0],"sums":sums.sum,"nonnull_counts":sums.n,"filtered_summary":query(&files,&groups,"filtered_summary"),"percentiles":query(&files,&groups,"successful_percentiles")})
}
pub fn main(a: &[String]) {
    if a[0] == "jmeter-inspect" {
        assert_eq!(a.len(), 2);
        println!("{}", inspect(Path::new(&a[1])));
        return;
    }
    assert_eq!(
        a.len(),
        5,
        "jmeter-serve SCHEMA OUT RUN_ID LOOPBACK_ADDR; BT_JMETER_TOKEN required"
    );
    let address: &str = &a[4];
    let addr: std::net::SocketAddr = address.parse().unwrap();
    assert!(addr.ip().is_loopback(), "experiment is loopback-only");
    let out = PathBuf::from(&a[2]);
    assert!(!out.exists());
    fs::create_dir_all(&out).unwrap();
    let mut man: Value = serde_json::from_slice(&fs::read(&a[1]).unwrap()).unwrap();
    man["fixture_manifest"]["run_id"] = json!(a[3]);
    let token = std::env::var("BT_JMETER_TOKEN").unwrap();
    assert!(!token.is_empty());
    let state = Arc::new(Mutex::new(State {
        files: Files {
            shared_segments: false,
            segment: None,
            out,
            mode: "breaktest-db".into(),
            level: 3,
            open: BTreeMap::new(),
            entries: vec![],
            schemas: BTreeMap::new(),
        blocks: vec![],
        },
        man,
        token,
        series: Dict::default(),
        groups: Dict::default(),
        stats: BTreeMap::new(),
        raw: BTreeMap::new(),
        counts: BTreeMap::new(),
        expected: BTreeMap::new(),
        seq: 0,
        last_hash: String::new(),
        sealed: false,
        wire: 0,
        pending_charge: 0,
        peak_charge: 0,
        bins: 0,
        dict_charge: 0,
        last_flush: Instant::now(),
        accepted_samples: 0,
        connections: 0,
        start: Instant::now(),
    }));
    let listener = TcpListener::bind(addr).unwrap();
    println!("listening {}", listener.local_addr().unwrap());
    let active = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let stream = stream.unwrap();
        if active.fetch_add(1, Ordering::SeqCst) >= 8 {
            active.fetch_sub(1, Ordering::SeqCst);
            continue;
        }
        state.lock().unwrap().connections += 1;
        let s = state.clone();
        let a = active.clone();
        std::thread::spawn(move || {
            let _ = connection(stream, s);
            a.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn direct_sequences_final_barrier_and_portable_read() {
        let out = std::env::temp_dir().join(format!("bt-jmeter-direct-{}", std::process::id()));
        fs::create_dir(&out).unwrap();
        let names = [
            ("time", "timestamp with time zone"),
            ("run_id", "text"),
            ("location", "text"),
            ("transaction_name", "text"),
            ("sampler_name", "text"),
            ("success", "boolean"),
            ("request_size", "integer"),
            ("response_size", "integer"),
            ("response_code", "text"),
            ("response_connect_time", "integer"),
            ("response_latency", "integer"),
            ("response_time", "integer"),
        ];
        let man = json!({"fixture_manifest":{"run_id":"test","tables":{"requests_raw":{"columns":names.iter().map(|(n,t)|json!({"column_name":n,"data_type":t,"is_nullable":"YES"})).collect::<Vec<_>>()}}},"fingerprints":{"requests_raw":{}}});
        let mut s = State {
            files: Files {
                shared_segments: false,
                segment: None,
                out: out.clone(),
                mode: "breaktest-db".into(),
                level: 3,
                open: BTreeMap::new(),
                entries: vec![],
                schemas: BTreeMap::new(),
        blocks: vec![],
            },
            man,
            token: "test-token".into(),
            series: Dict::default(),
            groups: Dict::default(),
            stats: BTreeMap::new(),
            raw: BTreeMap::new(),
            counts: BTreeMap::new(),
            expected: BTreeMap::new(),
            seq: 0,
            last_hash: String::new(),
            sealed: false,
            wire: 0,
            pending_charge: 0,
            peak_charge: 0,
            bins: 0,
            dict_charge: 0,
            last_flush: Instant::now(),
            accepted_samples: 0,
            connections: 0,
            start: Instant::now(),
        };
        let row = vec![
            i64cell(1_234_567),
            Some(b"test".to_vec()),
            None,
            Some(b"tx".to_vec()),
            Some(b"sampler".to_vec()),
            Some(vec![0]),
            i32cell(10),
            i32cell(20),
            Some(b"500".to_vec()),
            i32cell(1),
            i32cell(2),
            i32cell(300),
        ];
        let mut b=b"--test-boundary\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
        b.extend(canon(&row));
        b.extend((-1i16).to_be_bytes());
        b.extend(b"\r\n--test-boundary--\r\n");
        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
        encoder.window_log(18).unwrap();
        std::io::Write::write_all(&mut encoder, &b).unwrap();
        let body = encoder.finish().unwrap();
        assert_eq!(s.accept(2, "test-boundary", &body).unwrap_err().0, 409);
        s.accept(1, "test-boundary", &body).unwrap();
        s.accept(1, "test-boundary", &body).unwrap();
        assert_eq!(s.accepted_samples, 1);
        assert_eq!(s.accept(1, "other-boundary", &body).unwrap_err().0, 409);
        assert_eq!(s.accept(2, "test-boundary", b"invalid").unwrap_err().0, 400);
        assert_eq!(s.seq, 1);
        s.accept(2, "test-boundary", &body).unwrap();
        assert_eq!(s.finish(1).unwrap_err().0, 409);
        s.finish(2).unwrap();
        s.finish(2).unwrap();
        assert_eq!(s.accept(3, "test-boundary", &body).unwrap_err().0, 409);
        drop(s);
        let copied = out.with_extension("copied");
        fs::create_dir(&copied).unwrap();
        for e in fs::read_dir(&out).unwrap() {
            let e = e.unwrap();
            fs::copy(e.path(), copied.join(e.file_name())).unwrap();
        }
        fs::remove_dir_all(&out).unwrap();
        let r = inspect(&copied);
        assert_eq!(r["request_count"], 2);
        assert_eq!(r["errors"], 2);
        assert_eq!(r["response_time_sum"], 600);
        assert_eq!(r["sums"], json!([600, 4, 2, 40, 20]));
        fs::remove_dir_all(copied).unwrap();
    }
}
