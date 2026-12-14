//! Single-writer HTTP experiment with complete-batch checkpoint coverage. Not production routing.
use super::*;
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::time::Duration;
pub const BUDGET: usize = 256 * 1024 * 1024;
const WIRE: usize = 8 * 1024 * 1024;
pub fn charge(rows: &[Row]) -> usize {
    rows.iter()
        .map(|r| {
            128 + r.capacity() * 64
                + r.iter()
                    .map(|v| v.as_ref().map_or(0, |v| v.capacity() + 64))
                    .sum::<usize>()
        })
        .sum()
}
struct State {
    store: Store,
    groups: BTreeMap<String, Vec<Row>>,
    seq: Vec<u64>,
    second: i64,
    used: usize,
    exposure: usize,
    oldest: Option<Instant>,
    last_activity: Instant,
    last_checkpoint: Instant,
    checkpoint: Duration,
    grace: Duration,
    reconciled: bool,
    retired: Vec<Value>,
    sealed: bool,
    peak: usize,
    origin: i64,
    bound_exceeded: bool,
}
impl State {
    fn save(&mut self) {
        assert!(self.groups.is_empty());
        self.bound_exceeded |= self.oldest.is_some_and(|t| t.elapsed().as_secs() > 60);
        self.store.coverage = json!({"lanes":self.seq,"second":self.second,"retired":self.retired,"sealed":self.sealed,"exposure_bound_exceeded":self.bound_exceeded});
        self.store.checkpoint();
        self.bound_exceeded |= self.oldest.is_some_and(|t| t.elapsed().as_secs() > 60);
        self.exposure = 0;
        self.oldest = None;
        self.last_checkpoint = Instant::now();
    }
    fn advance(&mut self) {
        self.store
            .second(std::mem::take(&mut self.groups), self.second);
        self.used = 0;
        self.second += 1;
    }
    fn tick(&mut self) {
        if self.sealed {
            return;
        }
        if !self.groups.is_empty() && self.last_activity.elapsed() >= self.grace {
            self.store.gaps.push(json!({"kind":"incomplete","second":self.second,"reason":"watermark grace expired; late data rejected explicitly"}));
            self.advance();
        }
        if self.last_checkpoint.elapsed() >= self.checkpoint && self.groups.is_empty() {
            self.save();
        }
    }
    fn status(&self) -> Value {
        json!({"incarnation":self.store.incarnation,"generation":self.store.generation.checked_sub(1),"accepted":self.seq,"checkpoint":self.store.coverage,"second":self.second,"buffered_charge":self.used,"exposure_charge":self.exposure,"peak_buffered_charge":self.peak,"oldest_uncheckpointed_seconds":self.oldest.map(|t|t.elapsed().as_secs_f64()),"exposure_bound_exceeded":self.bound_exceeded || self.oldest.is_some_and(|t|t.elapsed().as_secs()>60),"gaps":self.store.gaps,"reconciled":self.reconciled,"sealed":self.sealed})
    }
    fn handle(
        &mut self,
        path: &str,
        h: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<Value, (u16, String)> {
        let err = |code, msg: &str| Err((code, msg.to_owned()));
        if path == "/live" {
            return Ok(self.store.live_snapshot());
        }
        if path == "/status" {
            return Ok(self.status());
        }
        if h.get("x-incarnation") != Some(&self.store.incarnation) {
            return err(409, "stale incarnation; resnapshot and reconcile");
        };
        if self.sealed {
            return err(409, "sealed run: explicit revision required");
        }
        if path == "/reconcile" {
            if self.reconciled || !self.groups.is_empty() {
                return err(409, "reconciliation only before resumed ingestion");
            }
            let v: Value = serde_json::from_slice(body).map_err(|_| (400, "JSON".into()))?;
            let Some(lanes) = v["accepted"].as_array() else {
                return err(400, "accepted receipt frontier required");
            };
            if lanes.len() != self.seq.len() {
                return err(400, "lane membership differs");
            };
            if self.retired.len() + lanes.len() > 4096 || self.store.gaps.len() + lanes.len() > 4096
            {
                return err(429, "receipt metadata budget");
            }
            if lanes
                .iter()
                .enumerate()
                .any(|(i, x)| x.as_u64().is_none_or(|n| n < self.seq[i]))
            {
                return err(409, "invalid or behind-checkpoint receipt frontier");
            }
            for (i, x) in lanes.iter().enumerate() {
                let Some(n) = x.as_u64() else {
                    return err(400, "invalid sequence");
                };
                if n < self.seq[i] {
                    return err(409, "receipt frontier behind checkpoint");
                };
                if n > self.seq[i] {
                    let gap = json!({"lane":i,"from":self.seq[i]+1,"through":n,"kind":"accepted_but_lost","event_range":"unknown unless supplied by receipt ledger"});
                    self.retired.push(gap.clone());
                    self.store.gaps.push(gap);
                    self.seq[i] = n;
                }
            }
            self.reconciled = true;
            self.save();
            return Ok(self.status());
        }
        if !self.reconciled {
            return err(
                409,
                "source receipts must be reconciled; missing ledger remains unknown",
            );
        }
        if path == "/batch" {
            if self.oldest.is_some_and(|t| t.elapsed().as_secs() >= 45) || self.exposure >= BUDGET {
                return err(429, "exposure budget: wait for checkpoint");
            };
            let parse = |key: &str| {
                h.get(key)
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or((400, format!("missing {key}")))
            };
            let lane = parse("x-lane")? as usize;
            let seq = parse("x-sequence")?;
            let second = parse("x-second")? as i64;
            if seq == 0 || lane >= self.seq.len() {
                return err(400, "lane");
            };
            if self.retired.iter().any(|r| {
                r["lane"] == lane
                    && seq >= r["from"].as_u64().unwrap()
                    && seq <= r["through"].as_u64().unwrap()
            }) {
                return err(410, "identity retired as lost; explicit repair required");
            };
            if seq <= self.seq[lane] {
                return Ok(
                    json!({"accepted":true,"duplicate":true,"incarnation":self.store.incarnation}),
                );
            };
            if seq != self.seq[lane] + 1 || second != self.second {
                return err(409, "sequence or closed-event-second mismatch");
            };
            let groups =
                std::panic::catch_unwind(|| decode_limit(body, &self.store.man, 16 * 1024 * 1024))
                    .map_err(|_| (400, "invalid/oversized binary payload".into()))?;
            let charged: usize = groups.values().map(|r| charge(r)).sum();
            if charged + self.used + self.store.entries.len() * 1024 > BUDGET
                || charged + self.exposure > BUDGET
                || self.store.entries.len() > 10000
                || self.store.gaps.len() > 4096
            {
                return err(429, "whole-pipeline byte budget");
            };
            for (t, rows) in &groups {
                let columns = self.store.columns(t);
                let ti = columns
                    .iter()
                    .position(|(n, _)| n == "time")
                    .ok_or((400, "missing time column".into()))?;
                for r in rows {
                    let Some(v) = &r[ti] else {
                        return err(400, "null time");
                    };
                    if i64v(v).div_euclid(1_000_000)
                        != self.origin.div_euclid(1_000_000) + second - 1
                    {
                        return err(
                            400,
                            "batch contains another event second; split before sending",
                        );
                    }
                }
            }
            for (t, rows) in groups {
                self.groups.entry(t).or_default().extend(rows);
            }
            self.used += charged;
            self.exposure += charged;
            self.peak = self.peak.max(self.used);
            self.oldest.get_or_insert_with(Instant::now);
            self.seq[lane] = seq;
            self.last_activity = Instant::now();
            return Ok(
                json!({"accepted":true,"duplicate":false,"durability":"memory acceptance; payload may be released","incarnation":self.store.incarnation}),
            );
        }
        if path == "/advance" {
            let v: Value = serde_json::from_slice(body).map_err(|_| (400, "JSON".into()))?;
            if v["second"] != self.second || v["lanes"] != json!(self.seq) {
                return err(409, "all-lane sequence-aware watermark required");
            };
            self.advance();
            if self.last_checkpoint.elapsed() >= self.checkpoint || self.exposure >= BUDGET / 2 {
                self.save()
            }
            return Ok(self.status());
        }
        if path == "/checkpoint" {
            if !self.groups.is_empty() {
                return err(409, "complete watermark or grace required");
            };
            self.save();
            return Ok(self.status());
        }
        if path == "/seal" {
            if !self.groups.is_empty() {
                return err(409, "pending second");
            };
            self.sealed = true;
            self.save();
            let validation = fingerprints(&self.store);
            let q = queries(&self.store);
            let mut sizes = BTreeMap::<String, u64>::new();
            for e in &self.store.entries {
                *sizes.entry(e.table.clone()).or_default() += fs::metadata(&e.path).unwrap().len();
            }
            let report = json!({"status":self.status(),"validation":validation,"queries":q,"logical_bytes":sizes,"usage":usage(),"scope":"Isolated single-run HTTP prototype; no production authentication or late repair"});
            fs::write(
                self.store.out.join("service-report.json"),
                serde_json::to_vec_pretty(&report).unwrap(),
            )
            .unwrap();
            return Ok(self.status());
        }
        err(404, "unknown path")
    }
}
fn request(
    stream: &mut TcpStream,
) -> Result<(String, HashMap<String, String>, Vec<u8>), (u16, String)> {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let mut h = HashMap::new();
    let mut total = 0;
    let mut path = String::new();
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(16385)
            .read_line(&mut line)
            .map_err(|_| (400, "header read".into()))?;
        total += n;
        if n == 0 || total > 16384 {
            return Err((400, "header limit".into()));
        }
        if path.is_empty() {
            let fields: Vec<_> = line.split_whitespace().collect();
            if fields.len() != 3 || !(fields[0] == "POST" || fields[0] == "GET") {
                return Err((400, "request line".into()));
            }
            path = fields[1].into();
        } else if line == "\r\n" {
            break;
        } else {
            let (k, v) = line.split_once(':').ok_or((400, "header".into()))?;
            let k = k.to_ascii_lowercase();
            if h.insert(k, v.trim().to_owned()).is_some() {
                return Err((400, "duplicate header".into()));
            }
        }
    }
    if h.contains_key("transfer-encoding") {
        return Err((400, "chunked input unsupported".into()));
    }
    let n = h
        .get("content-length")
        .map_or(Ok(0), |x| x.parse::<usize>())
        .map_err(|_| (400, "length".into()))?;
    if n > WIRE {
        return Err((413, "wire limit".into()));
    }
    let mut body = vec![0; n];
    reader
        .read_exact(&mut body)
        .map_err(|_| (400, "body read".into()))?;
    Ok((path, h, body))
}
pub fn main(args: &[String]) {
    assert_eq!(
        args.len(),
        7,
        "serve prepared out mode address origin_pg_us checkpoint_seconds grace_seconds"
    );
    let mut man: Value =
        serde_json::from_slice(&fs::read(Path::new(&args[0]).join("manifest.json")).unwrap())
            .unwrap();
    man.as_object_mut().unwrap().remove("items");
    let out = Path::new(&args[1]);
    fs::create_dir_all(out).unwrap();
    let lock = File::create(out.join("writer.lock")).unwrap();
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0,
        "another writer owns run"
    );
    let recover = fs::read_dir(out)
        .unwrap()
        .any(|e| e.unwrap().file_name().to_string_lossy().ne("writer.lock"));
    let store = if recover {
        Store::recover(out, &args[2], man.clone())
    } else {
        Store::new(out, &args[2], man.clone())
    };
    let lanes = man["lanes"].as_u64().unwrap() as usize;
    assert!(lanes <= 1024);
    let seq = if recover {
        store.coverage["lanes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_u64().unwrap())
            .collect()
    } else {
        vec![0; lanes]
    };
    let second = if recover {
        store.coverage["second"].as_i64().unwrap()
    } else {
        1
    };
    let retired = if recover {
        store.coverage["retired"].as_array().unwrap().clone()
    } else {
        vec![]
    };
    let sealed = store.coverage["sealed"].as_bool().unwrap_or(false);
    let bound_exceeded = store.coverage["exposure_bound_exceeded"]
        .as_bool()
        .unwrap_or(false);
    let mut state = State {
        bound_exceeded,
        store,
        groups: BTreeMap::new(),
        seq,
        second,
        used: 0,
        exposure: 0,
        oldest: None,
        last_activity: Instant::now(),
        last_checkpoint: Instant::now(),
        checkpoint: Duration::from_secs(args[5].parse().unwrap()),
        grace: Duration::from_secs(args[6].parse().unwrap()),
        reconciled: !recover,
        retired,
        sealed,
        peak: 0,
        origin: args[4].parse().unwrap(),
    };
    if !recover {
        state.save()
    };
    let listener = TcpListener::bind(&args[3]).unwrap();
    listener.set_nonblocking(true).unwrap();
    println!("{}", state.status());
    loop {
        state.tick();
        match listener.accept() {
            Ok((mut stream, _)) => {
                let result = match request(&mut stream) {
                    Ok((p, h, b)) => state.handle(&p, &h, &b),
                    Err(e) => Err(e),
                };
                let (code, v) = match result {
                    Ok(v) => (200, v),
                    Err((c, e)) => (c, json!({"error":e,"status":state.status()})),
                };
                let body = serde_json::to_vec(&v).unwrap();
                let head = format!(
                    "HTTP/1.1 {code} Result\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream
                    .write_all(head.as_bytes())
                    .and_then(|_| stream.write_all(&body));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(2))
            }
            Err(e) => panic!("{e}"),
        }
    }
}
