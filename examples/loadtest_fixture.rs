//! Deterministic cloud load-test fixture for tools/clickhouse_bench.py.
//!
//! Several load generators each flush one native batch per second, as the
//! BreakTest Rust writer does: requests, failed-request details, transactions,
//! virtual users and process/host resource metrics. The same rows are also
//! written as zstd-compressed ClickHouse RowBinary chunks so both stores ingest
//! identical data.
//!
//! cargo run --release --example loadtest_fixture -- OUT [SECONDS] [RPS] [GENERATORS] [CH_CHUNK_SECONDS]
use std::{collections::HashMap, fs, io::Write, path::Path};

use bt_ingest::{Batch, Request, Row, Series};

const PG_EPOCH_UNIX_US: i64 = 946_684_800_000_000;
const RUN: &str = "loadtest";

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn normal(&mut self) -> f64 {
        let (a, b) = (self.unit().max(1e-12), self.unit());
        (-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()
    }
}

struct Sampler {
    transaction: usize,
    name: String,
    url: String,
    median_ms: f64,
    weight: f64,
}

fn scenario() -> (Vec<String>, Vec<Sampler>) {
    let transactions = [
        "T01 Home", "T02 Login", "T03 Search", "T04 Product", "T05 Add to cart", "T06 Checkout",
        "T07 Payment", "T08 Logout",
    ];
    let calls = [
        ("GET", "/", 35.0), ("GET", "/static/app.js", 8.0), ("GET", "/api/session", 22.0),
        ("POST", "/api/events", 15.0), ("GET", "/api/recommendations", 120.0),
    ];
    let mut samplers = Vec::new();
    for (t, name) in transactions.iter().enumerate() {
        let slug = name[4..].to_lowercase().replace(' ', "-");
        for (c, (method, path, base)) in calls.iter().enumerate() {
            let median = base * (1.0 + t as f64 * 0.35) * if c == 4 && t >= 5 { 3.0 } else { 1.0 };
            samplers.push(Sampler {
                transaction: t,
                name: format!("{}_{:02} {method} /{slug}{path}", &name[..3], c + 1),
                url: format!("https://shop.example.com/{slug}{path}"),
                median_ms: median,
                weight: if c == 1 { 2.0 } else { 1.0 } / (1.0 + t as f64 * 0.15),
            });
        }
    }
    (transactions.iter().map(|s| s.to_string()).collect(), samplers)
}

fn be32(v: i32) -> Option<Vec<u8>> {
    Some(v.to_be_bytes().to_vec())
}
fn txt(v: &str) -> Option<Vec<u8>> {
    Some(v.as_bytes().to_vec())
}

#[derive(Default)]
struct RowBinary(Vec<u8>);
impl RowBinary {
    fn i64(&mut self, v: i64) -> &mut Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn i32(&mut self, v: i32) -> &mut Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn u8(&mut self, v: u8) -> &mut Self {
        self.0.push(v);
        self
    }
    fn f64(&mut self, v: f64) -> &mut Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn str(&mut self, v: &str) -> &mut Self {
        let mut n = v.len() as u64;
        loop {
            let b = (n & 0x7f) as u8;
            n >>= 7;
            self.0.push(if n == 0 { b } else { b | 0x80 });
            if n == 0 {
                break;
            }
        }
        self.0.extend_from_slice(v.as_bytes());
        self
    }
    fn opt_i32(&mut self, v: Option<i32>) -> &mut Self {
        match v {
            Some(v) => self.u8(0).i32(v),
            None => self.u8(1),
        }
    }
    fn uuid(&mut self, v: [u8; 16]) -> &mut Self {
        let hi = u64::from_be_bytes(v[..8].try_into().unwrap());
        let lo = u64::from_be_bytes(v[8..].try_into().unwrap());
        self.0.extend_from_slice(&hi.to_le_bytes());
        self.0.extend_from_slice(&lo.to_le_bytes());
        self
    }
}

const TABLES: [&str; 5] = ["requests_raw", "requests_error", "transactions", "virtual_users", "runtime_metrics"];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let out = Path::new(args.get(1).expect("output directory"));
    let seconds: i64 = args.get(2).map_or(1800, |s| s.parse().unwrap());
    let rps: f64 = args.get(3).map_or(10_000.0, |s| s.parse().unwrap());
    let generators: usize = args.get(4).map_or(4, |s| s.parse().unwrap());
    let chunk: i64 = args.get(5).map_or(10, |s| s.parse().unwrap());
    // 2026-12-01T00:00:00Z in PostgreSQL-epoch microseconds.
    let origin: i64 = 1_796_083_200_000_000 - PG_EPOCH_UNIX_US;
    let (transactions, samplers) = scenario();
    let total_weight: f64 = samplers.iter().map(|s| s.weight).sum();
    let cumulative: Vec<f64> = samplers
        .iter()
        .scan(0.0, |acc, s| {
            *acc += s.weight / total_weight;
            Some(*acc)
        })
        .collect();
    let ramp = (seconds / 10).max(1);
    let mut totals: HashMap<&str, u64> = HashMap::new();
    let mut failed = 0u64;
    let mut wire_bytes = 0u64;
    let mut ch_bytes = 0u64;
    let mut encoder = bt_ingest::Encoder::default();
    for g in 0..generators {
        let mut rng = Rng(0xB7E5_7000 + g as u64 * 7919);
        let location = if g % 2 == 0 { "eu-west" } else { "us-east" };
        let node = format!("lg-{location}-{g}");
        let dir = out.join("bt").join(format!("g{g}"));
        fs::create_dir_all(&dir).unwrap();
        let mut ch: Vec<RowBinary> = TABLES.iter().map(|_| RowBinary::default()).collect();
        let mut chunk_index = 0;
        let mut active = 0i32;
        let (mut cpu_s, mut rss, mut rx, mut tx) = (0.0f64, 180e6f64, 0.0f64, 0.0f64);
        for s in 0..seconds {
            let load = (s + 1).min(ramp) as f64 / ramp as f64;
            let target_users = (500.0 * load) as i32;
            let started = (target_users - active).max(0);
            active = target_users;
            // Contention grows with load and spikes for a minute mid-test.
            let spike = if (seconds / 2..seconds / 2 + 60).contains(&s) { 2.5 } else { 1.0 };
            let slowdown = (1.0 + 0.6 * load * load) * spike;
            let n = ((rps / generators as f64) * load * (1.0 + 0.05 * rng.normal())).max(0.0) as usize;
            let second = origin + s * 1_000_000;
            let mut times: Vec<i64> = (0..n).map(|_| second + rng.below(1_000_000) as i64).collect();
            times.sort_unstable();
            let mut dict: HashMap<Series, u32> = HashMap::new();
            let mut batch = Batch::default();
            let (mut errors, mut txs): (Vec<Row>, Vec<Row>) = (Vec::new(), Vec::new());
            for (i, &time) in times.iter().enumerate() {
                let u = rng.unit();
                let k = cumulative.partition_point(|&c| c < u).min(samplers.len() - 1);
                let sampler = &samplers[k];
                let tname = &transactions[sampler.transaction];
                let elapsed = (sampler.median_ms * slowdown * (0.55 * rng.normal()).exp()).clamp(1.0, 60_000.0) as i32;
                let latency = (elapsed as f64 * (0.6 + 0.3 * rng.unit())) as i32;
                let connect = (rng.unit() < 0.04).then(|| 1 + rng.below(30) as i32);
                let sent = 300 + rng.below(1700) as i32;
                let roll = rng.unit() * (1.0 + 2.0 * (spike - 1.0));
                let (ok, code, message) = match roll {
                    r if r < 0.015 => (false, "500", "Internal Server Error"),
                    r if r < 0.023 => (false, "503", "Service Unavailable"),
                    r if r < 0.028 => (false, "404", "Not Found"),
                    r if r < 0.030 => (false, "200", "OK"),
                    _ => (true, if sampler.name.contains("POST") { "201" } else { "200" }, "OK"),
                };
                let received = if ok { 800 + rng.below(48_000) as i32 } else { 120 + rng.below(400) as i32 };
                let key = Series {
                    tag_set: 0,
                    run_id: RUN.into(),
                    location: location.into(),
                    transaction: Some(tname.clone()),
                    sampler: sampler.name.clone(),
                    success: ok,
                    code: code.into(),
                };
                let next = dict.len() as u32;
                let id = *dict.entry(key.clone()).or_insert_with(|| {
                    batch.series.push(key);
                    next
                });
                batch.requests.push(Request { time, series: id, sent, received, connect, latency, elapsed });
                let unix = time + PG_EPOCH_UNIX_US;
                ch[0].i64(unix).str(RUN).str(location).str(tname).str(&sampler.name).u8(ok as u8)
                    .i32(sent).i32(received).str(code).opt_i32(connect).i32(latency).i32(elapsed);
                if !ok {
                    failed += 1;
                    let assertion = if code == "200" { "Response Assertion: expected 'orderId' in body" } else { "" };
                    let request_headers = format!(
                        "{} {} HTTP/1.1\nHost: shop.example.com\nUser-Agent: BreakTest/1.0\nAccept: application/json\nCookie: session={:016x}\nX-Request-Id: {:016x}\n",
                        sampler.name.split(' ').nth(1).unwrap(), sampler.url, rng.next(), rng.next());
                    let response_headers = format!(
                        "HTTP/1.1 {code} {message}\nContent-Type: application/json\nContent-Length: {received}\nServer: envoy\nX-Trace-Id: {:032x}\n",
                        rng.next() as u128 * 3);
                    let body = format!("{{\"error\":\"{message}\",\"status\":{code},\"path\":\"{}\",\"trace\":\"{:016x}\"}}", sampler.url, rng.next());
                    let mut id = [0u8; 16];
                    id[..6].copy_from_slice(&((unix / 1000) as u64).to_be_bytes()[2..]);
                    id[6..14].copy_from_slice(&rng.next().to_be_bytes());
                    id[14..].copy_from_slice(&rng.next().to_be_bytes()[..2]);
                    id[6] = 0x70 | (id[6] & 0x0f);
                    id[8] = 0x80 | (id[8] & 0x3f);
                    errors.push(vec![
                        Some(time.to_be_bytes().to_vec()), txt(RUN), txt(location), txt(&node), txt(tname),
                        txt(&sampler.name), txt(code), be32(elapsed), connect.and_then(be32), txt(&sampler.url),
                        txt(assertion), txt(message), txt(&request_headers), txt(&response_headers), txt(&body),
                        Some(id.to_vec()),
                    ]);
                    ch[1].i64(unix).str(RUN).str(location).str(&node).str(tname).str(&sampler.name).str(code)
                        .i32(elapsed).opt_i32(connect).str(&sampler.url).str(assertion).str(message)
                        .str(&request_headers).str(&response_headers).str(&body).uuid(id);
                }
                // A transaction completes with the last of its five steps.
                if i % 5 == 4 {
                    let rt = (elapsed as f64 * 4.0 + 50.0 * rng.unit()) as i32;
                    let (tx_sent, tx_received) = (sent * 5, received * 5);
                    txs.push(vec![
                        Some(time.to_be_bytes().to_vec()), txt(RUN), txt(location), txt(tname),
                        Some(vec![ok as u8]), be32(tx_sent), be32(tx_received), be32(rt),
                    ]);
                    ch[2].i64(unix).str(RUN).str(location).str(tname).u8(ok as u8).i32(tx_sent).i32(tx_received).i32(rt);
                }
            }
            let end = second + 999_000;
            let vu = vec![
                Some(end.to_be_bytes().to_vec()), txt(RUN), txt(location), txt(&node), be32(active), be32(started), be32(0),
            ];
            ch[3].i64(end + PG_EPOCH_UNIX_US).str(RUN).str(location).str(&node).i32(active).i32(started).i32(0);
            cpu_s += 0.2 + n as f64 * 0.00004 * (1.0 + 0.1 * rng.normal());
            rss = (rss + n as f64 * 40.0 * rng.normal()).max(150e6) + 4e3;
            rx += n as f64 * 25_000.0;
            tx += n as f64 * 1_100.0;
            let cpu_pct = (12.0 + 70.0 * load * slowdown.min(1.6) / 1.6 + 3.0 * rng.normal()).clamp(0.0, 100.0);
            let mut metrics = Vec::new();
            for (name, value, unit) in [
                ("process_cpu_seconds", cpu_s, "s"),
                ("process_peak_rss_bytes", rss, "bytes"),
                ("system_cpu_percent", cpu_pct, "percent"),
                ("system_memory_used_bytes", 2.1e9 + rss, "bytes"),
                ("network_rx_bytes", rx, "bytes"),
                ("network_tx_bytes", tx, "bytes"),
            ] {
                metrics.push(vec![
                    Some(end.to_be_bytes().to_vec()), txt(RUN), txt(location), txt(&node), txt("breaktest"),
                    txt(name), Some(value.to_be_bytes().to_vec()), txt(unit), txt("bt-writer-db"),
                ]);
                ch[4].i64(end + PG_EPOCH_UNIX_US).str(RUN).str(location).str(&node).str("breaktest").str(name)
                    .f64(value).str(unit).str("bt-writer-db");
            }
            *totals.entry("requests_raw").or_default() += n as u64;
            *totals.entry("requests_error").or_default() += errors.len() as u64;
            *totals.entry("transactions").or_default() += txs.len() as u64;
            *totals.entry("virtual_users").or_default() += 1;
            *totals.entry("runtime_metrics").or_default() += metrics.len() as u64;
            for (name, rows) in [("requests_error", errors), ("transactions", txs), ("virtual_users", vec![vu]), ("runtime_metrics", metrics)] {
                if !rows.is_empty() {
                    batch.tables.push((name.into(), rows));
                }
            }
            let wire = encoder.encode(&batch).unwrap();
            wire_bytes += wire.len() as u64;
            fs::write(dir.join(format!("{s:06}.bin")), wire).unwrap();
            if (s + 1) % chunk == 0 || s + 1 == seconds {
                for (t, rows) in TABLES.iter().zip(ch.iter_mut()) {
                    if rows.0.is_empty() {
                        continue;
                    }
                    let path = out.join("ch").join(t);
                    fs::create_dir_all(&path).unwrap();
                    let body = zstd::bulk::compress(&rows.0, 1).unwrap();
                    ch_bytes += body.len() as u64;
                    fs::File::create(path.join(format!("g{g}_{chunk_index:05}.bin"))).unwrap().write_all(&body).unwrap();
                    rows.0.clear();
                }
                chunk_index += 1;
            }
        }
    }
    let meta = serde_json::json!({
        "run_id": RUN, "origin_us": origin, "seconds": seconds, "rps": rps, "generators": generators,
        "pg_epoch_unix_us": PG_EPOCH_UNIX_US, "rows": totals, "failed_requests": failed,
        "native_wire_bytes": wire_bytes, "clickhouse_wire_bytes": ch_bytes,
        "samplers": samplers.len(), "transactions": transactions.len(),
    });
    fs::write(out.join("meta.json"), serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
    println!("{meta}");
}
