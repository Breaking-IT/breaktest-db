//! Read-only in-process driver for tools/query_paths.py. One JSON request per line.
use breaktest_db::Embedded;
use serde_json::{Value, json};
use std::{io, path::Path, time::Instant};

fn main() {
    let root = std::env::args().nth(1).unwrap();
    let db = Embedded::open(Path::new(&root), "benchmark".repeat(4), true).unwrap();
    for line in io::stdin().lines() {
        let q: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let path = q["path"].as_str().unwrap();
        let body = &q["body"];
        let start = Instant::now();
        let result = db.admin(path, body).unwrap_or_else(|e| panic!("{q}: {e}"));
        let ms = start.elapsed().as_secs_f64() * 1000.;
        let rss = db.admin("/status", &json!({})).unwrap()["memory"]["rss_bytes"].clone();
        println!(
            "{}",
            json!({"ms":ms,"rss":rss,"rows":result["rows"],"columns":result["columns"]})
        );
    }
}
