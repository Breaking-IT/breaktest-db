//! Generate a fresh synthetic dataset for tools/delete_bench.py.
use breaktest_db::Embedded;
use serde_json::json;
fn main() {
    let mut args = std::env::args().skip(1);
    let root = std::path::PathBuf::from(args.next().unwrap());
    let count = args.next().unwrap().parse::<i64>().unwrap();
    std::fs::create_dir(&root).unwrap();
    let db = Embedded::open(&root, "fixture".repeat(8), false).unwrap();
    let mut spec = json!({
        "version":1,"lifecycle":"continuous",
        "tables":{"cpu":[["time","timestamp_us",false],["container_name","text",false],
                         ["host","text",false],["usage","float64",false]]},
        "settings":{"partition":"month","flush_ms":60000,"flush_bytes":33554432,"flush_rows":250000}
    });
    if args.next().as_deref() == Some("rollups") {
        spec["aggregate_rollups"] = json!({"cpu":{"fields":["usage"],"intervals":[300000000]}});
        spec["grouped_rollups"] =
            json!({"cpu":{"dimensions":["host"],"fields":["usage"],"intervals":[300000000]}});
    }
    db.admin("/datasets/demo/create", &spec).unwrap();
    for start in (0..count).step_by(16384) {
        let rows: Vec<_> = (start..count.min(start + 16384))
            .map(|i| {
                let id = if i % 900 == 0 {
                    1000 + (i / 900) % 1000
                } else {
                    (i + i / 1000) % 1000
                };
                json!([
                    i * 200000,
                    format!("container-{id}"),
                    format!("node-{}", id % 12),
                    (i * 37 % 10001) as f64 / 100.0
                ])
            })
            .collect();
        let batch = json!({"table":"cpu","rows":rows});
        loop {
            match db.admin("/datasets/demo/append", &batch) {
                Ok(_) => break,
                Err(e) if e.starts_with("429") => {
                    db.admin("/datasets/demo/flush", &json!({})).unwrap();
                }
                Err(e) => panic!("{e}"),
            }
        }
    }
    db.admin("/datasets/demo/flush", &json!({})).unwrap();
}
