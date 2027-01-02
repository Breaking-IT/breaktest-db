//! Reproducible, read-only SQL and JSON probes for an archived Domoticz store.
//! cargo run --release --features studio --example domoticz_bench -- STORE [REPEATS] [LABEL_SUBSTRING]
//! Use "replay" as the last argument to time writes in fresh temporary stores.
use breaktest_db::Embedded;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Instant};

struct HashWriter<'a>(&'a mut Sha256);

impl std::io::Write for HashWriter<'_> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.update(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let root = args
        .get(1)
        .expect("usage: domoticz_bench STORE [REPEATS] [LABEL_SUBSTRING]");
    let db = Embedded::open(Path::new(root), "benchmark".repeat(4), true).unwrap();
    let repeats: usize = args.get(2).map_or(1, |v| v.parse().unwrap());
    assert!(repeats > 0);
    #[cfg(feature = "studio")]
    if args.get(3).is_some_and(|s| s == "replay") {
        return replay(&db, Path::new(root), repeats);
    }
    let prefix = "/datasets/domoticz_archive";
    db.admin(&format!("{prefix}/status"), &json!({})).unwrap();
    let run = |label: &str, op: &str, body: Value| {
        if args.get(3).is_some_and(|s| !label.contains(s)) {
            return;
        }
        let path = format!("{prefix}/{op}");
        let mut times = vec![];
        let mut reference = None;
        for _ in 0..repeats {
            let begin = Instant::now();
            let response = db
                .admin(&path, &body)
                .unwrap_or_else(|e| panic!("{label}: {e}"));
            times.push(begin.elapsed().as_secs_f64() * 1000.);
            if label.starts_with("text.") && response.get("plan").is_some() {
                eprintln!("{label} {}", response["plan"]);
            }
            let rows = &response["rows"];
            let n = rows.as_array().unwrap().len();
            // Stream the validation hash instead of holding a second full
            // JSON payload. Keep the old mode for paired RSS measurements.
            let mut hash = Sha256::new();
            if std::env::var_os("BT_BENCH_BUFFER_HASH").is_some() {
                hash.update(serde_json::to_vec(rows).unwrap());
            } else {
                serde_json::to_writer(HashWriter(&mut hash), rows).unwrap();
            }
            let digest = hex::encode(hash.finalize());
            let check = (n, digest);
            if let Some(expected) = &reference {
                assert_eq!(expected, &check, "{label}");
            }
            reference = Some(check);
        }
        if label.starts_with("text.") {
            eprintln!("{label} {times:.3?}");
        }
        times.sort_by(f64::total_cmp);
        let (n, digest) = reference.unwrap();
        println!("{label:32} {:10.3} ms  {n:6}  {digest}", times[repeats / 2]);
    };
    let sql = |label: &str, s: &str| run(label, "sql", json!({"sql":s}));
    let day = 86_400_000_000_000i64;
    let end = i64::MAX;
    if args.get(3).is_some_and(|s| s == "projected.") {
        sql("projected.sql.latest", "SELECT time,metric_id,value FROM readings ORDER BY time DESC LIMIT 1000");
        sql("projected.sql.filtered", "SELECT time,name,value FROM readings WHERE measurement='Temperature' ORDER BY time DESC LIMIT 1000");
        run("projected.json.latest", "query", json!({
            "table":"readings","latest_by":["measurement"],"start":0,"end":end
        }));
        for (case, key) in [("text", "measurement"), ("integer", "metric_id"), ("pair", "name,measurement")] {
            sql(&format!("projected.sql.{case}"), &format!(
                "SELECT {key}, COUNT(*), SUM(value), MIN(value), MAX(value), AVG(value) FROM readings GROUP BY {key}"
            ));
            run(&format!("projected.json.{case}"), "aggregate", json!({
                "table":"readings","start":0,"end":end,"interval":end,
                "group_by":key.split(',').collect::<Vec<_>>(),
                "aggregates":[["count","*"],["sum","value"],["min","value"],["max","value"],["avg","value"]]
            }));
        }
        return;
    }
    if args.get(3).is_some_and(|s| s == "shared.") {
        for (case, col, predicate, filters) in [
            ("float", "value", "", json!([])),
            ("integer", "metric_id", "", json!([])),
            ("filtered", "value", " WHERE measurement = 'Temperature'", json!([["measurement","eq","Temperature"]])),
            ("empty", "value", " WHERE measurement = '__absent__'", json!([["measurement","eq","__absent__"]])),
        ] {
            sql(&format!("shared.sql.{case}"), &format!(
                "SELECT COUNT(*), COUNT({col}), SUM({col}), MIN({col}), MAX({col}), AVG({col}) FROM readings{predicate}"
            ));
            let mut query = json!({
                "table":"readings", "start":0, "end":end, "interval":end,
                "aggregates":[["count","*"],["count",col],["sum",col],["min",col],["max",col],["avg",col]]
            });
            if !predicate.is_empty() {
                query["filters"] = filters;
            }
            run(&format!("shared.json.{case}"), "aggregate", query);
        }
        run("shared.json.daily", "aggregate", json!({
            "table":"readings","start":0,"end":end,"interval":day,
            "aggregates":[["count","*"],["sum","value"],["min","value"],["max","value"],["avg","value"]]
        }));
        return;
    }
    let raw = |label: &str, mut q: Value| {
        q["table"] = json!("readings");
        q["start"] = json!(0);
        q["end"] = json!(end);
        run(label, "query", q);
    };
    let agg = |label: &str, mut q: Value| {
        q["table"] = json!("readings");
        q["start"] = json!(0);
        q["end"] = json!(end);
        q["interval"] = json!(day);
        q["aggregates"] = json!([["count", "*"], ["avg", "value"]]);
        run(label, "aggregate", q);
    };
    for (label, filter) in [
        ("sql.latest", ""),
        ("sql.eq", "WHERE measurement = 'Instant'"),
        ("sql.ne", "WHERE measurement != 'Instant'"),
        ("sql.in", "WHERE measurement IN ('Wind','Temperature')"),
        ("sql.prefix", "WHERE measurement LIKE 'Temp%'"),
        ("sql.or", "WHERE measurement='Temperature' OR value < 0"),
        ("sql.integer", "WHERE metric_id > 200"),
    ] {
        sql(
            label,
            &format!("SELECT * FROM readings {filter} ORDER BY time DESC LIMIT 1000"),
        );
    }
    sql(
        "sql.daily",
        "SELECT time_bucket('1d',time) AS bucket, COUNT(*), AVG(value) FROM readings GROUP BY bucket ORDER BY bucket",
    );
    agg("json.daily", json!({}));
    agg(
        "json.daily.temp",
        json!({"filters":[["measurement","eq","Temperature"]]}),
    );
    agg(
        "json.daily.ne",
        json!({"filters":[["measurement","ne","Instant"]]}),
    );
    agg("json.daily.group", json!({"group_by":["measurement"]}));
    for (label, keys, metrics, filters) in [
        (
            "p1.keys",
            json!(["name", "measurement"]),
            json!([["count", "*"], ["avg", "value"]]),
            json!([]),
        ),
        (
            "p1.id",
            json!(["metric_id"]),
            json!([["count", "*"], ["avg", "value"]]),
            json!([]),
        ),
        (
            "p1.last",
            json!(["name"]),
            json!([["last", "value"]]),
            json!([]),
        ),
        (
            "p1.ends",
            json!(["name"]),
            json!([["first", "value"], ["last", "value"]]),
            json!([]),
        ),
        (
            "tail.exclude",
            json!([]),
            json!([["count", "*"], ["avg", "value"]]),
            json!([["metric_id", "not_in", [107, 179, 183, 300]]]),
        ),
        (
            "p1.present",
            json!([]),
            json!([["count", "*"], ["avg", "value"]]),
            json!([["value", "is_not_null"]]),
        ),
    ] {
        let mut q =
            json!({"table":"readings","start":0,"end":end,"interval":end,"aggregates":metrics});
        if keys != json!([]) {
            q["group_by"] = keys;
        }
        if filters != json!([]) {
            q["filters"] = filters;
        }
        run(label, "aggregate", q);
    }
    // Keep the original full-process memory workload directly comparable.
    if args.get(3).is_some_and(|s| s.starts_with("range.")) {
        for (label, condition, interval) in [
            (
                "range.outside",
                json!(["value", "not_between", [10, 20]]),
                end,
            ),
            ("range.inside", json!(["value", "between", [10, 20]]), end),
            ("range.gt", json!(["value", "gt", 10]), end),
            ("range.lt", json!(["value", "lt", 0]), end),
            ("range.absent", json!(["value", "gt", 1e30]), end),
            ("range.daily", json!(["value", "ge", 10]), day),
        ] {
            run(
                label,
                "aggregate",
                json!({"table":"readings","start":0,"end":end,
                 "interval":interval,"aggregates":[["count","*"],["avg","value"]],"filters":[condition]}),
            );
        }
        run(
            "range.integer",
            "aggregate",
            json!({"table":"readings","start":0,"end":end,
            "interval":end,"aggregates":[["count","*"],["avg","value"]],
            "filters":[["metric_id","ge",100],["metric_id","lt",200]]}),
        );
        raw("range.raw_absent", json!({"filters":[["value","gt",1e30]]}));
    }
    agg("json.last10", json!({"order":"desc","limit":10}));
    raw("json.latest_by", json!({"latest_by":["measurement"]}));
    raw(
        "json.filtered_latest_by",
        json!({"filters":[["measurement","eq","Temperature"]],"latest_by":["idx"]}),
    );
    raw(
        "json.missing",
        json!({"filters":[["measurement","eq","__absent__"]]}),
    );
    raw(
        "json.integer_missing",
        json!({"filters":[["metric_id","gt",2147483647]]}),
    );
    sql(
        "sql.missing",
        "SELECT * FROM readings WHERE measurement = '__absent__'",
    );
    sql(
        "sql.prefix_missing",
        "SELECT * FROM readings WHERE measurement LIKE 'ImpossibleMeasurement%' ORDER BY time DESC LIMIT 10",
    );
    sql(
        "sql.value_missing",
        "SELECT * FROM readings WHERE value > 1e100 ORDER BY time DESC LIMIT 10",
    );
    sql(
        "sql.or_missing",
        "SELECT * FROM readings WHERE measurement='__absent__' OR metric_id>2147483647 ORDER BY time DESC LIMIT 10",
    );
    sql(
        "sql.value_aggregate",
        "SELECT COUNT(*), AVG(value) FROM readings WHERE value >= 10",
    );
    sql(
        "sql.p95_filtered",
        "SELECT P95(value) FROM readings WHERE measurement='Temperature' AND time >= '2026-01-01T00:00:00Z'",
    );
    sql(
        "sql.week_window",
        "SELECT time,LAG(value) OVER (ORDER BY time) AS prior FROM readings WHERE measurement='Temperature' AND time >= '2026-07-01T00:00:00Z' AND time < '2026-07-08T00:00:00Z' LIMIT 100",
    );

    raw(
        "sparse.json",
        json!({"filters":[["measurement","eq","Setpoint"]]}),
    );
    raw(
        "sparse.json_two",
        json!({"filters":[["measurement","eq","Setpoint"],["metric_id","gt",100]]}),
    );
    sql(
        "sparse.sql",
        "SELECT * FROM readings WHERE measurement = 'Setpoint'",
    );
    sql(
        "sparse.sql_or",
        "SELECT * FROM readings WHERE measurement='Setpoint' OR measurement='Gas-usage'",
    );
    sql(
        "sparse.sql_p95",
        "SELECT P95(value) FROM readings WHERE measurement='Setpoint'",
    );
    sql(
        "text.pv",
        "SELECT AVG(value) FROM readings WHERE name='PV-Sum'",
    );
    let avg = |label: &str, filters: Value| {
        run(
            label,
            "aggregate",
            json!({"table":"readings","start":0,"end":end,"interval":end,
            "aggregates":[["avg","value"]],"filters":filters,"explain":true}),
        );
    };
    avg("text.native_pv", json!([["name", "eq", "PV-Sum"]]));
    avg("text.native_absent", json!([["name", "eq", "__absent__"]]));
    avg(
        "text.native_in",
        json!([["measurement", "in", ["Setpoint", "Gas-usage"]]]),
    );
    avg(
        "text.native_prefix",
        json!([["measurement", "starts_with", "Temp"]]),
    );
    avg("text.native_ne", json!([["measurement", "ne", "Instant"]]));
    avg(
        "p2.exclude",
        json!([["measurement", "not_in", ["Instant"]]]),
    );
    raw(
        "p2.raw_set",
        json!({"filters":[["measurement","in",["Setpoint","Gas-usage"]]]}),
    );
    #[cfg(feature = "patterns")]
    for (label, op, pattern) in [
        ("p3.regexp", "regexp", "^PV"),
        ("p3.ilike", "ilike", "pv%"),
        ("p3.contains", "like", "%Sum%"),
        ("p3.suffix", "like", "%Sum"),
    ] {
        avg(label, json!([["name", op, pattern]]));
    }
    sql(
        "text.sql_or",
        "SELECT * FROM readings WHERE measurement='Setpoint' OR measurement='Gas-usage'",
    );
    sql(
        "text.sql_p95",
        "SELECT P95(value) FROM readings WHERE measurement='Setpoint'",
    );
    raw(
        "text.native_latest",
        json!({"filters":[["measurement","eq","Temperature"]],"latest_by":["idx"]}),
    );
    raw(
        "text.native_raw",
        json!({"filters":[["measurement","eq","Setpoint"]]}),
    );
    sql(
        "text.quick",
        "SELECT * FROM readings WHERE measurement != 'Instant' ORDER BY time DESC LIMIT 1000",
    );
}

// Read the source once. Only write under a new temporary directory.
#[cfg(feature = "studio")]
fn replay(db: &Embedded, root: &Path, repeats: usize) {
    let mut profile: Value = serde_json::from_slice(
        &std::fs::read(root.join(".datasets/dataset-domoticz_archive/profile.json")).unwrap(),
    )
    .unwrap();
    profile
        .as_object_mut()
        .unwrap()
        .remove("storage_format_version");
    let mut batches = Vec::new();
    for year in [2018, 2020, 2022, 2024] {
        let sql = format!(
            "SELECT * FROM readings WHERE time >= '{year}-01-01T00:00:00Z' ORDER BY time LIMIT 32768"
        );
        let mut r = db
            .admin("/datasets/domoticz_archive/sql", &json!({"sql":sql}))
            .unwrap();
        assert_eq!(r["rows"].as_array().unwrap().len(), 32768);
        batches.push(json!({"table":"readings","rows":r["rows"].take()}));
    }
    for _ in 0..repeats {
        let tmp = tempfile::tempdir().unwrap();
        let writer = Embedded::open(tmp.path(), "benchmark".repeat(4), false).unwrap();
        writer.admin("/datasets/replay/create", &profile).unwrap();
        let start = Instant::now();
        for b in &batches {
            writer.admin("/datasets/replay/append", b).unwrap();
        }
        let append = start.elapsed().as_secs_f64() * 1000.;
        writer.admin("/datasets/replay/flush", &json!({})).unwrap();
        let total = start.elapsed().as_secs_f64() * 1000.;
        drop(writer);
        let mut paths: Vec<_> = tmp
            .path()
            .join(".datasets/dataset-replay")
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.is_file())
            .collect();
        paths.sort();
        let mut bytes = 0;
        let mut hash = Sha256::new();
        for p in paths {
            let data = std::fs::read(p).unwrap();
            bytes += data.len();
            hash.update(data);
        }
        println!(
            "replay 131072 {append:.3} {total:.3} {bytes} {}",
            hex::encode(hash.finalize())
        );
    }
}
