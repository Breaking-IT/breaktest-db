#![cfg(feature = "sql")]
use breaktest_db::Embedded;
use serde_json::{Value, json};
use std::{fs, path::PathBuf};

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("bt-sql-{}-{name}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn open(&self, readonly: bool) -> Embedded {
        Embedded::open(&self.0, "admin".repeat(10), readonly).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn sql(db: &Embedded, s: &str) -> Value {
    db.admin("/sql", &json!({"database":"demo","sql":s}))
        .unwrap_or_else(|e| panic!("{s}: {e}"))
}

#[test]
fn catalog_restart_and_native_interop() {
    let root = Temp::new("catalog");
    let db = root.open(false);
    assert_eq!(sql(&db, "show databases")["rows"], json!([]));
    sql(&db, "CREATE DATABASE demo;");
    sql(
        &db,
        "CREATE TABLE cpu(time TIMESTAMP_MS, host TEXT NOT NULL, usage FLOAT)",
    );
    sql(
        &db,
        "INSERT INTO cpu VALUES (0,'pi',45.0),(1000,'pc',32),(500,'pi',67)",
    );
    sql(&db, "CREATE TABLE disk(time TIMESTAMP, bytes BIGINT)");
    sql(
        &db,
        "INSERT INTO disk VALUES (now(), 10), ('1970-01-01T00:00:00.001Z', 20)",
    );
    assert_eq!(
        sql(&db, "SELECT time, bytes FROM disk LIMIT 1")["rows"],
        json!([[1000, 20]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT COUNT(*) FROM disk WHERE time >= now() - INTERVAL '1 hour'"
        )["rows"],
        json!([[1]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time_bucket('1s', time), COUNT(*) FROM cpu GROUP BY 1 ORDER BY time DESC LIMIT 1"
        )["rows"],
        json!([[1000, 1]])
    );
    assert_eq!(sql(&db, "SHOW TABLES")["rows"], json!([["cpu"], ["disk"]]));
    assert_eq!(
        sql(&db, "describe cpu")["rows"],
        json!([
            ["time", "timestamp_ms", false],
            ["host", "text", false],
            ["usage", "float64", true]
        ])
    );
    let native = db
        .admin(
            "/datasets/demo/tables/cpu/query",
            &json!({"table":"cpu","start":0,"end":1001}),
        )
        .unwrap();
    assert_eq!(native, sql(&db, "select * from cpu"));
    db.admin(
        "/datasets/demo/tables/cpu/append",
        &json!({"table":"cpu","rows":[[1500,"pi",null]]}),
    )
    .unwrap();
    assert_eq!(
        sql(&db, "SELECT host, AVG(usage) FROM cpu GROUP BY host")["rows"],
        json!([["pc", 32.0], ["pi", 56.0]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT COUNT(*), AVG(usage) FROM cpu WHERE time >= 2000"
        )["rows"],
        json!([[0, null]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT usage, time FROM cpu WHERE host='pi' ORDER BY time DESC LIMIT 2"
        )["rows"],
        json!([[null, 1500], [67.0, 500]])
    );
    drop(db);
    let db = root.open(true);
    assert_eq!(sql(&db, "SHOW DATABASES")["rows"], json!([["demo"]]));
    assert_eq!(sql(&db, "select count(*) from cpu")["rows"], json!([[4]]));
    for s in [
        "create database blocked",
        "create table new(time timestamp,v int)",
        "insert into cpu values (1,'a',1)",
    ] {
        assert!(
            db.admin("/sql", &json!({"database":"demo","sql":s}))
                .unwrap_err()
                .starts_with("403")
        );
    }
}

#[test]
fn existing_dataset_sql_matches_json_before_and_after_flush() {
    let dir = Temp::new("legacy");
    let db = dir.open(false);
    db.admin("/datasets/demo/create",&json!({"version":1,"lifecycle":"continuous",
        "tables":{"checkout":[["time","timestamp_ms",false],["route","text",false],["duration","int32",true]]},
        "grouped_rollups":{"checkout":{"dimensions":["route"],"fields":["duration"],"intervals":[1000]}},
        "settings":{"flush_ms":60000,"flush_bytes":65536,"flush_rows":500}})).unwrap();
    db.admin("/datasets/demo/append",&json!({"table":"checkout","rows":[[100,"/cart",40],[400,"/pay",120],[1000,"/pay",300],[1500,"/pay",null]]})).unwrap();
    let q = json!({"table":"checkout","start":0,"end":2000,"interval":1000,"group_by":["route"],"aggregates":[["count","*"],["avg","duration"]]});
    let s="SELECT time_bucket('1s', time) AS bucket, route, COUNT(*), AVG(duration) FROM checkout
           WHERE time >= '1970-01-01T00:00:00Z' AND time < 2000 GROUP BY bucket,route ORDER BY bucket";
    for _ in 0..2 {
        let got = sql(&db, s);
        assert_eq!(
            got["columns"],
            json!(["bucket", "route", "count_all", "avg_duration"])
        );
        assert_eq!(
            got["rows"],
            db.admin("/datasets/demo/aggregate", &q).unwrap()["rows"]
        );
        assert_eq!(
            sql(
                &db,
                "SELECT count(*) FROM checkout WHERE route='/pay' AND duration IS NOT NULL"
            )["rows"],
            json!([[2]])
        );
        assert_eq!(
            sql(
                &db,
                "select duration from checkout where time >= 400 and time < 1000"
            )["rows"],
            json!([[120]])
        );
        db.admin("/datasets/demo/flush", &json!({})).unwrap();
    }
    assert_eq!(
        sql(
            &db,
            "select * from checkout where time >= now() - interval '1 hour'"
        )["rows"],
        json!([])
    );
    assert_eq!(
        sql(&db, &format!("EXPLAIN {s}"))["request"]["interval"],
        1000
    );
    assert!(
        db.admin(
            "/sql",
            &json!({"database":"demo","sql":"CREATE TABLE other(time timestamp, value int)"})
        )
        .is_err()
    );
    invalid(&db, "ALTER TABLE checkout ADD region TEXT");
    assert_eq!(
        sql(
            &db,
            "SELECT COUNT(*),p50(duration) FROM checkout WHERE route='/pay'"
        )["rows"],
        json!([[3, 210.0]])
    );
    sql(&db, "INSERT INTO checkout VALUES (2000,'don''t', -1)");
    assert_eq!(
        sql(&db, "select route from checkout where time=2000")["rows"],
        json!([["don't"]])
    );
}

#[test]
fn relative_time_uses_one_clock_and_native_tick_bounds() {
    let dir = Temp::new("relative");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(&db, "CREATE TABLE readings(time TIMESTAMP_NS, v int)");
    sql(
        &db,
        "INSERT INTO readings VALUES (now() - INTERVAL '6 days',1),(now() - 1 day,2)",
    );
    assert_eq!(
        sql(&db, "SELECT v FROM readings WHERE time > now() - 5 days")["rows"],
        json!([[2]])
    );
    for offset in ["5 days", "5d", "120 HOURS", "INTERVAL '5 days'"] {
        let plan = sql(
            &db,
            &format!(
                "EXPLAIN SELECT * FROM readings WHERE time > NOW() - {offset} AND time < NOW()"
            ),
        );
        let request = &plan["request"];
        assert_eq!(
            request["end"].as_i64().unwrap() - request["start"].as_i64().unwrap(),
            5 * 86_400_000_000_000_i64 - 1
        );
    }
    sql(&db, "CREATE TABLE meter(time TIMESTAMP_S, v int)");
    for offset in [
        "5",
        "1.5 days",
        "0 days",
        "5 months",
        "1 ms",
        "9223372036854775807 days",
    ] {
        invalid(
            &db,
            &format!("SELECT * FROM meter WHERE time > now() - {offset}"),
        );
    }
}

#[test]
fn iso_date_and_offset_bounds_use_exact_table_ticks() {
    let dir = Temp::new("iso");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(&db, "CREATE TABLE readings(time TIMESTAMP_NS, v int)");
    sql(
        &db,
        "INSERT INTO readings VALUES ('2024-02-29',1),('2024-02-29T01:00:00.000000001+01:00',2),('2024-03-01',3)",
    );
    assert_eq!(
        sql(
            &db,
            "SELECT v FROM readings WHERE time >= '2024-02-29' AND time < '2024-03-01' ORDER BY time"
        )["rows"],
        json!([[1], [2]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time FROM readings WHERE time = '2024-02-29T00:00:00.000000001Z'"
        )["rows"],
        json!([[1709164800000000001_i64]])
    );
    let plan = sql(
        &db,
        "EXPLAIN SELECT * FROM readings WHERE time >= '2024-02-29T02:00:00+02:00' AND time < '2024-03-01'",
    );
    assert_eq!(plan["request"]["start"], 1709164800000000000_i64);
    assert_eq!(plan["request"]["end"], 1709251200000000000_i64);
}

#[test]
fn rejects_partial_writes_scope_changes_and_unsupported_sql() {
    let dir = Temp::new("bad");
    let db = dir.open(false);
    sql(&db, "create database demo");
    sql(&db, "create table t(time timestamp_s,v int)");
    for s in [
        "create database demo",
        "insert into t values(0,1); select * from t",
        "insert into t values (0,1) bad",
        "insert into t values(0,1),(0,'bad')",
        "select * from t where time>9223372036854775807",
        "select * from t where time >= '2026-02-29'",
        "select * from t where time >= '2026-01-01T04:30:00'",
        "select * from t where time >= '2026-01-01T04:30:00.001Z'",
        "select v,count(*) from t",
        "select time_bucket('1ms',time),count(*) from t group by time",
        "explain select unsupported(v) from t",
        "explain select count(*) from t where v='bad'",
        "select v as a,v as b from t",
        "select * from t limit 0",
        "select * from t join other on true",
        "select * from t order by v",
        "select * from t where v=1 or v=",
        "select * from t;drop table t",
        "create table \"../escape\"(time timestamp,x int)",
    ] {
        assert!(
            db.admin("/sql", &json!({"database":"demo","sql":s}))
                .is_err(),
            "{s}"
        );
    }
    for s in [
        "show databases",
        "create database test",
        "insert into t values (0,1)",
    ] {
        assert!(db.admin("/datasets/demo/sql", &json!({"sql":s})).is_err());
    }
    assert!(
        db.admin(
            "/datasets/demo/sql",
            &json!({"sql":"show tables","database":"x"})
        )
        .is_err()
    );
    assert!(
        db.admin("/sql", &json!({"sql":"show tables","database":"../demo"}))
            .is_err()
    );
    assert!(
        db.dispatch("/sql", &Default::default(), b"{}")
            .unwrap_err()
            .starts_with("401")
    );
    assert_eq!(
        db.admin(
            "/datasets/demo/sql",
            &json!({"sql":"select count(*) from t"})
        )
        .unwrap()["rows"],
        json!([[0]])
    );
}

#[test]
fn limited_text_filters_keep_null_semantics_and_do_not_prune_alternatives() {
    let dir = Temp::new("limited-text");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE readings(time TIMESTAMP_NS, measurement TEXT)",
    );
    for rows in [
        "(1,'Wind'),(2,'Rain'),(3,'Instant')",
        "(4,NULL),(5,'Instant'),(6,NULL)",
    ] {
        sql(&db, &format!("INSERT INTO readings VALUES {rows}"));
        db.admin("/datasets/demo/tables/readings/flush", &json!({}))
            .unwrap();
    }
    let latest = |condition: &str| {
        sql(
            &db,
            &format!("SELECT time FROM readings WHERE {condition} ORDER BY time DESC LIMIT 2"),
        )["rows"]
            .clone()
    };
    assert_eq!(latest("measurement != 'Instant'"), json!([[2], [1]]));
    assert_eq!(latest("measurement = 'Instant'"), json!([[5], [3]]));
    assert_eq!(
        latest("measurement != 'Instant' OR measurement IS NULL"),
        json!([[6], [4]])
    );
    assert_eq!(latest("measurement = 'absent'"), json!([]));
}

#[test]
fn limit_across_out_of_order_batches_above_raw_cap() {
    let dir = Temp::new("limit");
    let db = dir.open(false);
    sql(&db, "create database demo");
    sql(&db, "create table t(time timestamp_s,v int)");
    for start in [50001, 0] {
        let rows: Vec<_> = (start..start + 50001).rev().map(|n| [n, n]).collect();
        db.admin(
            "/datasets/demo/tables/t/append",
            &json!({"table":"t","rows":rows}),
        )
        .unwrap();
        db.admin("/datasets/demo/tables/t/flush", &json!({}))
            .unwrap();
    }
    assert_eq!(
        sql(&db, "select v from t limit 2")["rows"],
        json!([[0], [1]])
    );
    assert_eq!(
        sql(&db, "select v from t order by time desc limit 2")["rows"],
        json!([[100001], [100000]])
    );
    assert_eq!(
        sql(&db, "SELECT TOP(v,2) FROM t")["rows"],
        json!([[100001],[100000]])
    );
    assert_eq!(
        sql(&db, "SELECT BOTTOM(v,2) FROM t WHERE v>=0")["rows"],
        json!([[0],[1]])
    );
    // Extended reads must filter before LIMIT and accumulate across more
    // than the raw response cap, even when generations arrive out of order.
    assert_eq!(
        sql(
            &db,
            "SELECT v FROM t WHERE v <= 90000 ORDER BY time DESC LIMIT 2"
        )["rows"],
        json!([[90000], [89999]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT v, LAG(v) OVER (ORDER BY time) AS prior FROM t LIMIT 2"
        )["rows"],
        json!([[0, null], [1, 0]])
    );
    assert_eq!(
        sql(&db, "SELECT COUNT(*),p50(v) FROM t WHERE v>=0")["rows"],
        json!([[100002, 50000.5]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT COUNT(*) FROM t WHERE v IN (14,19,3,7,2,6,9,10,12,16,5)"
        )["rows"],
        json!([[11]])
    );
}

#[cfg(feature = "sql-cli")]
#[test]
fn shell_reopens_over_http_and_enforces_read_scope() {
    use std::{
        io::Write,
        net::{TcpListener, TcpStream},
        process::{Child, Command, Stdio},
        time::Duration,
    };
    struct Server(Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = Temp::new("shell");
    let bin = env!("CARGO_BIN_EXE_btdb-cli");
    let mut shell = Command::new(bin)
        .args(["shell", "--local"])
        .arg(&dir.0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    shell.stdin.take().unwrap().write_all(b"CREATE DATABASE demo;\nUSE demo;\nCREATE TABLE t(time timestamp_s,v int);\nINSERT INTO t VALUES (1,42);\nSELECT *\nFROM t;\n\\q\n").unwrap();
    let result = shell.wait_with_output().unwrap();
    assert!(result.status.success());
    assert!(String::from_utf8_lossy(&result.stdout).contains("time\tv\n1\t42"));
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let admin = "a".repeat(48);
    let read = "b".repeat(48);
    let _guard = Server(
        Command::new(env!("CARGO_BIN_EXE_btdb"))
            .arg("serve")
            .arg(&dir.0)
            .arg(addr.to_string())
            .env("BREAKTEST_DB_ADMIN_TOKEN", &admin)
            .env("BREAKTEST_DB_DATASET_READ_TOKEN", &read)
            .env("BREAKTEST_DB_INFLUX_BUCKET", "demo")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    for _ in 0..500 {
        if TcpStream::connect(addr).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let request = |is_admin: bool, db: &str, s: &str| {
        let mut cmd = Command::new(bin);
        cmd.env_remove("BREAKTEST_DB_ADMIN_TOKEN")
            .env("BREAKTEST_DB_DATASET_READ_TOKEN", &read);
        if is_admin {
            cmd.env("BREAKTEST_DB_ADMIN_TOKEN", &admin);
        }
        cmd.args([
            "query",
            "--json",
            "--url",
            &format!("http://{addr}"),
            "-d",
            db,
            s,
        ])
        .output()
        .unwrap()
    };
    for is_admin in [true, false] {
        let r = request(is_admin, "demo", "SELECT v FROM t");
        assert!(r.status.success(), "{}", String::from_utf8_lossy(&r.stderr));
        assert_eq!(
            serde_json::from_slice::<Value>(&r.stdout).unwrap()["rows"],
            json!([[42]])
        );
    }
    let r = request(false, "demo", "SELECT P95(v) AS latency FROM t WHERE v>=40");
    assert!(r.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&r.stdout).unwrap(),
        json!({"columns":["latency"],"rows":[[42.0]]})
    );
    assert!(
        !request(false, "demo", "ALTER TABLE t ADD COLUMN bad INT")
            .status
            .success()
    );
    assert!(!request(false, "other", "show tables").status.success());
    assert!(
        !request(false, "demo", "INSERT INTO t VALUES (2,1)")
            .status
            .success()
    );
}

fn metrics(db: &Embedded) {
    sql(db, "CREATE DATABASE demo");
    sql(
        db,
        "CREATE TABLE samples(time TIMESTAMP_MS, host TEXT, v INT, busy BOOLEAN, ratio FLOAT)",
    );
    sql(
        db,
        "INSERT INTO samples VALUES(3000,'api',40,true,4.5),(0,'api',10,false,1.1),(1000,'db',20,true,2.2),(100,'api',null,null,null),(250,'db',30,false,3.3)",
    );
}
fn invalid(db: &Embedded, statement: &str) {
    assert!(
        db.admin("/sql", &json!({"database":"demo","sql":statement}))
            .is_err(),
        "{statement}"
    );
}

#[test]
fn filters_expressions_and_exact_percentiles() {
    let root = Temp::new("analytics");
    let db = root.open(false);
    metrics(&db);
    let bad_quotes = db
        .admin(
            "/sql",
            &json!({
                "database": "demo",
                "sql": r#"SELECT * FROM samples WHERE "host" != "api" LIMIT 100"#
            }),
        )
        .unwrap_err();
    assert!(bad_quotes.contains("single quotes"));
    for _ in 0..2 {
        assert_eq!(
            sql(
                &db,
                "SELECT time, (v + 1) * 2 - 1 AS doubled FROM samples WHERE time BETWEEN 0 AND 1000 AND (busy = true OR ratio >= 3.2) AND host IN ('api','db') ORDER BY time DESC"
            )["rows"],
            json!([[1000, 41.0], [250, 61.0]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT time FROM samples WHERE time=100 OR time=1000 AND v=20"
            )["rows"],
            json!([[100], [1000]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT host FROM samples WHERE host LIKE 'a%' AND v NOT BETWEEN 11 AND 50 AND busy IS NOT NULL"
            )["rows"],
            json!([["api"]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT host, SUM(v)/COUNT(v) AS mean, p50(v), COUNT(*) FROM samples WHERE v>=10 GROUP BY host ORDER BY host DESC"
            )["rows"],
            json!([["db", 25.0, 25.0, 2], ["api", 25.0, 25.0, 2]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) AS median, percentile(v,0.25), p95(v), AVG(v), MAX(v)-MIN(v) AS spread FROM samples"
            )["rows"],
            json!([[25.0, 17.5, 38.5, 25.0, 30.0]])
        );
        assert_eq!(
            sql(&db, "SELECT count(*),p95(v),AVG(v) FROM samples WHERE v>80")["rows"],
            json!([[0, null, null]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT COUNT(*),SUM(v) FROM samples WHERE host NOT IN ('api') AND v<30"
            )["rows"],
            json!([[1, 20]])
        );
        let plan = sql(
            &db,
            "EXPLAIN SELECT COUNT(*) FROM samples WHERE host LIKE 'a%' AND host IN ('api','db')",
        );
        assert_eq!(plan["operation"], "aggregate");
        assert_eq!(
            plan["request"]["filters"],
            json!([["host", "starts_with", "a"], ["host", "in", ["api", "db"]]])
        );
        let ranks = sql(&db, "EXPLAIN SELECT P99(v) FROM samples WHERE v>1");
        assert_eq!(ranks["operation"], "aggregate");
        assert_eq!(
            ranks["request"]["aggregates"],
            json!([["percentile", "v", 0.99]])
        );
        db.admin("/datasets/demo/tables/samples/flush", &json!({}))
            .unwrap();
    }
    for bad in [
        "SELECT count(*) FROM samples WHERE v = '10'",
        "SELECT avg(host) FROM samples",
        "SELECT v/0 FROM samples",
        "SELECT percentile(v,1.1) FROM samples",
        "SELECT p95(host) FROM samples",
        "SELECT v FROM samples WHERE host REGEXP '[unclosed'",
        "SELECT * FROM samples WHERE v IN (1, null)",
        "SELECT 10 + host FROM samples",
        "SELECT sum(v)+v FROM samples",
        "SELECT * FROM samples WHERE v=0 OR missing=1",
    ] {
        invalid(&db, bad);
    }
}

#[test]
fn dense_time_ranges_and_windows() {
    let root = Temp::new("series");
    let db = root.open(false);
    metrics(&db);
    assert_eq!(
        sql(
            &db,
            "SELECT time_bucket_gapfill('1s',time) AS bucket, COUNT(*), AVG(v) FROM samples WHERE time>=0 AND time<5000 GROUP BY bucket"
        )["rows"],
        json!([
            [0, 3, 20.0],
            [1000, 1, 20.0],
            [2000, 0, null],
            [3000, 1, 40.0],
            [4000, 0, null]
        ])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time_bucket('1s',time),host,MAX(v) FROM samples WHERE time<4000 GROUP BY 1,2 FILL(PREVIOUS) ORDER BY time DESC LIMIT 4"
        )["rows"],
        json!([
            [3000, "db", 20],
            [3000, "api", 40],
            [2000, "db", 20],
            [2000, "api", 10]
        ])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time_bucket('1s',time),p95(v) FROM samples WHERE time>=5000 AND time<7000 GROUP BY time FILL(0)"
        )["rows"],
        json!([[5000, 0], [6000, 0]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time, ROW_NUMBER() OVER (PARTITION BY host ORDER BY time) AS n, v - LAG(v) OVER (PARTITION BY host ORDER BY time) AS diff, LEAD(v) OVER (ORDER BY time) AS next_v, AVG(v) OVER (ORDER BY time ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mean FROM samples WHERE v IS NOT NULL ORDER BY time DESC LIMIT 3"
        )["rows"],
        json!([
            [3000, 2, 30.0, null, 30.0],
            [1000, 2, -10.0, 40, 25.0],
            [250, 1, null, 20, 20.0]
        ])
    );
    for bad in [
        "SELECT time_bucket_gapfill('1ms',time),avg(v) FROM samples GROUP BY time",
        "SELECT time_bucket_gapfill('1ms',time),avg(v) FROM samples WHERE time<100001 GROUP BY time",
        "SELECT lag(v) OVER (ORDER BY host) FROM samples",
        "SELECT sum(v) OVER (ORDER BY time ROWS 100001 PRECEDING) FROM samples",
    ] {
        invalid(&db, bad)
    }
}

#[test]
fn time_join_and_unmatched_rows() {
    let root = Temp::new("joins");
    let db = root.open(false);
    metrics(&db);
    sql(
        &db,
        "CREATE TABLE memory(time TIMESTAMP_MS,host TEXT, used INT)",
    );
    sql(
        &db,
        "INSERT INTO memory VALUES (0,'api',5),(0,'api',7),(250,'other',5),(3000,'api',20)",
    );
    assert_eq!(
        sql(
            &db,
            "SELECT s.time,s.v,m.used FROM samples s LEFT JOIN memory AS m ON s.time=m.time AND s.host=m.host WHERE s.time>=100 ORDER BY s.time"
        )["rows"],
        json!([
            [100, null, null],
            [250, 30, null],
            [1000, 20, null],
            [3000, 40, 20]
        ])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time,host,v/used AS ratio FROM samples JOIN memory USING(time,host) WHERE used>6 ORDER BY time"
        )["rows"],
        json!([[0, "api", 10.0 / 7.0], [3000, "api", 2.0]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time FROM samples JOIN memory USING(time) WHERE time=0"
        )["rows"],
        json!([[0], [0]])
    );
    for s in [
        "SELECT s.v FROM samples s JOIN memory m ON s.host=m.host",
        "SELECT host FROM samples JOIN memory USING(time)",
        "SELECT * FROM samples JOIN memory USING(time)",
    ] {
        invalid(&db, s)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn additive_schema_changes_preserve_native_rows_across_restart() {
    let root = Temp::new("evolution");
    let db = root.open(false);
    metrics(&db);
    let path = "/datasets/demo/tables/samples";
    db.admin(&format!("{path}/flush"), &json!({})).unwrap();
    sql(&db, "INSERT INTO samples(host,time,v) VALUES('db',4000,77)");
    for s in [
        "ALTER TABLE samples ADD COLUMN region TEXT NOT NULL",
        "ALTER TABLE samples ADD host INT",
        "ALTER TABLE samples ADD x TEXT; DROP TABLE samples",
        "INSERT INTO samples(time,v,v) VALUES(3,4,5)",
    ] {
        invalid(&db, s)
    }
    assert!(
        db.admin(
            "/datasets/demo/sql",
            &json!({"sql":"ALTER TABLE samples ADD z INT"})
        )
        .unwrap_err()
        .starts_with("403")
    );
    assert_eq!(
        sql(&db, "ALTER TABLE samples ADD COLUMN region TEXT")["rows"],
        6
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time,v,region FROM samples ORDER BY time DESC LIMIT 1"
        )["rows"],
        json!([[4000, 77, null]])
    );
    sql(
        &db,
        "INSERT INTO samples(region,time,v) VALUES ('eu',5000,99)",
    );
    db.admin(
        &format!("{path}/append"),
        &json!({"table":"samples","rows":[[6000,"db",80,false,1.5,"us"]]}),
    )
    .unwrap();
    drop(db);
    let db = root.open(true);
    assert_eq!(
        sql(&db, "DESCRIBE samples")["rows"][5],
        json!(["region", "text", true])
    );
    assert_eq!(
        sql(&db, "SELECT count(*),count(region) FROM samples")["rows"],
        json!([[8, 2]])
    );
    assert_eq!(
        sql(&db, "SELECT * FROM samples"),
        db.admin(
            &format!("{path}/query"),
            &json!({"table":"samples","start":0,"end":7000})
        )
        .unwrap()
    );
    invalid(&db, "ALTER TABLE samples ADD z INT");
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn interrupted_schema_stage_cannot_replace_the_table() {
    let root = Temp::new("interrupted");
    let db = root.open(false);
    metrics(&db);
    let stage = root
        .0
        .join(".datasets/dataset-demo/.datasets/.alter-samples");
    fs::create_dir(&stage).unwrap();
    fs::write(stage.join("marker"), "keep").unwrap();
    invalid(&db, "ALTER TABLE samples ADD region TEXT");
    assert_eq!(fs::read_to_string(stage.join("marker")).unwrap(), "keep");
    assert_eq!(
        sql(&db, "SELECT COUNT(*) FROM samples")["rows"],
        json!([[5]])
    );
    assert_eq!(
        sql(&db, "DESCRIBE samples")["rows"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
}

#[test]
fn time_predicates_and_large_integers_remain_exact() {
    let root = Temp::new("numbers");
    let db = root.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE feed(time timestamp_ns, n UINT64, reading REAL)",
    );
    sql(
        &db,
        "INSERT INTO feed VALUES(0,9007199254740992,1.1),(1,9007199254740993,1.2),(2,18446744073709551615,null)",
    );
    assert_eq!(
        sql(
            &db,
            "SELECT n FROM feed WHERE n>9007199254740992 AND n<>18446744073709551615"
        )["rows"],
        json!([[9007199254740993u64]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time FROM feed WHERE reading=1.1 OR reading IS NULL"
        )["rows"],
        json!([[0], [2]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT time FROM feed WHERE time>=1 AND (time < 1 OR time=2)"
        )["rows"],
        json!([[2]])
    );
    let nested = format!("SELECT {}n{} FROM feed", "(".repeat(100), ")".repeat(100));
    invalid(&db, &nested);
    let nested = format!(
        "SELECT * FROM feed WHERE {}n=0{}",
        "(".repeat(100),
        ")".repeat(100)
    );
    invalid(&db, &nested);
}

#[test]
fn numeric_predicates_and_cached_measures_match_across_frames() {
    let dir = Temp::new("typed-predicates");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE readings(time TIMESTAMP_NS, v DOUBLE, n INT, uid UINT64, ratio REAL, name TEXT)",
    );
    let queries = [
        "SELECT COUNT(*), AVG(v), FIRST(v), LAST(v), SUM(ratio) FROM readings WHERE v BETWEEN -1.5 AND 40.5",
        "SELECT COUNT(*), AVG(v), MIN(v), MAX(v), SUM(v) FROM readings WHERE v NOT BETWEEN -1.5 AND 40.5",
        "SELECT COUNT(*), AVG(v) FROM readings WHERE v > 40.5 OR v < -1.5",
        "SELECT COUNT(*), SUM(ratio) FROM readings WHERE ratio >= 0.1 AND ratio < 0.75",
        "SELECT COUNT(*), MAX(uid) FROM readings WHERE uid BETWEEN 9007199254740993 AND 18446744073709551615",
        "SELECT COUNT(*), AVG(v) FROM readings WHERE v NOT BETWEEN 10 AND -10",
        "SELECT COUNT(*), AVG(v) FROM readings WHERE v BETWEEN 10 AND -10",
        "SELECT COUNT(*), LAST(name) FROM readings WHERE v >= 1.125",
        "SELECT COUNT(*), SUM(n), MAX(n) FROM readings WHERE n NOT BETWEEN -3 AND 3",
        "SELECT COUNT(*), AVG(v) FROM readings WHERE n NOT IN (-3,1,3,4294967295)",
        "SELECT name,n,COUNT(*),AVG(v) FROM readings WHERE n NOT IN (2,3) AND name='x' GROUP BY name,n",
        "SELECT COUNT(*), AVG(v) FROM readings WHERE v IS NOT NULL",
        "SELECT COUNT(*), AVG(v) FROM readings WHERE v IS NULL",
        "SELECT n, name, COUNT(*), AVG(v) FROM readings WHERE (v < 2 OR v > 30) AND v != 1 GROUP BY n,name",
        "SELECT COUNT(*), FIRST(uid),LAST(uid) FROM readings WHERE uid IN (0,1,2,3,4,5,6,7,8,18446744073709551615)",
        "SELECT COUNT(*), MIN(uid) FROM readings WHERE uid NOT IN (0,1,2,3,4,5,6,7,8,18446744073709551615)",
        "SELECT time,uid FROM readings WHERE uid > 9223372036854775807 AND uid <= 18446744073709551615 ORDER BY time DESC LIMIT 50",
        "SELECT time,v FROM readings WHERE v NOT IN (0.25,2.5) OR (n < 0 AND v IS NULL) ORDER BY time LIMIT 20",
        "SELECT name,COUNT(*),AVG(ratio),FIRST(v),LAST(v) FROM readings WHERE ratio >= 1.25 AND ratio < 2.5 GROUP BY name",
        "SELECT COUNT(*),AVG(v) FROM readings WHERE name = 'x' AND v IS NOT NULL AND v >= 0",
        "SELECT COUNT(*),AVG(v) FROM readings WHERE (n = 2 AND v < 1) OR (n = 1 AND v > 0) OR n IS NULL",
        "SELECT COUNT(*),AVG(v) FROM readings WHERE v IS NULL AND v IS NOT NULL",
    ];
    for batch in 0..3 {
        let rows: Vec<_> = (0..256)
            .map(|k| {
                let i = k + 256 * batch;
                json!([
                    i,
                    (i % 7 != 0).then_some((i - 128) as f64 / 8.0),
                    (i % 9 != 0).then_some(i % 11 - 5),
                    ([
                        None,
                        Some(0),
                        Some(9),
                        Some(u64::MAX),
                        Some(9007199254740993)
                    ][i as usize % 5]),
                    (i % 5 != 0).then_some((i % 21) as f64 / 8.0),
                    if i % 2 == 0 { "x" } else { "y" }
                ])
            })
            .collect();
        db.admin(
            "/datasets/demo/tables/readings/append",
            &json!({"table":"readings","rows":rows}),
        )
        .unwrap();
        let pending: Vec<_> = queries.iter().map(|q| sql(&db, q)).collect();
        db.admin("/datasets/demo/tables/readings/flush", &json!({}))
            .unwrap();
        for (q, expected) in queries.iter().zip(pending) {
            assert_eq!(sql(&db, q), expected, "{q}");
        }
    }
}

#[test]
fn text_predicates_distinct_and_bounds_before_and_after_flush() {
    let dir = Temp::new("patterns");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(&db, "CREATE TABLE t(time TIMESTAMP_NS, host TEXT, v INT)");
    sql(
        &db,
        "INSERT INTO t VALUES (1,'PV-Sum',1),(2,null,2),(3,'pv-a',3),(4,'x.Sum',null),(5,'PV-Sum',5),(6,'a_b',6),(7,'ä',7)",
    );
    for _ in 0..2 {
        for (expr, ids) in [
            ("host REGEXP '^PV-(Sum|Rain)$'", json!([[1], [5]])),
            ("host ~ 'Sum$'", json!([[1], [4], [5]])),
            ("REGEXP_LIKE(host,'^pv-')", json!([[3]])),
            ("host ILIKE 'pv%'", json!([[1], [3], [5]])),
            ("host NOT ILIKE '%sum'", json!([[3], [6], [7]])),
            ("host LIKE '%.S_m%'", json!([[4]])),
            ("host LIKE '_'", json!([[7]])),
            (r"host LIKE '%\_%'", json!([[6]])),
            ("NOT (host LIKE '%Sum' OR v = 3)", json!([[6], [7]])),
            ("NOT (host <> 'pv-a' AND host <> 'a_b')", json!([[3], [6]])),
            ("host NOT IN ('pv-a','PV-Sum')", json!([[4], [6], [7]])),
            (
                "NOT (host REGEXP 'Sum' OR host IS NULL)",
                json!([[3], [6], [7]]),
            ),
            (
                "(host = 'pv-a' OR (host='PV-Sum' OR host='ä')) AND v > 1",
                json!([[3], [5], [7]]),
            ),
        ] {
            let raw = sql(&db, &format!("SELECT time FROM t WHERE {expr}"));
            assert_eq!(raw["rows"], ids, "{expr}");
            let agg = sql(&db, &format!("SELECT COUNT(*) FROM t WHERE {expr}"));
            assert_eq!(
                agg["rows"],
                json!([[ids.as_array().unwrap().len()]]),
                "{expr}"
            );
        }
        let plan = sql(
            &db,
            "EXPLAIN SELECT AVG(v) FROM t WHERE (host='x' OR host='y') AND host NOT IN ('z','q')",
        );
        assert_eq!(plan["operation"], "aggregate");
        assert_eq!(
            plan["request"]["filters"],
            json!([["host", "in", ["x", "y"]], ["host", "not_in", ["z", "q"]]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT DISTINCT host FROM t WHERE v <= 5 ORDER BY host"
            )["rows"],
            json!([["PV-Sum"], ["pv-a"], [null]])
        );
        assert_eq!(
            sql(&db, "SELECT COUNT(DISTINCT host) AS n FROM t")["rows"],
            json!([[5]])
        );
        assert_eq!(
            sql(&db, "SELECT COUNT(DISTINCT host) FROM t WHERE v = 999")["rows"],
            json!([[0]])
        );
        assert_eq!(
            sql(&db, "SELECT MIN(time), MAX(time) FROM t WHERE v >= 2")["rows"],
            json!([[2, 7]])
        );
        db.admin("/datasets/demo/tables/t/flush", &json!({}))
            .unwrap();
    }
    for bad in [
        "host REGEXP '['",
        "host NOT IN ()",
        "host LIKE 'a\\'",
        "v REGEXP 'a'",
        "host REGEXP 'x{9000000}'",
    ] {
        invalid(&db, &format!("SELECT COUNT(*) FROM t WHERE {bad}"));
    }
}

#[test]
fn descending_lag_retains_history_and_breaks_ties_in_input_order() {
    let dir = Temp::new("lag-tail");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(&db, "CREATE TABLE t(time TIMESTAMP_NS,v INT)");
    sql(
        &db,
        "INSERT INTO t VALUES (2,1),(4,2),(4,3),(1,4),(3,5),(4,6),(5,7),(4,8)",
    );
    for _ in 0..2 {
        let q = "SELECT time,v,LAG(v,2) OVER (ORDER BY time) AS diff FROM t ORDER BY time DESC";
        let all = sql(&db, q);
        for n in 1..=8 {
            let result = sql(&db, &format!("{q} LIMIT {n}"));
            assert_eq!(
                result["rows"].as_array().unwrap(),
                &all["rows"].as_array().unwrap()[..n]
            );
        }
        db.admin("/datasets/demo/tables/t/flush", &json!({}))
            .unwrap();
    }
}

#[test]
fn ranked_values_having_and_scaled_sums_use_all_matching_rows() {
    let dir = Temp::new("ranking");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE t(time TIMESTAMP_NS, host TEXT, v INT NOT NULL, x DOUBLE, uid UINT64)",
    );
    sql(
        &db,
        "INSERT INTO t VALUES (1,'a',1,null,9223372036854775808),(2,'b',3,4,0),(3,'b',2,-1,null),(4,'a',4,8,9223372036854775809),(5,'c',5,9,13)",
    );
    for _ in 0..2 {
        assert_eq!(
            sql(
                &db,
                "SELECT time,x AS amount FROM t ORDER BY amount DESC LIMIT 2"
            )["rows"],
            json!([[5, 9.0], [4, 8.0]])
        );
        assert_eq!(
            sql(&db, "SELECT time,x FROM t WHERE v <= 4 ORDER BY x LIMIT 2")["rows"],
            json!([[3, -1.0], [2, 4.0]])
        );
        assert_eq!(
            sql(&db, "SELECT time,uid FROM t ORDER BY uid DESC LIMIT 1")["rows"],
            json!([[4, 9223372036854775809u64]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT host,COUNT(*) AS n FROM t GROUP BY host HAVING COUNT(*) > 1 ORDER BY host"
            )["rows"],
            json!([["a", 2], ["b", 2]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT host,SUM(x) AS total FROM t GROUP BY host HAVING total < 8 ORDER BY total DESC LIMIT 1"
            )["rows"],
            json!([["b", 3.0]])
        );
        assert_eq!(
            sql(&db, "SELECT SUM(v * 2),SUM(x * -0.5) FROM t")["rows"],
            json!([[30.0, -10.0]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT host,SUM(x * 2) FROM t WHERE v < 5 GROUP BY host ORDER BY host"
            )["rows"],
            json!([["a", 16.0], ["b", 6.0]])
        );
        assert_eq!(
            sql(&db, "SELECT SUM(x * 2) FROM t WHERE x IS NULL")["rows"],
            json!([[null]])
        );
        db.admin("/datasets/demo/tables/t/flush", &json!({}))
            .unwrap();
    }
    for query in [
        "SELECT host FROM t ORDER BY host LIMIT 3",
        "SELECT SUM(x),SUM(x * 3) AS tripled FROM t",
        "SELECT SUM(host * 3) FROM t",
        "SELECT host,COUNT(*) FROM t GROUP BY host HAVING SUM(x)>0",
    ] {
        invalid(&db, query);
    }
}

#[test]
fn raw_statistics_sql_and_native_match_across_flush_and_rollups() {
    let dir = Temp::new("statistics");
    let db = dir.open(false);
    db.admin("/datasets/demo/create",&json!({"version":1,"lifecycle":"continuous",
        "tables":{"stats":[["time","timestamp_ms",false],["route","text",false],
            ["duration","int32",true],["value","float64",true],["counter","int64",false]]},
        "grouped_rollups":{"stats":{"dimensions":["route"],"fields":["duration"],"intervals":[1000]}},
        "settings":{"flush_ms":60000,"flush_bytes":65536,"flush_rows":500}})).unwrap();
    db.admin(
        "/datasets/demo/append",
        &json!({"table":"stats","rows":[
        [300,"x",3,3.0,9007199254740995i64],[200,"x",1,1.0,9007199254740993i64],
        [100,"x",3,3.0,9007199254740995i64],[50,"x",1,1.0,9007199254740993i64],
        [600,"x",null,null,0],[1000,"x",5,5.0,0],[2000,"x",null,null,0]]}),
    )
    .unwrap();
    for _ in 0..2 {
        for field in ["duration", "value"] {
            let measures = [
                "variance",
                "stddev",
                "var_pop",
                "stddev_pop",
                "median",
                "min_time",
                "max_time",
            ];
            let expr = measures.map(|name| format!("{name}({field})")).join(",");
            let q = json!({"table":"stats","start":0,"end":3000,"interval":1000,"group_by":["route"],
                "aggregates":measures.map(|name| [name,field])});
            let native = db.admin("/datasets/demo/aggregate", &q).unwrap();
            let result = sql(
                &db,
                &format!(
                    "select time_bucket('1s',time) as bucket,route,{expr} from stats where time < 3000 group by bucket,route order by bucket"
                ),
            );
            assert_eq!(native["rows"], result["rows"]);
            let rows = &native["rows"];
            assert!((rows[0][2].as_f64().unwrap() - 4. / 3.).abs() < 1e-12);
            assert!((rows[0][3].as_f64().unwrap() - (4f64 / 3.).sqrt()).abs() < 1e-12);
            assert_eq!(
                &rows[0].as_array().unwrap()[4..],
                &[json!(1.), json!(1.), json!(2.), json!(50), json!(100)]
            );
            assert_eq!(
                rows[1],
                json!([1000, "x", null, null, 0., 0., 5., 1000, 1000])
            );
            assert_eq!(
                rows[2],
                json!([2000, "x", null, null, null, null, null, null, null])
            );
            let filtered = sql(
                &db,
                &format!("select {expr} from stats where {field} >= 3 AND time < 1000"),
            );
            assert_eq!(filtered["rows"], json!([[0., 0., 0., 0., 3., 100, 100]]));
            let all = sql(&db, &format!("select {expr} from stats where time < 1000"));
            assert_eq!(&all["rows"][0], &json!(&rows[0].as_array().unwrap()[2..]));
        }
        let counters = sql(
            &db,
            "select var_pop(counter),min_time(counter),max_time(counter) from stats where time < 500",
        );
        assert_eq!(counters["rows"], json!([[1., 50, 100]]));
        assert!(
            db.admin(
                "/sql",
                &json!({"database":"demo","sql":"select variance(route) from stats"})
            )
            .is_err()
        );
        db.admin("/datasets/demo/flush", &json!({})).unwrap();
    }

    // Late extrema must beat earlier physical winners on an equal value.
    db.admin(
        "/datasets/demo/append",
        &json!({"table":"stats","rows":[
        [30,"x",3,3.0,1],[10,"x",1,1.0,2]]}),
    )
    .unwrap();
    for _ in 0..2 {
        let q = sql(
            &db,
            "select min_time(duration),max_time(duration),var_samp(duration),stddev_samp(duration),median(duration),p50(duration) from stats where time < 1000",
        );
        let row = &q["rows"][0];
        assert_eq!(row[0], 10);
        assert_eq!(row[1], 30);
        assert!((row[2].as_f64().unwrap() - 1.2).abs() < 1e-12);
        assert!((row[3].as_f64().unwrap() - 1.2f64.sqrt()).abs() < 1e-12);
        assert_eq!(row[4], row[5]);
        db.admin("/datasets/demo/flush", &json!({})).unwrap();
    }
}

#[test]
fn ordered_transforms_follow_series_and_preserve_counter_precision() {
    let root = Temp::new("transforms");
    let db = root.open(false);
    sql(&db, "create database demo");
    sql(
        &db,
        "create table readings(time timestamp_ms, host text, v uint64)",
    );
    sql(
        &db,
        "insert into readings values(3000,'a',5),(0,'a',9007199254740992),(2000,'a',2),(1000,'b',2),(1000,'a',9007199254740993),(1500,'a',null)",
    );
    for _ in 0..2 {
        let ops = [
            "difference",
            "non_negative_difference",
            "derivative",
            "non_negative_derivative",
            "elapsed",
            "increase",
            "cumulative_sum",
            "moving_average",
            "exponential_moving_average",
            "running_integral",
        ];
        let mut terms = vec![];
        let mut specs = vec![];
        for name in ops {
            let mut s = json!({"field":"v","op":name,"partition_by":"host"});
            let param = match name {
                "moving_average" | "exponential_moving_average" => {
                    s["period"] = json!(2);
                    ",2"
                }
                "elapsed" => {
                    s["unit"] = json!("1ms");
                    ",'1ms'"
                }
                _ => "",
            };
            terms.push(format!(
                "{name}(v{param}) over(partition by host order by time)"
            ));
            specs.push(s);
        }
        let query = format!(
            "select time,host,v,{} from readings order by time",
            terms.join(",")
        );
        let a = sql(&db, &query);
        let b = db
            .admin(
                "/datasets/demo/tables/readings/query",
                &json!({"table":"readings","start":0,"end":4000,"transforms":specs}),
            )
            .unwrap();
        assert_eq!(a["rows"], b["rows"]);
        let rows = a["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r[1] == "a")
            .collect::<Vec<_>>();
        assert_eq!(rows[1][3], 1.);
        assert_eq!(rows[1][5], 1.);
        assert_eq!(rows[1][7], 1000.);
        assert_eq!(rows[2][3], Value::Null);
        assert!(rows[3][4].is_null());
        assert_eq!(rows[3][8], 2.);
        assert_eq!(rows[4][10], 3.5);
        assert_eq!(
            sql(
                &db,
                "select difference(v) from readings where host='a' order by time desc limit 1"
            )["rows"],
            json!([[3.]])
        );
        db.admin("/datasets/demo/tables/readings/flush", &json!({}))
            .unwrap();
    }
    invalid(&db, "select moving_average(v,0) from readings");
    invalid(&db, "select derivative(host) from readings");
    invalid(&db, "select elapsed(v,'0s') from readings");
}

#[test]
fn shifted_gapfill_and_series_paging() {
    let root = Temp::new("linear");
    let db = root.open(false);
    sql(&db, "create database demo");
    sql(
        &db,
        "create table series(time timestamp_ms, h text, v float)",
    );
    sql(
        &db,
        "insert into series values(700,'a',2),(2700,'a',8),(1700,'b',14)",
    );
    let q = "select time_bucket('1s',time,'-500ms') as t,h,mean(v) from series where time<4500 group by t,h fill(linear) order by t";
    let rows = sql(&db, q);
    assert_eq!(rows["rows"].as_array().unwrap().len(), 10);
    assert_eq!(rows["rows"][0], json!([-500, "a", null]));
    assert_eq!(rows["rows"][4], json!([1500, "a", 5.]));
    assert_eq!(rows["rows"][9], json!([3500, "b", null]));
    let reply=db.admin("/datasets/demo/tables/series/aggregate",&json!({"table":"series","start":0,"end":4500,"interval":1000,"origin":-500,"group_by":["h"],"aggregates":[["avg","v"]],"fill":"linear"})).unwrap();
    assert_eq!(reply["rows"], rows["rows"]);
    assert_eq!(
        sql(&db, &format!("{q} limit 1 offset 2 slimit 1 soffset 1"))["rows"],
        json!([[1500, "b", 14.]])
    );
    assert_eq!(
        sql(
            &db,
            "select v from series order by time desc limit 1 offset 1"
        )["rows"],
        json!([[14.]])
    );
}

#[test]
fn shared_numeric_ranks_match_native_and_sql() {
    let root = Temp::new("percentile");
    let db = root.open(false);
    sql(&db, "create database demo");
    sql(
        &db,
        "create table r(time timestamp_ms, host text, v int64, x float)",
    );
    sql(
        &db,
        "insert into r values(1,'a',1,5),(2,'a',3,null),(4,'a',7,9),(5,'b',null,null)",
    );
    let path = "/datasets/demo/tables/r/aggregate";
    let mut q = json!({"table":"r","start":0,"end":10,"interval":10,"group_by":["host"],
      "aggregates":[["percentile","v",0.0],["median","v"],["percentile","v",0.75],
      ["percentile","v",1.0],["percentile","x",0.5]]});
    for _ in 0..2 {
        let reply = db.admin(path, &q).unwrap();
        assert_eq!(
            reply["rows"],
            json!([
                [0, "a", 1., 3., 5., 7., 7.],
                [0, "b", null, null, null, null, null]
            ])
        );
        assert_eq!(
            reply["columns"],
            json!([
                "time", "host", "p0_v", "median_v", "p75_v", "p100_v", "p50_x"
            ])
        );
        let result = sql(
            &db,
            "select time_bucket('10ms',time),host,percentile(v,0),median(v),percentile(v,0.75),percentile(v,1),p50(x) from r group by time,host",
        );
        assert_eq!(reply["rows"], result["rows"]);
        assert_eq!(
            sql(
                &db,
                "select percentile(v,0.75)-p50(v) as diff from r where host='a' or host='z'"
            )["rows"],
            json!([[2.]])
        );
        db.admin("/datasets/demo/tables/r/flush", &json!({}))
            .unwrap();
    }
    for bad in [
        json!(["percentile", "v"]),
        json!(["percentile", "host", 0.5]),
        json!(["percentile", "v", null]),
        json!(["percentile", "v", -1]),
        json!(["percentile", "v", 2]),
        json!(["avg", "x", 0.5]),
    ] {
        q["aggregates"] = json!([bad]);
        assert!(db.admin(path, &q).is_err());
    }
}

#[test]
fn selector_timestamps_share_the_winning_non_null_sample() {
    let root = Temp::new("selector_times");
    let db = root.open(false);
    sql(&db, "create database demo");
    sql(&db, "create table r(time timestamp_ms, name text, v float)");
    sql(
        &db,
        "insert into r values(5,'a',1),(3,'b',null),(0,null,null),(5,'c',2),(8,null,null)",
    );
    let path = "/datasets/demo/tables/r/aggregate";
    let q = json!({"table":"r","start":0,"end":10,"interval":10,
        "aggregates":[["first_time","name"],["first","name"],["last","name"],["last_time","name"],["last_time","v"],["last","v"]]});
    for _ in 0..2 {
        let reply = db.admin(path, &q).unwrap();
        assert_eq!(reply["rows"], json!([[0, 3, "b", "c", 5, 5, 2.]]));
        assert_eq!(
            sql(
                &db,
                "select time_bucket('10ms',time),first_time(name),first(name),last(name),last_time(name),last_time(v),last(v) from r group by time"
            )["rows"],
            reply["rows"]
        );
        assert_eq!(sql(&db, "select p50(time) from r")["rows"], json!([[5.]]));
        db.admin("/datasets/demo/tables/r/flush", &json!({}))
            .unwrap();
    }
}

#[test]
fn narrow_time_projection_across_published_and_pending_rows() {
    let dir = Temp::new("narrow-raw");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE cpu(time TIMESTAMP_NS, host TEXT, unused INT64, v FLOAT64)",
    );
    sql(
        &db,
        "INSERT INTO cpu VALUES (1,'a',5,1.5),(3,'b',8,2),(4,'a',7,NULL)",
    );
    db.admin("/datasets/demo/tables/cpu/flush", &json!({}))
        .unwrap();
    sql(&db, "INSERT INTO cpu VALUES (2,'a',6,3),(5,'b',1,5)");
    for _ in 0..2 {
        assert_eq!(
            sql(
                &db,
                "SELECT time,v FROM cpu WHERE host='a' ORDER BY time DESC LIMIT 2"
            )["rows"],
            json!([[4, null], [2, 3.0]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT time,host,v FROM cpu ORDER BY time LIMIT 2 OFFSET 1"
            )["rows"],
            json!([[2, "a", 3.0], [3, "b", 2.0]])
        );
        db.admin("/datasets/demo/tables/cpu/flush", &json!({}))
            .unwrap();
    }
}

#[test]
fn mixed_group_selectors_preserve_ties_nulls_and_independent_times() {
    let dir = Temp::new("mixed-selectors");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE sensors(time timestamp_ms, site text, host text, label text, n int64)",
    );
    sql(
        &db,
        "INSERT INTO sensors VALUES (3,'a','x','one',1),(3,'a','x','two',NULL),(4,'a','x','two',2),(6,'a','x',NULL,3),(5,'b','x','skip',4),(1,'a',NULL,NULL,NULL)",
    );
    let stmt = "SELECT time_bucket('10ms',time),site,host,first(label),last(label),last_time(label),last(n),last_time(n) FROM sensors WHERE site='a' GROUP BY time,site,host";
    let q = json!({"table":"sensors","start":0,"end":10,"interval":10,
        "group_by":["site","host"],"filters":[["site","eq","a"]],
        "aggregates":[["first","label"],["last","label"],["last_time","label"],["last","n"],["last_time","n"]]});
    let check = |expected: Value| {
        assert_eq!(
            db.admin("/datasets/demo/tables/sensors/aggregate", &q)
                .unwrap()["rows"],
            expected
        );
        assert_eq!(sql(&db, stmt)["rows"], expected);
    };
    let expected = json!([
        [0, "a", null, null, null, null, null, null],
        [0, "a", "x", "one", "two", 4, 3, 6]
    ]);
    check(expected.clone());
    db.admin("/datasets/demo/tables/sensors/flush", &json!({}))
        .unwrap();
    check(expected);
    sql(
        &db,
        "INSERT INTO sensors VALUES (2,'a','x','earlier',5),(4,'a','x','tie',NULL)",
    );
    db.admin("/datasets/demo/tables/sensors/flush", &json!({}))
        .unwrap();
    check(json!([
        [0, "a", null, null, null, null, null, null],
        [0, "a", "x", "earlier", "tie", 4, 3, 6]
    ]));
}

#[test]
fn descending_last_preserves_sparse_groups_and_physical_ties() {
    let dir = Temp::new("descending-last");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(
        &db,
        "CREATE TABLE sensors(time timestamp_ms, site text, label text, n int64)",
    );
    for rows in [
        "(1,'b','old',9),(2,'a','first',1)",
        "(8,'a','original',2),(9,'a',NULL,3)",
        "(8,'a','replacement',NULL)",
    ] {
        sql(&db, &format!("INSERT INTO sensors VALUES {rows}"));
        db.admin("/datasets/demo/tables/sensors/flush", &json!({}))
            .unwrap();
    }
    let path = "/datasets/demo/tables/sensors/aggregate";
    let mut q = json!({"table":"sensors","start":0,"end":10,"interval":10,
        "group_by":["site"],"explain":true,
        "aggregates":[["last","label"],["last_time","label"],["last","n"],["last_time","n"]]});
    let expected = json!([[0, "a", "replacement", 8, 3, 9], [0, "b", "old", 1, 9, 1]]);
    for _ in 0..2 {
        assert_eq!(db.admin(path, &q).unwrap()["rows"], expected);
        assert_eq!(
            sql(
                &db,
                "SELECT time_bucket('10ms',time),site,last(label),last_time(label),last(n),last_time(n) FROM sensors WHERE time>=0 AND time<10 GROUP BY time,site"
            )["rows"],
            expected
        );
    }
    q["filters"] = json!([["site", "eq", "a"]]);
    q["end"] = json!(9);
    assert_eq!(
        db.admin(path, &q).unwrap()["rows"],
        json!([[0, "a", "replacement", 8, 2, 8]])
    );
    sql(&db, "INSERT INTO sensors VALUES (9,'a','pending',4)");
    let scalar = json!({"table":"sensors","start":0,"end":20,"interval":20,
        "explain":true,"aggregates":[["last","label"],["last","n"]]});
    assert_eq!(
        db.admin(path, &scalar).unwrap()["rows"],
        json!([[0, "pending", 4]])
    );
    db.admin("/datasets/demo/tables/sensors/flush", &json!({}))
        .unwrap();
    sql(&db, "INSERT INTO sensors VALUES (12,'a','latest',5)");
    db.admin("/datasets/demo/tables/sensors/flush", &json!({}))
        .unwrap();
    let result = db.admin(path, &scalar).unwrap();
    assert_eq!(result["rows"], json!([[0, "latest", 5]]));
    assert_eq!(result["plan"]["raw_blocks"], 1);
}

#[test]
fn shared_scalar_expressions() {
    let dir = Temp::new("shared-math");
    let db = dir.open(false);
    metrics(&db);
    assert_eq!(
        sql(
            &db,
            "SELECT host, ROUND(AVG(v),2) AS mean, ROUND(P95(v),2) AS p FROM samples GROUP BY host ORDER BY p DESC"
        )["rows"],
        json!([["api", 25.0, 38.5], ["db", 25.0, 29.5]])
    );
    assert_eq!(
        sql(
            &db,
            "SELECT ROUND(v / 3, 2), TRUNC(ratio,0), ABS(v - 20) FROM samples ORDER BY time LIMIT 2"
        )["rows"],
        json!([[3.33, 1.0, 10.0], [null, null, null]])
    );
    for (f, n) in [
        ("ABS(-2)", 2.),
        ("ACOS(1)", 0.),
        ("ASIN(0)", 0.),
        ("ATAN(0)", 0.),
        ("ATAN2(0,1)", 0.),
        ("CEIL(2.1)", 3.),
        ("COS(0)", 1.),
        ("EXP(0)", 1.),
        ("FLOOR(-1.1)", -2.),
        ("LN(1)", 0.),
        ("LOG(9,3)", 2.),
        ("LOG2(8)", 3.),
        ("LOG10(100)", 2.),
        ("POW(2,3)", 8.),
        ("ROUND(-2.5)", -3.),
        ("SIN(0)", 0.),
        ("SQRT(9)", 3.),
        ("TAN(0)", 0.),
        ("TRUNC(-15,-1)", -10.),
    ] {
        assert_eq!(
            sql(&db, &format!("SELECT {f} FROM samples LIMIT 1"))["rows"],
            json!([[n]]),
            "{f}"
        );
    }
    for f in [
        "ROUND(host,2)",
        "ROUND(v,1.2)",
        "LOG(v)",
        "SQRT(-1)",
        "ROUND(v,16)",
        "SIN(v,1)",
        "EXP(1000)",
        "AVG(AVG(v))",
    ] {
        invalid(&db, &format!("SELECT {f} FROM samples"));
    }
}

#[test]
fn ordered_series_catalog() {
    let dir = Temp::new("ordered-series");
    let db = dir.open(false);
    metrics(&db);
    sql(&db, "CREATE TABLE curve (time TIMESTAMP_MS, v INT, k TEXT)");
    sql(
        &db,
        "INSERT INTO curve VALUES (1000,2,'a'),(0,1,'a'),(2000,3,'b'),(3000,4,'b')",
    );
    for _ in 0..2 {
        assert_eq!(
            sql(&db, "SELECT k,TOP(v,2) FROM curve WHERE v>1")["rows"],
            json!([["b", 4], ["b", 3]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT k,MODE(v) AS m,ROUND(AVG(v),2) AS a FROM curve WHERE v>0 GROUP BY k ORDER BY k"
            )["rows"],
            json!([["a", 1, 1.5], ["b", 3, 3.5]])
        );
        assert_eq!(
            sql(&db, "SELECT time, TOP(v,2), k FROM curve")["rows"],
            json!([[3000, 4, "b"], [2000, 3, "b"]])
        );
        assert_eq!(
            sql(&db, "SELECT k, BOTTOM(v,1) FROM curve GROUP BY k")["rows"],
            json!([["a", 1], ["b", 3]])
        );
        assert_eq!(
            sql(&db, "SELECT SAMPLE(v,2) FROM curve")["rows"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            sql(
                &db,
                "SELECT MODE(k), INTEGRAL(v), ROUND(INTEGRAL(v,'1ms'),0), COUNT(*) FROM curve"
            )["rows"],
            json!([["a", 7.5, 7500.0, 4]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT time_bucket('2s',time) AS t, INTEGRAL(v) AS area, MODE(k) FROM curve GROUP BY t ORDER BY t"
            )["rows"],
            json!([[0, 1.5, "a"], [2000, 3.5, "b"]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT time, ROUND(HOLT_WINTERS(v,2,0),3) AS forecast FROM curve"
            )["rows"],
            json!([[4000, 5.0], [5000, 6.0]])
        );
        assert_eq!(
            sql(
                &db,
                "SELECT ROUND(RELATIVE_STRENGTH_INDEX(v,2),2) AS r, KAUFMANS_EFFICIENCY_RATIO(v,2), CHANDE_MOMENTUM_OSCILLATOR(v,2) FROM curve ORDER BY time DESC LIMIT 1"
            )["rows"],
            json!([[100.0, 1.0, 100.0]])
        );
        for f in [
            "double_exponential_moving_average",
            "triple_exponential_moving_average",
            "triple_exponential_derivative",
            "kaufmans_adaptive_moving_average",
        ] {
            let r = sql(
                &db,
                &format!("SELECT {f}(v,2) OVER(PARTITION BY k ORDER BY time) FROM curve"),
            );
            assert_eq!(r["rows"].as_array().unwrap().len(), 4);
        }
        invalid(&db, "SELECT HOLT_WINTERS(v,3,4) FROM curve");
        invalid(&db, "SELECT TOP(v,0) FROM curve");
        invalid(&db, "SELECT TOP(v,2),COUNT(*) FROM curve");
        invalid(&db, "SELECT MODE(v),k FROM curve");
        invalid(&db, "SELECT RELATIVE_STRENGTH_INDEX(v,0) FROM curve");
        db.admin("/datasets/demo/tables/curve/flush", &json!({}))
            .unwrap();
    }
}

#[path = "support/sql_functions.rs"]
mod sql_functions;

#[test]
fn shared_function_catalog() {
    let dir = Temp::new("function-catalog");
    let db = dir.open(false);
    sql(&db, "CREATE DATABASE demo");
    sql(&db, "CREATE TABLE readings(time TIMESTAMP_US, v INT)");
    sql(&db, "INSERT INTO readings VALUES(2,900),(1,12)");
    sql_functions::catalog("readings", "v", |q| sql(&db, q)["rows"].take());
}
