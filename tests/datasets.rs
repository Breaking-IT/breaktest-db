use breaktest_db::{
    Embedded,
    schema::{Kind, builtins},
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
const H: i64 = 3_600_000_000;
const D: i64 = 24 * H;

struct Temp(std::path::PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!("dataset-{}-{name}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn db(&self, readonly: bool) -> Embedded {
        Embedded::open(&self.0, "admin".repeat(12), readonly).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn profile() -> Value {
    json!({"version":1,"lifecycle":"bounded","tables":{
 "power":[["time","timestamp_us",false],["meter","text",false],["watts","int64",true]],
 "doors":[["time","timestamp_us",false],["open","boolean",false]]},
 "settings":{"flush_ms":60000,"flush_bytes":65536,"flush_rows":500},
 "rollups":{"power":{"dimension":"meter","field":"watts","intervals_us":[H,D]}}})
}

fn call(db: &Embedded, op: &str, v: Value) -> Result<Value, String> {
    db.admin(&format!("/datasets/demo/{op}"), &v)
}

#[test]
fn live_and_published_rollups_merge_by_count_and_survive_sealing() {
    let t = Temp::new("sealed");
    let db = t.db(false);
    call(&db, "create", profile()).unwrap();
    let q = json!({"table":"power","start_us":0,"end_us":D,"interval_us":D});
    let mut hourly = q.clone();
    hourly["interval_us"] = json!(H);
    let first = json!({"table":"power","rows":[[0,"a",1],[1,"a",3],[H,"a",null]]});
    call(&db, "append", first.clone()).unwrap();
    let answer = call(&db, "query", hourly.clone()).unwrap();
    assert_eq!(
        answer["rows"],
        json!([
            [0, "a", 2, 4.0, 1.0, 3.0, 2.0],
            [H, "a", 0, 0.0, null, null, null]
        ])
    );
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(call(&db, "query", hourly.clone()).unwrap(), answer);
    call(
        &db,
        "append",
        json!({"table":"power","rows":[[H,"a",11],[2,"a",5],[D,"a",50]]}),
    )
    .unwrap();
    let daily = call(&db, "query", q.clone()).unwrap();
    assert_eq!(daily["rows"], json!([[0, "a", 4, 20.0, 1.0, 11.0, 5.0]]));
    call(&db, "append", json!({"table":"doors","rows":[[0,true]]})).unwrap();
    call(&db, "seal", json!({})).unwrap();
    assert!(call(&db, "append", first.clone()).is_err());
    drop(db);
    let db = t.db(true);
    assert_eq!(call(&db, "query", q).unwrap(), daily);
    hourly["start_us"] = json!(1);
    assert_eq!(
        call(&db, "query", hourly).unwrap()["rows"][0],
        json!([0, "a", 2, 8.0, 3.0, 5.0, 4.0])
    );
    assert_eq!(
        call(
            &db,
            "query",
            json!({"table":"doors","start_us":0,"end_us":1})
        )
        .unwrap()["rows"],
        json!([[0, true]])
    );
    assert!(call(&db, "flush", json!({})).is_err());
    drop(db);
    assert!(call(&t.db(false), "append", first).is_err());
}

#[test]
fn timer_and_shutdown_publish_continuous_samples() {
    let t = Temp::new("timer");
    let db = t.db(false);
    let mut p = profile();
    p["settings"]["flush_ms"] = json!(100);
    p["lifecycle"] = json!("continuous");
    call(&db, "create", p).unwrap();
    let row = json!({"table":"doors","rows":[[1,false]]});
    call(&db, "append", row.clone()).unwrap();
    let now = Instant::now();
    while call(&db, "status", json!({})).unwrap()["pending_rows"] != 0 {
        assert!(now.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(call(&db, "seal", json!({})).is_err());
    call(&db, "append", row).unwrap();
    drop(db);
    let rows = call(
        &t.db(true),
        "query",
        json!({"table":"doors","start_us":0,"end_us":2}),
    )
    .unwrap();
    assert_eq!(rows["rows"], json!([[1, false], [1, false]]));
}

#[test]
fn invalid_definitions_and_rows_never_publish() {
    let t = Temp::new("reject");
    let db = t.db(false);
    for field in ["retention", "raw_days", "error_days", "retention_excluded"] {
        let mut p = profile();
        p["settings"][field] = json!(1);
        assert!(call(&db, "create", p).is_err());
    }
    let mut p = profile();
    p["rollups"]["power"]["intervals_us"] = json!([H, 0]);
    assert!(call(&db, "create", p).is_err());
    call(&db, "create", profile()).unwrap();
    assert!(
        call(
            &db,
            "append",
            json!({"table":"doors","rows":[[1,true],[2,null]]})
        )
        .is_err()
    );
    assert_eq!(call(&db, "status", json!({})).unwrap()["pending_rows"], 0);
}

#[test]
fn native_profiles_fail_closed_and_keep_legacy_config() {
    let t = Temp::new("native");
    let db = t.db(false);
    let mut tables = json!({});
    for table in builtins().datasets().filter(|d| d.kind == Kind::RunInput) {
        tables[&table.name] = json!(
            table
                .columns
                .iter()
                .map(|c| (&c.name, &c.data_type, c.nullable))
                .collect::<Vec<_>>()
        );
    }
    let profile = json!({"version":1,"adapter":"breaktest-db-v1","lifecycle":"bounded","tables":tables,
 "settings":{"block_seconds":10,"checkpoint_ms":10000,"checkpoint_exposure_bytes":536870912,
 "block_buffer_bytes":536870912,"grace_ms":2000}});
    let mut v = json!({"run_id":"example","origin_us":0,"source_tokens":["writer".repeat(8)],"profile":profile});
    for ptr in [
        "/profile/tables/requests_raw/11/0",
        "/profile/adapter",
        "/profile/settings/checkpoint_ms",
    ] {
        let mut bad = v.clone();
        *bad.pointer_mut(ptr).unwrap() = json!("invalid");
        assert!(db.admin("/profiles/create", &bad).is_err());
    }
    for key in [
        "retention_days",
        "raw_days",
        "error_days",
        "retention_excluded",
    ] {
        let mut bad = v.clone();
        bad["profile"]["settings"][key] = json!(1);
        assert!(db.admin("/profiles/create", &bad).is_err());
    }
    assert!(!t.0.join("example").exists());
    db.admin("/profiles/create", &v).unwrap();
    v.as_object_mut().unwrap().remove("profile");
    v["block_seconds"] = json!(10);
    v["run_id"] = json!("reference");
    v["breaktest_db_version"] = json!("spoof");
    v["storage_format_version"] = json!(999);
    db.admin("/runs/create", &v).unwrap();
    let config = |id: &str| {
        let mut c: Value =
            serde_json::from_slice(&std::fs::read(t.0.join(id).join("config.json")).unwrap())
                .unwrap();
        assert!(c.get("breaktest_db_version").is_none());
        assert_eq!(c["storage_format_version"], 1);
        c.as_object_mut().unwrap().remove("run_id");
        c
    };
    assert_eq!(config("example"), config("reference"));
}

#[test]
fn failed_flush_keeps_frozen_rows_and_single_writer_ownership() {
    let dir = Temp::new("fail");
    let store = dir.db(false);
    call(&store, "create", profile()).unwrap();
    let append = json!({"table":"doors","rows":[[5,true]]});
    call(&store, "append", append.clone()).unwrap();
    let other = dir.db(false);
    assert!(
        call(&other, "append", append.clone())
            .unwrap_err()
            .starts_with("409")
    );
    let pending = dir.0.join(".datasets/dataset-demo/.pending");
    std::fs::write(&pending, b"block publication").unwrap();
    assert!(call(&store, "flush", json!({})).is_err());
    let q = json!({"table":"doors","start_us":0,"end_us":10});
    assert_eq!(
        call(&store, "query", q.clone()).unwrap()["rows"],
        json!([[5, true]])
    );
    assert!(
        call(&store, "append", append)
            .unwrap_err()
            .starts_with("429")
    );
    std::fs::remove_file(pending).unwrap();
    call(&store, "flush", json!({})).unwrap();
    assert_eq!(
        call(&store, "query", q).unwrap()["rows"],
        json!([[5, true]])
    );
}

#[test]
fn extended_fields_are_identical_live_flushed_and_reopened() {
    let t = Temp::new("types");
    let db = t.db(false);
    let mut definition = profile();
    definition["tables"]["events"] = json!([
        ["time", "timestamp_us", false],
        ["series_id", "uuid", true],
        ["event", "uuid_v7", true],
        ["small", "int16", true],
        ["u32", "uint32", true],
        ["u64", "uint64", true],
        ["voltage", "float32", true],
        ["cost", "decimal", true],
        ["body", "binary", true],
        ["detail", "json", true]
    ]);
    call(&db, "create", definition).unwrap();
    let mut row = json!([10,"550E8400-E29B-41D4-A716-446655440000","017F22E2-79B0-7CC3-98C4-DC0C0C07398F",
        i16::MIN,u32::MAX,u64::MAX,0.1,"-123456789012345678901234.567800","AAH+/w==",
        {"name":"døør","values":[true,null,u64::MAX]}]);
    let nulls = json!([11, null, null, null, null, null, null, null, null, null]);
    let query = json!({"table":"events","start_us":0,"end_us":12});
    for (i, bad) in [
        (1, json!("550e8400e29b41d4a716446655440000")),
        (2, row[1].clone()),
        (2, json!("017f22e2-79b0-7cc3-c8c4-dc0c0c07398f")),
        (3, json!(32768)),
        (3, json!(-32769)),
        (4, json!(4294967296u64)),
        (5, json!(-1)),
        (5, json!(1.2)),
        (6, json!(1e40)),
        (7, json!(1.25)),
        (7, json!("1.2.3")),
        (8, json!("%%%")),
        (9, json!("x".repeat(65536))),
    ] {
        let mut invalid = row.clone();
        invalid[i] = bad;
        assert!(
            call(
                &db,
                "append",
                json!({"table":"events","rows":[row,invalid]})
            )
            .is_err()
        );
    }
    assert_eq!(
        call(&db, "query", query.clone()).unwrap()["rows"],
        json!([])
    );
    call(&db, "append", json!({"table":"events","rows":[row,nulls]})).unwrap();
    row[1] = json!("550e8400-e29b-41d4-a716-446655440000");
    row[2] = json!("017f22e2-79b0-7cc3-98c4-dc0c0c07398f");
    row[6] = json!(0.1f32 as f64);
    let expected = json!([row, nulls]);
    assert_eq!(call(&db, "query", query.clone()).unwrap()["rows"], expected);
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(call(&db, "query", query.clone()).unwrap()["rows"], expected);
    call(&db, "seal", json!({})).unwrap();
    drop(db);
    assert_eq!(call(&t.db(true), "query", query).unwrap()["rows"], expected);
}

fn continuous(unit: &str) -> Value {
    json!({"version":1,"lifecycle":"continuous",
        "tables":{"power":[["time",unit,false],["meter","text",false],["watts","int32",true]]},
        "settings":{"seal_interval_ms":86400000,"flush_rows":50000,"max_buffer_bytes":16777216},
        "rollups":{"power":{"dimension":"meter","field":"watts","intervals_us":[H,D]}}})
}
fn containers(dir: &Temp) -> Vec<std::path::PathBuf> {
    let mut paths: Vec<_> = std::fs::read_dir(dir.0.join(".datasets/dataset-demo"))
        .unwrap()
        .filter_map(|e| {
            let p = e.unwrap().path();
            (p.extension()?.to_str()? == "breaktest-db").then_some(p)
        })
        .collect();
    paths.sort();
    paths
}
#[test]
fn units_preserve_late_equal_and_irregular_ticks_across_utc_years() {
    for (unit, scale) in [
        ("timestamp_s", 1i64),
        ("timestamp_ms", 1000),
        ("timestamp_us", 1000000),
        ("timestamp_ns", 1000000000),
    ] {
        let t = Temp::new(unit);
        let db = t.db(false);
        call(&db, "create", continuous(unit)).unwrap();
        let year = 1735689600 * scale;
        let q = json!({"table":"power","start":year-1,"end":year+4});
        let rows = json!([
            [year - 1, "m", 5],
            [year, "m", 1],
            [year, "m", 3],
            [year + 1, "m", 4],
            [year + 3, "m", 7]
        ]);
        call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
        assert_eq!(call(&db, "query", q.clone()).unwrap()["rows"], rows);
        call(&db, "flush", json!({})).unwrap();
        assert_eq!(containers(&t).len(), 2);
        call(
            &db,
            "append",
            json!({"table":"power","rows":[[year-1,"m",7]]}),
        )
        .unwrap();
        let a = json!({"table":"power","start_us":1735686000000000i64,"end_us":1735693200000000i64,"interval_us":H});
        let result = call(&db, "query", a.clone()).unwrap();
        assert_eq!(
            result["rows"][0],
            json!([year - 3600 * scale, "m", 2, 12.0, 5.0, 7.0, 6.0])
        );
        assert_eq!(result["rows"][1][2], 4);
        assert!(
            call(
                &db,
                "query",
                json!({"table":"power","start_us":0,"start":1,"end_us":H})
            )
            .is_err()
        );
        drop(db);
        let reopened = t.db(true);
        assert_eq!(call(&reopened, "query", a).unwrap(), result);
        assert_eq!(
            call(&reopened, "query", q).unwrap()["rows"],
            json!([
                [year - 1, "m", 5],
                [year - 1, "m", 7],
                [year, "m", 1],
                [year, "m", 3],
                [year + 1, "m", 4],
                [year + 3, "m", 7]
            ])
        );
        assert_eq!(containers(&t).len(), 2);
    }
}

#[test]
fn index_skips_unrelated_corrupt_blocks_and_rejects_bad_selected_bytes() {
    use std::io::{Seek, SeekFrom, Write};
    let t = Temp::new("index");
    let db = t.db(false);
    let mut spec = continuous("timestamp_s");
    spec["settings"]["max_block_rows"] = json!(1);
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    let rows: Vec<_> = (0..257).map(|i| json!([i, "a", i])).collect();
    call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    call(&db, "flush", json!({})).unwrap();
    let q = json!({"table":"power","start":0,"end":257});
    assert_eq!(call(&db, "query", q.clone()).unwrap()["rows"], json!(rows));
    let files = containers(&t);
    assert_eq!(files.len(), 1);
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .open(&files[0])
        .unwrap();
    f.seek(SeekFrom::Start(40)).unwrap();
    f.write_all(b"XXXX").unwrap();
    #[cfg(feature = "sql")]
    {
        // No time predicate. A preview must skip the damaged old leaf even
        // within one file, but still verify it if it could affect the result.
        let preview = |order: &str| {
            call(
                &db,
                "sql",
                json!({
                    "sql": format!("SELECT * FROM power ORDER BY time {order} LIMIT 2")
                }),
            )
        };
        assert_eq!(
            preview("DESC").unwrap()["rows"],
            json!([[256, "a", 256], [255, "a", 255]])
        );
        assert!(preview("ASC").unwrap_err().contains("checksum"));
        for condition in [
            "meter != 'b'",
            "watts <= 255 OR meter = 'b'",
            "meter LIKE 'a%'",
        ] {
            let sql =
                format!("SELECT time FROM power WHERE {condition} ORDER BY time DESC LIMIT 2");
            let rows = call(&db, "sql", json!({"sql": sql})).unwrap();
            let newest = if condition.starts_with("watts") {
                255
            } else {
                256
            };
            assert_eq!(rows["rows"], json!([[newest], [newest - 1]]));
        }
        // A sparse filter has to keep looking if the heap is still empty.
        assert!(
            call(
                &db,
                "sql",
                json!({
                    "sql":"SELECT time FROM power WHERE meter != 'a' ORDER BY time DESC LIMIT 2"
                })
            )
            .unwrap_err()
            .contains("checksum")
        );
    }
    assert_eq!(
        call(&db, "query", json!({"table":"power","start":256,"end":257})).unwrap()["rows"],
        json!([[256, "a", 256]])
    );
    assert!(call(&db, "query", q).unwrap_err().contains("checksum"));
}

#[cfg(feature = "sql")]
#[test]
fn limited_sql_merges_matching_rows_across_partitions_late_blocks_and_pending_data() {
    let t = Temp::new("limited-sql");
    let db = t.db(false);
    let mut spec = continuous("timestamp_s");
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    let year = 1735689600i64;
    for rows in [
        json!([[year - 1, "a", 1], [year - 2, "a", 2], [year - 3, "a", 3]]),
        json!([[year + 1, "a", 4], [year + 9, "a", 5], [year + 10, "b", 6]]),
        json!([[year + 4, "a", 7], [year + 5, "a", 8], [year + 8, "b", 9]]),
    ] {
        call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
        call(&db, "flush", json!({})).unwrap();
    }
    assert_eq!(containers(&t).len(), 2);
    call(
        &db,
        "append",
        json!({"table":"power","rows":[
            [year+6,"a",10],[year+6,"a",11],[year+12,"b",12]
        ]}),
    )
    .unwrap();
    let query = |sql: &str| call(&db, "sql", json!({"sql":sql})).unwrap()["rows"].clone();
    let descending = "SELECT time FROM power WHERE meter='a' ORDER BY time DESC";
    let ascending = "SELECT time FROM power WHERE meter='a' ORDER BY time ASC";
    let bounded = "SELECT time FROM power WHERE meter='a' AND time>=1735689598 AND time<1735689609 ORDER BY time DESC";
    let excluded = "SELECT time FROM power WHERE meter != 'b' ORDER BY time DESC";
    let compound = "SELECT time FROM power WHERE watts <= 5 OR meter != 'a' ORDER BY time ASC";
    for statement in [descending, ascending, bounded, excluded, compound] {
        let all = query(statement);
        for n in [1, 2, 3, 5, 7, 100] {
            let expected: Vec<_> = all.as_array().unwrap().iter().take(n).collect();
            assert_eq!(query(&format!("{statement} LIMIT {n}")), json!(expected));
        }
    }
    assert_eq!(
        query("SELECT watts FROM power WHERE meter='a' AND watts > 6 ORDER BY time DESC LIMIT 3")
            [2],
        json!([8])
    );
}

#[test]
fn rotation_and_interrupted_append_keep_only_published_prefixes() {
    use std::io::Write;
    let t = Temp::new("rotation");
    let db = t.db(false);
    let mut spec = continuous("timestamp_ms");
    spec["settings"]["partition"] = json!("month");
    spec["settings"]["max_file_bytes"] = json!(65536);
    spec["settings"]["max_block_rows"] = json!(256);
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    let rows: Vec<_> = (0..2048)
        .map(|i| {
            json!([
                i,
                hex::encode(
                    <sha2::Sha256 as sha2::Digest>::digest(i.to_string())
                ),
                i
            ])
        })
        .collect();
    call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    call(
        &db,
        "append",
        json!({"table":"power","rows":[[2678400000i64,"feb",0]]}),
    )
    .unwrap();
    call(&db, "flush", json!({})).unwrap();
    let paths = containers(&t);
    assert!(paths.len() >= 3);
    drop(db);
    let path = paths.last().unwrap();
    let len = path.metadata().unwrap().len();
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b"unfinished transaction")
        .unwrap();
    let q = json!({"table":"power","start":0,"end":2048});
    assert_eq!(
        call(&t.db(true), "query", q.clone()).unwrap()["rows"],
        json!(rows)
    );
    assert!(path.metadata().unwrap().len() > len);
    assert_eq!(
        call(&t.db(false), "query", q.clone()).unwrap()["rows"],
        json!(rows)
    );
    assert_eq!(path.metadata().unwrap().len(), len);
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(len - 1)
        .unwrap();
    assert!(call(&t.db(false), "query", q).is_err());
}

#[test]
fn catalog_failure_keeps_all_tables_visible_once_and_retries() {
    let t = Temp::new("catalog");
    let db = t.db(false);
    let mut spec = continuous("timestamp_ms");
    spec["tables"]["other"] = json!([["time", "timestamp_ns", false], ["ok", "boolean", false]]);
    call(&db, "create", spec).unwrap();
    call(&db, "append", json!({"table":"power","rows":[[20,"m",4]]})).unwrap();
    call(&db, "append", json!({"table":"other","rows":[[10,true]]})).unwrap();
    let pending = t.0.join(".datasets/dataset-demo/.catalog.pending");
    std::fs::create_dir(&pending).unwrap();
    assert!(call(&db, "flush", json!({})).is_err());
    let q = json!({"table":"power","start":0,"end":40});
    assert_eq!(
        call(&db, "query", q.clone()).unwrap()["rows"],
        json!([[20, "m", 4]])
    );
    assert_eq!(
        call(&t.db(true), "query", q.clone()).unwrap()["rows"],
        json!([])
    );
    std::fs::remove_dir(&pending).unwrap();
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(
        call(&db, "query", q.clone()).unwrap()["rows"],
        json!([[20, "m", 4]])
    );
    assert_eq!(
        call(&db, "query", json!({"table":"other","start":0,"end":11})).unwrap()["rows"],
        json!([[10, true]])
    );
    drop(db);
    std::fs::write(t.0.join(".datasets/dataset-demo/catalog.bt"), b"damaged").unwrap();
    assert!(call(&t.db(true), "query", q).is_err());
}

#[test]
fn continuous_edges_include_partial_buckets_and_all_late_values() {
    let t = Temp::new("edges");
    let db = t.db(false);
    let mut spec = continuous("timestamp_ns");
    spec["rollups"]["power"] = json!({"dimension":"meter","field":"watts","intervals":[10,100]});
    spec["settings"]["max_block_rows"] = json!(7);
    call(&db, "create", spec).unwrap();
    let rows: Vec<_> = (0..60).map(|t| json!([t, "p", t])).collect();
    call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    let q = json!({"table":"power","start":6,"end":44,"interval":10});
    let before = call(&db, "query", q.clone()).unwrap();
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(call(&db, "query", q.clone()).unwrap(), before);
    assert_eq!(before["rows"][0], json!([0, "p", 4, 30.0, 6.0, 9.0, 7.5]));
    assert_eq!(
        before["rows"][4],
        json!([40, "p", 4, 166.0, 40.0, 43.0, 41.5])
    );
    call(
        &db,
        "append",
        json!({"table":"power","rows":[[5,"p",80],[25,"p",95],[44,"p",200]]}),
    )
    .unwrap();
    let expected = call(&db, "query", q.clone()).unwrap();
    assert_eq!(
        expected["rows"][2],
        json!([20, "p", 11, 340.0, 20.0, 95.0, 340.0 / 11.0])
    );
    drop(db);
    assert_eq!(call(&t.db(true), "query", q).unwrap(), expected);
}

#[test]
fn rejects_lossy_time_conversions_and_invalid_settings() {
    let t = Temp::new("time-check");
    let db = t.db(false);
    let mut spec = continuous("timestamp_s");
    spec["rollups"]["power"]["intervals_us"] = json!([1]);
    assert!(call(&db, "create", spec).is_err());
    for (field, v) in [
        ("partition", json!("hour")),
        ("max_block_rows", json!(0)),
        ("max_file_bytes", json!(0)),
        ("raw_days", json!(3)),
    ] {
        let mut spec = continuous("timestamp_s");
        spec["settings"][field] = v;
        assert!(call(&db, "create", spec).is_err());
    }
    call(&db, "create", continuous("timestamp_s")).unwrap();
    assert!(
        call(
            &db,
            "query",
            json!({"table":"power","start_us":1,"end_us":H})
        )
        .is_err()
    );
    assert!(
        call(
            &db,
            "append",
            json!({"table":"power","rows":[[i64::MAX,"m",5]]})
        )
        .is_err()
    );
    assert_eq!(call(&db, "status", json!({})).unwrap()["pending_rows"], 0);
}

#[test]
fn upgrade_preserves_historical_rows_and_new_commits_are_idempotently_enabled() {
    let t = Temp::new("upgrade");
    let root = t.0.join(".datasets/dataset-demo");
    std::fs::create_dir_all(&root).unwrap();
    let mut old = profile();
    old["lifecycle"] = json!("continuous");
    std::fs::write(root.join("profile.json"), serde_json::to_vec(&old).unwrap()).unwrap();
    let db = t.db(false);
    call(&db, "append", json!({"table":"power","rows":[[0,"a",1]]})).unwrap();
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(
        call(&db, "status", json!({})).unwrap()["legacy_generations"],
        1
    );
    assert!(call(&db, "upgrade", json!({"raw_days":1})).is_err());
    assert_eq!(call(&db, "upgrade", json!({})).unwrap()["upgraded"], true);
    assert_eq!(call(&db, "upgrade", json!({})).unwrap()["upgraded"], false);
    let status = call(&db, "status", json!({})).unwrap();
    assert_eq!(status["profile"]["storage_format_version"], 2);
    assert!(status["profile"].get("breaktest_db_version").is_none());
    call(&db, "append", json!({"table":"power","rows":[[1,"a",3]]})).unwrap();
    drop(db);
    let reader = t.db(true);
    let q = json!({"table":"power","start_us":0,"end_us":H,"interval_us":H});
    assert_eq!(
        call(&reader, "query", q).unwrap()["rows"],
        json!([[0, "a", 2, 4.0, 1.0, 3.0, 2.0]])
    );
    assert_eq!(
        call(&reader, "status", json!({})).unwrap()["container_files"],
        1
    );
    assert!(call(&reader, "upgrade", json!({})).is_err());
}

#[test]
fn dataset_versions_guard_layout_and_ignore_legacy_release() {
    let dir = Temp::new("versions");
    let db = dir.db(false);
    let mut fake = profile();
    fake["breaktest_db_version"] = json!("spoof");
    assert!(call(&db, "create", fake).is_err());
    call(&db, "create", profile()).unwrap();
    drop(db);
    let path = dir.0.join(".datasets/dataset-demo/profile.json");
    let mut disk: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(disk["version"], 1);
    assert_eq!(disk["storage_format_version"], 1);
    assert!(disk.get("breaktest_db_version").is_none());
    let expected = disk.clone();
    disk["breaktest_db_version"] = json!("0.0.9");
    std::fs::write(&path, serde_json::to_vec(&disk).unwrap()).unwrap();
    assert_eq!(
        call(&dir.db(true), "status", json!({})).unwrap()["profile"],
        expected
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        serde_json::to_vec(&disk).unwrap()
    );
    disk["storage_format_version"] = Value::Null;
    std::fs::write(&path, serde_json::to_vec(&disk).unwrap()).unwrap();
    assert!(call(&dir.db(true), "status", json!({})).is_err());
    disk["storage_format_version"] = json!(2);
    std::fs::write(&path, serde_json::to_vec(&disk).unwrap()).unwrap();
    assert!(
        call(&dir.db(false), "status", json!({}))
            .unwrap_err()
            .contains("unsupported dataset storage format")
    );
}

#[test]
fn live_versions_guard_recovery_and_legacy_runs_can_still_seal() {
    let dir = Temp::new("run-versions");
    dir.db(false).admin("/runs/create", &json!({"run_id":"old","source_tokens":["token".repeat(8)],"block_seconds":10,"origin_us":0})).unwrap();
    let path = dir.0.join("old/config.json");
    let mut disk: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    disk["storage_format_version"] = json!(999);
    std::fs::write(&path, serde_json::to_vec(&disk).unwrap()).unwrap();
    let seal = || {
        dir.db(false).admin(
            "/runs/old/finalize",
            &json!({"allow_incomplete":true,"coverage_only":true}),
        )
    };
    assert!(
        seal()
            .unwrap_err()
            .contains("unsupported live storage format")
    );
    disk.as_object_mut()
        .unwrap()
        .remove("storage_format_version");

    std::fs::write(&path, serde_json::to_vec(&disk).unwrap()).unwrap();
    seal().unwrap();
    let marker: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("old/data/bundle.json")).unwrap())
            .unwrap();
    assert!(marker.get("breaktest_db_version").is_none());
    assert_eq!(marker["storage_format_version"], 2);
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap(),
        disk
    );
}

#[test]
fn projected_reads_match_pending_rows_and_reopened_blocks() {
    let dir = Temp::new("projected");
    let db = dir.db(false);
    let mut spec = continuous("timestamp_s");
    spec["tables"]["power"] = json!([
        ["time", "timestamp_s", false],
        ["meter", "text", true],
        ["watts", "int32", true],
        ["value", "float64", true],
        ["counter", "uint64", true]
    ]);
    spec["settings"]["max_block_rows"] = json!(2);
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    let append = |rows| call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    append(json!([
        [1, "a", 1, 0.5, 0],
        [2, null, 2, null, 1],
        [3, "a", -2, 3.5, 2],
        [4, "ab", null, 4.0, 3],
        [5, null, 5, 5.25, u64::MAX],
        [6, "a", 6, null, 4],
        [6, "a", 7, -2.5, 5],
        [7, "b", 8, 8.0, 6]
    ]));
    let latest = json!({"table":"power","start":2,"end":7,"latest_by":["meter"]});
    let queries = |db: &Embedded| {
        let mut results = Vec::new();
        for filter in [
            json!({"filters":[["meter","eq","a"],["watts","gt",-1]]}),
            json!({"filters":[["meter","eq","missing"]]}),
            json!({"latest_by":["meter"],"format":"columnar","filters":[["watts","gt",1]]}),
            json!({"latest_by":["meter"]}),
            json!({"filters":[["meter","not_in",["a","b"]]]}),
            json!({"filters":[["meter","in",["ab","b","b"]]]}),
            #[cfg(feature="patterns")]
            json!({"filters":[["meter","regexp","^a(b|c)$"]]}),
            json!({"filters":[["counter","gt",9223372036854775807u64]]}),
            json!({"filters":[["value","between",[3.5,5.25]],["watts","le",0]]}),
            json!({"latest_by":["meter"],"filters":[["value","not_between",[-1,4]]]}),
        ] {
            let mut query = filter;
            query["table"] = json!("power");
            query["start"] = json!(2);
            query["end"] = json!(7);
            results.push(call(db, "query", query).unwrap());
        }
        for options in [
            json!({"group_by":["meter"]}),
            json!({"filters":[["meter","ne","a"]]}),
            json!({"filters":[["meter","not_in",["a","b"]]]}),
            #[cfg(feature="patterns")]
            json!({"filters":[["meter","not_ilike","A%"]]}),
            json!({"group_by":["meter"],"filters":[["meter","is_null"]]}),
            json!({"group_by":["counter"],"filters":[["counter","ge",9223372036854775808u64]]}),
            json!({"group_by":["watts"],"filters":[["watts","lt",0]]}),
            json!({"filters":[["value","gt",3],["meter","eq","a"],["watts","le",3]]}),
        ] {
            let mut q = json!({"table":"power","start":2,"end":7,"interval":3,
                "aggregates":[["count","*"],["count","value"],["sum","watts"],
                ["avg","value"],["min","value"],["max","value"],["sum","value"]]});
            q.as_object_mut()
                .unwrap()
                .extend(options.as_object().unwrap().clone());
            results.push(call(db, "aggregate", q).unwrap());
        }
        #[cfg(feature = "sql")]
        for sql in [
            "SELECT * FROM power WHERE meter IS NULL OR (meter LIKE 'a%' AND value < 0)",
            "SELECT * FROM power WHERE meter IN ('a','b') AND value IS NOT NULL ORDER BY time DESC LIMIT 2",
            "SELECT * FROM power WHERE counter > 9223372036854775807",
            "SELECT COUNT(*), AVG(value), SUM(watts) FROM power WHERE value >= 3",
            "SELECT meter, COUNT(*), AVG(value) FROM power WHERE value >= 3 OR value IS NULL GROUP BY meter",
            "SELECT P95(value), MAX(watts) FROM power WHERE watts > 1",
        ] {
            let r = call(db, "sql", json!({"sql":sql})).unwrap_or_else(|e| panic!("{sql}: {e}"));
            results.push(r["rows"].clone());
        }
        results
    };
    let expected = queries(&db);
    assert_eq!(expected[4]["rows"],json!([[4,"ab",null,4.0,3]]));
    assert_eq!(expected[4],expected[5]);
    #[cfg(feature="patterns")]
    assert_eq!(expected[4],expected[6]);
    assert_eq!(
        expected[3]["rows"],
        json!([
            [4, "ab", null, 4.0, 3],
            [5, null, 5, 5.25, u64::MAX],
            [6, "a", 7, -2.5, 5]
        ])
    );
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(queries(&db), expected);
    append(json!([
        [3, "a", 1, 9.0, 3],
        [6, "a", null, null, 7],
        [40000000, "a", 9, 9.0, 9]
    ]));
    let merged = queries(&db);
    assert_eq!(
        call(&db, "query", latest).unwrap()["rows"][2],
        json!([6, "a", null, null, 7])
    );
    call(&db, "flush", json!({})).unwrap();
    drop(db);
    let db = dir.db(true);
    assert_eq!(queries(&db), merged);
    let all = call(
        &db,
        "query",
        json!({"table":"power","start":0,"end":40000001,"latest_by":["meter"]}),
    )
    .unwrap();
    assert_eq!(all["rows"].as_array().unwrap().last().unwrap()[0], 40000000);
}

#[test]
fn text_skipping_is_conservative_across_commits_and_predicate_shapes() {
    let dir = Temp::new("text-skip");
    let db = dir.db(false);
    let mut spec = continuous("timestamp_s");
    spec["tables"]["power"][1][2] = json!(true);
    spec["settings"]["max_block_rows"] = json!(2);
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    let append = |rows| call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    let flush = || call(&db, "flush", json!({})).unwrap();
    let count = |filters: Value| {
        call(
            &db,
            "aggregate",
            json!({
                "table":"power","start":0,"end":100,"interval":100,
                "aggregates":[["count","*"]],"filters":filters,"explain":true
            }),
        )
        .unwrap()
    };
    append(json!([
        [1, "a", 1],
        [2, "a", 2],
        [3, "b", 3],
        [4, "blue", 4],
        [5, null, 5],
        [6, "", 6]
    ]));
    flush();
    for _ in 0..2 {
        let v = count(json!([["meter", "eq", "b"]]));
        assert_eq!(v["rows"], json!([[0, 1]]));
        assert_eq!(v["plan"]["raw_blocks"], 1);
        assert_eq!(v["plan"]["text_skipped_blocks"], 2);
    }
    for (test, n) in [
        (json!(["meter", "is_null"]), 1),
        (json!(["meter", "is_not_null"]), 5),
        (json!(["meter", "eq", ""]), 1),
        (json!(["meter", "ne", "a"]), 3),
        (json!(["meter", "in", ["blue", "a"]]), 3),
        (json!(["meter", "starts_with", "b"]), 2),
        (json!(["meter", "not_starts_with", "b"]), 3),
    ] {
        assert_eq!(count(json!([test]))["rows"], json!([[0, n]]), "{test}");
    }
    // A uniform text match never overrides partial time bounds, a
    // bucket boundary, or an additional non-text condition.
    for (start, interval, expected) in [
        (2, 10, json!([[0, 1, 2]])),
        (0, 2, json!([[0, 1, 1], [2, 1, 2]])),
        (0, 10, json!([[0, 2, 3]])),
    ] {
        let q = json!({"table":"power","start":start,"end":10,"interval":interval,
            "aggregates":[["count","*"],["sum","watts"]],"filters":[["meter","eq","a"]]});
        assert_eq!(call(&db,"aggregate",q).unwrap()["rows"], expected);
    }
    assert_eq!(
        count(json!([["meter","eq","a"],["watts","is_null"]]))["rows"],
        json!([])
    );
    let missing = count(json!([["meter", "eq", "late"]]));
    assert_eq!(missing["plan"]["raw_blocks"], 0);
    #[cfg(feature = "sql")]
    {
        let query = |s: &str| call(&db, "sql", json!({"sql":s})).unwrap()["rows"].clone();
        assert_eq!(
            query("SELECT time FROM power WHERE meter='b' OR watts=1 ORDER BY time DESC LIMIT 2"),
            json!([[3], [1]])
        );
        assert_eq!(
            query("SELECT time FROM power WHERE (meter LIKE 'b%' OR meter IS NULL) AND watts>3"),
            json!([[4], [5]])
        );
        assert_eq!(
            query(
                "SELECT COUNT(*) FROM power WHERE (meter='a' AND watts>1) OR (meter='blue' AND watts>3)"
            ),
            json!([[2]])
        );
        assert_eq!(
            query("SELECT AVG(watts) FROM power WHERE meter NOT IN ('a','b')"),
            json!([[5.0]])
        );
    }
    append(json!([[2, "late", 9], [8, "late", 10]]));
    let latest = json!({"table":"power","start":0,"end":100,"latest_by":["meter"],"filters":[["meter","eq","late"]]});
    assert_eq!(
        call(&db, "query", latest.clone()).unwrap()["rows"],
        json!([[8, "late", 10]])
    );
    flush();
    assert_eq!(
        count(json!([["meter", "eq", "late"]]))["rows"],
        json!([[0, 2]])
    );
    drop(db);
    assert_eq!(
        call(&dir.db(true), "query", latest).unwrap()["rows"],
        json!([[8, "late", 10]])
    );
}

#[test]
#[cfg(feature = "sql")]
fn distinct_text_pages_cover_all_blocks_and_pending_rows() {
    for bounded in [false, true] {
        let dir = Temp::new(if bounded { "values-old" } else { "values" });
        let db = dir.db(false);
        let mut spec = if bounded { profile() } else { continuous("timestamp_us") };
        spec["tables"]["power"][1][2] = json!(true);
        spec["settings"]["max_block_rows"] = json!(64);
        spec["rollups"] = json!({});
        call(&db, "create", spec).unwrap();
        let append = |rows| call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
        append(json!([[0,"O'Brien",1],[1,null,2],[2,"",3],[3,"Été",4]]));
        call(&db, "flush", json!({})).unwrap();
        for batch in 0..4 {
            let rows: Vec<_> = (0..300)
                .rev()
                .map(|i| json!([batch * 300 + 4 + i, format!("meter-{i:03}"), i]))
                .collect();
            append(json!(rows));
            call(&db, "flush", json!({})).unwrap();
        }
        let query = |suffix: &str| {
            let sql = format!("SHOW VALUES meter FROM power {suffix}");
            call(&db, "sql", json!({"sql":sql})).unwrap()
        };
        let page = query("");
        assert_eq!(page["rows"].as_array().unwrap().len(), 256);
        assert_eq!(page["more"], true);
        assert_eq!(page["rows"][0], json!([""]));
        assert_eq!(page["rows"][1], json!(["O'Brien"]));
        assert_eq!(page["rows"][255], json!(["meter-253"]));
        assert_eq!(query("CONTAINING 'o''BR'")["rows"], json!([["O'Brien"]]));
        assert_eq!(query("CONTAINING 'ÉT'")["rows"], json!([["Été"]]));
        assert_eq!(query("CONTAINING 'METER-299'")["rows"], json!([["meter-299"]]));
        append(json!([[1300,"pending",1],[1301,"meter-299",2]]));
        let next = query("AFTER 'meter-253'");
        assert_eq!(next["more"], false);
        assert_eq!(next["rows"].as_array().unwrap().len(), 48);
        assert_eq!(next["rows"][0], json!(["meter-254"]));
        assert_eq!(next["rows"][46], json!(["pending"]));
        assert_eq!(query(""), page);
        for bad in ["watts FROM power", "missing FROM power", "meter FROM power AFTER 1",
                    "meter FROM power; SHOW TABLES", "meter FROM power CONTAINING NULL"] {
            assert!(call(&db, "sql", json!({"sql":format!("SHOW VALUES {bad}")})).is_err());
        }
    }
}

#[test]
fn native_statistics_mix_with_existing_measures_and_late_data() {
    let dir = Temp::new("native-statistics");
    let db = dir.db(false);
    call(&db, "create", profile()).unwrap();
    call(&db, "append", json!({"table":"power","rows":[[5,"a",7],[8,"b",9],[2,"a",null]]})).unwrap();
    call(&db, "flush", json!({})).unwrap();
    call(&db, "append", json!({"table":"power","rows":[[1,"a",7],[3,"a",1],[4,"a",4]]})).unwrap();
    let q = json!({"table":"power","start":0,"end":D,"interval":D,
        "filters":[["meter","eq","a"]],"aggregates":[["count","*"],["count","watts"],
        ["min_time","watts"],["max_time","watts"],["median","watts"],["avg","watts"],
        ["var_pop","watts"],["first","meter"]]});
    for _ in 0..2 {
        let reply = call(&db, "aggregate", q.clone()).unwrap();
        assert_eq!(reply["columns"], json!(["time","count_all","count_watts","min_time_watts",
            "max_time_watts","median_watts","avg_watts","var_pop_watts","first_meter"]));
        assert_eq!(reply["rows"], json!([[0,5,4,3,1,5.5,4.75,6.1875,"a"]]));
        call(&db, "flush", json!({})).unwrap();
    }
}

#[test]
fn raw_transforms_handle_equal_timestamps_and_late_samples() {
    let temp = Temp::new("ordered");
    let db = temp.db(false);
    call(&db, "create", profile()).unwrap();
    call(
        &db,
        "append",
        json!({"table":"power","rows":[[5,"a",11],[5,"a",2],[3005,"a",8]]}),
    )
    .unwrap();
    call(&db, "flush", json!({})).unwrap();
    call(&db, "append", json!({"table":"power","rows":[[1,"a",9]]})).unwrap();
    let mut q = json!({"table":"power","start_us":0,"end_us":4000,"transforms":[{"op":"elapsed","field":"watts","as":"dt"},{"op":"derivative","field":"watts","unit":"1ms"},{"op":"increase","field":"watts"}]});
    let r = call(&db, "query", q.clone()).unwrap();
    assert_eq!(r["columns"][3], "dt");
    assert_eq!(
        r["rows"],
        json!([
            [1, "a", 9, null, null, null],
            [5, "a", 11, 4000., 500., 2.],
            [5, "a", 2, 0., null, 2.],
            [3005, "a", 8, 3000000., 2., 6.]
        ])
    );
    q["transforms"][0]["as"] = json!("watts");
    assert!(call(&db, "query", q).is_err());
}

#[test]
fn exact_block_totals_and_combined_filters_match_raw_rows() {
    let dir = Temp::new("block-totals");
    let db = dir.db(false);
    let mut spec = continuous("timestamp_s");
    spec["settings"]["max_block_rows"] = json!(512);
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    let rows: Vec<_> = (0..8192)
        .map(|i| json!([i, (["a", "b", "c"][i % 3]), (i as i32 - 4096)]))
        .collect();
    call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    let grouped = || {
        let mut results = Vec::new();
        for interval in [300, 10000] {
            let q = json!({"table":"power","start":0,"end":10000,"interval":interval,
                "aggregates":[["count","*"],["count","watts"],["sum","watts"],["avg","watts"]],
                "group_by":["meter"],"use_rollups":false});
            results.push(call(&db, "aggregate", q).unwrap()["rows"].clone());
        }
        #[cfg(feature = "sql")]
        for sql in [
            "SELECT count(*), avg(watts), sum(watts) FROM power",
            "SELECT count(*), sum(watts) FROM power WHERE meter IN ('a','c') AND watts > -50 AND watts < 50",
            "SELECT meter, count(*), sum(watts) FROM power GROUP BY meter",
        ] {
            results.push(call(&db, "sql", json!({"sql":sql})).unwrap()["rows"].clone());
        }
        results
    };
    let expected = grouped();
    call(&db, "flush", json!({})).unwrap();
    assert_eq!(grouped(), expected);
    let mut q = json!({"table":"power","start":0,"end":10000,"interval":10000,
        "aggregates":[["count","*"],["count","watts"],["sum","watts"],["avg","watts"]],
        "use_rollups":false,"explain":true});
    let read = |q: &Value| call(&db, "aggregate", q.clone()).unwrap();
    let fast = read(&q);
    if std::env::var_os("BREAKTEST_DB_BLOCK_STATS").is_none_or(|v| v == "1") {
        assert_eq!(fast["plan"]["raw_blocks"], 0, "{fast}");
        assert!(fast["plan"]["stats_blocks"].as_u64().unwrap() >= 8);
    } else {
        assert!(fast["plan"]["stats_blocks"].is_null());
        assert!(fast["plan"]["raw_blocks"].as_u64().unwrap() >= 8);
    }
    assert_eq!(fast["rows"], json!([[0,8192,8192,-4096,-0.5]]));
    q["use_block_stats"] = json!(false);
    assert_eq!(read(&q)["rows"], fast["rows"]);
    q["use_block_stats"] = json!(true);
    q["end"] = json!(8191);
    let partial = read(&q);
    assert_eq!(partial["rows"][0][3], -8191);
    q["end"] = json!(10000);
    q["filters"] = json!([["meter","in",["a","c"]],["watts","gt",-50],["watts","lt",50]]);
    assert_eq!(read(&q)["rows"], json!([[0,66,66,0,0.0]]));
    call(&db, "append", json!({"table":"power","rows":[[8192,"a",null],[8193,"a",10]]})).unwrap();
    for flush in [false, true] {
        if flush {
            call(&db, "flush", json!({})).unwrap();
        }
        let filtered = read(&q);
        assert_eq!(filtered["rows"][0][2], 67);
        assert_eq!(filtered["rows"][0][3], 10);
        let mut all = q.clone();
        all.as_object_mut().unwrap().remove("filters");
        let answer = read(&all);
        assert_eq!(answer["rows"][0][1], 8194);
        assert_eq!(answer["rows"][0][2], 8193);
        assert_eq!(answer["rows"][0][3], -4086);
    }
}

#[test]
fn striped_trends_and_histograms_cover_pages_edges_and_late_roots_once() {
    let dir = Temp::new("striped-trends");
    let db = dir.db(false);
    let mut spec = continuous("timestamp_s");
    spec["settings"]["max_block_rows"] = json!(512);
    spec["tables"]["power"][2][1] = json!("int64");
    spec["rollups"] = json!({});
    call(&db, "create", spec).unwrap();
    // Complete pages, unpaged leaves and a short tail with no totals.
    let rows: Vec<_> = (0..34321)
        .map(|i| json!([i, "sensor", (i % 173 - 20)]))
        .collect();
    call(&db, "append", json!({"table":"power","rows":rows})).unwrap();
    call(&db, "flush", json!({})).unwrap();
    call(
        &db,
        "append",
        json!({"table":"power","rows":[[777,"late",null],[33000,"late",70000]]}),
    )
    .unwrap();
    let mut q = json!({"table":"power","start":77,"end":34317,"interval":1753,
        "aggregates":[["count","*"],["count","watts"],["sum","watts"],["avg","watts"]],
        "use_rollups":false,"explain":true});
    let hist = json!({"table":"power","start":77,"end":34317,"interval":40000,
        "aggregates":[["count","*"]],"group_by":["watts"],"use_rollups":false});
    let run = |q: &Value| call(&db, "aggregate", q.clone()).unwrap();
    #[cfg(feature = "sql")]
    let sql_counts = || {
        let sql = "SELECT time_bucket('1753s', time), COUNT(*), COUNT(watts), SUM(watts), AVG(watts) FROM power WHERE time >= 77 AND time < 34317 GROUP BY 1 ORDER BY time";
        call(&db, "sql", json!({"sql":sql})).unwrap()["rows"].clone()
    };
    let expected_hist = run(&hist)["rows"].clone();
    assert_eq!(
        expected_hist
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[2].as_u64().unwrap())
            .sum::<u64>(),
        34242
    );
    for published in [false, true] {
        if published {
            call(&db, "flush", json!({})).unwrap();
        }
        let fast = run(&q);
        #[cfg(feature = "sql")]
        assert_eq!(fast["rows"], sql_counts());
        assert!(fast["plan"]["raw_blocks"].as_u64().unwrap() > 0);
        q["use_block_stats"] = json!(false);
        assert_eq!(fast["rows"], run(&q)["rows"]);
        q["use_block_stats"] = json!(true);
        assert_eq!(run(&hist)["rows"], expected_hist);
        for row in fast["rows"].as_array().unwrap() {
            let start = row[0].as_i64().unwrap();
            let range = start.max(77)..(start + 1753).min(34317);
            let extra = i64::from(range.contains(&33000));
            let count = range.end - range.start + extra;
            assert_eq!(row[1], count + i64::from(range.contains(&777)));
            assert_eq!(row[2], count);
            assert_eq!(
                row[3],
                range.map(|t| t % 173 - 20).sum::<i64>() + 70000 * extra
            );
        }
    }
}
