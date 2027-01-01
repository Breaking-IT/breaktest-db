//! The same dataset directory works with or without the BreakTest workload.
use breaktest_db::{Database, Embedded};
use serde_json::json;
use std::{collections::HashMap, fs};

#[test]
fn datasets_reopen_across_modes_and_run_routes_stay_disabled() {
    let dir = std::env::temp_dir().join(format!("generic-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let admin = "local".repeat(10);
    let db = Database::open(&dir, admin.clone(), false).unwrap();
    assert!(
        db.dispatch("/health", &HashMap::new(), b"{}")
            .unwrap_err()
            .starts_with("401")
    );
    assert_eq!(
        db.admin("/health", &json!({})).unwrap()["engines"],
        json!(["datasets"])
    );
    let status = db.admin("/status", &json!({})).unwrap();
    assert!(status.get("resident_runs").is_none());
    assert!(
        status["counters"]
            .get("accepted_request_samples_total")
            .is_none()
    );
    for path in [
        "/runs/create",
        "/runs/list",
        "/profiles/create",
        "/monitoring/list",
        "/host-metrics/query",
    ] {
        assert!(db.admin(path, &json!({})).unwrap_err().starts_with("404"));
    }
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    // Even the name of a built-in view is an ordinary application table here.
    let table = "requests_aggregated_1s";
    db.admin(
        "/datasets/demo/create",
        &json!({
            "version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
            "tables":{(table):[["time","timestamp_us",false],["watts","float64",false]]}
        }),
    )
    .unwrap();
    db.append_f64_us("demo", table, &[(1, [5.0])]).unwrap();
    db.admin("/datasets/demo/flush", &json!({})).unwrap();
    drop(db);
    let other = Embedded::open(&dir, admin.clone(), false).unwrap();
    let q = json!({"table":table,"start_us":0,"end_us":3});
    assert_eq!(
        other.admin("/datasets/demo/query", &q).unwrap()["rows"],
        json!([[1, 5.0]])
    );
    other.append_f64_us("demo", table, &[(2, [7.0])]).unwrap();
    other.admin("/datasets/demo/flush", &json!({})).unwrap();
    drop(other);
    let db = Database::open(&dir, admin, true).unwrap();
    assert_eq!(
        db.committed_f64_us::<1>("demo", table, 0, 3).unwrap(),
        vec![(1, [5.0]), (2, [7.0])]
    );
    assert!(db.append_f64_us("demo", table, &[(3, [4.0])]).is_err());
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(all(feature = "generic", not(feature = "breaktest")))]
#[test]
fn standalone_catalog_has_no_builtin_workloads() {
    assert_eq!(breaktest_db::schema::builtins().datasets().count(), 0);
    assert_eq!(
        std::any::TypeId::of::<Database>(),
        std::any::TypeId::of::<Embedded>()
    );
}
