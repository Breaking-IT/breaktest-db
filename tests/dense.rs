use breaktest_db::Embedded;
use serde_json::json;

#[test]
fn dense_interoperability() {
    let dir = std::env::temp_dir().join(format!("bt-dense-{}", std::process::id()));
    let open = |ro| Embedded::open(&dir, "test-admin".repeat(4), ro).unwrap();
    let w = open(false);
    w.admin("/datasets/test/create",&json!({
        "version":1,"lifecycle":"continuous",
        "tables":{"p":[["time","timestamp_us",false],["x","float64",false],["y","float64",false]],
                  "bad":[["time","timestamp_us",false],["x","float64",true]]},
        "settings":{"flush_ms":60000,"flush_rows":65536,"flush_bytes":8388608}
    })).unwrap();
    let r = open(true);
    let read = |a, b| r.committed_f64_us::<2>("test", "p", a, b).unwrap();
    let rows = [(1, [0.25, -0.0]), (4, [12.5, -1.25])];
    assert!(r.append_f64_us("test", "p", &rows).is_err());
    assert!(w.committed_f64_us::<2>("test", "p", 0, 6).is_err());
    assert!(w.append_f64_us("test", "bad", &[(0, [1.])]).is_err());
    assert!(w.append_f64_us("test", "p", &[(0, [1.])]).is_err());
    assert!(
        w.append_f64_us("test", "p", &[rows[0], (2, [1., f64::NAN])])
            .is_err()
    );
    assert!(w.append_f64_us("test", "p", &[(-1, [1., 2.])]).is_err());
    assert!(w.append_f64_us("test", "p", &vec![rows[0]; 65537]).is_err());
    w.append_f64_us("test", "p", &rows).unwrap();
    assert!(read(0, 5).is_empty());
    assert_eq!(
        w.admin(
            "/datasets/test/query",
            &json!({"table":"p","start":0,"end":5})
        )
        .unwrap()["rows"],
        json!([[1, 0.25, -0.0], [4, 12.5, -1.25]])
    );
    w.admin("/datasets/test/flush", &json!({})).unwrap();
    assert_eq!(read(1, 5), rows);
    assert!(read(1, 4)[0].1[1].is_sign_negative());
    w.admin(
        "/datasets/test/append",
        &json!({"table":"p","rows":[[5,7.25,8.0]]}),
    )
    .unwrap();
    w.admin("/datasets/test/flush", &json!({})).unwrap();
    drop(w);
    assert_eq!(read(4, 6), [rows[1], (5, [7.25, 8.])]);
    let w = open(false);
    let p = w
        .admin(
            "/datasets/test/delete",
            &json!({"tables":["p"],"filters":[["x","eq",12.5]],"dry_run":true}),
        )
        .unwrap();
    assert_eq!(p["total"], 1);
    w.admin(
        "/datasets/test/delete",
        &json!({"confirmation":p["confirmation"],"dry_run":false}),
    )
    .unwrap();
    assert_eq!(read(1, 6), [rows[0], (5, [7.25, 8.])]);
    w.admin("/datasets/test/compact", &json!({"confirm":true}))
        .unwrap();
    assert!(read(1, 4)[0].1[1].is_sign_negative());
    drop(w);
    drop(r);
    std::fs::remove_dir_all(dir).unwrap();
}
