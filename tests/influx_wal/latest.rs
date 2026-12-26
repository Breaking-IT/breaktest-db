use super::*;

fn make(mode: &str) -> Server {
    let s = server();
    let mut profile = json!({
        "version":1,"lifecycle":mode,
        "tables":{"power":[["time","timestamp_us",false], ["device","text",false], ["watts","int64",true]]},
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,"max_block_rows":2}
    });
    if mode == "continuous" {
        profile["settings"]["partition"] = json!("month");
    }
    s.call("create", profile);
    s
}

fn latest() -> Value {
    json!({"table":"power","start":0,"end":10,
        "filters":[["device","eq","ap"],["watts","is_not_null"]],
        "order":"desc","limit":1,"columns":["watts"]})
}

#[test]
fn latest_nonnull_uses_exclusive_end_and_stable_ties_across_sources() {
    for mode in ["bounded", "continuous"] {
        let s = make(mode);
        s.call(
            "append",
            json!({"table":"power","rows":[[5,"ap",50],[3,"ap",30],[6,"ap",60],[9,"ap",null]]}),
        );
        s.call("flush", json!({}));
        s.call(
            "append",
            json!({"table":"power","rows":[[10,"ap",100],[9,"other",90],[6,"ap",61],[4,"ap",40]]}),
        );
        for stage in ["pending", "flushed"] {
            if stage == "flushed" {
                s.call(if mode == "bounded" { "seal" } else { "flush" }, json!({}));
            }
            let mut query = latest();
            assert_eq!(s.call("query", query.clone())["rows"], json!([[60]]));
            query["end"] = json!(11);
            assert_eq!(s.call("query", query.clone())["rows"], json!([[100]]));
            query["format"] = json!("columnar");
            query["offset"] = json!(1);
            query["limit"] = json!(3);
            assert_eq!(
                s.call("query", query.clone())["data"],
                json!([[60, 61, 50]])
            );
            query["order"] = json!("asc");
            assert_eq!(
                s.call("query", query.clone())["data"],
                json!([[40, 50, 60]])
            );
            query.as_object_mut().unwrap().remove("order");
            assert_eq!(
                s.call("query", query.clone())["data"],
                json!([[40, 50, 60]])
            );
            query["order_by"] = json!(["time", "desc"]);
            assert_eq!(s.call("query", query)["data"], json!([[60, 61, 50]]));
        }
        let mut query = latest();
        query["start"] = json!(7);
        assert_eq!(s.call("query", query)["rows"], json!([]));
        assert_eq!(
            s.call(
                "query",
                json!({"table":"power","start":4,"end":6,"order":"desc"})
            )["rows"],
            json!([[5, "ap", 50], [4, "ap", 40]])
        );
    }
}

#[test]
fn latest_skips_older_extents_only_after_a_matching_sample() {
    let s = make("continuous");
    s.call(
        "append",
        json!({"table":"power","rows":[[1,"ap",1],[2,"ap",2],[3,"ap",3],[4,"ap",4]]}),
    );
    s.call("flush", json!({}));
    let dir = s.root.join(".datasets/dataset-demo");
    let file = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| f.extension().is_some_and(|s| s == "breaktest-db"))
        .unwrap();
    // A corrupted older block proves whether the query decoded it.
    let mut bytes = fs::read(&file).unwrap();
    let frames = bytes
        .windows(4)
        .enumerate()
        .filter_map(|(i, w)| (w == b"BTC4" || w == b"BTC3").then_some(i))
        .collect::<Vec<_>>();
    assert_eq!(frames.len(), 2);
    bytes[frames[0]] ^= 1;
    fs::write(&file, &bytes).unwrap();
    assert_eq!(s.call("query", latest())["rows"], json!([[4]]));
    // With a newer matching active sample neither stored block is needed.
    bytes[frames[1]] ^= 1;
    fs::write(&file, &bytes).unwrap();
    s.call(
        "append",
        json!({"table":"power","rows":[[8,"ap",8],[9,"ap",null],[9,"other",9]]}),
    );
    assert_eq!(s.call("query", latest())["rows"], json!([[8]]));
    let mut query = latest();
    query["end"] = json!(8);
    s.post(
        "/datasets/demo/query",
        "a",
        false,
        query.to_string().as_bytes(),
        503,
    );
}

#[test]
fn latest_rejects_bad_directions_rollups_and_ambiguous_orders() {
    let s = make("continuous");
    for patch in [
        json!({"order":"down"}),
        json!({"order":true}),
        json!({"order":null}),
        json!({"order_by":["time","desc"]}),
        json!({"limit":0}),
        json!({"interval":1}),
    ] {
        let mut query = latest();
        query
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        s.post(
            "/datasets/demo/query",
            "a",
            false,
            query.to_string().as_bytes(),
            400,
        );
    }
}
