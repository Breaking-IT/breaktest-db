//! Optional, write-once derived summary. Old bundles remain readable unchanged.
use super::*;
pub(super) const NAME: &str = "summary-v1.json.zstd";
pub(super) const HARDWARE: &str = "generator-hardware-v1.json";
fn validate_hardware(v: &Value) -> Result<()> {
    if !v["by_location"].is_object() || !v["totals"].is_object() || !v["has_location_data"].is_boolean() {
        return Err("400 invalid generator hardware statistics".into());
    }
    for stats in std::iter::once(&v["totals"]).chain(v["by_location"].as_object().unwrap().values()) {
        for key in ["count", "total_cpu", "total_memory_gb"] {
            if !stats[key].as_f64().is_some_and(|n| n.is_finite() && n >= 0.0) {
                return Err("400 invalid generator hardware totals".into());
            }
        }
    }
    Ok(())
}
pub(super) fn hardware(s:&State) -> Result<Value> {
    let path=s.root.join(HARDWARE);
    if !path.exists() {return Ok(Value::Null);}
    let v:Value=serde_json::from_slice(&fs::read(path).map_err(|_|"503 hardware read")?).map_err(|_|"503 hardware JSON")?;
    if v["format"]!="breaktest-generator-hardware-v1" || v["run_id"]!=s.config["run_id"] {
        return Err("503 hardware identity".into());
    }
    validate_hardware(&v["statistics"])?;
    Ok(v["statistics"].clone())
}
pub(super) fn snapshot_hardware(s:&State, stats:&Value) -> Result<()> {
    validate_hardware(stats)?;
    if s.root.join(HARDWARE).exists() {
        if hardware(s)? != *stats {return Err("409 hardware snapshot already exists".into());}
        return Ok(());
    }
    if s.sealed {return Err("409 cannot alter sealed hardware".into());}
    let value=json!({"format":"breaktest-generator-hardware-v1","run_id":s.config["run_id"],"statistics":stats});
    let bytes=serde_json::to_vec(&value).map_err(|_|"400 hardware JSON")?;
    let tmp=s.root.join(format!("{HARDWARE}.tmp"));
    let mut f=File::create(&tmp).map_err(|_|"503 hardware staging")?;
    f.write_all(&bytes).and_then(|_|f.sync_all()).map_err(|_|"503 hardware sync")?;
    crate::platform::publish(tmp,s.root.join(HARDWARE)).map_err(|_|"503 hardware rename")?;
    crate::platform::sync_directory(&s.root).map_err(|_|"503 hardware directory sync")?;
    Ok(())
}
fn load(s:&State)->Result<Value> {
    load_fields(s, false)
}

fn load_fields(s: &State, bounds_only: bool) -> Result<Value> {
    let bytes=fs::read(s.root.join(NAME)).map_err(|_|"503 sealed summary read")?;
    let mut raw=vec![];
    zstd::stream::read::Decoder::with_buffer(bytes.as_slice()).map_err(|_|"503 summary compression")?
        .read_to_end(&mut raw).map_err(|_|"503 summary decode")?;
    // A bounds request needs the identity and query statistics only. Avoid
    // building a JSON tree for every histogram bin and per-second metric.
    let v = if bounds_only {
        #[derive(serde::Deserialize)]
        struct Bounds {
            format: Value,
            run_id: Value,
            generation: Value,
            #[serde(default)]
            queries: Value,
        }
        let b: Bounds = serde_json::from_slice(&raw).map_err(|_| "503 summary JSON")?;
        let mut v = json!({"format": b.format, "run_id": b.run_id, "generation": b.generation});
        v["queries"] = b.queries;
        v
    } else {
        serde_json::from_slice(&raw).map_err(|_| "503 summary JSON")?
    };
    if v["format"]!="breaktest-sealed-summary-v1" || v["run_id"]!=s.config["run_id"] || v["generation"]!=s.generation {
        return Err("503 summary identity".into());
    }
    Ok(v)
}
pub(super) fn answer(s:&State,q:&Value)->Result<Option<Value>> {
    if q["table"]=="summary_bounds" {
        if !s.sealed || !s.root.join(NAME).exists() {return Ok(Some(json!({})));}
        let v=load_fields(s, true)?;
        let bounds:Vec<_>=["requests_raw","transactions"].iter().filter_map(|k| {
            let b=&v["queries"][k];
            if b["empty"]==true {None} else {Some((b["min"].as_i64()?,b["max"].as_i64()?))}
        }).collect();
        let stats=&v["queries"]["statistics"]["response"];
        let totals=|name:&str| -> Option<i64> {
            let index=stats["columns"].as_array()?.iter().position(|x|x==name)?;
            stats["rows"].as_array()?.iter().map(|r|r[index].as_i64()).sum()
        };
        return Ok(Some(json!({"min_us":bounds.iter().map(|b|b.0).min(),"max_us":bounds.iter().map(|b|b.1).max(),
            "total_requests":totals("total_count"),"total_errors":totals("total_errors")})));
    }
    if q["table"]=="generator_hardware" {
        return Ok(Some(json!({"statistics":if s.sealed {hardware(s)?} else {Value::Null}})));
    }
    if !s.sealed || q["filters"].as_object().is_some_and(|v|!v.is_empty()) {return Ok(None);}
    if q["table"]=="window_statistics" && q["source"]=="requests" && s.root.join(NAME).exists() {
        let mut v=load(s)?;
        let b=&v["queries"]["requests_raw"];
        // Use exact raw microsecond bounds, never the rounded aggregate bounds.
        if v["request_window_rows"].is_array() && b["empty"]==false
            && q["start_us"].as_i64().zip(b["min"].as_i64()).is_some_and(|(t,min)|t<=min)
            && q["end_us"].as_i64().zip(b["max"].as_i64()).is_some_and(|(t,max)|t>max)
        {
            let mut answer=json!({
                "columns":["transaction_name","sampler_name","count","failed_count","histogram"],
                "coverage":{"frontier_us":s.frontier*1_000_000,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown}
            });
            answer["rows"]=v["request_window_rows"].take();
            return Ok(Some(answer));
        }
    }
    if q["table"]=="transactions_run_aggregated" && s.root.join(NAME).exists() {
        let v=load(s)?;
        if let Some(response)=v.get("transactions_run_aggregated") {return Ok(Some(response.clone()));}
        return Ok(None); // Older immutable bundles calculate on read, never rewrite.
    }
    if q["table"]=="requests_aggregated_1s" && q["correct_connect"]==true && q["metrics_bucket_us"].as_i64().is_some_and(|w|w>=1_000_000 && w%1_000_000==0) && q["metric_states"]!=true && s.root.join(NAME).exists() {
        let v=load(s)?;let start=q["start_us"].as_i64().ok_or("400 start_us")?;let end=q["end_us"].as_i64().ok_or("400 end_us")?;
        if let Some(rows)=v["metrics_1s"].as_array() {
            // The last partial second still requires read-time connect repair unless
            // the range contains the entire raw stream.
            if end%1_000_000==0 || v["queries"]["requests_raw"]["max"].as_i64().is_some_and(|t|end>t) {
                let width=q["metrics_bucket_us"].as_i64().unwrap();
                let mut buckets=BTreeMap::<i64,(i64,indexed::DecimalMean,indexed::DecimalMean)>::new();
                for row in rows {
                    let t=row[0].as_i64().ok_or("503 metric time")?;
                    if t<start || t>=end {continue;}
                    let b=buckets.entry(t.div_euclid(width)*width).or_default();b.0+=row[1].as_i64().ok_or("503 metric count")?;
                    let rt:Row=serde_json::from_value(row[4].clone()).map_err(|_|"503 metric state")?;
                    let tcp:Row=serde_json::from_value(row[5].clone()).map_err(|_|"503 metric state")?;
                    b.1.merge_state(&rt);b.2.merge_state(&tcp);
                }
                return Ok(Some(json!({"columns":["time","count","response_mean","connect_mean"],"rows":buckets.into_iter().map(|(t,(n,rt,tcp))|json!([t,n,rt.decimal(),tcp.decimal()])).collect::<Vec<_>>(),"coverage":v["queries"]["statistics"]["response"]["coverage"]})));
            }
        }
    }
    let kind=if q["table"]=="requests_aggregated_1s" && q["collapse_time"]==true && q["histograms"]==true {
        if q["final_statistics"]==true {"statistics"} else {"groups"}
    } else if q["distinct"]==true && q["columns"]==json!(["location"]) {
        match q["table"].as_str() {Some("requests_raw")=>"requests_raw",Some("transactions")=>"transactions",_=>return Ok(None)}
    } else {return Ok(None)};
    if !s.root.join(NAME).exists() {return Ok(None);}
    let v=load(s)?;let item=&v["queries"][kind];
    if item.is_null() {return Ok(None);} // Not saved: calculate on read.
    let start=q["start_us"].as_i64().ok_or("400 start_us")?;let end=q["end_us"].as_i64().ok_or("400 end_us")?;
    if item["empty"]==true || (start<=item["min"].as_i64().ok_or("503 summary bounds")? && end>item["max"].as_i64().ok_or("503 summary bounds")?) {
        return Ok(Some(item["response"].clone()));
    }
    Ok(None)
}
/// Saved at seal; bundles sealed before run peaks existed calculate on read
/// and are never rewritten (the service caches the answer per sealed run).
pub(super) fn run_peaks(s:&State)->Result<Value> {
    if s.sealed && s.root.join(NAME).exists() {
        if let Some(peaks)=load(s)?.get("run_peaks") {return Ok(peaks.clone());}
    }
    run_peaks::calculate(s)
}
// Keep the existing JSON keys and order while streaming typed histogram bins.
#[derive(serde::Serialize)]
struct Summary<'a> {
    format: &'static str,
    generation: u64,
    #[serde(skip_serializing_if="Option::is_none")]
    metrics_1s: Option<Vec<Value>>,
    queries: serde_json::Map<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_window_rows: Option<Vec<window_statistics::rollup::SummaryRow>>,
    run_id: &'a Value,
    run_peaks: Value,
    transactions_run_aggregated: Value,
}
pub(super) fn publish(s:&State)->Result<()> {
    let _summary = crate::engine::profile::span("seal_summary");
    if s.root.join(NAME).exists() {load(s)?;return Ok(());}
    let engine=s.engine.as_ref().ok_or("503 shared engine")?;
    let mut queries=serde_json::Map::new();
    let (peaks, req_bounds) = {
        let _peaks = crate::engine::profile::span("seal_peaks");
        run_peaks::calculate_with_bounds(s)?
    };
    let (min,max)=req_bounds.unwrap_or((s.frontier*1_000_000,s.frontier*1_000_000));
    // Only final statistics are served from here; per-group histograms ("groups")
    // were never read by the application and are no longer saved.
    for (key,final_stats) in [("statistics",true)] {
        let _stats = crate::engine::profile::span("seal_statistics");
        let response=s.read(&json!({"table":"requests_aggregated_1s","start_us":min,"end_us":max+1,"histograms":true,"collapse_time":true,"final_statistics":final_stats}))?;
        queries.insert(key.into(),json!({"min":min,"max":max,"empty":req_bounds.is_none(),"response":response}));
    }
    let mut groups = transaction_summary::Groups::default();
    for table in ["requests_raw","transactions"] {
        let mut bounds: Option<(i64,i64)>;let mut locations=std::collections::BTreeSet::new();
        if table=="requests_raw" {
            // The immutable block index has exact timestamp bounds and only the
            // series actually in each block, but only once every buffer is flushed.
            if engine.raw_buffered() {return Err("409 raw rows not flushed before summary".into());}
            let (published, ids) = engine.raw_inventory();
            bounds = published;
            for id in ids {
                let row = engine.series.rows.get(id as usize).ok_or("503 raw series")?;
                locations.insert(text(&row[4]));
            }
            for block in &engine.files.blocks {
                if block["stream"]!=table {continue;}
                if let (Some(a),Some(b))=(block["min_time"].as_i64(),block["max_time"].as_i64()) {
                    bounds=Some(bounds.map_or((a,b),|(x,y)|(x.min(a),y.max(b))));
                }
                for id in block["ids"].as_array().ok_or("503 raw block series")? {
                    let row=engine.series.rows.get(id.as_u64().ok_or("503 raw series id")? as usize).ok_or("503 raw series")?;
                    locations.insert(text(&row[4]));
                }
            }
        } else {
            let plan = engine.plan_projected(table, 0, i64::MAX, &[0, 2, 3, 4, 7]);
            let tx = transaction_summary::sealed(&plan,s.transaction_index.get());
            bounds = tx.bounds;
            locations.extend(tx.locations());
            groups = tx.groups;
        }
        let (min,max)=bounds.unwrap_or((0,0));
        let coverage=queries["statistics"]["response"]["coverage"].clone();
        queries.insert(table.into(),json!({"min":min,"max":max,"empty":bounds.is_none(),"response":{"columns":["location"],"rows":locations.into_iter().map(|x|json!([x])).collect::<Vec<_>>(),"coverage":coverage}}));
    }
    let transactions = groups.finish(s);
    // Only 1-second states. Mergeable decimal states retain the exact legacy
    // mean-of-means weighting for any requested coarser view.
    let metrics_span = crate::engine::profile::span("seal_metrics");
    let mut metrics=vec![];
    // Imported runs serve these charts from their authoritative retained snapshot.
    // Building a native cache would scan that whole snapshot for each time window.
    if let Some((mut left,max))=req_bounds.filter(|_| s.config["connect_null_aggregates"] != true && !s.root.join(retained::NAME).exists()) {
    while left<=max {
        let right=(left+40_000_000).min(max+1_000_000);
        let mut response=s.read(&json!({"table":"requests_aggregated_1s","start_us":left,"end_us":right,"metrics_bucket_us":1_000_000,"metric_states":true,"correct_connect":true}))?;
        metrics.append(response["rows"].as_array_mut().ok_or("503 metric rows")?);left=right;
    }
    }
    drop(metrics_span);
    let encode_span = crate::engine::profile::span("seal_summary_encode");
    let request_window_rows = window_statistics::rollup::snapshot(
        s, &queries["statistics"]["response"]["rows"],
    );
    let raw = serde_json::to_vec(&Summary {
        format: "breaktest-sealed-summary-v1",
        generation: s.generation,
        metrics_1s: (s.config["connect_null_aggregates"] != true).then_some(metrics),
        queries,
        request_window_rows,
        run_id: &s.config["run_id"],
        run_peaks: peaks,
        transactions_run_aggregated: transactions,
    }).map_err(|_| "503 summary encoding")?;
    // Small, write-once summaries contain repetitive JSON histogram and
    // decimal states. Bound the stronger encoder's workspace by input size.
    let compressed = if raw.len() <= 128 * 1024 {
        zstd::bulk::compress(&raw, 9)
    } else {
        crate::engine::codec::compress_metadata(&raw)
    }.map_err(|_| "503 summary compress")?;
    drop(encode_span);
    let _sync = crate::engine::profile::span("seal_summary_sync");
    let tmp=s.root.join(format!("{NAME}.tmp"));
    if tmp.exists() {fs::remove_file(&tmp).map_err(|_|"503 stale summary staging")?;}
    let mut file=File::options().create_new(true).write(true).open(&tmp).map_err(|_|"503 summary staging")?;
    file.write_all(&compressed).and_then(|_|file.sync_all()).map_err(|_|"503 summary sync")?;
    crate::platform::publish(tmp,s.root.join(NAME)).map_err(|_|"503 summary publication")?;
    crate::platform::sync_directory(&s.root).map_err(|_|"503 summary directory sync")?;
    Ok(())
}

#[test]
fn transaction_index_includes_unnamed_rows_without_counting_them_in_statistics() {
    let root = std::env::temp_dir().join(format!("bt-tx-index-{}", now_inc()));
    fs::create_dir(&root).unwrap();
    let config = json!({"epochs":[1],"run_id":"index","origin_us":0,"block_seconds":10});
    let mut s = State::empty(&root, config).unwrap();
    let columns = columns(&[
        ("time", "timestamp with time zone"), ("run_id", "text"), ("location", "text"),
        ("transaction_name", "text"), ("success", "boolean"), ("request_size", "integer"),
        ("response_size", "integer"), ("response_time", "integer"),
    ]);
    let row = |t, location: Option<&str>, name: Option<&str>, ok| vec![
        i64cell(t), Some(b"index".to_vec()), location.map(|v| v.as_bytes().to_vec()),
        name.map(|v| v.as_bytes().to_vec()), Some(vec![ok]), i32cell(1), i32cell(2), i32cell(5),
    ];
    let rows = vec![
        row(1, Some("west"), None, 1),
        row(2, Some("east"), Some("buy"), 1),
        row(3, Some("east"), Some("buy"), 0),
        row(4, None, Some("view"), 1),
    ];
    s.engine.as_mut().unwrap().auxiliary("transactions", rows, columns);
    s.control("/seal", json!({"incarnation":s.inc,"before_us":0,"allow_incomplete":true,"compact":true})).unwrap();
    let expected = transaction_summary::calculate(&s).unwrap();
    publish(&s).unwrap();
    let saved = load(&s).unwrap();
    let index = &saved["queries"]["transactions"];
    assert_eq!(index["min"], 1);
    assert_eq!(index["max"], 4);
    assert_eq!(index["response"]["rows"], json!([[null],["east"],["west"]]));
    assert_eq!(saved["transactions_run_aggregated"], expected);
    assert_eq!(expected["rows"].as_array().unwrap().len(), 2);
    assert_eq!(expected["rows"][0][11], 2);
    assert_eq!(expected["rows"][0][12], 1);
    fs::remove_dir_all(root).unwrap();
}
