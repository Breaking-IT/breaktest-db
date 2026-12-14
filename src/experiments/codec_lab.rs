use crate::*;
pub fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(
        args.len(),
        4,
        "usage: lab prepared-dir output-dir custom|parquet"
    );
    let input = PathBuf::from(&args[1]);
    let out = PathBuf::from(&args[2]);
    let mode = &args[3];
    assert!(mode == "breaktest-db" || mode == "parquet");
    assert!(!out.exists());
    fs::create_dir_all(&out).unwrap();
    let man: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    fs::write(out.join("schema.json"),serde_json::to_vec_pretty(&json!({"format_version":1,"columns":man["fixture_manifest"]["tables"],"origin":man["origin"],"timestamp_encoding":"PostgreSQL microseconds since 2000-01-01 UTC, stored as INT64 without Unix timestamp annotation","source_manifest_sha256":hex::encode(Sha256::digest(fs::read(input.join("manifest.json")).unwrap()))})).unwrap()).unwrap();
    let mut items: Vec<&Value> = man["items"].as_array().unwrap().iter().collect();
    items.sort_by(|a, b| {
        a["due_seconds"]
            .as_f64()
            .unwrap()
            .total_cmp(&b["due_seconds"].as_f64().unwrap())
    });
    let boundary = man["boundary"].as_str().unwrap();
    let mut aggregate_integrity = Sha256::new();
    let mut aggregates = File::create(out.join("aggregates.zstd-blocks")).unwrap();
    let mut row_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    let mut streams: HashMap<String, File> = HashMap::new();
    let mut parquet: HashMap<String, (i64, SerializedFileWriter<File>)> = HashMap::new();
    let mut groups = BTreeMap::<String, Vec<Row>>::new();
    let mut bucket = -1.;
    let mut nfiles = 0;
    let mut input_bytes = 0;
    let start_usage = usage();
    let start = Instant::now();
    // One closed event second is the bounded lab block; no production watermark/recovery promise.
    let mut flush = |groups: &mut BTreeMap<String, Vec<Row>>, second: f64| {
        for (table, rows) in std::mem::take(groups) {
            if table == "requests_raw" || table == "transactions" {
                aggregate_write(
                    &mut aggregates,
                    &mut aggregate_integrity,
                    &table,
                    second,
                    &rows,
                    &cols(&man, &table),
                );
            }
            *row_counts.entry(table.clone()).or_default() += rows.len() as u64;
            if mode == "breaktest-db" {
                let stream = streams.entry(table.clone()).or_insert_with(|| {
                    let p = out.join(format!("{table}.blocks"));
                    files.push((table.clone(), p.clone()));
                    nfiles += 1;
                    File::create(p).unwrap()
                });
                columns_write(stream, &rows);
            } else {
                let epoch = ((second - 1.) as i64) / 30;
                if parquet.get(&table).is_some_and(|(e, _)| *e != epoch) {
                    parquet.remove(&table).unwrap().1.close().unwrap();
                }
                if !parquet.contains_key(&table) {
                    let p = out.join(format!("{table}-{epoch}.parquet"));
                    parquet.insert(table.clone(), (epoch, parquet_new(&p, &cols(&man, &table))));
                    files.push((table.clone(), p));
                    nfiles += 1;
                }
                parquet_append(
                    &mut parquet.get_mut(&table).unwrap().1,
                    &rows,
                    &cols(&man, &table),
                );
            }
        }
    };
    for item in items {
        let second = item["due_seconds"].as_f64().unwrap();
        if bucket >= 0. && second != bucket {
            flush(&mut groups, bucket);
            input_bytes = 0;
        }
        bucket = second;
        let name = item["file"].as_str().unwrap();
        assert_eq!(Path::new(name).file_name().unwrap(), name);
        let encoded = fs::read(input.join(name)).unwrap();
        assert_eq!(
            hex::encode(Sha256::digest(&encoded)),
            item["sha256"].as_str().unwrap()
        );
        let mut decoded = Vec::new();
        zstd::stream::read::Decoder::new(encoded.as_slice())
            .unwrap()
            .take((CAP + 1) as u64)
            .read_to_end(&mut decoded)
            .unwrap();
        input_bytes += decoded.len();
        assert!(input_bytes <= CAP, "Event second exceeds lab budget");
        decode_multipart(&decoded, boundary, &mut groups);
    }
    flush(&mut groups, bucket);
    drop(flush);
    aggregates.sync_all().unwrap();
    drop(aggregates);
    for (_, (_, writer)) in parquet {
        writer.close().unwrap();
    }
    for (_, file) in &streams {
        file.sync_all().unwrap();
    }
    drop(streams);
    if mode == "parquet" {
        for (_, p) in &files {
            File::open(p).unwrap().sync_all().unwrap();
        }
    }
    File::open(out.join("schema.json"))
        .unwrap()
        .sync_all()
        .unwrap();
    File::open(&out).unwrap().sync_all().unwrap();
    File::open(out.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    let encode_seconds = start.elapsed().as_secs_f64();
    let encode_usage = usage();
    let verify = Instant::now();
    let mut actual: HashMap<String, Finger> = HashMap::new();
    for (table, path) in &files {
        let f = actual.entry(table.clone()).or_default();
        if mode == "breaktest-db" {
            columns_read(path, |r| f.add(&r))
        } else {
            for r in parquet_read(path) {
                f.add(&r)
            }
        }
    }
    for (table, count) in &row_counts {
        assert_eq!(*count, man["fingerprints"][table]["rows"].as_u64().unwrap());
    }
    for (table, target) in man["fingerprints"].as_object().unwrap() {
        assert_eq!(
            actual.entry(table.clone()).or_default().value(),
            *target,
            "Missing or mismatched stream {table}"
        );
    }
    let (aggregate_totals, aggregate_read_hash) =
        aggregate_read(&out.join("aggregates.zstd-blocks"));
    assert_eq!(
        aggregate_read_hash,
        hex::encode(aggregate_integrity.finalize())
    );
    assert_eq!(
        aggregate_totals["transactions"][0].as_u64().unwrap_or(0),
        man["fingerprints"]["transactions"]["rows"]
            .as_u64()
            .unwrap()
    );
    let expected_stats = &man["fixture_manifest"]["raw_statistics"];
    let actual_totals = aggregate_totals["requests_raw"].as_array().unwrap();
    for (i, key) in [
        "rows",
        "errors",
        "response_time_sum",
        "request_bytes",
        "response_bytes",
    ]
    .iter()
    .enumerate()
    {
        let v = &expected_stats[key];
        if v.is_null() {
            assert!(i >= 2);
            assert_eq!(actual_totals[i].as_i64().unwrap(), 0);
            assert_eq!(actual_totals[i + 3].as_i64().unwrap(), 0);
            continue;
        }
        let n = v
            .as_i64()
            .unwrap_or_else(|| v.as_str().unwrap().parse().unwrap());
        assert_eq!(actual_totals[i].as_i64().unwrap(), n);
    }
    let sizes: BTreeMap<_, u64> = row_counts
        .keys()
        .map(|t| {
            (
                t.clone(),
                files
                    .iter()
                    .filter(|(n, _)| n == t)
                    .map(|(_, p)| fs::metadata(p).unwrap().len())
                    .sum(),
            )
        })
        .collect();
    let verify_usage = usage();
    use std::os::unix::fs::MetadataExt;
    let allocated_bytes: u64 = fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().blocks() * 512)
        .sum();
    let result = json!({"format_version":1,"mode":mode,"scope":"OFFLINE compression and exact histogram rollup lab; no network, SQL query parity or recovery. One-second row groups; Parquet files sealed every 30 event seconds. Custom blocks appended without rewriting. Final sync included; no recoverable checkpoint protocol.","encode_wall_seconds":encode_seconds,"setup_usage":start_usage,"encode_cpu_seconds":encode_usage["cpu_seconds"].as_f64().unwrap()-start_usage["cpu_seconds"].as_f64().unwrap(),"verify_cpu_seconds":verify_usage["cpu_seconds"].as_f64().unwrap()-encode_usage["cpu_seconds"].as_f64().unwrap(),"encode_usage":encode_usage,"verify_usage":verify_usage,"allocated_bytes_excluding_report":allocated_bytes,"verify_wall_seconds":verify.elapsed().as_secs_f64(),"files":nfiles,"logical_bytes":sizes,"aggregate_bytes":fs::metadata(out.join("aggregates.zstd-blocks")).unwrap().len(),"aggregate_totals":aggregate_totals,"aggregate_sha256":aggregate_read_hash,"fingerprints":actual.iter().map(|(k,v)|(k.clone(),v.value())).collect::<BTreeMap<_,_>>()});
    fs::write(
        out.join("report.json"),
        serde_json::to_vec_pretty(&result).unwrap(),
    )
    .unwrap();
    println!("{result}");
}
