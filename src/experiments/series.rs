//! Historical offline and prototype-server entry points.
use crate::engine::*;
pub fn main() {
    let a: Vec<_> = std::env::args().collect();
    if a.get(2).is_some_and(|x| x == "live-inspect") {assert_eq!(a.len(),4);println!("{}",storage::live::inspect(Path::new(&a[3])));return;}
    if a.get(2).is_some_and(|x| x == "full-inspect") {assert_eq!(a.len(),4);println!("{}",live::inspect_full(Path::new(&a[3])));return;}
    if a.get(2).is_some_and(|x| x == "optimize-copy") {live::optimize(&a[2..]);return;}
    if a.get(2).is_some_and(|x| x == "service-probe") {crate::engine::probe();return;}
    if a.get(2).is_some_and(|x| x == "service") {live::service(&a[2..]);return;}
    if a.get(2).is_some_and(|x| x == "live-serve") { live::main(&a[2..]); return; }
    if a.get(2).is_some_and(|x| x == "summary-serve") { summary::serve(&a[2..]); return; }
    if a.get(2).is_some_and(|x| x == "indexed-query") { indexed::main(&a[2..]); return; }
    if a.get(2)
        .is_some_and(|x| x == "jmeter-serve" || x == "jmeter-inspect")
    {
        jmeter::main(&a[2..]);
        return;
    }
    assert_eq!(
        a.len(),
        8,
        "v3 offline INPUT OUTPUT custom|parquet BLOCK_SECONDS ZSTD_LEVEL"
    );
    assert_eq!(a[2], "offline");
    let input = Path::new(&a[3]);
    let out = PathBuf::from(&a[4]);
    let mode = &a[5];
    assert!(mode == "breaktest-db" || mode == "parquet");
    let block: i64 = a[6].parse().unwrap();
    let level: i32 = a[7].parse().unwrap();
    assert!([1, 5, 10, 30].contains(&block) && [1, 3].contains(&level));
    assert!(!out.exists());
    fs::create_dir_all(&out).unwrap();
    let man: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    let run = man["fixture_manifest"]["run_id"].as_str().unwrap();
    let cycles = man["endurance"]["cycles"].as_u64().unwrap_or(1) as usize;
    assert!((1..=1000).contains(&cycles));
    let span = man["endurance"]["cycle_microseconds"].as_i64().unwrap_or(0);
    let origin = man["endurance"]["origin_pg_microseconds"]
        .as_i64()
        .unwrap_or(0);
    if cycles > 1 {
        assert!(span > 0 && span % 1_000_000 == 0);
    }
    let normalized = |time: i64| -> (usize, i64) {
        if cycles == 1 {
            return (0, time);
        }
        let cycle = (time - origin).div_euclid(span);
        assert!(cycle >= 0 && (cycle as usize) < cycles);
        (cycle as usize, time - cycle * span)
    };
    let mut cycle_samples = vec![];

    let mut files = Files {
        shared_segments: false,
        segment: None,
        out: out.clone(),
        mode: mode.clone(),
        level,
        open: BTreeMap::new(),
        entries: vec![],
        schemas: BTreeMap::new(),
        blocks: vec![],
    };
    let mut series = Dict::default();
    let mut groups = Dict::default();
    let mut totals = BTreeMap::new();
    let mut pending = BTreeMap::<String, Vec<Row>>::new();
    let mut items: Vec<_> = man["items"].as_array().unwrap().iter().collect();
    items.sort_by(|a, b| {
        a["due_seconds"]
            .as_f64()
            .unwrap()
            .total_cmp(&b["due_seconds"].as_f64().unwrap())
    });
    let start = Instant::now();
    let u0 = usage();
    let mut epoch = -1;
    let mut charge = 0usize;
    let mut peak_charge = 0;
    for cycle in 0..cycles {
        for item in &items {
            let e = ((item["due_seconds"].as_f64().unwrap() - 1.) as i64).div_euclid(block);
            if epoch >= 0 && e != epoch {
                flush(
                    &mut files,
                    &mut pending,
                    &man,
                    &series,
                    &mut groups,
                    &mut totals,
                );
                charge = 0
            }
            epoch = e;
            let name = item["file"].as_str().unwrap();
            assert_eq!(Path::new(name).file_name().unwrap(), name);
            let bytes = fs::read(input.join(name)).unwrap();
            assert_eq!(
                hex::encode(Sha256::digest(&bytes)),
                item["sha256"].as_str().unwrap()
            );
            for (table, rows) in crate::wire::decode(&bytes, &man) {
                let dest = pending.entry(table.clone()).or_default();
                if cycles > 1 {
                    let c = cols(&man, &table);
                    assert_eq!(c[0].1, "timestamp with time zone");
                    assert_eq!(
                        c.iter()
                            .filter(|(_, k)| k == "timestamp with time zone")
                            .count(),
                        1
                    );
                }
                for mut r in rows {
                    if cycles > 1 {
                        let t = int64(&r[0]);
                        assert!(
                            t >= origin && t < origin + span,
                            "source time outside replay cycle"
                        );
                        r[0] = i64cell(t + (cycle as i64) * span);
                    }
                    let r = if table == "requests_raw" {
                        let id = series.intern([4, 3, 5, 8, 2].map(|i| r[i].clone()).to_vec());
                        vec![
                            r[0].clone(),
                            i32cell(id as i32),
                            r[6].clone(),
                            r[7].clone(),
                            r[9].clone(),
                            r[10].clone(),
                            r[11].clone(),
                        ]
                    } else {
                        r
                    };
                    charge += std::mem::size_of::<Row>()
                        + r.len() * std::mem::size_of::<Option<Vec<u8>>>()
                        + r.iter().flatten().map(|x| x.len()).sum::<usize>();
                    assert!(
                        charge <= 1024 * 1024 * 1024,
                        "offline row block exceeds 1 GiB charge"
                    );
                    peak_charge = peak_charge.max(charge);
                    dest.push(r)
                }
            }
        }
        flush(
            &mut files,
            &mut pending,
            &man,
            &series,
            &mut groups,
            &mut totals,
        );
        if cycles > 1 {
            cycle_samples.push(json!({"cycle":cycle+1,"elapsed_seconds":start.elapsed().as_secs_f64(),"usage":usage(),"current_memory":current_memory(),"series":series.rows.len(),"groups":groups.rows.len(),"histogram_bins":totals.values().map(|s|s.all.len()+s.success.len()).sum::<usize>(),"segment_count":files.entries.len(),"peak_row_charge_bytes":peak_charge}));
        }
        charge = 0;
        epoch = -1;
    }
    files.write(
        "run_state",
        &totals
            .iter()
            .map(|(&g, s)| s.row(0, g, false))
            .collect::<Vec<_>>(),
        stats::columns(false),
    );
    files.write(
        "run_histograms",
        &totals
            .iter()
            .map(|(&g, s)| hist_row(0, g, s))
            .collect::<Vec<_>>(),
        hist_columns(),
    );
    drop(totals);
    for n in files.open.keys().cloned().collect::<Vec<_>>() {
        files.close(&n)
    }
    dict_write(&out.join("series.zstd"), &series.rows, level);
    dict_write(&out.join("groups.zstd"), &groups.rows, level);
    drop(series);
    drop(groups);
    summary::build(&mut files);
    let entries:Vec<_>=files.entries.iter().map(|(t,p)|json!({"stream":t,"file":p.file_name().unwrap().to_str().unwrap(),"bytes":fs::metadata(p).unwrap().len()})).collect();
    fs::write(out.join("manifest.json"),serde_json::to_vec_pretty(&json!({"version":3,"timestamp_epoch":"2000-01-01T00:00:00Z","timestamp_unit":"microseconds","index_version":3,"block_index":files.persist_index(),"mode":mode,"level":level,"block_seconds":block,"run_id":run,"schemas":files.schemas,"files":entries,"source_sha256":hex::encode(Sha256::digest(fs::read(input.join("manifest.json")).unwrap()))})).unwrap()).unwrap();
    File::open(out.join("manifest.json"))
        .unwrap()
        .sync_all()
        .unwrap();
    File::open(&out).unwrap().sync_all().unwrap();
    let encode_wall = start.elapsed().as_secs_f64();
    let u1 = usage();
    let verify = Instant::now();
    let series = dict_read(&out.join("series.zstd"));
    let groups = dict_read(&out.join("groups.zstd"));
    let mut raw = BTreeMap::new();
    for (t, _) in man["fingerprints"].as_object().unwrap() {
        let mut fingers = vec![Finger::default(); cycles];
        files.scan(t, |mut r| {
            let (cycle, time) = normalized(int64(&r[0]));
            r[0] = i64cell(time);
            let f = &mut fingers[cycle];
            if t == "requests_raw" {
                let d = &series[i32v(r[1].as_ref().unwrap()) as usize];
                f.add(&vec![
                    r[0].clone(),
                    Some(run.as_bytes().to_vec()),
                    d[4].clone(),
                    d[1].clone(),
                    d[0].clone(),
                    d[2].clone(),
                    r[2].clone(),
                    r[3].clone(),
                    d[3].clone(),
                    r[4].clone(),
                    r[5].clone(),
                    r[6].clone(),
                ])
            } else {
                f.add(&r)
            }
        });
        for f in &fingers {
            assert_eq!(f.value(), man["fingerprints"][t], "stream {t}");
        }
        raw.insert(t.clone(), fingers[0].value());
    }
    let mut aggs = vec![Finger::default(); cycles];
    let mut integers = vec![Finger::default(); cycles];
    files.scan("aggregate_state", |r| {
        let s = Stats::from_row(&r, false);
        let g = &groups[i32v(r[1].as_ref().unwrap()) as usize];
        let (cycle, time) = normalized(int64(&r[0]));
        let sql = s.sql_row(time, g, run);
        aggs[cycle].add(&sql);
        let mut row = sql[..4].to_vec();
        row.extend_from_slice(&r[2..]);
        integers[cycle].add(&row)
    });
    let mut all_bins = vec![Finger::default(); cycles];
    files.scan("histograms_1s", |r| {
        let g = &groups[i32v(r[1].as_ref().unwrap()) as usize];
        let success = stats::hist_decode(r[3].as_ref().unwrap());
        let (cycle, time) = normalized(int64(&r[0]));
        for (x, n) in stats::hist_decode(r[2].as_ref().unwrap()) {
            all_bins[cycle].add(&vec![
                i64cell(time),
                Some(run.as_bytes().to_vec()),
                g[1].clone(),
                g[0].clone(),
                i32cell(x),
                i64cell(n as i64),
                i64cell(*success.get(&x).unwrap_or(&0) as i64),
            ])
        }
    });
    // Verify every persisted projection from the independently SQL-checked 1s state/bins.
    let mut expected_totals = BTreeMap::<u32, Stats>::new();
    let mut expected_chart = BTreeMap::<i64, (i64, i64, f64, bool, i64, i64)>::new();
    files.scan("aggregate_state", |r| {
        let st = Stats::from_row(&r, false);
        let g = i32v(r[1].as_ref().unwrap()) as u32;
        let x = expected_chart.entry(int64(&r[0])).or_default();
        x.0 += st.count;
        x.1 += st.errors;
        if st.n[0] > 0 {
            x.2 += st.sum[0] as f64 / st.n[0] as f64 * st.count as f64;
            x.3 = true
        }
        x.4 += st.sum[0];
        x.5 += st.n[0];
        expected_totals.entry(g).or_default().merge(&st);
    });
    files.scan("histograms_1s", |r| {
        let st = expected_totals
            .get_mut(&(i32v(r[1].as_ref().unwrap()) as u32))
            .unwrap();
        for (x, n) in stats::hist_decode(r[2].as_ref().unwrap()) {
            st.all.add(x, n);
        }
        for (x, n) in stats::hist_decode(r[3].as_ref().unwrap()) {
            st.success.add(x, n);
        }
    });
    let mut projected = Finger::default();
    let mut expected = Finger::default();
    files.scan("run_state", |r| projected.add(&r));
    for (&g, st) in &expected_totals {
        expected.add(&st.row(0, g, false));
    }
    assert_eq!(projected.value(), expected.value(), "run state projection");
    projected = Finger::default();
    expected = Finger::default();
    files.scan("run_histograms", |r| projected.add(&r));
    for (&g, st) in &expected_totals {
        expected.add(&hist_row(0, g, st));
    }
    assert_eq!(
        projected.value(),
        expected.value(),
        "run histogram projection"
    );
    projected = Finger::default();
    expected = Finger::default();
    files.scan("chart_index", |r| projected.add(&r));
    for (t, (n, e, sum, has, s, c)) in expected_chart {
        expected.add(&vec![
            i64cell(t),
            i64cell(n),
            i64cell(e),
            if has {
                Some(sum.to_be_bytes().to_vec())
            } else {
                None
            },
            i64cell(s),
            i64cell(c),
        ]);
    }
    assert_eq!(projected.value(), expected.value(), "chart projection");
    drop(expected_totals);
    let verify_wall = verify.elapsed().as_secs_f64();
    let u2 = usage();
    let mut queries = BTreeMap::new();
    for name in ["full_chart", "filtered_summary", "successful_percentiles"] {
        let mut times = vec![];
        let mut result = Value::Null;
        for _ in 0..5 {
            let t = Instant::now();
            result = query(&files, &groups, name);
            times.push(t.elapsed().as_secs_f64())
        }
        queries.insert(name, json!({"result":result,"wall_seconds":times}));
    }
    use std::os::unix::fs::MetadataExt;
    let allocated: u64 = fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().blocks() * 512)
        .sum();
    let mut sizes = BTreeMap::<String, u64>::new();
    for (t, p) in &files.entries {
        *sizes.entry(t.clone()).or_default() += fs::metadata(p).unwrap().len();
    }
    let report = json!({"version":3,"mode":mode,"block_seconds":block,"zstd_level":level,"endurance":man["endurance"],"cycle_samples":cycle_samples,"cycle_validation":(0..cycles).map(|i|json!({"aggregate":aggs[i].value(),"integer_states":integers[i].value(),"histogram_bins":all_bins[i].value()})).collect::<Vec<_>>(),"scope":"offline; identical transformed rows for both formats; final-only manifest; no network or live checkpoint promise","encode_wall_seconds":encode_wall,"encode_cpu_seconds":u1["cpu_seconds"].as_f64().unwrap()-u0["cpu_seconds"].as_f64().unwrap(),"encode_usage":u1,"verify_wall_seconds":verify_wall,"verify_cpu_seconds":u2["cpu_seconds"].as_f64().unwrap()-u1["cpu_seconds"].as_f64().unwrap(),"verify_usage":u2,"final_usage":usage(),"peak_buffer_row_charge_bytes":peak_charge,"allocated_bytes_excluding_report":allocated,"logical_bytes":sizes,"manifest_bytes":fs::metadata(out.join("manifest.json")).unwrap().len(),"block_index_bytes":fs::read_dir(&out).unwrap().map(|e|e.unwrap()).filter(|e|e.file_name().to_string_lossy().starts_with("index-")).map(|e|e.metadata().unwrap().len()).sum::<u64>(),"dictionary_bytes":fs::metadata(out.join("series.zstd")).unwrap().len()+fs::metadata(out.join("groups.zstd")).unwrap().len(),"files":fs::read_dir(&out).unwrap().count(),"validation":{"raw":raw,"aggregate":aggs[0].value(),"integer_states":integers[0].value(),"histogram_bins":all_bins[0].value(),"all_projections_verified":true},"queries":queries});
    fs::write(
        out.join("report.json"),
        serde_json::to_vec_pretty(&report).unwrap(),
    )
    .unwrap();
    println!(
        "{}",
        json!({"mode":mode,"encode_seconds":encode_wall,"allocated_bytes":allocated})
    );
}
