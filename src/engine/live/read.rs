//! Typed internal data adapter; the application retains its browser API contract.
use super::*;
fn cell(value: &Option<Vec<u8>>, kind: &str) -> Value {
    let Some(v) = value else {
        return Value::Null;
    };
    match kind {
        "integer" => json!(i32v(v)),
        "bigint" | "timestamp with time zone" => json!(i64v(v)),
        "boolean" => json!(v[0] != 0),
        "double precision" => json!(f64::from_be_bytes(v.as_slice().try_into().unwrap())),
        "uuid" => {
            let h = hex::encode(v);
            json!(format!(
                "{}-{}-{}-{}-{}",
                &h[..8],
                &h[8..12],
                &h[12..16],
                &h[16..20],
                &h[20..]
            ))
        }
        "bytea" => json!(hex::encode(v)),
        _ => json!(String::from_utf8(v.clone()).unwrap()),
    }
}
/// `cell` for an owned value: text keeps its bytes instead of copying them.
fn owned_cell(value: Option<Vec<u8>>, kind: &str) -> Value {
    match value {
        Some(v) if !matches!(kind, "integer" | "bigint" | "timestamp with time zone" | "boolean"
            | "double precision" | "uuid" | "bytea") => Value::String(String::from_utf8(v).unwrap()),
        value => cell(&value, kind),
    }
}
pub(super) type Deferred = Box<dyn FnOnce() -> Result<Value> + Send>;
/// Live VU chart: the highest active thread count each node reported within a
/// bucket, summed over nodes, plus the number of reporting nodes. Returns one
/// row per bucket instead of one row per node-second.
fn virtual_user_totals(width:i64,scan:&mut dyn FnMut(&mut dyn FnMut(Row)),coverage:Value)->Value {
    let mut nodes=BTreeMap::<i64,HashMap<Vec<u8>,i64>>::new();
    scan(&mut |r| {
        let active=r[4].as_ref().map_or(0,|v|i32v(v) as i64);
        let slot=nodes.entry(int64(&r[0]).div_euclid(width)*width).or_default().entry(r[3].clone().unwrap_or_default()).or_insert(0);
        *slot=(*slot).max(active);
    });
    let rows:Vec<Value>=nodes.into_iter().map(|(t,n)|json!([t,n.values().sum::<i64>(),n.len()])).collect();
    json!({"columns":["time","total","nodes"],"rows":rows,"coverage":coverage})
}
impl State {
    /// The expensive live dashboard reads, split so that only collecting their
    /// scan plan holds the run lock; the returned closure decodes and reduces
    /// after the lock is released, so ingestion never waits for it. Same
    /// answers as `read`. `None` means: use `read` under the lock.
    pub(super) fn read_deferred(&self, v: &Value) -> Result<Option<Deferred>> {
        let (Some(engine), Some(start), Some(end), Some(table)) =
            (self.engine.as_ref(), v["start_us"].as_i64(), v["end_us"].as_i64(), v["table"].as_str()) else {return Ok(None)};
        if history_metrics::supports(table) {
            return history_metrics::plan(engine, v).map(Some);
        }
        // Plan the error blocks once. If their stream exceeds the index budget,
        // the expanding latest-row windows can still reuse that manifest scan.
        let latest_errors = table == "requests_error" && v["latest"] == true;
        if (self.sealed && !latest_errors && metric_charts::spec(table).is_none()) || start < 0 || end <= start || end > MAX_SECONDS * 1_000_000 {
            return Ok(None);
        }
        let q = v.clone();
        if let Some((stream,cols))=metric_charts::spec(table) {
            let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"unknown":self.unknown});
            if let Some((left,right))=metric_charts::jvm_span(&self.config,&q,start,end) {
                // Under the lock only partial edge seconds copy raw buffered rows.
                let raw:Vec<_>=[(start,left),(right,end)].into_iter().filter(|(a,b)|a<b).map(|(a,b)|engine.plan_projected(stream,a,b,cols)).collect();
                let aggregated=engine.plan_projected(metric_charts::JVM_STREAM,left,right,&[0,1,2,3]);
                return Ok(Some(Box::new(move || metric_charts::reduce_with(&q,&mut |a,b,c|for p in &raw {p.scan(a,b,&mut *c);},
                    Some(&mut |c:&mut dyn FnMut(Row)|aggregated.scan(left,right,c)),coverage))));
            }
            let plan=engine.plan_projected(stream,start,end,cols);
            return Ok(Some(Box::new(move || metric_charts::reduce(&q,&mut |a,b,c|plan.scan(a,b,c),coverage))));
        }
        if table=="virtual_users_totals" {
            let width=v["bucket_us"].as_i64().filter(|w|*w>0).ok_or("400 bucket_us")?;
            let plan=engine.plan_projected("virtual_users",start,end,&[0,3,4]);
            let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
            return Ok(Some(Box::new(move || Ok(virtual_user_totals(width,&mut |c|plan.scan(start,end,c),coverage)))));
        }
        match table {
            "request_analysis" => request_analysis::plan(self, v).map(Some),
            "transaction_analysis" => transaction_analysis::plan(self, v).map(Some),
            "requests_raw" if v["distinct"] != true
                && !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) => {
                let p = projection(v, table)?;
                let mut plan = engine.plan_projected(table, start, end, &p.physical);
                let series = engine.series.rows.clone();
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move || {
                    if let Some(name) = q["filters"]["sampler_name"].as_str() {
                        plan.restrict_sampler(&series, name);
                    }
                    let rows = project_requests(&series, &q, &p, |consume| plan.scan_numeric_while(consume));
                    let mut fields = serde_json::Map::new();
                    fields.insert("columns".into(), p.columns);
                    fields.insert("rows".into(), Value::Array(rows));
                    fields.insert("coverage".into(), coverage);
                    Ok(Value::Object(fields))
                })))
            }
            "requests_raw" | "transactions" if v["distinct"] == true
                && v["columns"] == json!(["location"]) && v["latest"] != true
                && v["filters"].as_object().is_none_or(|filters| filters.is_empty()) => {
                let plan = engine.plan_projected(table, start, end, if table=="requests_raw" { &[0,1] } else { &[0,2] });
                let locations = (table=="requests_raw").then(|| engine.series.rows.iter()
                    .map(|r| r[4].clone()).collect::<Vec<_>>());
                let limit = v["limit"].as_u64().unwrap_or(u64::MAX);
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move || {
                    let mut rows = Vec::new();
                    let mut seen = std::collections::HashSet::new();
                    let mut add = |location: &Option<Vec<u8>>| {
                        if (rows.len() as u64) < limit && !seen.contains(location) {
                            seen.insert(location.clone());
                            rows.push(json!([text(location)]));
                        }
                    };
                    if let Some(locations) = locations {
                        // Only series actually sampled in the requested window count.
                        let mut visited = vec![false; locations.len()];
                        plan.scan_numeric(|values| {
                            let id = values[1].unwrap() as usize;
                            if !visited[id] {
                                visited[id] = true;
                                add(&locations[id]);
                            }
                        });
                    } else {
                        plan.scan(start, end, |row| add(&row[2]));
                    }
                    Ok(json!({"columns":["location"],"rows":rows,"coverage":coverage}))
                })))
            }
            "error_groups" => {
                let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
                if let Some((left,right))=error_groups::span(&self.config,&q,start,end) {
                    let cols=error_groups::columns(&q);
                    let raw:Vec<_>=[(start,left),(right,end)].into_iter().filter(|(a,b)|a<b).map(|(a,b)|engine.plan_projected("requests_error",a,b,cols)).collect();
                    let aggregated=engine.plan_projected(error_groups::STREAM,left,right,error_groups::aggregated_columns(&q));
                    return Ok(Some(Box::new(move || error_groups::from_scan_with(&q,&mut |a,b,c|for p in &raw {p.scan(a,b,&mut *c);},
                        Some(&mut |c:&mut dyn FnMut(Row)|aggregated.scan(left,right,c)),coverage))));
                }
                let plan=engine.plan_projected("requests_error",start,end,error_groups::columns(&q));
                Ok(Some(Box::new(move || error_groups::from_scan(&q,&mut |a,b,c|plan.scan(a,b,c),coverage))))
            }
            "transaction_live" => {
                if let Some(plan)=transaction_summary::minute_plan(self,v)? {return Ok(Some(plan));}
                let origin=transaction_summary::bucket_origin(v)?;
                let indexed=self.transaction_index.get().filter(|_|v["bucket_us"].as_i64().is_some_and(|w|transaction_summary::index_aligned(w,origin)));
                let (left, right) = transaction_summary::whole_seconds(start, end);
                let index=indexed.map(|i|i.snapshot(left,right));
                let ranges=if indexed.is_some() {vec![(start,left),(right,end)]}else{vec![(start,end)]};
                let plans:Vec<_>=ranges.into_iter().filter(|(a,b)|a<b).map(|(a,b)|engine.plan_projected("transactions",a,b,&transaction_summary::LIVE_COLUMNS)).collect();
                let coverage = json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
                Ok(Some(Box::new(move || transaction_summary::live_with(&q, &mut |l, r, c| {for plan in &plans {plan.scan(l,r,&mut *c);}}, coverage,index))))
            }
            "transactions" if v["columns"] == json!(["time","response_time","success"])
                && v["distinct"] != true && v["compact_series"] != true
                && v["filters"].as_object().is_some_and(|f| f.len() == 1 && f.get("transaction_name").is_some_and(Value::is_string))
                && v["limit"].is_u64() => {
                let p = projection(v, table)?;
                let plan = engine.plan_transaction_scatter(start, end, &p.physical,
                    v["filters"]["transaction_name"].as_str().unwrap(), v["limit"].as_u64().unwrap());
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move || {
                    let plan = plan();
                    let rows = stream_rows(&q, "transactions", start, end, &p,
                        &mut |l, r, c| plan.scan(l, r, c), None)?;
                    Ok(json!({"columns":p.columns,"rows":rows,"coverage":coverage}))
                })))
            }
            "requests_error" if !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) => {
                let p = projection(v, table)?;
                let plan = engine.plan_projected(table, start, end, &p.physical);
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move || {
                    let rows = stream_rows(&q, "requests_error", start, end, &p, &mut |l, r, c| plan.scan(l, r, c), None)?;
                    Ok(json!({"columns":p.columns,"rows":rows,"coverage":coverage}))
                })))
            }
            _ => Ok(None),
        }
    }
    pub(super) fn stream_coverage(&self) -> Value {
        json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown,"sources":self.sources.iter().map(|s|json!({"watermark_us":s.watermark,"finished":s.finished})).collect::<Vec<_>>()})
    }
    pub(super) fn read(&self, v: &Value) -> Result<Value> {
        self.read_into(v, None)
    }

    // The chart cache already orders closed seconds and labels. Both that
    // iterator and merged disk groups use the same public row schema.
    fn scalar_chart(
        &self,
        rows: impl Iterator<Item = (i64, u32, ChartStats)>,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        Self::render_chart(&self.engine.as_ref().unwrap().labels,self.stream_coverage(),rows,wire)
    }

    pub(super) fn window_bounds(&self)->(i64,i64) {
            let origin=self.config["origin_us"].as_i64().unwrap_or(0);
            let latest=self.sources.iter().map(|s|s.last_time).max().unwrap_or(origin).max(origin);
            let stable=self.sources.iter().filter(|s|!s.finished && !s.retired).map(|s|s.watermark).min().unwrap_or(latest).max(origin);
            (latest,stable)
    }

    pub(super) fn render_chart(
        labels: &BTreeMap<u32, Row>,
        coverage: Value,
        rows: impl Iterator<Item = (i64, u32, ChartStats)>,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let columns: Vec<_> = crate::schema::REQUEST_VIEW.iter().map(|c| c.0).collect();
        if let Some(out) = wire {
            // Write rows directly: labels are escaped once per label, numbers
            // need no Value tree or serializer state per cell.
            out.extend_from_slice(br#"{"columns":"#);
            serde_json::to_writer(&mut *out, &columns).unwrap();
            out.extend_from_slice(br#","coverage":"#);
            serde_json::to_writer(&mut *out, &coverage).unwrap();
            out.extend_from_slice(br#","rows":["#);
            // A whole-run chart is megabytes; grow once, not by doubling copies.
            out.reserve(rows.size_hint().0.saturating_mul(160));
            let mut escaped = HashMap::<u32, Vec<u8>>::new();
            let mut number = itoa::Buffer::new();
            let mut first = true;
            for (t, id, s) in rows {
                if !first { out.push(b','); }
                first = false;
                out.push(b'[');
                out.extend_from_slice(number.format(t).as_bytes());
                out.push(b',');
                out.extend_from_slice(escaped.entry(id).or_insert_with(|| {
                    let pair = match labels.get(&id) {
                        Some(label) => {
                            let text = |i: usize| label[i].as_deref().map(|b| std::str::from_utf8(b).unwrap());
                            (text(0).map(str::to_owned), text(1))
                        }
                        None => (Some(id.to_string()), None),
                    };
                    let mut bytes = serde_json::to_vec(&pair).unwrap();
                    bytes.pop();
                    bytes.remove(0);
                    bytes
                }));
                for x in [s.count, s.errors, s.successful] {
                    out.push(b',');
                    out.extend_from_slice(number.format(x).as_bytes());
                }
                for values in [&s.sum, &s.n] {
                    out.extend_from_slice(b",[");
                    for (i, x) in values.iter().enumerate() {
                        if i > 0 { out.push(b','); }
                        out.extend_from_slice(number.format(*x).as_bytes());
                    }
                    out.push(b']');
                }
                for x in [s.min, s.max] {
                    out.push(b',');
                    match x {
                        Some(x) => out.extend_from_slice(number.format(x).as_bytes()),
                        None => out.extend_from_slice(b"null"),
                    }
                }
                out.extend_from_slice(b",null,null]");
            }
            out.extend_from_slice(b"]}");
            return Ok(Value::Null);
        }
        let rows = rows.map(|(t, id, s)| {
            use std::borrow::Cow;
            let (name, parent) = match labels.get(&id) {
                Some(label) => {
                    let text = |i: usize| label[i].as_deref().map(|b| std::str::from_utf8(b).unwrap());
                    (text(0).map(Cow::Borrowed), text(1))
                }
                None => (Some(Cow::Owned(id.to_string())), None),
            };
            (t, name, parent, s.count, s.errors, s.successful, s.sum, s.n, s.min, s.max, (), ())
        });
        let mut result = json!({"columns": columns, "rows": null});
        result["rows"] = Value::Array(rows.map(|r| serde_json::to_value(r).unwrap()).collect());
        result["coverage"] = coverage;
        Ok(result)
    }

    pub(super) fn read_into(&self, v: &Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
        if v["table"] == "pooled_timings" {
            if !self.sealed { return Err("409 seal before pooled timings".into()); }
            if v.get("start_us").is_some() || v.get("end_us").is_some() {
                return Err("400 pooled timings require the entire run".into());
            }
            let (requests, transactions) = pooled::timings(self)?;
            return Ok(json!({"policy":"pooled-success-v1","unit":"ms",
                "requests":requests,"transactions":transactions}));
        }
        if let Some(answer)=retained::answer(self,v)? {return Ok(answer);}
        if v["table"]=="live_window" {
            let (latest,stable)=self.window_bounds();
            return Ok(json!({"latest_us":latest,"stable_before_us":stable,"sealed":self.sealed,"incarnation":self.inc,"changes":self.chart_changes.snapshot()}));
        }
        if v["table"]=="generator_hardware" || v["table"]=="summary_bounds" {return Ok(sealed_summary::answer(self,v)?.unwrap());}
        if v["table"]=="run_peaks" {return sealed_summary::run_peaks(self);}
        let engine = self.engine.as_ref().ok_or("409 shared engine required")?;
        let start = v["start_us"].as_i64().ok_or("400 start_us")?;
        let end = v["end_us"].as_i64().ok_or("400 end_us")?;
        if start < 0 || end <= start || end > MAX_SECONDS * 1_000_000 {
            return Err("400 query range".into());
        }
        let table = v["table"].as_str().ok_or("400 table")?;
        if history_metrics::supports(table) {
            return history_metrics::plan(engine, v)?();
        }
        if let Some((stream,cols))=metric_charts::spec(table) {
            let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"unknown":self.unknown});
            return metric_charts::reduce(v,&mut |a,b,c|engine.scan_projected(stream,a,b,cols,c),coverage);
        }
        if table=="virtual_users_totals" {
            let width=v["bucket_us"].as_i64().filter(|w|*w>0).ok_or("400 bucket_us")?;
            let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
            return Ok(virtual_user_totals(width,&mut |c|engine.scan_projected("virtual_users",start,end,&[0,3,4],c),coverage));
        }
        if table=="requests_reduced" && v["metrics_bucket_us"].as_i64().is_some() {
            return raw_metrics(self,v,start,end);
        }
        if let Some(answer)=request_totals::query(self,v)? {return Ok(answer);}
        if table == "requests_aggregated_1s" {
            if let Some(answer) = overview::query(self, v, start, end)? { return Ok(answer); }
        }
        if let Some(answer)=sealed_summary::answer(self,v)? {return Ok(answer);}
        if table=="sampler_response" {return sampler_response::query(self,v);}
        if table=="error_groups" {return error_groups::query(self,v);}
        if table=="request_analysis" {return request_analysis::plan(self,v)?();}
        if table=="transaction_analysis" {return transaction_analysis::plan(self,v)?();}
        if table=="window_statistics" {return window_statistics::query(self,v);}
        if table=="transaction_live" {
            // Same minute index and raw edges as live reads (read_deferred).
            if let Some(plan)=transaction_summary::minute_plan(self,v)? {return plan();}
            return transaction_summary::live(self,v);
        }
        if table=="transactions_run_aggregated" {return transaction_summary::calculate(self);}
        let mut rows = vec![];
        let columns;
        if table == "request_locations" || table=="transaction_charts" {
            return chart_aggregates::query(self,v);
        } else if table == "requests_aggregated_1s" || table == "requests_reduced" {
            let mut groups = BTreeMap::<(i64, u32), Stats>::new();
            let hist = v["histograms"].as_bool() == Some(true);
            let collapse = v["collapse_time"].as_bool() == Some(true);
            let key = |t, id| (if collapse {0} else {t}, id);
            if table == "requests_reduced" {
                let width=v["bucket_us"].as_i64().filter(|n| *n>=0).ok_or("400 bucket_us")?;
                let labels:HashMap<_,_>=engine.labels.iter().map(|(&id,r)| ((r[0].clone(),r[1].clone()),id)).collect();
                let series_labels:Vec<_>=engine.series.rows.iter().map(|series|labels.get(&(series[0].clone(),series[1].clone())).copied()).collect();
                // Specialized reductions only consume these metrics. Avoid
                // decoding/allocating unused columns for every raw request.
                let projected:&[usize]=if v["sampler_bucket_us"].is_i64() {&[0,1,6]}
                    else if v["metrics_bucket_us"].is_i64() {&[0,1,4,6]} else {&[0,1,2,3,4,5,6]};

                engine.scan_numeric("requests_raw",start,end,projected,|values| {
                    let mut r=[None;7];for (&i,&value) in projected.iter().zip(values) {r[i]=value;}
                    let series=&engine.series.rows[r[1].unwrap() as usize];
                    if let Some(filters)=v["filters"].as_object() {
                        if filters.iter().any(|(name,wanted)| {
                            let actual=match name.as_str() {
                                "sampler_name"=>json!(text(&series[0])), "transaction_name"=>json!(text(&series[1])),
                                "location"=>json!(text(&series[4]).filter(|x|!x.is_empty()).unwrap_or_else(||"Unknown".into())),
                                _=>Value::Null,
                            };
                            if let Some(options)=wanted.as_array() {!options.contains(&actual)} else {*wanted!=actual}
                        }) {return;}
                    }
                    let id=series_labels[r[1].unwrap() as usize].unwrap();
                    let t=r[0].unwrap();let t=if width==0 {t} else {t.div_euclid(width)*width};
                    // Unavailable connect times in old immutable bundles remain
                    // unchanged on disk; exclude their sentinel from all reductions.
                    if r[4].is_some_and(|x|x<0) {r[4]=None;}
                    let s=groups.entry(key(t,id)).or_default();
                    let success=series[2].as_ref().map(|b|b[0]!=0);
                    s.count+=1;s.errors+=(success==Some(false)) as i64;s.successful+=(success==Some(true)) as i64;
                    for (i,j) in [6,5,4,3,2].iter().enumerate() {
                        if let Some(x)=&r[*j] {s.sum[i]+=*x;s.n[i]+=1;}
                    }
                });
            } else {
            let cached = !hist
                && (start >= self.frontier * 1_000_000
                    || self
                        .chart_cache
                        .first_key_value()
                        .is_some_and(|(&t, _)| start >= t * 1_000_000));
            // Closed cached seconds are disjoint and already merged, including
            // late corrections. Partial/open windows still use the general merge.
            if cached && end <= self.frontier * 1_000_000 && !collapse
                && !v["metrics_bucket_us"].is_i64() && !v["sampler_bucket_us"].is_i64()
                && v["final_statistics"] != true
                && (v["correct_connect"] != true || self.config["connect_null_aggregates"] == true)
            {
                let seconds = (start + 999_999) / 1_000_000..(end + 999_999) / 1_000_000;
                let rows = self.chart_cache.range(seconds).flat_map(|(&second, states)| {
                    states.iter().map(move |(&id, &s)| (second * 1_000_000, id, s))
                });
                return self.scalar_chart(rows, wire);
            }
            if cached {
                for (&second, states) in self
                    .chart_cache
                    .range(start.div_euclid(1_000_000)..(end + 999999).div_euclid(1_000_000))
                {
                    for (&id, state) in states {
                        if second * 1_000_000 >= start && second * 1_000_000 < end {
                            groups.entry(key(second * 1_000_000, id)).or_default().merge_scalar(&state.stats());
                        }
                    }
                }
            } else {
                // Decode numeric cells directly. Late fragments can contribute
                // more than one row per (second, label), even in sealed runs.
                const COLUMNS: [usize; 17] = [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16];
                engine.scan_numeric("aggregate_state", start, end, &COLUMNS, |r| {
                    let k = key(r[0].unwrap(), r[1].unwrap() as u32);
                    groups.entry(k).or_default().merge_scalar(&Stats::from_numeric(r));
                });
            }
            if hist {
                for stream in ["histograms_1s", storage::live::SUCCESS_HISTOGRAMS] {
                engine.scan_projected(stream, start, end, &[0, 1, 2, 3], |r| {
                    let s = groups
                        .entry(key(int64(&r[0]), i32v(r[1].as_ref().unwrap()) as u32))
                        .or_default();
                    stats::visit_hist(r[2].as_ref().unwrap(), |k, n| s.all.add(k, n));
                    stats::visit_hist(r[3].as_ref().unwrap(), |k, n| s.success.add(k, n));
                });
                }
            }
            for (&sec, states) in self
                .open_groups
                .range(start.div_euclid(1_000_000)..(end + 999999).div_euclid(1_000_000))
            {
                for (&id, s) in states {
                    if sec * 1_000_000 >= start && sec * 1_000_000 < end {
                        let target=groups.entry(key(sec * 1_000_000, id)).or_default();
                        if hist {target.merge(s);} else {target.merge_scalar(s);}
                    }
                }
            }
            }
            if v["correct_connect"]==true && table=="requests_aggregated_1s" && self.config["connect_null_aggregates"]!=true {
                for s in groups.values_mut() {s.sum[2]=0;s.n[2]=0;}
                let labels:HashMap<_,_>=engine.labels.iter().map(|(&id,r)| ((r[0].clone(),r[1].clone()),id)).collect();
                engine.scan_range("requests_raw",start,end,|r| {
                    if let Some(value)=r[4].as_ref().map(|b|i32v(b)).filter(|x|*x>=0) {
                        let series=&engine.series.rows[i32v(r[1].as_ref().unwrap()) as usize];
                        let id=labels[&(series[0].clone(),series[1].clone())];
                        if let Some(s)=groups.get_mut(&key(int64(&r[0])/1_000_000*1_000_000,id)) {
                            s.sum[2]+=value as i64;s.n[2]+=1;
                        }
                    }
                });
            }
            if let Some(width)=v["metrics_bucket_us"].as_i64() {
                if width<=0 {return Err("400 metrics_bucket_us".into());}
                let mut metrics=BTreeMap::<i64,(i64,indexed::DecimalMean,indexed::DecimalMean)>::new();
                for ((t,_),s) in groups {
                    let entry=metrics.entry(t.div_euclid(width)*width).or_default();
                    entry.0+=s.count;entry.1.add(s.sum[0],s.n[0]);entry.2.add(s.sum[2],s.n[2]);
                }
                columns=if v["metric_states"]==true {json!(["time","count","response_mean","connect_mean","response_state","connect_state"])} else {json!(["time","count","response_mean","connect_mean"])};
                rows=metrics.into_iter().map(|(t,(n,rt,tcp))|if v["metric_states"]==true {json!([t,n,rt.decimal(),tcp.decimal(),rt.state(),tcp.state()])} else {json!([t,n,rt.decimal(),tcp.decimal()])}).collect();
            } else if let Some(width)=v["sampler_bucket_us"].as_i64() {
                if width<0 {return Err("400 sampler_bucket_us".into());}
                let mut reduced=BTreeMap::<(i64,u32),(i64,i64,Vec<(i64,i64)>)>::new();
                for ((t,id),s) in groups {
                    let t=if width==0 {t} else {t.div_euclid(width)*width};
                    let entry=reduced.entry((t,id)).or_default();
                    entry.0+=s.count;entry.1+=s.errors;if s.n[0]>0 {entry.2.push((s.sum[0],s.n[0]));}
                }
                columns=if v["compact_series"]==true {json!(["time","series_id","count","error_count","response_ratios"])} else {json!(["time","sampler_name","transaction_name","count","error_count","response_ratios"])};
                rows=reduced.into_iter().map(|((t,id),(n,errors,mean))| {
                    let label=&engine.labels[&id];
                    if v["compact_series"]==true {json!([t,id,n,errors,mean])} else {json!([t,text(&label[0]),text(&label[1]),n,errors,mean])}
                }).collect();
            } else if v["final_statistics"]==true {
                if !hist || !collapse {return Err("400 statistics require whole histograms".into());}
                columns=json!(["sampler_name","transaction_name","total_count","total_errors","min","max","avg","percentiles"]);
                for ((_,id),s) in groups {
                    let label=&engine.labels[&id];
                    let n:u64=s.success.total();
                    let sum:i128=s.success.iter().map(|(x,n)|x as i128 * n as i128).sum();
                    rows.push(json!([text(&label[0]),text(&label[1]),s.count,s.errors,
                        s.success.first().map_or(0,|(x,_)|x),s.success.last().map_or(0,|(x,_)|x),
                        if n==0 {0.0}else{sum as f64/n as f64},stats::percentiles(&s.success)]));
                }
            } else {
            if !hist {
                let rows = groups.into_iter().map(|((t, id), s)| (t, id, ChartStats::from(&s)));
                return self.scalar_chart(rows, wire);
            }
            // Sealed reads can run in a fresh worker. Use the same static view
            // as the registry without initializing all input and monitoring schemas.
            columns = Value::Array(crate::schema::REQUEST_VIEW.iter()
                .map(|&(name, _)| Value::from(name)).collect());
            for ((t, id), s) in groups {
                let label = engine
                    .labels
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| vec![Some(id.to_string().into_bytes()), None]);
                rows.push(json!([
                    t,
                    text(&label[0]),
                    text(&label[1]),
                    s.count,
                    s.errors,
                    s.successful,
                    s.sum,
                    s.n,
                    s.min,
                    s.max,
                    if hist { s.all.to_json() } else { Value::Null },
                    if hist { s.success.to_json() } else { Value::Null }
                ]));
            }
            }
        } else {
            let p=projection(v,table)?;
            let plain=table!="requests_raw" && v["latest"]!=true && v["distinct"]!=true
                && v["filters"].as_object().is_none_or(|f|f.is_empty())
                && !(v["compact_series"]==true && v["sampler_bucket_us"].is_i64());
            if let (true, Some(out)) = (plain, wire) {
                let limit = v["limit"].as_u64().map_or(usize::MAX,|n|usize::try_from(n).unwrap_or(usize::MAX));
                stream_wire(&p, limit, &mut |left,right,consume| engine.scan_projected(table,left,right,&p.physical,consume), start, end, self.stream_coverage(), out);
                return Ok(Value::Null);
            }
            columns=p.columns.clone();
            rows = match table {
                "requests_raw" if v["distinct"] != true => request_rows(engine, v, start, end, &p),
                _ => stream_rows(v,table,start,end,&p,&mut |left,right,consume| engine.scan_projected(table,left,right,&p.physical,consume),Some(&engine.series.rows))?,
            };
        }
        let compact=v["compact_series"]==true && v["sampler_bucket_us"].is_i64();
        let mut result=if compact {
            let fields=columns.as_array().unwrap().len();
            json!({"encoding":"series-columns-v1","columns":columns,"data":(0..fields).map(|i|rows.iter().map(|r|r[i].clone()).collect::<Vec<_>>()).collect::<Vec<_>>(),"series":engine.labels.iter().map(|(id,r)|(id.to_string(),json!([text(&r[0]),text(&r[1])]))).collect::<serde_json::Map<_,_>>()})
        } else {
            // Transfer the result into the response without serializing every cell again.
            let mut fields = serde_json::Map::new();
            fields.insert("columns".into(), columns);
            fields.insert("rows".into(), Value::Array(rows));
            Value::Object(fields)
        };
        result["coverage"]=self.stream_coverage();
        Ok(result)
    }
}

impl State {
    pub(super) fn verify_full(&self) -> Value {
        let engine = self.engine.as_ref().unwrap();
        let mut result = serde_json::Map::new();
        for name in [
            "requests_raw",
            "requests_error",
            "transactions",
            "virtual_users",
            "runtime_metrics",
        ] {
            let mut fingerprint = Finger::default();
            engine.scan_range(name, 0, i64::MAX, |r| {
                if name == "requests_raw" {
                    let series = &engine.series.rows[i32v(r[1].as_ref().unwrap()) as usize];
                    let full = vec![
                        r[0].clone(),
                        series[6].clone(),
                        series[4].clone(),
                        series[1].clone(),
                        series[0].clone(),
                        series[2].clone(),
                        r[2].clone(),
                        r[3].clone(),
                        series[3].clone(),
                        r[4].clone(),
                        r[5].clone(),
                        r[6].clone(),
                    ];
                    fingerprint.add(&full);
                } else {
                    fingerprint.add(&r);
                }
            });
            result.insert(name.into(), fingerprint.value());
        }
        Value::Object(result)
    }
}

/// Column choice for a stream query; computed under the run lock.
pub(super) struct Projection { c: Vec<(String,String)>, selected: Vec<usize>, needed: Vec<usize>, pub(super) physical: Vec<usize>, columns: Value }
pub(super) fn projection(v:&Value,table:&str)->Result<Projection> {
    let c = crate::schema::builtins().get(table)
        .filter(|s| matches!(s.kind, crate::schema::Kind::RunInput | crate::schema::Kind::RunTelemetry))
        .ok_or("400 unsupported stream")?.layout();
            let selected:Vec<usize>=if let Some(names)=v["columns"].as_array() {
                if names.is_empty() || names.len()>c.len() {return Err("400 projection".into());}
                let mut selected=vec![];
                for name in names {
                    let i=c.iter().position(|(n,_)|Some(n.as_str())==name.as_str()).ok_or("400 projection column")?;
                    if selected.contains(&i){return Err("400 duplicate projection".into());}selected.push(i);
                }
                selected
            } else {(0..c.len()).collect()};
            let columns = json!(selected.iter().map(|&i|&c[i].0).collect::<Vec<_>>());
            let limit = v["limit"].as_u64().map_or(usize::MAX,|n|usize::try_from(n).unwrap_or(usize::MAX));
            let latest=v["latest"]==true;
            if latest && (table!="requests_error" || limit==0 || v["distinct"]==true) {return Err("400 latest error query".into());}
            let mut needed=selected.clone();
            if latest {for i in [0,15] {if !needed.contains(&i) {needed.push(i);}}}
            if let Some(filters)=v["filters"].as_object() {
                for name in filters.keys() {if let Some(i)=c.iter().position(|(n,_)|n==name) {if !needed.contains(&i) {needed.push(i);}}}
            }
            let mut physical=if table=="requests_raw" {
                let mut p=vec![0,1];
                for &i in &needed {if let Some(j)=match i {6=>Some(2),7=>Some(3),9=>Some(4),10=>Some(5),11=>Some(6),_=>None} {p.push(j);}}
                p
            } else {let mut p=needed.clone();p.push(0);p};
            if latest && v["error_types"].is_array() {physical.extend([6,11]);}
            physical.sort_unstable();physical.dedup();
            Ok(Projection{c,selected,needed,physical,columns})
}
/// Read request samples directly from numeric columns. Series predicates are
/// constant for each dictionary entry, including null transaction names.
fn request_rows(engine: &storage::live::LiveFiles, v: &Value, start: i64, end: i64, p: &Projection) -> Vec<Value> {
    let names = &v["filters"]["sampler_name"];
    let sampler = names.as_str().or_else(|| match names.as_array()?.as_slice() {
        [one] => one.as_str(),
        _ => None,
    });
    let series = &engine.series.rows;
    let ids = sampler.filter(|_| series.len() <= 4096).map(|name| {
        series.iter().enumerate().filter_map(|(id, row)|
            (row[0].as_deref() == Some(name.as_bytes())).then_some(id as u32)
        ).collect::<Vec<_>>()
    });
    project_requests(series, v, p, |consume| {
        engine.scan_numeric_blocks_while("requests_raw", start, end, &p.physical, ids.as_deref(), consume)
    })
}

fn project_requests(
    dictionary: &storage::live::SeriesRows, v: &Value, p: &Projection,
    scan: impl FnOnce(&mut dyn FnMut(&[Option<i64>]) -> bool),
) -> Vec<Value> {
    enum Field { Series(usize), Number(usize) }
    let field = |i: usize| match i {
        1..=5 => Field::Series([6, 4, 1, 0, 2][i - 1]),
        8 => Field::Series(3),
        _ => {
            let col = match i { 0 => 0, 6 | 7 => i - 4, 9..=11 => i - 5, _ => unreachable!() };
            Field::Number(p.physical.binary_search(&col).unwrap())
        }
    };
    let mut series_filters = Vec::new();
    let mut sample_filters = Vec::new();
    for (name, wanted) in v["filters"].as_object().into_iter().flatten() {
        let Some(i) = p.c.iter().position(|(n, _)| n == name) else { return Vec::new() };
        match field(i) {
            Field::Series(j) => series_filters.push((i, j, wanted)),
            Field::Number(j) => sample_filters.push((j, wanted)),
        }
    }
    let matches = |wanted: &Value, actual: Value| {
        wanted.as_array().map_or_else(|| *wanted == actual, |options| options.contains(&actual))
    };
    let columns: Vec<_> = p.selected.iter().map(|&i| (i, field(i))).collect();
    let limit = v["limit"].as_u64().and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX);
    let mut rows = Vec::new();
    // Bound per-query scratch even for runs with millions of distinct series.
    let mut allowed = vec![None; if series_filters.is_empty() { 0 } else { dictionary.len().min(4096) }];
    // Stop scanning once the limit is reached: later rows are never returned.
    scan(&mut |values| {
        if rows.len() >= limit { return false; }
        let id = values[1].unwrap() as usize;
        let series = &dictionary[id];
        if !series_filters.is_empty() {
            let check = || series_filters.iter().all(|&(i, j, wanted)| {
                matches(wanted, cell(&series[j], &p.c[i].1))
            });
            let accept = match allowed.get_mut(id) {
                Some(entry) => *entry.get_or_insert_with(check),
                None => check(),
            };
            if !accept { return true; }
        }
        if !sample_filters.iter().all(|&(j, wanted)| matches(wanted, Value::from(values[j]))) { return true; }
        rows.push(Value::Array(columns.iter().map(|(i, column)| match *column {
            Field::Series(j) => cell(&series[j], &p.c[*i].1),
            Field::Number(j) => Value::from(values[j]),
        }).collect()));
        rows.len() < limit
    });
    // Limit in scan order, then sort stably, as in stream_rows.
    if let Some(time) = p.selected.iter().position(|&i| i == 0) {
        rows.sort_by_key(|row| row[time].as_i64().unwrap());
    }
    rows
}

type Scanner<'a>=dyn FnMut(i64,i64,&mut dyn FnMut(Row))+'a;
/// Filters, limits and orders stream rows from any scanner: the engine under the
/// lock, or a `ScanPlan` after it is released.
pub(super) fn stream_rows(v:&Value,table:&str,start:i64,end:i64,p:&Projection,scanner:&mut Scanner,series:Option<&storage::live::SeriesRows>)->Result<Vec<Value>> {
            let c=&p.c;let selected=&p.selected;let needed=&p.needed;
            let limit = v["limit"].as_u64().map_or(usize::MAX,|n|usize::try_from(n).unwrap_or(usize::MAX));
            let latest=v["latest"]==true;
            let mut rows=vec![];
            let mut newest=BTreeMap::<(std::cmp::Reverse<(i64,bool,Vec<u8>)>,u64),Value>::new();let mut ordinal=0u64;let matched=std::cell::Cell::new(0usize);

            let mut distinct=std::collections::HashSet::new();
            // Each selected value can move into the result row once.
            let unique={let mut s=selected.clone();s.sort_unstable();s.dedup();s.len()==selected.len()};
            let mut consume = |mut r: Row| {
                let mut values=vec![Value::Null;c.len()];
                for &i in needed {values[i]=if latest {cell(&r[i],&c[i].1)} else {owned_cell(r[i].take(),&c[i].1)};}
                if let Some(filters)=v["filters"].as_object() {
                    if filters.iter().any(|(name,wanted)| {
                        c.iter().position(|(n,_)|n==name).is_none_or(|i| {
                            let actual=if latest && name=="location" && values[i].as_str().is_none_or(str::is_empty) {json!("Unknown")} else {values[i].clone()};
                            if let Some(options)=wanted.as_array() {!options.contains(&actual)} else {wanted!=&actual}
                        })
                    }) {return;}
                }
                if latest {
                    if let Some(types)=v["error_types"].as_array() {
                        let code=text(&r[6]).unwrap_or_default();let msg=text(&r[11]).unwrap_or_default();
                        let joined=format!("{} - {}",code.trim(),msg.trim());let name=joined.trim_matches([' ','-']);
                        let name=if name.is_empty(){"Unknown error"}else{name};
                        if !types.is_empty() && !types.contains(&json!(name)) {return;}
                    }
                }
                let result=Value::Array(if unique {selected.iter().map(|&i|std::mem::take(&mut values[i])).collect()}
                    else {selected.iter().map(|&i|values[i].clone()).collect()});
                if latest {
                    newest.insert((std::cmp::Reverse((int64(&r[0]),r[15].is_none(),r[15].clone().unwrap_or_default())),ordinal),result);ordinal+=1;matched.set(matched.get()+1);
                    if newest.len()>limit {newest.pop_last();}return;
                }
                if v["distinct"]==true {
                    let key=serde_json::to_string(&result).unwrap();
                    if distinct.contains(&key) {return;}
                    if rows.len()>=limit {return;}
                    distinct.insert(key);
                }
                if rows.len() >= limit {  return; }
                rows.push(result);
            };
            let mut scan = |left,right| scanner(left, right, &mut |mut r: Row| {
                r.resize(if table=="requests_raw" {7} else {c.len()},None);
                if table == "requests_raw" {
                    let series=&series.expect("requests_raw needs the series dictionary")[i32v(r[1].as_ref().unwrap()) as usize];
                    consume(vec![r[0].clone(),series[6].clone(),series[4].clone(),series[1].clone(),series[0].clone(),series[2].clone(),r[2].clone(),r[3].clone(),series[3].clone(),r[4].clone(),r[5].clone(),r[6].clone()]);
                } else {consume(r);}
            });
            if latest {
                // Search newest time windows first. Once a window supplies the
                // limit, older windows cannot change the answer. No full-run sort.
                let mut right=end;let mut span=1_000_000i64;
                while right>start {
                    let left=right.saturating_sub(span).max(start);scan(left,right);
                    if matched.get()>=limit {break;}
                    right=left;span=span.saturating_mul(2);
                }
                drop(scan);drop(consume);
                rows=newest.into_values().collect();
            } else {scan(start,end);}
            if !latest {if let Some(time_index)=selected.iter().position(|&i|c[i].0=="time") {rows.sort_by_key(|r| r[time_index].as_i64().unwrap());}}
            Ok(rows)
}

/// JSON for `cell(value, kind)`, written without building the Value.
fn write_cell(out: &mut Vec<u8>, value: &Option<Vec<u8>>, kind: &str) {
    let Some(v) = value else { out.extend_from_slice(b"null"); return; };
    match kind {
        "integer" => serde_json::to_writer(&mut *out, &i32v(v)),
        "bigint" | "timestamp with time zone" => serde_json::to_writer(&mut *out, &i64v(v)),
        "boolean" => { out.extend_from_slice(if v[0] != 0 { b"true" } else { b"false" }); Ok(()) }
        // serde_json writes non-finite floats as null, like their Value.
        "double precision" => serde_json::to_writer(&mut *out, &f64::from_be_bytes(v.as_slice().try_into().unwrap())),
        "uuid" | "bytea" => serde_json::to_writer(&mut *out, &cell(value, kind)),
        _ => serde_json::to_writer(&mut *out, std::str::from_utf8(v).unwrap()),
    }.unwrap();
}

/// `stream_rows` without filters, `latest` or `distinct`, serialized into
/// the response as `{"columns","coverage","rows"}`: the first `limit` rows in
/// scan order, then stably ordered by time when time is selected.
fn stream_wire(p: &Projection, limit: usize, scanner: &mut Scanner, start: i64, end: i64, coverage: Value, out: &mut Vec<u8>) {
    let time = p.selected.iter().position(|&i| p.c[i].0 == "time");
    let mut body = Vec::new();
    let mut rows: Vec<(i64, usize, usize)> = Vec::new();
    scanner(start, end, &mut |r: Row| {
        if rows.len() >= limit { return; }
        let at = body.len();
        body.push(b'[');
        for (n, &i) in p.selected.iter().enumerate() {
            if n > 0 { body.push(b','); }
            write_cell(&mut body, r.get(i).unwrap_or(&None), &p.c[i].1);
        }
        body.push(b']');
        let key = time.map_or(0, |n| i64v(r[p.selected[n]].as_ref().unwrap()));
        rows.push((key, at, body.len()));
    });
    if time.is_some() { rows.sort_by_key(|r| r.0); }
    out.extend_from_slice(br#"{"columns":"#);
    serde_json::to_writer(&mut *out, &p.columns).unwrap();
    out.extend_from_slice(br#","coverage":"#);
    serde_json::to_writer(&mut *out, &coverage).unwrap();
    out.extend_from_slice(br#","rows":["#);
    out.reserve(body.len() + rows.len());
    for (n, &(_, a, b)) in rows.iter().enumerate() {
        if n > 0 { out.push(b','); }
        out.extend_from_slice(&body[a..b]);
    }
    out.extend_from_slice(b"]}");
}

// Raw metrics use sample-weighted sums, not an average of sampler means.
fn raw_metrics(s:&State,q:&Value,start:i64,end:i64)->Result<Value> {
    let width=q["metrics_bucket_us"].as_i64().filter(|w|*w>0).ok_or("400 metrics_bucket_us")?;
    let engine=s.engine.as_ref().ok_or("409 shared engine required")?;
    let first=start.div_euclid(width);let count=(end-1).div_euclid(width)-first+1;
    let allowed:Vec<bool>=engine.series.rows.iter().map(|series| {
        q["filters"].as_object().is_none_or(|filters|filters.iter().all(|(name,wanted)| {
            let actual=match name.as_str() {
                "sampler_name"=>json!(text(&series[0])),"transaction_name"=>json!(text(&series[1])),
                "location"=>json!(text(&series[4]).filter(|x|!x.is_empty()).unwrap_or_else(||"Unknown".into())),_=>Value::Null};
            wanted.as_array().map_or(*wanted==actual,|values|values.contains(&actual))
        }))
    }).collect();
    let mut buckets=vec![[0i64;5];count as usize];
    let filtered=q["filters"].as_object().is_some_and(|f|!f.is_empty());
    let selected:&[usize]=if filtered {&[0,1,4,6]}else{&[0,4,6]};
    let ids = (filtered && allowed.len() <= 4096).then(|| allowed.iter().enumerate()
        .filter_map(|(id, yes)| yes.then_some(id as u32)).collect::<Vec<_>>());
    let _span = crate::engine::profile::span("raw_metrics");
    let add = |buckets:&mut Vec<[i64;5]>, values:&[Option<i64>]| {
        if filtered && !allowed[values[1].unwrap() as usize] {return;}
        let b=&mut buckets[(values[0].unwrap().div_euclid(width)-first) as usize];b[0]+=1;
        if let Some(x)=values[values.len()-1] {b[1]+=x;b[2]+=1;}
        if let Some(x)=values[values.len()-2].filter(|&n|n>=0) {b[3]+=x;b[4]+=1;}
    };
    if !(s.sealed && count<=16384 && engine.parallel_requests(start..end,selected,ids.as_deref(),8,
        || vec![[0i64;5];count as usize],add,|part|{
            for (dst,src) in buckets.iter_mut().zip(part) {
                for (value, n) in dst.iter_mut().zip(src) {*value+=n;}
            }
        })) {
        engine.scan_numeric_blocks("requests_raw",start,end,selected,ids.as_deref(),|r|add(&mut buckets,r));
    }
    let rows:Vec<_>=buckets.into_iter().enumerate().filter(|(_,b)|b[0]>0).map(|(i,b)| {
        let mut rt=indexed::DecimalMean::default();rt.add(b[1],b[2]);
        let mut tcp=indexed::DecimalMean::default();tcp.add(b[3],b[4]);
        json!([(first+i as i64)*width,b[0],rt.decimal(),tcp.decimal()])
    }).collect();
    Ok(json!({"columns":["time","count","response_mean","connect_mean"],"rows":rows,"coverage":{"frontier_us":s.frontier*1_000_000,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown,"sources":s.sources.iter().map(|source|json!({"watermark_us":source.watermark,"finished":source.finished})).collect::<Vec<_>>()}}))
}

#[test]
fn numeric_requests_match_projected_rows_across_checkpoints() {
    let dir = std::env::temp_dir().join(format!("bt-request-projection-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut store = storage::live::LiveFiles::new(&dir, 1, 1024 * 1024);
    let insert = |store: &mut storage::live::LiveFiles, time, success: bool| {
        let row = vec![
            i64cell(time), Some(b"run".to_vec()), None, None, Some(b"sampler".to_vec()),
            Some(vec![u8::from(success)]), i32cell(10), i32cell(12),
            success.then(|| b"200".to_vec()), i32cell(-1), None, i32cell(42),
        ];
        store.raw_full(0, 0, &row);
    };
    let check = |store: &storage::live::LiveFiles| {
        for query in [
            json!({}),
            json!({"limit":0}),
            json!({"limit":2,"columns":["success","time","response_code"]}),
            json!({"columns":["response_latency","run_id"],"filters":{"response_connect_time":-1,"response_code":[null,"200"]}}),
            json!({"columns":["time","response_time","success","response_code"],
                "filters":{"sampler_name":"sampler","transaction_name":null}}),
            json!({"columns":["request_size"],"filters":{"success":false,"response_size":[11,12]}}),
            json!({"filters":{"unknown":null}}),
        ] {
            let p = projection(&query, "requests_raw").unwrap();
            let expected = stream_rows(&query, "requests_raw", 10, 2_000_000, &p,
                &mut |a,b,f| store.scan_projected("requests_raw",a,b,&p.physical,f),
                Some(&store.series.rows)).unwrap();
            assert_eq!(request_rows(store,&query,10,2_000_000,&p), expected, "{query}");
        }
    };
    insert(&mut store, 20, true);
    insert(&mut store, 10, false);
    insert(&mut store, 10, true);
    insert(&mut store, 9, true);
    check(&store);
    store.checkpoint(json!({}));
    insert(&mut store, 1_000_020, false);
    insert(&mut store, 2_000_000, true);
    check(&store);
    store.checkpoint(json!({}));
    check(&store);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn deferred_scatter_pins_chunks_series_and_coverage_across_publication() {
    let dir = std::env::temp_dir().join(format!("bt-scatter-cut-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(&dir, json!({
        "epochs":[1], "run_id":"scatter", "origin_us":0, "block_seconds":10
    })).unwrap();
    s.checkpoint().unwrap();
    s.enable_async_checkpoints();
    let insert = |s: &mut State, time: i64, sampler: usize| {
        let row = vec![
            i64cell(time), Some(b"scatter".to_vec()), None, None,
            Some(sampler.to_string().into_bytes()), Some(vec![1]), None, None,
            Some(b"200".to_vec()), None, None, (time % 3 != 0).then(|| 42i32.to_be_bytes().to_vec()),
        ];
        s.engine.as_mut().unwrap().raw_full(0, 0, &row);
    };
    insert(&mut s, 12, 0);
    s.engine.as_mut().unwrap().checkpoint(json!({}));
    for n in 0..4101 { insert(&mut s, n, n as usize % 130); }
    let q = json!({"table":"requests_raw","start_us":10,"end_us":4100,
        "columns":["time","response_time","success","response_code"],
        "filters":{"sampler_name":["0","1","129"],"transaction_name":null}});
    let before = s.read(&q).unwrap();
    assert!(before["rows"].as_array().unwrap().len() > 90);
    let read = s.read_deferred(&q).unwrap().unwrap();
    insert(&mut s, 100, 0);
    insert(&mut s, 42, 131);
    s.frontier += 1;
    let engine = s.engine.as_mut().unwrap();
    assert!(engine.begin_checkpoint(json!({})));
    let pending = s.read_deferred(&q).unwrap().unwrap();
    let after = s.read(&q).unwrap();
    assert_ne!(before["rows"], after["rows"]);
    s.engine.as_mut().unwrap().finish_checkpoint(true);
    assert_eq!(read().unwrap(), before);
    assert_eq!(pending().unwrap(), after);
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn transaction_scatter_preserves_filter_limit_and_snapshot_order() {
    let dir = std::env::temp_dir().join(format!("bt-tx-cut-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(&dir, json!({
        "epochs":[1], "run_id":"scatter", "origin_us":0, "block_seconds":10
    })).unwrap();
    s.checkpoint().unwrap();
    s.enable_async_checkpoints();
    let add = |s: &mut State, times: &[i64]| {
        let rows = times.iter().map(|&time| vec![
            i64cell(time), Some(b"scatter".to_vec()), None,
            Some(if time == 40 { b"other".to_vec() } else { b"call".to_vec() }),
            Some(vec![1]), None, None, i32cell(time as i32),
        ]).collect();
        let columns = crate::schema::builtins().get("transactions").unwrap().layout();
        s.engine.as_mut().unwrap().auxiliary("transactions", rows, columns);
    };
    add(&mut s, &[1, 21, 100]);
    s.engine.as_mut().unwrap().checkpoint(json!({}));
    add(&mut s, &[40, 35, 18, 12, 14]);
    let query = json!({"table":"transactions","start_us":10,"end_us":100,"limit":3,
        "columns":["time","response_time","success"],"filters":{"transaction_name":"call"}});
    let before = s.read(&query).unwrap();
    assert_eq!(before["rows"], json!([[18,18,true],[21,21,true],[35,35,true]]));
    let read = s.read_deferred(&query).unwrap().unwrap();
    s.engine.as_mut().unwrap().begin_checkpoint(json!({}));
    add(&mut s, &[15, 16]);
    let pending = s.read_deferred(&query).unwrap().unwrap();
    let expected = s.read(&query).unwrap();
    s.engine.as_mut().unwrap().finish_checkpoint(true);
    assert_eq!(read().unwrap(), before);
    assert_eq!(pending().unwrap(), expected);
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}
