//! Typed internal data adapter; the application retains its browser API contract.
#[cfg(feature = "run-sql")]
mod sql;
use crate::engine::selection::label_matches;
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
        // The row already owns the copied bytes. Move the validated string
        // into the response instead of copying it again through json!().
        _ => Value::String(String::from_utf8(v.clone()).unwrap()),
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
        if let Some((stream,cols))=metric_charts::spec(table) {
            let q = v.clone();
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
                let q = v.clone();
                let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
                if let Some((left,right))=error_groups::span(&self.config,&q,start,end) {
                    let cols=error_groups::columns(&q);
                    let raw:Vec<_>=[(start,left),(right,end)].into_iter().filter(|(a,b)|a<b).map(|(a,b)|engine.plan_projected("requests_error",a,b,cols)).collect();
                    let aggregated=engine.plan_projected(error_groups::STREAM,left,right,&[0,1,2,3,4,5]);
                    return Ok(Some(Box::new(move || error_groups::from_scan_with(&q,&mut |a,b,c|for p in &raw {p.scan(a,b,&mut *c);},
                        Some(&mut |c:&mut dyn FnMut(Row)|aggregated.scan(left,right,c)),coverage))));
                }
                let plan=engine.plan_projected("requests_error",start,end,error_groups::columns(&q));
                Ok(Some(Box::new(move || error_groups::from_scan(&q,&mut |a,b,c|plan.scan(a,b,c),coverage))))
            }
            "transaction_live" => {
                let q = v.clone();
                let origin=transaction_summary::bucket_origin(v)?;
                let indexed=self.transaction_index.as_ref().filter(|_|v["bucket_us"].as_i64().is_some_and(|w|transaction_summary::index_aligned(w,origin)));
                let left=((start+999_999)/1_000_000*1_000_000).min(end);let right=(end/1_000_000*1_000_000).max(left);
                let index=indexed.map(|i|i.snapshot(left,right));
                let ranges=if indexed.is_some() {vec![(start,left),(right,end)]}else{vec![(start,end)]};
                let plans:Vec<_>=ranges.into_iter().filter(|(a,b)|a<b).map(|(a,b)|engine.plan_projected("transactions",a,b,&transaction_summary::LIVE_COLUMNS)).collect();
                let coverage = json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
                Ok(Some(Box::new(move || transaction_summary::live_with(&q, &mut |l, r, c| {for plan in &plans {plan.scan(l,r,&mut *c);}}, coverage,index))))
            }
            "requests_error" if !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) => {
                let q = v.clone();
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
    fn stream_coverage(&self) -> Value {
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
        if let Some(out) = wire {
            // Serialize the iterator once, without a Value tree per cell.
            use serde::Serializer;
            out.extend_from_slice(br#"{"columns":"#);
            serde_json::to_writer(&mut *out, &columns).unwrap();
            out.extend_from_slice(br#","coverage":"#);
            serde_json::to_writer(&mut *out, &coverage).unwrap();
            out.extend_from_slice(br#","rows":"#);
            serde_json::Serializer::new(&mut *out).collect_seq(rows).unwrap();
            out.push(b'}');
            return Ok(Value::Null);
        }
        let mut result = json!({"columns": columns, "rows": null});
        // Embedded callers need a Value tree. Build the fixed-width arrays
        // directly, retaining the same column order and nulls as the wire tuple.
        result["rows"] = Value::Array(rows.map(|(t, name, parent, count, errors, ok, sum, n, min, max, (), ())| {
            Value::Array(vec![
                t.into(), name.map(|v| v.into_owned()).into(), parent.into(),
                count.into(), errors.into(), ok.into(),
                Value::Array(sum.into_iter().map(Value::from).collect()),
                Value::Array(n.into_iter().map(Value::from).collect()),
                min.into(), max.into(), Value::Null, Value::Null,
            ])
        }).collect());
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
        if let Some(answer)=sealed_summary::answer(self,v)? {return Ok(answer);}
        if table=="sampler_response" {return sampler_response::query(self,v);}
        if table=="error_groups" {return error_groups::query(self,v);}
        if table=="request_analysis" {return request_analysis::plan(self,v)?();}
        if table=="transaction_analysis" {return transaction_analysis::plan(self,v)?();}
        if table=="window_statistics" {return window_statistics::query(self,v);}
        if table=="transaction_live" {return transaction_summary::live(self,v);}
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

                // Repeated sampler IDs usually share a time bucket. Keep
                // only scalar partials here, never a histogram per lane.
                let mut partials = crate::engine::aggregate::GroupBuffer::<_, ChartStats, 64>::new();
                let mut flush = |key, partial: ChartStats| {
                    groups.entry(key).or_default().merge_scalar(&partial.stats());
                };
                scan_reduced(engine, v, start, end, projected, |values| {
                    let mut r=[None;7];for (&i,&value) in projected.iter().zip(values) {r[i]=value;}
                    let series=&engine.series.rows[r[1].unwrap() as usize];
                    let id=series_labels[r[1].unwrap() as usize].unwrap();
                    let t=r[0].unwrap();let t=if width==0 {t} else {t.div_euclid(width)*width};
                    // Unavailable connect times in old immutable bundles remain
                    // unchanged on disk; exclude their sentinel from all reductions.
                    if r[4].is_some_and(|x|x<0) {r[4]=None;}
                    let s = partials.get(id as usize, key(t, id), |old| {
                        if let Some((key, part)) = old {
                            flush(key, part);
                        }
                        ChartStats::default()
                    });
                    let success=series[2].as_ref().map(|b|b[0]!=0);
                    s.count+=1;s.errors+=(success==Some(false)) as i64;s.successful+=(success==Some(true)) as i64;
                    for (i,j) in [6,5,4,3,2].iter().enumerate() {
                        if let Some(x)=&r[*j] {s.sum[i]+=*x;s.n[i]+=1;}
                    }
                });
                partials.finish(flush);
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
                    groups.entry(k).or_default().merge_scalar(&Stats {
                        count: r[2].unwrap(), errors: r[3].unwrap(), successful: r[4].unwrap(),
                        sum: std::array::from_fn(|i| r[5 + 2*i].unwrap()),
                        n: std::array::from_fn(|i| r[6 + 2*i].unwrap()),
                        min: r[15].map(|x| i32::try_from(x).unwrap()),
                        max: r[16].map(|x| i32::try_from(x).unwrap()),
                        ..Default::default()
                    });
                });
            }
            if hist {
                for stream in ["histograms_1s", storage::live::SUCCESS_HISTOGRAMS] {
                engine.scan_range(stream, start, end, |r| {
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
                    let summary = crate::engine::aggregate::Summary::histogram(s.success.iter());
                    // Final statistics historically report zeros for no successful timings.
                    let avg = crate::engine::aggregate::average(summary.sum as f64, summary.count).unwrap_or(0.0);
                    rows.push(json!([text(&label[0]), text(&label[1]), s.count, s.errors,
                        summary.min, summary.max, avg, stats::percentiles_with_count(&s.success, summary.count)]));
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
            if table == "requests_raw" && v["distinct"] != true
                && !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64())
                && let Some(out) = wire
            {
                request_wire(engine, v, start, end, &p, self.stream_coverage(), out);
                return Ok(Value::Null);
            }
            columns=p.columns.clone();
            rows = match table {
                "requests_raw" => request_rows(engine, v, start, end, &p),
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
pub(super) struct Projection { c: Vec<(String,String)>, selected: Vec<usize>, pub(super) physical: Vec<usize>, columns: Value }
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
            // Resolve output and hidden filter dependencies together.
            let predicates = v["filters"].as_object().into_iter()
                .flat_map(|filters| filters.keys())
                .filter_map(|name| c.iter().position(|(n, _)| n == name));
            let physical = if table == "requests_raw" {
                use crate::engine::scan::{Input, Projection as Physical};
                let number = |i| match request_field(i) {
                    Field::Number(column) => Some(column),
                    Field::Series(_) => None,
                };
                let hidden = predicates.filter_map(number).map(Input::Key);
                let output = selected.iter().copied().filter_map(number).map(Input::Observation);
                // All raw requests require the series dictionary key.
                Physical::compile([Input::Key(1)].into_iter().chain(hidden).chain(output))
                    .all().ordered()
            } else {
                // Other streams can have wider schemas than the dataset mask.
                let mut cols = selected.clone();
                cols.push(0);
                cols.extend(predicates);
                if latest {
                    cols.push(15);
                    if v["error_types"].is_array() { cols.extend([6, 11]); }
                }
                cols.sort_unstable();
                cols.dedup();
                cols
            };
            Ok(Projection{c,selected,physical,columns})
}
enum Field { Series(usize), Number(usize) }

fn request_field(i: usize) -> Field {
    match i {
        1..=5 => Field::Series([6, 4, 1, 0, 2][i - 1]),
        8 => Field::Series(3),
        0 => Field::Number(0),
        6 | 7 => Field::Number(i - 4),
        9..=11 => Field::Number(i - 5),
        _ => unreachable!(),
    }
}

/// Keep filtering and the scan-order limit identical for the embedded and
/// HTTP paths. A series predicate has the same answer for every sample.
fn scan_requests(
    engine: &storage::live::LiveFiles, v: &Value, start: i64, end: i64, p: &Projection,
    mut take: impl FnMut(&[Option<i64>], &[(usize, Field)]) -> bool,
) {
    let field = |i| match request_field(i) {
        Field::Number(col) => Field::Number(p.physical.binary_search(&col).unwrap()),
        series => series,
    };
    let mut series_filters = Vec::new();
    let mut sample_filters = Vec::new();
    for (name, wanted) in v["filters"].as_object().into_iter().flatten() {
        let Some(i) = p.c.iter().position(|(n, _)| n == name) else { return };
        match field(i) {
            Field::Series(j) => series_filters.push((i, j, wanted)),
            Field::Number(j) => sample_filters.push((j, request_filter::IntegerFilter::new(wanted))),
        }
    }
    let check = |id: usize| {
        let series = &engine.series.rows[id];
        series_filters.iter().all(|&(i, j, wanted)| {
            if p.c[i].1 == "text" {
                let actual = series[j].as_deref().map(|b| std::str::from_utf8(b).unwrap());
                return label_matches(actual, wanted);
            }
            let actual = cell(&series[j], &p.c[i].1);
            wanted.as_array().map_or_else(|| *wanted == actual, |options| options.contains(&actual))
        })
    };
    let limit = v["limit"].as_u64().and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX);
    let mut remaining = limit;
    if limit == 0 { return; }
    use crate::engine::selection::Match;
    // A complete dictionary can rule out the entire run, including pending
    // rows. For larger dictionaries amortize classification only over full
    // scans. Keep narrow windows and LIMIT queries lazy.
    let count = engine.series.rows.len();
    let allowed = crate::engine::selection::Dictionary::new(if series_filters.is_empty() { 0 } else { count.min(4096) });
    let mut filtered = allowed.len() != 0;
    let classify = count <= 256 || (limit == usize::MAX
        && engine.raw_inventory().0.is_some_and(|(lo, hi)| start <= lo && hi < end));
    if filtered && count == allowed.len() && classify
        && series_filters.iter().all(|(_, _, v)| v.as_array().is_none_or(|a| a.len() <= 64))
    {
        let hits = (0..count).map(|id| allowed.matches(id, || check(id)));
        match Match::classify(hits) {
            Match::None => return,
            Match::All => filtered = false,
            Match::Some => {}
        }
    }
    let accept = |id: usize| allowed.matches(id, || check(id));
    let columns: Vec<_> = p.selected.iter().map(|&i| (i, field(i))).collect();
    // Keep block checks conservative for IDs outside the cache.
    let possible = |id: usize| id >= allowed.len() || accept(id);
    let series = filtered.then_some(&possible as &dyn Fn(usize) -> bool);
    engine.scan_numeric_while("requests_raw", start, end, &p.physical, series, |values| {
        if filtered && !accept(values[1].unwrap() as usize) { return true; }
        if !sample_filters.iter().all(|(j, filter)| filter.matches(values[*j])) { return true; }
        if take(values, &columns) { remaining -= 1; }
        remaining != 0
    });
}

fn request_rows(engine: &storage::live::LiveFiles, v: &Value, start: i64, end: i64, p: &Projection) -> Vec<Value> {
    let mut rows = Vec::new();
    let distinct = v["distinct"] == true;
    let mut keys = std::collections::HashSet::new();
    // A series may occur millions of times. For label-only DISTINCT, each
    // series can contribute at most one candidate. Different series can
    // still project to identical labels, so also deduplicate the output.
    let cap = if distinct && p.selected.iter().all(|&i| matches!(request_field(i), Field::Series(_))) {
        engine.series.rows.len().min(4096)
    } else { 0 };
    let mut seen = crate::engine::selection::Picks::new(cap);
    scan_requests(engine, v, start, end, p, |values, columns| {
        let id = values[1].unwrap() as usize;
        if id < cap {
            if seen.get(id).is_some() { return false; }
            seen.push(id, ());
        }
        let series = &engine.series.rows[id];
        let row = Value::Array(columns.iter().map(|(i, column)| match *column {
            Field::Series(j) => cell(&series[j], &p.c[*i].1),
            Field::Number(j) => Value::from(values[j]),
        }).collect());
        if distinct && !keys.insert(serde_json::to_string(&row).unwrap()) { return false; }
        rows.push(row);
        true
    });
    // Limit in scan order, then sort stably, as in stream_rows.
    if let Some(time) = p.selected.iter().position(|&i| i == 0) {
        rows.sort_by_key(|row| row[time].as_i64().unwrap());
    }
    rows
}

// Sort compact numeric records and serialize dictionary cells by reference.
// This avoids cloning the same strings into a JSON tree for every sample.
fn request_wire(
    engine: &storage::live::LiveFiles, v: &Value, start: i64, end: i64,
    p: &Projection, coverage: Value, out: &mut Vec<u8>,
) {
    let mut rows = Vec::new();
    scan_requests(engine, v, start, end, p, |values, _| {
        let mut cells = [None; 5];
        for (&col, &value) in p.physical[2..].iter().zip(&values[2..]) {
            cells[col - 2] = value.map(|x| i32::try_from(x).unwrap());
        }
        rows.push(storage::live::PackedRaw::new(
            values[0].unwrap(), i32::try_from(values[1].unwrap()).unwrap(), cells,
        ));
        true
    });
    if p.selected.contains(&0) {
        rows.sort_by_key(|r| r.time);
    }
    out.extend_from_slice(br#"{"columns":"#);
    serde_json::to_writer(&mut *out, &p.columns).unwrap();
    out.extend_from_slice(br#","coverage":"#);
    serde_json::to_writer(&mut *out, &coverage).unwrap();
    out.extend_from_slice(br#","rows":["#);
    // Series columns often occur together (run, location, transaction,
    // sampler and success). Reuse their already escaped bytes in this reply.
    // The small direct-mapped table stores offsets only, never label copies.
    let span = p.selected.iter().position(|&i| matches!(request_field(i), Field::Series(_)))
        .map(|first| {
            let width = p.selected[first..].iter()
                .take_while(|&&i| matches!(request_field(i), Field::Series(_))).count();
            first..first + width
        }).unwrap_or(0..0);
    let mut previous = [None; 64];
    for (n, row) in rows.iter().enumerate() {
        let series = &engine.series.rows[row.series as usize];
        if n != 0 { out.push(b','); }
        out.push(b'[');
        let slot = &mut previous[row.series as usize % 64];
        let mut start = 0;
        for (k, &i) in p.selected.iter().enumerate() {
            if span.contains(&k) {
                if let Some((id, from, to)) = *slot && id == row.series {
                    if k == span.start {
                        if k != 0 { out.push(b','); }
                        out.extend_from_within(from..to);
                    }
                    continue;
                }
                if k == span.start { start = out.len() + usize::from(k != 0); }
            }
            if k != 0 { out.push(b','); }
            match request_field(i) {
                Field::Number(col) => serde_json::to_writer(&mut *out, &row.value(col)).unwrap(),
                Field::Series(j) => match series[j].as_deref() {
                    None => out.extend_from_slice(b"null"),
                    Some(bytes) if p.c[i].1 == "boolean" => {
                        serde_json::to_writer(&mut *out, &(bytes[0] != 0)).unwrap()
                    }
                    Some(bytes) => serde_json::to_writer(&mut *out, std::str::from_utf8(bytes).unwrap()).unwrap(),
                },
            }
            if k + 1 == span.end {
                *slot = Some((row.series, start, out.len()));
            }
        }
        out.push(b']');
    }
    out.extend_from_slice(b"]}");
}

type Scanner<'a>=dyn FnMut(i64,i64,&mut dyn FnMut(Row))+'a;
/// Filters, limits and orders stream rows from any scanner: the engine under the
/// lock, or a `ScanPlan` after it is released.
pub(super) fn stream_rows(v:&Value,table:&str,start:i64,end:i64,p:&Projection,scanner:&mut Scanner,series:Option<&Vec<Row>>)->Result<Vec<Value>> {
            let c=&p.c;let selected=&p.selected;
            let limit = v["limit"].as_u64().map_or(usize::MAX,|n|usize::try_from(n).unwrap_or(usize::MAX));
            let latest=v["latest"]==true;
            let mut rows=vec![];
            let mut newest=BTreeMap::<(std::cmp::Reverse<(i64,bool,Vec<u8>)>,u64),Value>::new();let mut ordinal=0u64;let matched=std::cell::Cell::new(0usize);

            let mut distinct=std::collections::HashSet::new();
            let mut consume = |r: Row| {
                if !latest && rows.len() >= limit { return; }
                if let Some(filters) = v["filters"].as_object() {
                    for (name, wanted) in filters {
                        let Some(i) = c.iter().position(|(n, _)| n == name) else { return };
                        if c[i].1 == "text" {
                            let mut actual = r[i].as_deref().map(|bytes| std::str::from_utf8(bytes).unwrap());
                            if latest && name == "location" && actual.is_none_or(str::is_empty) {
                                actual = Some("Unknown");
                            }
                            if !label_matches(actual, wanted) { return; }
                        } else {
                            let actual = cell(&r[i], &c[i].1);
                            if !wanted.as_array().map_or_else(|| *wanted == actual, |options| options.contains(&actual)) {
                                return;
                            }
                        }
                    }
                }
                if latest {
                    if let Some(types)=v["error_types"].as_array() {
                        let code=text(&r[6]).unwrap_or_default();let msg=text(&r[11]).unwrap_or_default();
                        let joined=format!("{} - {}",code.trim(),msg.trim());let name=joined.trim_matches([' ','-']);
                        let name=if name.is_empty(){"Unknown error"}else{name};
                        if !types.is_empty() && !types.contains(&json!(name)) {return;}
                    }
                }
                let result=Value::Array(selected.iter().map(|&i| cell(&r[i], &c[i].1)).collect());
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

// Reduced charts use label filters only. Keep the legacy null for unknown
// fields and the display value for missing locations. Never cache across runs.
fn scan_reduced(
    engine: &storage::live::LiveFiles, q: &Value, start: i64, end: i64,
    selected: &[usize], mut emit: impl FnMut(&[Option<i64>]),
) {
    let Some(filters) = q["filters"].as_object().filter(|f| !f.is_empty()) else {
        return engine.scan_numeric("requests_raw", start, end, selected, emit);
    };
    debug_assert_eq!(selected[1], 1);
    let allowed = crate::engine::selection::Dictionary::new(engine.series.rows.len().min(4096));
    let accept = |id: usize| allowed.matches(id, || {
        let series = &engine.series.rows[id];
        let label = |i: usize| series[i].as_deref().map(|b| std::str::from_utf8(b).unwrap());
        filters.iter().all(|(name, wanted)| {
            let actual = match name.as_str() {
                "sampler_name" => label(0),
                "transaction_name" => label(1),
                "location" => Some(label(4).filter(|s| !s.is_empty()).unwrap_or("Unknown")),
                _ => None,
            };
            label_matches(actual, wanted)
        })
    });
    let possible = |id: usize| id >= allowed.len() || accept(id);
    engine.scan_numeric_while("requests_raw", start, end, selected, Some(&possible), |values| {
        if accept(values[1].unwrap() as usize) {
            emit(values);
        }
        true
    });
}

// Raw metrics use sample-weighted sums, not an average of sampler means.
fn raw_metrics(s:&State,q:&Value,start:i64,end:i64)->Result<Value> {
    let width=q["metrics_bucket_us"].as_i64().filter(|w|*w>0).ok_or("400 metrics_bucket_us")?;
    let engine=s.engine.as_ref().ok_or("409 shared engine required")?;
    let first=start.div_euclid(width);let count=(end-1).div_euclid(width)-first+1;
    let mut buckets=vec![[0i64;5];count as usize];
    let filtered=q["filters"].as_object().is_some_and(|f|!f.is_empty());
    let selected:&[usize]=if filtered {&[0,1,4,6]}else{&[0,4,6]};
    scan_reduced(engine, q, start, end, selected, |values| {
        // Both projections end with connect and elapsed. Consume only
        // these samples after series selection, without expanding a row.
        let [time, .., connect, elapsed] = values else { unreachable!() };
        let bucket = &mut buckets[(time.unwrap().div_euclid(width) - first) as usize];
        bucket[0] += 1;
        if let Some(x) = elapsed { bucket[1] += x; bucket[2] += 1; }
        if let Some(x) = connect && *x >= 0 { bucket[3] += x; bucket[4] += 1; }
    });
    let rows:Vec<_>=buckets.into_iter().enumerate().filter(|(_,b)|b[0]>0).map(|(i,b)| {
        let mut rt=indexed::DecimalMean::default();rt.add(b[1],b[2]);
        let mut tcp=indexed::DecimalMean::default();tcp.add(b[3],b[4]);
        json!([(first+i as i64)*width,b[0],rt.decimal(),tcp.decimal()])
    }).collect();
    Ok(json!({"columns":["time","count","response_mean","connect_mean"],"rows":rows,"coverage":{"frontier_us":s.frontier*1_000_000,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown,"sources":s.sources.iter().map(|source|json!({"watermark_us":source.watermark,"finished":source.finished})).collect::<Vec<_>>()}}))
}

#[test]
fn raw_projection_keeps_logical_order_and_hidden_dependencies() {
    let q = json!({"columns": ["response_time","sampler_name","request_size"],
        "filters": {"response_size": 101, "response_time": 11, "success": true}});
    let plan = projection(&q, "requests_raw").unwrap();
    assert_eq!(plan.columns, q["columns"]);
    assert_eq!(plan.physical, [0,1,2,3,6]);
}

#[test]
fn numeric_requests_match_projected_rows_across_checkpoints() {
    let dir = std::env::temp_dir().join(format!("bt-request-projection-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut store = storage::live::LiveFiles::new(&dir, 1, 1024 * 1024);
    let insert = |store: &mut storage::live::LiveFiles, time, success: bool| {
        let row = vec![
            i64cell(time), Some(b"run\"\n\\name".to_vec()), None, None, Some(b"sampler".to_vec()),
            Some(vec![u8::from(success)]), i32cell(10), i32cell(12),
            success.then(|| b"200".to_vec()), i32cell(-1), None, i32cell(42),
        ];
        store.raw_full(0, 0, &row);
    };
    let check = |store: &storage::live::LiveFiles| {
        let reduced = |filters: Value| {
            let mut times = vec![];
            scan_reduced(store, &json!({"filters":filters}), 10, 2_000_000, &[0,1,6], |v| times.push(v[0]));
            times
        };
        let all = reduced(json!({}));
        assert!(!all.is_empty());
        assert_eq!(reduced(json!({"sampler_name":[false,"sampler"],"location":"Unknown",
            "transaction_name":null,"other":[null]})), all);
        assert!(reduced(json!({"location":null})).is_empty());
        assert!(reduced(json!({"transaction_name":""})).is_empty());
        assert!(reduced(json!({"sampler_name":[]})).is_empty());
        for query in [
            json!({}),
            json!({"limit":0}),
            json!({"distinct":true, "columns":["sampler_name","transaction_name"]}),
            json!({"distinct":true, "columns":["success"], "limit":2}),
            json!({"distinct":true, "columns":["time","response_code"],"filters":{"sampler_name":"sampler"}}),
            json!({"distinct":true, "columns":["sampler_name"], "filters":{"response_size":[12,15]}}),
            json!({"columns":["run_id","sampler_name","success","time","response_code"]}),
            json!({"columns":["time","request_size","response_size"]}),
            json!({"columns":["run_id","transaction_name","response_code"]}),
            json!({"limit":2,"columns":["success","time","response_code"]}),
            json!({"columns":["response_latency","run_id"],"filters":{"response_connect_time":-1,"response_code":[null,"200"]}}),
            json!({"columns":["time","response_time","success","response_code"],
                "filters":{"sampler_name":"sampler","transaction_name":null}}),
            json!({"columns":["request_size"],"filters":{"success":false,"response_size":[11,12]}}),
            json!({"filters":{"unknown":null}}),
            json!({"filters":{"sampler_name":"absent"}}),
            json!({"filters":{"response_latency":null}}),
            json!({"filters":{"response_latency":["null",null,1]}}),
            json!({"filters":{"response_size":[12.0,"12",true,{},null]}}),
            json!({"filters":{"response_size":[]}}),
            json!({"filters":{"response_size":[13,11,11,null],"sampler_name":"sampler"}}),
            json!({"filters":{"response_size":[13,12,11,null],"success":false}}),
            json!({"filters":{"response_size":{"gt":10}}}),
            json!({"filters":{"response_size":[15,9,8,7,6,5,4,3,2,1,12,12]}}),
            json!({"filters":{"response_size":vec![12; 1025]}}),
            json!({"filters":{"time":[10,20],"success":[true,false]}}),
        ] {
            let p = projection(&query, "requests_raw").unwrap();
            let expected = stream_rows(&query, "requests_raw", 10, 2_000_000, &p,
                &mut |a,b,f| store.scan_projected("requests_raw",a,b,&p.physical,f),
                Some(&store.series.rows)).unwrap();
            assert_eq!(request_rows(store,&query,10,2_000_000,&p), expected, "{query}");
            if query["distinct"] == true { continue; }
            let mut wire = Vec::new();
            request_wire(store, &query, 10, 2_000_000, &p, json!({"sealed":false}), &mut wire);
            assert_eq!(serde_json::from_slice::<Value>(&wire).unwrap(),
                json!({"columns":p.columns,"coverage":{"sealed":false},"rows":expected}), "{query}");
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
    // A hit outside the bounded cache must survive even if every cached
    // series misses. Exercise the pending and checkpointed representations.
    for i in 0..=4096 {
        let row = vec![
            i64cell(1_000_030), Some(b"run".to_vec()), None, None,
            Some(format!("label-{i}").into_bytes()), Some(vec![1]), i32cell(10),
            i32cell(12), None, None, None, None,
        ];
        store.raw_full(0, 0, &row);
        if i == 299 {
            // Complete dictionaries larger than the short-window threshold
            // can still prove all/none for unbounded full-run scans.
            store.checkpoint(json!({}));
            for (filters, expected) in [
                (json!({"transaction_name":null}), 306),
                (json!({"sampler_name":"missing"}), 0),
                (json!({"sampler_name":["label-290","label-291"]}), 2),
            ] {
                let q = json!({"filters":filters,"columns":["time"]});
                let p = projection(&q, "requests_raw").unwrap();
                assert_eq!(request_rows(&store, &q, 0, 3_000_000, &p).len(), expected);
            }
        }
    }
    let q = json!({"filters":{"sampler_name":"label-4096"},"columns":["time"]});
    let p = projection(&q, "requests_raw").unwrap();
    let last = |s: &storage::live::LiveFiles| {
        assert_eq!(request_rows(s, &q, 0, 2_000_000, &p), vec![json!([1_000_030])]);
        let mut times = vec![];
        scan_reduced(s, &q, 0, 2_000_000, &[0,1,6], |v| times.push(v[0]));
        assert_eq!(times, [Some(1_000_030)]);
    };
    last(&store);
    store.checkpoint(json!({}));
    last(&store);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn embedded_chart_matches_streaming_json() {
    let labels = BTreeMap::from([
        (1, vec![Some(b"request".to_vec()), None]),
        (2, vec![None, Some(b"transaction".to_vec())]),
    ]);
    let stats = ChartStats {
        count: 10, errors: 3, successful: 7,
        sum: [0, -1, 5, 6, i64::MAX], n: [1, 2, 3, 4, 5],
        min: Some(-1), max: None,
    };
    let rows = [(0, 1, stats), (0, 2, stats), (1_000_000, 99, stats)];
    let coverage = json!({"sealed":false});
    let embedded = State::render_chart(&labels, coverage.clone(), rows.into_iter(), None).unwrap();
    let mut bytes = vec![];
    State::render_chart(&labels, coverage, rows.into_iter(), Some(&mut bytes)).unwrap();
    assert_eq!(embedded, serde_json::from_slice::<Value>(&bytes).unwrap());
}
