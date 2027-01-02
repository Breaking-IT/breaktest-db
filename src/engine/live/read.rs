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
pub(super) type DeferredWire = Box<dyn FnOnce(Option<&mut Vec<u8>>) -> Result<Value> + Send>;
fn wrap_deferred(d: Deferred) -> DeferredWire {
    Box::new(move |_| d())
}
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
        Ok(self.read_deferred_wire(v)?.map(|d| -> Deferred { Box::new(move || d(None)) }))
    }
    /// Same as `read_deferred`, but lets the off-lock closure serialize straight
    /// into the HTTP response buffer when `wire` is provided.
    pub(super) fn read_deferred_wire(&self, v: &Value) -> Result<Option<DeferredWire>> {
        // Scalar aggregate charts read their bounded cache under the lock.
        // Neither table has a deferred plan that needs a request copy.
        if matches!(v["table"].as_str(), Some("requests_aggregated_1s" | "requests_reduced")) {
            return Ok(None);
        }
        if matches!(v["table"].as_str(),Some("tags"|"transactions_by_tag"|"requests_by_tag"|"request_metadata")) {
            return tags::plan(self,v).map(Some);
        }
        let (Some(engine), Some(start), Some(end), Some(table)) =
            (self.engine.as_ref(), v["start_us"].as_i64(), v["end_us"].as_i64(), v["table"].as_str()) else {return Ok(None)};
        if history_metrics::supports(table) {
            return history_metrics::plan(engine, v).map(|d| Some(wrap_deferred(d)));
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
                return Ok(Some(Box::new(move |_| metric_charts::reduce_with(&q,&mut |a,b,c|for p in &raw {p.scan(a,b,&mut *c);},
                    Some(&mut |c:&mut dyn FnMut(Row)|aggregated.scan(left,right,c)),coverage))));
            }
            let plan=engine.plan_projected(stream,start,end,cols);
            return Ok(Some(Box::new(move |_| metric_charts::reduce(&q,&mut |a,b,c|plan.scan(a,b,c),coverage))));
        }
        if table=="virtual_users_totals" {
            let width=v["bucket_us"].as_i64().filter(|w|*w>0).ok_or("400 bucket_us")?;
            let plan=engine.plan_projected("virtual_users",start,end,&[0,3,4]);
            let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
            return Ok(Some(Box::new(move |_| Ok(virtual_user_totals(width,&mut |c|plan.scan(start,end,c),coverage)))));
        }
        match table {
            "request_analysis" => request_analysis::plan(self, v).map(|d| Some(wrap_deferred(d))),
            "transaction_analysis" => transaction_analysis::plan(self, v).map(|d| Some(wrap_deferred(d))),
            "requests_raw" if v["distinct"] != true
                && !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) => {
                let p = projection(v, table)?;
                let mut plan = engine.plan_projected(table, start, end, &p.physical);
                let series = engine.series.rows.clone();
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move |wire| {
                    if let Some(name) = q["filters"]["sampler_name"].as_str() {
                        plan.restrict_sampler(&series, name);
                    }
                    project_requests_into(&series, &q, &p, coverage, wire, |bounded, consume| {
                        plan.scan_numeric_while(bounded, consume)
                    })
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
                Ok(Some(Box::new(move |_| {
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
                let width = v["bucket_us"].as_i64().filter(|x|*x>0).ok_or("400 error bucket")?;
                let coverage=json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
                if let Some((left,right))=error_groups::span(self,&q,start,end) {
                    let cols=error_groups::columns(&q);
                    let raw:Vec<_>=[(start,left),(right,end)].into_iter().filter(|(a,b)|a<b).map(|(a,b)|(a,b,engine.plan_projected("requests_error",a,b,cols))).collect();
                    let aggregated=engine.plan_projected(error_groups::STREAM,left,right,error_groups::aggregated_columns(&q));
                    return Ok(Some(Box::new(move |wire| {
                        let mut acc = codec::ErrorGroupAcc::default();
                        for (a, b, p) in &raw {
                            p.reduce_error_groups(*a, *b, width, false, &mut acc);
                        }
                        aggregated.reduce_error_groups(left, right, width, true, &mut acc);
                        error_groups::finish_acc(&q, acc, coverage, wire)
                    })));
                }
                let plan=engine.plan_projected("requests_error",start,end,error_groups::columns(&q));
                Ok(Some(Box::new(move |wire| {
                    let mut acc = codec::ErrorGroupAcc::default();
                    plan.reduce_error_groups(start, end, width, false, &mut acc);
                    error_groups::finish_acc(&q, acc, coverage, wire)
                })))
            }
            "transaction_live" => {
                if let Some(plan)=transaction_summary::minute_plan(self,v)? {return Ok(Some(wrap_deferred(plan)));}
                let origin=transaction_summary::bucket_origin(v)?;
                let indexed=self.transaction_index.get().filter(|_|v["bucket_us"].as_i64().is_some_and(|w|transaction_summary::index_aligned(w,origin)));
                let (left, right) = transaction_summary::whole_seconds(start, end);
                let index=indexed.map(|i|i.snapshot(left,right));
                let ranges=if indexed.is_some() {vec![(start,left),(right,end)]}else{vec![(start,end)]};
                let plans:Vec<_>=ranges.into_iter().filter(|(a,b)|a<b).map(|(a,b)|engine.plan_projected("transactions",a,b,&transaction_summary::LIVE_COLUMNS)).collect();
                let coverage = json!({"frontier_us":self.frontier*1_000_000,"sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
                Ok(Some(Box::new(move |_| transaction_summary::live_with(&q, &mut |l, r, c| {for plan in &plans {plan.scan(l,r,&mut *c);}}, coverage,index))))
            }
            "transactions" if v["columns"] == json!(["time","response_time","success"])
                && v["distinct"] != true && v["compact_series"] != true
                && v["filters"].as_object().is_some_and(|f| f.len() == 1 && f.get("transaction_name").is_some_and(Value::is_string))
                && v["limit"].is_u64() => {
                let p = projection(v, table)?;
                let plan = engine.plan_transaction_scatter(start, end, &p.physical,
                    v["filters"]["transaction_name"].as_str().unwrap(), v["limit"].as_u64().unwrap());
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move |_| {
                    let plan = plan();
                    let rows = stream_rows(&q, "transactions", start, end, &p,
                        &mut |l, r, c| plan.scan(l, r, c), None)?;
                    Ok(json!({"columns":p.columns,"rows":rows,"coverage":coverage}))
                })))
            }
            "requests_error" if !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) => {
                let p = projection(v, table)?;
                let top = v["limit"].as_u64().filter(|&n| latest_errors && n <= 4096
                    && v["filters"].as_object().is_none_or(|f| f.is_empty())
                    && v["error_types"].as_array().is_none_or(|a| a.is_empty()));
                let plan = match top {
                    Some(n) => engine.plan_latest_errors(start, end, &p.physical, n as usize),
                    None => engine.plan_projected(table, start, end, &p.physical),
                };
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move |_| {
                    let rows = stream_rows(&q, "requests_error", start, end, &p, &mut |l, r, c| plan.scan(l, r, c), None)?;
                    Ok(json!({"columns":p.columns,"rows":rows,"coverage":coverage}))
                })))
            }
            "runtime_metrics" if v["latest"] != true && v["distinct"] != true
                && !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) => {
                let p = projection(v, table)?;
                let plan = engine.plan_projected(table, start, end, &p.physical);
                let limit = v["limit"].as_u64().map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
                let coverage = self.stream_coverage();
                Ok(Some(Box::new(move |wire| {
                    if let Some(out) = wire {
                        stream_wire_plan(&q, &p, &plan, limit, coverage, out);
                        return Ok(Value::Null);
                    }
                    let rows = stream_rows(&q, "runtime_metrics", start, end, &p, &mut |l, r, c| plan.scan(l, r, c), None)?;
                    Ok(json!({"columns":p.columns,"rows":rows,"coverage":coverage}))
                })))
            }
            _ => Ok(None),
        }
    }
    pub(super) fn stream_coverage(&self) -> Value {
        let mut coverage = json!({"frontier_us":self.frontier*1_000_000,
            "sealed":self.sealed,"gaps":self.gaps,"unknown":self.unknown});
        coverage["sources"] = Value::Array(self.sources.iter()
            .map(|s| json!({"watermark_us":s.watermark,"finished":s.finished}))
            .collect());
        coverage
    }
    pub(super) fn read(&self, v: &Value) -> Result<Value> {
        self.read_into(v, None)
    }

    // Clearing requests_raw preserves the charts. Never resurrect cleared
    // rows. Legacy runs without a request label dictionary can mix request
    // and transaction groups in memory, so keep their original scanner.
    pub(in crate::engine::live) fn has_request_aggregates(&self) -> bool {
        self.engine.as_ref().is_some_and(|e| {
            !e.labels.is_empty() && (e.raw_buffered() || e.raw_inventory().0.is_some())
        })
    }

    // A reduced chart can use the same second-level scalar data as SQL
    // when it sees whole seconds, unfiltered requests and no histograms.
    // Older runs counted the negative connect-time sentinel differently.
    fn aligned_reduction(&self, v: &Value, start: i64, end: i64) -> bool {
        start % 1_000_000 == 0
            && end % 1_000_000 == 0
            && v["bucket_us"].as_i64().is_some_and(|w| w > 0 && w % 1_000_000 == 0)
            && !v["sampler_bucket_us"].is_i64()
            && !v["metrics_bucket_us"].is_i64()
            && v["final_statistics"] != true
            && v["histograms"] != true
            && v["collapse_time"] != true
            && v["filters"].as_object().is_none_or(|f| f.is_empty())
            && self.config["connect_null_aggregates"] == true
            && self.has_request_aggregates()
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

    fn render_chart_slice(
        labels: &BTreeMap<u32, Row>,
        coverage: Value,
        rows: &[(i64, u32, ChartStats)],
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        // A single chunk can write directly into the response. Escape only
        // labels present in this window and avoid a second full output buffer.
        if rows.len() < 4096 {
            return Self::render_chart(labels, coverage, rows.iter().copied(), wire);
        }
        let Some(out) = wire else {
            return Self::render_chart(labels, coverage, rows.iter().copied(), None);
        };
        let columns: Vec<_> = super::catalog::REQUEST_VIEW.iter().map(|c| c.0).collect();
        // Pre-escape all label strings once so parallel workers can share them read-only.
        let max_dense = labels.keys().next_back().copied().unwrap_or(0).min(4095) as usize + 1;
        let mut dense: Vec<Option<Vec<u8>>> = vec![None; max_dense];
        let mut overflow = HashMap::<u32, Vec<u8>, crate::engine::FxBuild>::default();
        for (&id, label) in labels {
            let text = |i: usize| label[i].as_deref().map(|b| std::str::from_utf8(b).unwrap());
            let pair = (text(0), text(1));
            let mut bytes = serde_json::to_vec(&pair).unwrap();
            bytes.pop();
            bytes.remove(0);
            if (id as usize) < dense.len() {
                dense[id as usize] = Some(bytes);
            } else {
                overflow.insert(id, bytes);
            }
        }
        let format_chunk = |slice: &[(i64, u32, ChartStats)]| -> Vec<u8> {
            let mut buf = Vec::with_capacity(slice.len().saturating_mul(160));
            let mut number = itoa::Buffer::new();
            for (idx, &(t, id, s)) in slice.iter().enumerate() {
                if idx > 0 { buf.push(b','); }
                buf.push(b'[');
                buf.extend_from_slice(number.format(t).as_bytes());
                buf.push(b',');
                if let Some(Some(lbl)) = dense.get(id as usize) {
                    buf.extend_from_slice(lbl);
                } else if let Some(lbl) = overflow.get(&id) {
                    buf.extend_from_slice(lbl);
                } else {
                    buf.push(b'"');
                    buf.extend_from_slice(number.format(id).as_bytes());
                    buf.extend_from_slice(br#"",null"#);
                }
                for x in [s.count, s.errors, s.successful] {
                    buf.push(b',');
                    buf.extend_from_slice(number.format(x).as_bytes());
                }
                for values in [&s.sum, &s.n] {
                    buf.extend_from_slice(b",[");
                    for (i, x) in values.iter().enumerate() {
                        if i > 0 { buf.push(b','); }
                        buf.extend_from_slice(number.format(*x).as_bytes());
                    }
                    buf.push(b']');
                }
                for x in [s.min, s.max] {
                    buf.push(b',');
                    match x {
                        Some(x) => buf.extend_from_slice(number.format(x).as_bytes()),
                        None => buf.extend_from_slice(b"null"),
                    }
                }
                buf.extend_from_slice(b",null,null]");
            }
            buf
        };
        let parts = codec::parallel_chunks(rows.len(), 2048, |a, b| format_chunk(&rows[a..b]));
        out.extend_from_slice(br#"{"columns":"#);
        serde_json::to_writer(&mut *out, &columns).unwrap();
        out.extend_from_slice(br#","coverage":"#);
        serde_json::to_writer(&mut *out, &coverage).unwrap();
        out.extend_from_slice(br#","rows":["#);
        let total: usize = parts.iter().map(|p| p.len() + 1).sum();
        out.reserve(total);
        let mut first = true;
        for part in parts {
            if part.is_empty() { continue; }
            if !first { out.push(b','); }
            first = false;
            out.extend_from_slice(&part);
        }
        out.extend_from_slice(b"]}");
        Ok(Value::Null)
    }

    pub(super) fn render_chart(
        labels: &BTreeMap<u32, Row>,
        coverage: Value,
        rows: impl Iterator<Item = (i64, u32, ChartStats)>,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let columns: Vec<_> = super::catalog::REQUEST_VIEW.iter().map(|c| c.0).collect();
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
            let max_dense = labels.keys().next_back().copied().unwrap_or(0).min(4095) as usize + 1;
            let mut dense: Vec<Option<Vec<u8>>> = vec![None; max_dense];
            let mut overflow = HashMap::<u32, Vec<u8>, crate::engine::FxBuild>::default();
            let make_label = |id: u32| {
                let pair = match labels.get(&id) {
                    Some(label) => {
                        let text = |i: usize| label[i].as_deref().map(|b| std::str::from_utf8(b).unwrap());
                        (text(0).map(std::borrow::Cow::Borrowed), text(1))
                    }
                    None => (Some(std::borrow::Cow::Owned(id.to_string())), None),
                };
                let mut bytes = serde_json::to_vec(&pair).unwrap();
                bytes.pop();
                bytes.remove(0);
                bytes
            };
            let mut number = itoa::Buffer::new();
            let mut first = true;
            for (t, id, s) in rows {
                if !first { out.push(b','); }
                first = false;
                out.push(b'[');
                out.extend_from_slice(number.format(t).as_bytes());
                out.push(b',');
                let lbl: &[u8] = if (id as usize) < dense.len() {
                    dense[id as usize].get_or_insert_with(|| make_label(id)).as_slice()
                } else {
                    overflow.entry(id).or_insert_with(|| make_label(id)).as_slice()
                };
                out.extend_from_slice(lbl);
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
            // The embedded API already needs a Value. Build each fixed
            // chart row directly, preserving the wire schema and nulls.
            let (name, parent) = match labels.get(&id) {
                Some(label) => {
                    let text = |i: usize| Value::from(label[i].as_deref().map(|b| std::str::from_utf8(b).unwrap()));
                    (text(0), text(1))
                }
                None => (Value::String(id.to_string()), Value::Null),
            };
            Value::Array(vec![
                t.into(), name, parent, s.count.into(), s.errors.into(), s.successful.into(),
                Value::Array(s.sum.map(Value::from).into()),
                Value::Array(s.n.map(Value::from).into()),
                s.min.into(), s.max.into(), Value::Null, Value::Null,
            ])
        });
        let mut result = json!({"columns": columns, "rows": null});
        result["rows"] = Value::Array(rows.collect());
        result["coverage"] = coverage;
        Ok(result)
    }

    pub(super) fn read_into(&self, v: &Value, mut wire: Option<&mut Vec<u8>>) -> Result<Value> {
        if matches!(v["table"].as_str(),Some("tags"|"transactions_by_tag"|"requests_by_tag"|"request_metadata")) {
            return tags::plan(self,v)?(wire);
        }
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
        if table=="error_groups" {return error_groups::query_into(self,v,wire);}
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
            let reduced_chart = table == "requests_reduced" && self.aligned_reduction(v, start, end);
            let agg_bucket_us = ((table == "requests_aggregated_1s" || reduced_chart)
                && !collapse
                && !v["metrics_bucket_us"].is_i64()
                && !v["sampler_bucket_us"].is_i64())
                .then(|| v["bucket_us"].as_i64())
                .flatten()
                .filter(|&w| w > 1_000_000);
            let key = |t: i64, id: u32| {
                if collapse {
                    (0, id)
                } else if let Some(w) = agg_bucket_us {
                    (t.div_euclid(w) * w, id)
                } else {
                    (t, id)
                }
            };
            if table == "requests_reduced" && !reduced_chart {
                let width=v["bucket_us"].as_i64().filter(|n| *n>=0).ok_or("400 bucket_us")?;
                let labels:HashMap<_,_>=engine.labels.iter().map(|(&id,r)| ((r[0].clone(),r[1].clone()),id)).collect();
                let series_labels:Vec<_>=engine.series.rows.iter().map(|series|labels.get(&(series[0].clone(),series[1].clone())).copied()).collect();
                // Specialized reductions only consume these metrics. Avoid
                // decoding/allocating unused columns for every raw request.
                let projected:&[usize]=if v["sampler_bucket_us"].is_i64() {&[0,1,6]}
                    else if v["metrics_bucket_us"].is_i64() {&[0,1,4,6]} else {&[0,1,2,3,4,5,6]};

                // Filters are constant per dictionary entry, including null
                // labels and the fallback location. Always check the mask even
                // when the disk index can skip some blocks (buffered rows).
                let matches = v["filters"].as_object().filter(|f| !f.is_empty()).map(|filters| {
                    engine.series.rows.iter().map(|series| filters.iter().all(|(name, wanted)| {
                        let actual = match name.as_str() {
                            "sampler_name" => json!(text(&series[0])),
                            "transaction_name" => json!(text(&series[1])),
                            "location" => json!(text(&series[4]).filter(|x| !x.is_empty()).unwrap_or_else(|| "Unknown".into())),
                            _ => Value::Null,
                        };
                        wanted.as_array().map_or_else(|| wanted == &actual, |options| options.contains(&actual))
                    })).collect::<Vec<_>>()
                });
                let ids = matches.as_ref().filter(|m| m.len() <= 4096).map(|mask| {
                    mask.iter().enumerate().filter_map(|(i, yes)| yes.then_some(i as u32)).collect::<Vec<_>>()
                });
                // Repeated sampler IDs usually share a time bucket. Keep
                // only scalar partials here, never a histogram per lane.
                let mut partials = crate::engine::aggregate::GroupBuffer::<_, ChartStats, 64>::new();
                let mut flush = |key, partial: ChartStats| {
                    groups.entry(key).or_default().merge_scalar(&partial.stats());
                };
                engine.scan_numeric_blocks("requests_raw",start,end,projected,ids.as_deref(),|values| {
                    let index = values[1].unwrap() as usize;
                    if matches.as_ref().is_some_and(|mask| !mask[index]) { return; }
                    let mut r=[None;7];for (&i,&value) in projected.iter().zip(values) {r[i]=value;}
                    let series=&engine.series.rows[index];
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
            // The raw reduction exposes null extrema even when the stored
            // chart carries min/max. Keep both wire and Value rows identical.
            let chart = |mut s: ChartStats| {
                if reduced_chart {
                    s.min = None;
                    s.max = None;
                }
                s
            };
            let cached = !hist
                && (start >= self.frontier * 1_000_000
                    || self
                        .chart_cache
                        .first_key_value()
                        .is_some_and(|(&t, _)| start >= t * 1_000_000));
            let plain_scalar_chart = !hist && !collapse
                && !v["metrics_bucket_us"].is_i64() && !v["sampler_bucket_us"].is_i64()
                && v["final_statistics"] != true
                && (v["correct_connect"] != true || self.config["connect_null_aggregates"] == true);
            // Closed cached seconds (< frontier) and open seconds (>= frontier)
            // are strictly disjoint and ordered. Stream both directly without
            // rebuilding a BTreeMap of full Stats (with unused Hist structs).
            if cached && plain_scalar_chart {
                let seconds = (start + 999_999).div_euclid(1_000_000)..(end + 999_999).div_euclid(1_000_000);
                let closed_rows = self.chart_cache.range(seconds.clone()).flat_map(|(&second, states)| {
                    states.iter().map(move |(&id, &s)| (second * 1_000_000, id, chart(s)))
                });
                let open_rows = self.open_groups.range(seconds).flat_map(|(&second, states)| {
                    states.iter().map(move |(&id, s)| (second * 1_000_000, id, chart(ChartStats::from(s))))
                });
                if let Some(width) = agg_bucket_us {
                    let mut rolled = BTreeMap::<(i64, u32), ChartStats>::new();
                    for (t, id, s) in closed_rows.chain(open_rows) {
                        rolled.entry((t.div_euclid(width) * width, id)).or_default().merge(&s);
                    }
                    let rows: Vec<_> = rolled.into_iter().map(|((t, id), s)| (t, id, s)).collect();
                    return Self::render_chart_slice(&engine.labels, self.stream_coverage(), &rows, wire);
                }
                return self.scalar_chart(closed_rows.chain(open_rows), wire);
            }
            // Sealed / uncached scalar chart: decode aggregate_state in parallel
            // into per-worker accumulators, merge into a dense flat array
            // (already sorted by (bucket, label_id)!), then format JSON in parallel.
            if !cached && plain_scalar_chart {
                const COLUMNS: [usize; 17] = [0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16];
                let step = agg_bucket_us.unwrap_or(1_000_000);
                let base_bucket = start.div_euclid(step);
                let end_bucket = (end - 1).div_euclid(step) + 1;
                let num_buckets = (end_bucket - base_bucket).max(0) as usize;
                let num_labels = engine.labels.keys().next_back().map_or(0, |&k| k as usize + 1);
                let total_slots = num_buckets.saturating_mul(num_labels);
                let use_dense = num_buckets > 0 && num_labels > 0
                    && num_buckets <= 14_400 && num_labels <= 512
                    && total_slots <= 262_144;
                if use_dense {
                    let mut slots = vec![ChartStats::default(); total_slots];
                    let mut present = vec![false; total_slots];
                    let mut overflow = BTreeMap::<(i64, u32), ChartStats>::new();
                    let use_worker_dense = total_slots <= 32_768;
                    if use_worker_dense {
                        struct DenseAcc {
                            slots: Vec<ChartStats>,
                            present: Vec<bool>,
                            overflow: BTreeMap<(i64, u32), ChartStats>,
                        }
                        engine.reduce_numeric(
                            "aggregate_state",
                            start,
                            end,
                            &COLUMNS,
                            || DenseAcc {
                                slots: vec![ChartStats::default(); total_slots],
                                present: vec![false; total_slots],
                                overflow: BTreeMap::new(),
                            },
                            |acc, r| {
                                let t = r[0].unwrap();
                                let id = r[1].unwrap() as u32;
                                let cs = chart(ChartStats::from_numeric(r));
                                let b = t.div_euclid(step);
                                if (agg_bucket_us.is_some() || t % 1_000_000 == 0)
                                    && (id as usize) < num_labels
                                    && b >= base_bucket && b < end_bucket
                                {
                                    let idx = (b - base_bucket) as usize * num_labels + id as usize;
                                    if acc.present[idx] {
                                        acc.slots[idx].merge(&cs);
                                    } else {
                                        acc.slots[idx] = cs;
                                        acc.present[idx] = true;
                                    }
                                } else {
                                    let bt = if agg_bucket_us.is_some() { b * step } else { t };
                                    acc.overflow.entry((bt, id)).or_default().merge(&cs);
                                }
                            },
                            |part| {
                                for idx in 0..total_slots {
                                    if part.present[idx] {
                                        if present[idx] {
                                            slots[idx].merge(&part.slots[idx]);
                                        } else {
                                            slots[idx] = part.slots[idx];
                                            present[idx] = true;
                                        }
                                    }
                                }
                                for (k, cs) in part.overflow {
                                    overflow.entry(k).or_default().merge(&cs);
                                }
                            },
                        );
                    } else {
                        engine.reduce_numeric(
                            "aggregate_state",
                            start,
                            end,
                            &COLUMNS,
                            Vec::<(i64, u32, ChartStats)>::new,
                            |acc, r| {
                                acc.push((r[0].unwrap(), r[1].unwrap() as u32, chart(ChartStats::from_numeric(r))));
                            },
                            |part| {
                                for (t, id, cs) in part {
                                    let b = t.div_euclid(step);
                                    if (agg_bucket_us.is_some() || t % 1_000_000 == 0)
                                        && (id as usize) < num_labels
                                        && b >= base_bucket && b < end_bucket
                                    {
                                        let idx = (b - base_bucket) as usize * num_labels + id as usize;
                                        if present[idx] {
                                            slots[idx].merge(&cs);
                                        } else {
                                            slots[idx] = cs;
                                            present[idx] = true;
                                        }
                                        continue;
                                    }
                                    let bt = if agg_bucket_us.is_some() { b * step } else { t };
                                    overflow.entry((bt, id)).or_default().merge(&cs);
                                }
                            },
                        );
                    }
                    let open_start_sec = start.div_euclid(1_000_000);
                    let open_end_sec = (end + 999_999).div_euclid(1_000_000);
                    for (&sec, states) in self.open_groups.range(open_start_sec..open_end_sec) {
                        let t = sec * 1_000_000;
                        if t >= start && t < end {
                            let b = t.div_euclid(step);
                            for (&id, s) in states {
                                let cs = chart(ChartStats::from(s));
                                if (id as usize) < num_labels && b >= base_bucket && b < end_bucket {
                                    let idx = (b - base_bucket) as usize * num_labels + id as usize;
                                    if present[idx] {
                                        slots[idx].merge(&cs);
                                    } else {
                                        slots[idx] = cs;
                                        present[idx] = true;
                                    }
                                } else {
                                    let bt = if agg_bucket_us.is_some() { b * step } else { t };
                                    overflow.entry((bt, id)).or_default().merge(&cs);
                                }
                            }
                        }
                    }
                    let mut rows = Vec::with_capacity(total_slots.min(131_072));
                    for b_idx in 0..num_buckets {
                        let t = (base_bucket + b_idx as i64) * step;
                        let base = b_idx * num_labels;
                        for id in 0..num_labels {
                            if present[base + id] {
                                rows.push((t, id as u32, slots[base + id]));
                            }
                        }
                    }
                    if !overflow.is_empty() {
                        rows.extend(overflow.into_iter().map(|((t, id), s)| (t, id, s)));
                        rows.sort_unstable_by_key(|&(t, id, _)| (t, id));
                    }
                    return Self::render_chart_slice(&engine.labels, self.stream_coverage(), &rows, wire);
                }
                let mut merged = HashMap::<(i64, u32), ChartStats, crate::engine::FxBuild>::default();
                engine.reduce_numeric(
                    "aggregate_state",
                    start,
                    end,
                    &COLUMNS,
                    || HashMap::<(i64, u32), ChartStats, crate::engine::FxBuild>::default(),
                    |acc, r| {
                        let t = r[0].unwrap();
                        let bt = if let Some(w) = agg_bucket_us { t.div_euclid(w) * w } else { t };
                        let k = (bt, r[1].unwrap() as u32);
                        acc.entry(k).or_default().merge(&chart(ChartStats::from_numeric(r)));
                    },
                    |part| {
                        for (k, s) in part {
                            merged.entry(k).or_default().merge(&s);
                        }
                    },
                );
                for (&sec, states) in self
                    .open_groups
                    .range(start.div_euclid(1_000_000)..(end + 999999).div_euclid(1_000_000))
                {
                    let t = sec * 1_000_000;
                    if t >= start && t < end {
                        let bt = if let Some(w) = agg_bucket_us { t.div_euclid(w) * w } else { t };
                        for (&id, s) in states {
                            merged.entry((bt, id)).or_default().merge(&chart(ChartStats::from(s)));
                        }
                    }
                }
                let mut sorted: Vec<_> = merged.into_iter().map(|((t, id), s)| (t, id, s)).collect();
                sorted.sort_unstable_by_key(|&(t, id, _)| (t, id));
                return Self::render_chart_slice(&engine.labels, self.stream_coverage(), &sorted, wire);
            }
            // Fast path for sampler_percentiles (`final_statistics == true`):
            // only needs count + errors (4 of 17 aggregate_state columns) and
            // success histograms (skipping column 2 all_histogram completely!).
            if v["final_statistics"] == true && hist && collapse
                && !v["metrics_bucket_us"].is_i64() && !v["sampler_bucket_us"].is_i64()
            {
                let mut counts = HashMap::<u32, (i64, i64), crate::engine::FxBuild>::default();
                if cached {
                    for (&second, states) in self
                        .chart_cache
                        .range(start.div_euclid(1_000_000)..(end + 999999).div_euclid(1_000_000))
                    {
                        if second * 1_000_000 >= start && second * 1_000_000 < end {
                            for (&id, state) in states {
                                let e = counts.entry(id).or_default();
                                e.0 += state.count;
                                e.1 += state.errors;
                            }
                        }
                    }
                } else {
                    const COUNT_COLS: [usize; 4] = [0, 1, 2, 3];
                    engine.reduce_numeric(
                        "aggregate_state",
                        start,
                        end,
                        &COUNT_COLS,
                        || HashMap::<u32, (i64, i64), crate::engine::FxBuild>::default(),
                        |acc, r| {
                            let e = acc.entry(r[1].unwrap() as u32).or_default();
                            e.0 += r[2].unwrap();
                            e.1 += r[3].unwrap();
                        },
                        |part| {
                            for (id, (c, err)) in part {
                                let e = counts.entry(id).or_default();
                                e.0 += c;
                                e.1 += err;
                            }
                        },
                    );
                }
                let mut hists = HashMap::<u32, Hist, crate::engine::FxBuild>::default();
                for stream in ["histograms_1s", storage::live::SUCCESS_HISTOGRAMS] {
                    engine.reduce_histograms(
                        stream,
                        start,
                        end,
                        &[0, 1, 3],
                        || HashMap::<u32, Hist, crate::engine::FxBuild>::default(),
                        |acc, _, id, _, success| {
                            let h = acc.entry(id).or_default();
                            if let Some(bytes) = success {
                                stats::visit_hist(bytes, |k, n| h.add(k, n));
                            }
                        },
                        |part| {
                            for (id, h) in part {
                                hists.entry(id).or_default().merge(&h);
                            }
                        },
                    );
                }
                for (&sec, states) in self
                    .open_groups
                    .range(start.div_euclid(1_000_000)..(end + 999999).div_euclid(1_000_000))
                {
                    if sec * 1_000_000 >= start && sec * 1_000_000 < end {
                        for (&id, s) in states {
                            let e = counts.entry(id).or_default();
                            e.0 += s.count;
                            e.1 += s.errors;
                            hists.entry(id).or_default().merge(&s.success);
                        }
                    }
                }
                let mut ids: Vec<u32> = counts.keys().chain(hists.keys()).copied().collect();
                ids.sort_unstable();
                ids.dedup();
                columns = json!(["sampler_name","transaction_name","total_count","total_errors","min","max","avg","percentiles"]);
                let empty = Hist::default();
                for id in ids {
                    let label = &engine.labels[&id];
                    let (count, errors) = counts.get(&id).copied().unwrap_or((0, 0));
                    let success = hists.get(&id).unwrap_or(&empty);
                    let n: u64 = success.total();
                    let sum: i128 = success.iter().map(|(x, n)| x as i128 * n as i128).sum();
                    rows.push(json!([text(&label[0]),text(&label[1]),count,errors,
                        success.first().map_or(0,|(x,_)|x),success.last().map_or(0,|(x,_)|x),
                        if n==0 {0.0}else{sum as f64/n as f64},stats::percentiles(success)]));
                }
                let mut fields = serde_json::Map::new();
                fields.insert("columns".into(), columns);
                fields.insert("rows".into(), Value::Array(rows));
                fields.insert("coverage".into(), self.stream_coverage());
                return Ok(Value::Object(fields));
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
                engine.reduce_numeric(
                    "aggregate_state",
                    start,
                    end,
                    &COLUMNS,
                    || HashMap::<(i64, u32), ChartStats, crate::engine::FxBuild>::default(),
                    |acc, r| {
                        let k = key(r[0].unwrap(), r[1].unwrap() as u32);
                        acc.entry(k).or_default().merge(&ChartStats::from_numeric(r));
                    },
                    |part| {
                        for (k, cs) in part {
                            groups.entry(k).or_default().merge_scalar(&cs.stats());
                        }
                    },
                );
            }
            if hist {
                for stream in ["histograms_1s", storage::live::SUCCESS_HISTOGRAMS] {
                    engine.reduce_histograms(
                        stream,
                        start,
                        end,
                        &[0, 1, 2, 3],
                        || HashMap::<(i64, u32), (Hist, Hist), crate::engine::FxBuild>::default(),
                        |acc, t, id, all, success| {
                            let (a, s) = acc.entry(key(t, id)).or_default();
                            if let Some(bytes) = all {
                                stats::visit_hist(bytes, |k, n| a.add(k, n));
                            }
                            if let Some(bytes) = success {
                                stats::visit_hist(bytes, |k, n| s.add(k, n));
                            }
                        },
                        |part| {
                            for (k, (a, s)) in part {
                                let g = groups.entry(k).or_default();
                                g.all.merge(&a);
                                g.success.merge(&s);
                            }
                        },
                    );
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
                        // The aggregate scan excludes seconds starting before
                        // the window, even if a later second shares the bucket.
                        let second = int64(&r[0]) / 1_000_000 * 1_000_000;
                        if agg_bucket_us.is_some() && second < start { return; }
                        if let Some(s)=groups.get_mut(&key(second,id)) {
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
            columns = Value::Array(super::catalog::REQUEST_VIEW.iter()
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
                && !(v["compact_series"]==true && v["sampler_bucket_us"].is_i64());
            if let (true, Some(out)) = (plain, wire.as_deref_mut()) {
                let limit = v["limit"].as_u64().map_or(usize::MAX,|n|usize::try_from(n).unwrap_or(usize::MAX));
                stream_wire_engine(v, &p, engine, table, start, end, limit, self.stream_coverage(), out);
                return Ok(Value::Null);
            }
            if table == "requests_raw" && v["distinct"] != true && !(v["compact_series"] == true && v["sampler_bucket_us"].is_i64()) {
                return request_rows_into(engine, v, start, end, &p, self.stream_coverage(), wire);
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
    projection_for(v,table,c)
}
fn projection_for(v:&Value,table:&str,c:Vec<(String,String)>)->Result<Projection>{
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
    project_requests(series, v, p, |bounded, consume| {
        engine.scan_numeric_blocks_while("requests_raw", start, end, &p.physical, ids.as_deref(), bounded, consume)
    })
}

fn request_rows_into(
    engine: &storage::live::LiveFiles,
    v: &Value,
    start: i64,
    end: i64,
    p: &Projection,
    coverage: Value,
    wire: Option<&mut Vec<u8>>,
) -> Result<Value> {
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
    project_requests_into(series, v, p, coverage, wire, |bounded, consume| {
        engine.scan_numeric_blocks_while("requests_raw", start, end, &p.physical, ids.as_deref(), bounded, consume)
    })
}

fn project_requests_into(
    dictionary: &storage::live::SeriesRows,
    v: &Value,
    p: &Projection,
    coverage: Value,
    wire: Option<&mut Vec<u8>>,
    scan: impl FnOnce(bool, &mut dyn FnMut(&[Option<i64>]) -> bool),
) -> Result<Value> {
    let Some(out) = wire else {
        let rows = project_requests(dictionary, v, p, scan);
        let mut fields = serde_json::Map::new();
        fields.insert("columns".into(), p.columns.clone());
        fields.insert("rows".into(), Value::Array(rows));
        fields.insert("coverage".into(), coverage);
        return Ok(Value::Object(fields));
    };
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
    let mut empty_result = false;
    for (name, wanted) in v["filters"].as_object().into_iter().flatten() {
        let Some(i) = p.c.iter().position(|(n, _)| n == name) else { empty_result = true; break; };
        match field(i) {
            Field::Series(j) => series_filters.push((i, j, wanted)),
            Field::Number(j) => sample_filters.push((j, wanted)),
        }
    }
    if empty_result {
        out.extend_from_slice(br#"{"columns":"#);
        serde_json::to_writer(&mut *out, &p.columns).unwrap();
        out.extend_from_slice(br#","coverage":"#);
        serde_json::to_writer(&mut *out, &coverage).unwrap();
        out.extend_from_slice(br#","rows":[]}"#);
        return Ok(Value::Null);
    }
    let matches = |wanted: &Value, actual: Value| {
        wanted.as_array().map_or_else(|| *wanted == actual, |options| options.contains(&actual))
    };
    let columns: Vec<_> = p.selected.iter().map(|&i| (i, field(i))).collect();
    let limit = v["limit"].as_u64().and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX);
    let bounded = limit < usize::MAX;
    let time_col = p.selected.iter().position(|&i| i == 0);
    let mut allowed = vec![None; if series_filters.is_empty() { 0 } else { dictionary.len().min(4096) }];
    // Compact row storage: (sort_key, series_id, numeric values slice in flat Vec).
    let num_cols: Vec<usize> = columns.iter().filter_map(|(_, f)| match *f { Field::Number(j) => Some(j), _ => None }).collect();
    let n_nums = num_cols.len();
    let mut matched_meta: Vec<(i64, u32, usize)> = Vec::with_capacity(limit.min(32_768));
    let mut matched_nums: Vec<Option<i64>> = Vec::with_capacity(limit.min(32_768) * n_nums);
    let mut sorted = true;
    let mut prev_t = i64::MIN;
    scan(bounded, &mut |values| {
        if matched_meta.len() >= limit { return false; }
        let id = values[1].unwrap() as usize;
        if !series_filters.is_empty() {
            let series = &dictionary[id];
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
        let t = if time_col.is_some() { values[0].unwrap() } else { 0 };
        if !matched_meta.is_empty() && t < prev_t { sorted = false; }
        prev_t = t;
        let offset = matched_nums.len();
        for &j in &num_cols {
            matched_nums.push(values[j]);
        }
        matched_meta.push((t, id as u32, offset));
        matched_meta.len() < limit
    });
    if time_col.is_some() && !sorted {
        matched_meta.sort_by_key(|r| r.0);
    }
    // Pre-escape every referenced series column cell once using a dense table for common IDs.
    let series_cols: Vec<(usize, usize)> = columns.iter().filter_map(|&(i, ref f)| match *f {
        Field::Series(j) => Some((i, j)),
        _ => None,
    }).collect();
    let n_ser = series_cols.len();
    let dense_limit = if n_ser > 0 { dictionary.len().min(4096) } else { 0 };
    let mut dense_escaped: Vec<Option<Vec<u8>>> = vec![None; dense_limit * n_ser];
    let mut escaped = HashMap::<(u32, usize), Vec<u8>, crate::engine::FxBuild>::default();
    let mut ibuf = itoa::Buffer::new();
    out.extend_from_slice(br#"{"columns":"#);
    serde_json::to_writer(&mut *out, &p.columns).unwrap();
    out.extend_from_slice(br#","coverage":"#);
    serde_json::to_writer(&mut *out, &coverage).unwrap();
    out.extend_from_slice(br#","rows":["#);
    out.reserve(matched_meta.len().saturating_mul(columns.len() * 24));
    for (row_idx, &(_, series_id, num_off)) in matched_meta.iter().enumerate() {
        if row_idx > 0 { out.push(b','); }
        out.push(b'[');
        let mut num_k = 0usize;
        let mut ser_k = 0usize;
        for (col_idx, &(_, ref f)) in columns.iter().enumerate() {
            if col_idx > 0 { out.push(b','); }
            match *f {
                Field::Number(_) => {
                    match matched_nums[num_off + num_k] {
                        Some(x) => out.extend_from_slice(ibuf.format(x).as_bytes()),
                        None => out.extend_from_slice(b"null"),
                    }
                    num_k += 1;
                }
                Field::Series(_) => {
                    let sid = series_id as usize;
                    let (schema_i, dict_j) = series_cols[ser_k];
                    let bytes: &[u8] = if sid < dense_limit {
                        dense_escaped[sid * n_ser + ser_k].get_or_insert_with(|| {
                            let mut b = Vec::new();
                            write_cell(&mut b, &dictionary[sid][dict_j], &p.c[schema_i].1);
                            b
                        }).as_slice()
                    } else {
                        escaped.entry((series_id, ser_k)).or_insert_with(|| {
                            let mut b = Vec::new();
                            write_cell(&mut b, &dictionary[sid][dict_j], &p.c[schema_i].1);
                            b
                        }).as_slice()
                    };
                    out.extend_from_slice(bytes);
                    ser_k += 1;
                }
            }
        }
        out.push(b']');
    }
    out.extend_from_slice(b"]}");
    Ok(Value::Null)
}

fn project_requests(
    dictionary: &storage::live::SeriesRows, v: &Value, p: &Projection,
    scan: impl FnOnce(bool, &mut dyn FnMut(&[Option<i64>]) -> bool),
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
    scan(limit < usize::MAX, &mut |values| {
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
    let mut ibuf = itoa::Buffer::new();
    match kind {
        "integer" => out.extend_from_slice(ibuf.format(i32v(v)).as_bytes()),
        "bigint" | "timestamp with time zone" => out.extend_from_slice(ibuf.format(i64v(v)).as_bytes()),
        "boolean" => out.extend_from_slice(if v[0] != 0 { b"true" } else { b"false" }),
        // serde_json writes non-finite floats as null, like their Value.
        "double precision" => serde_json::to_writer(&mut *out, &f64::from_be_bytes(v.as_slice().try_into().unwrap())).unwrap(),
        "uuid" | "bytea" => serde_json::to_writer(&mut *out, &cell(value, kind)).unwrap(),
        _ => serde_json::to_writer(&mut *out, std::str::from_utf8(v).unwrap()).unwrap(),
    }
}

fn wire_positions(p: &Projection) -> (Vec<usize>, Vec<&str>, Option<usize>) {
    let selected_pos: Vec<usize> = p.selected.iter()
        .map(|i| p.physical.binary_search(i).unwrap())
        .collect();
    let kinds: Vec<&str> = p.selected.iter().map(|&i| p.c[i].1.as_str()).collect();
    let time_pos = p.selected.iter()
        .position(|&i| p.c[i].0 == "time")
        .map(|n| selected_pos[n]);
    (selected_pos, kinds, time_pos)
}

fn emit_wire_chunks(p: &Projection, mut chunks: Vec<codec::WireChunk>, mem_rows: Vec<Row>, has_time: bool, coverage: Value, out: &mut Vec<u8>) {
    if !mem_rows.is_empty() {
        let time = p.selected.iter().position(|&i| p.c[i].0 == "time");
        let mut body = Vec::new();
        let mut rows = Vec::with_capacity(mem_rows.len());
        let mut sorted = true;
        let mut min_t = i64::MAX;
        let mut max_t = i64::MIN;
        for r in &mem_rows {
            if !rows.is_empty() { body.push(b','); }
            let at = body.len();
            body.push(b'[');
            for (n, &i) in p.selected.iter().enumerate() {
                if n > 0 { body.push(b','); }
                write_cell(&mut body, r.get(i).unwrap_or(&None), &p.c[i].1);
            }
            body.push(b']');
            let key = time.map_or(0, |n| i64v(r[p.selected[n]].as_ref().unwrap()));
            if !rows.is_empty() && key < max_t { sorted = false; }
            if rows.is_empty() || key < min_t { min_t = key; }
            if rows.is_empty() || key > max_t { max_t = key; }
            rows.push((key, at, body.len()));
        }
        chunks.push(codec::WireChunk { range_idx: usize::MAX, body, rows, sorted, min_t, max_t });
    }
    out.extend_from_slice(br#"{"columns":"#);
    serde_json::to_writer(&mut *out, &p.columns).unwrap();
    out.extend_from_slice(br#","coverage":"#);
    serde_json::to_writer(&mut *out, &coverage).unwrap();
    out.extend_from_slice(br#","rows":["#);
    let total_bytes: usize = chunks.iter().map(|c| c.body.len() + 1).sum();
    out.reserve(total_bytes);
    let already_ordered = !has_time
        || (chunks.iter().all(|c| c.sorted)
            && chunks.windows(2).all(|w| w[0].max_t <= w[1].min_t));
    if already_ordered {
        for (i, chunk) in chunks.iter().enumerate() {
            if i > 0 { out.push(b','); }
            out.extend_from_slice(&chunk.body);
        }
    } else {
        let total_rows: usize = chunks.iter().map(|c| c.rows.len()).sum();
        let mut order: Vec<(i64, u32, usize, usize)> = Vec::with_capacity(total_rows);
        for (ci, chunk) in chunks.iter().enumerate() {
            let ci = ci as u32;
            for &(key, a, b) in &chunk.rows {
                order.push((key, ci, a, b));
            }
        }
        order.sort_by_key(|r| r.0);
        for (n, &(_, ci, a, b)) in order.iter().enumerate() {
            if n > 0 { out.push(b','); }
            out.extend_from_slice(&chunks[ci as usize].body[a..b]);
        }
    }
    out.extend_from_slice(b"]}");
}

/// Build wire filters for `v["filters"]`. Returns `None` if any filter references
/// an unknown column (matching `stream_rows` semantics of returning zero rows).
fn build_wire_filters<'a>(v: &'a Value, p: &'a Projection) -> Option<Vec<codec::WireFilter<'a>>> {
    let mut out = Vec::new();
    for (name, wanted) in v["filters"].as_object().into_iter().flatten() {
        let col_idx = p.c.iter().position(|(n, _)| n == name)?;
        let phys_pos = p.physical.binary_search(&col_idx).ok()?;
        out.push(codec::WireFilter::new(col_idx, phys_pos, &p.c[col_idx].1, wanted));
    }
    Some(out)
}

fn emit_empty_wire(p: &Projection, coverage: Value, out: &mut Vec<u8>) {
    out.extend_from_slice(br#"{"columns":"#);
    serde_json::to_writer(&mut *out, &p.columns).unwrap();
    out.extend_from_slice(br#","coverage":"#);
    serde_json::to_writer(&mut *out, &coverage).unwrap();
    out.extend_from_slice(br#","rows":[]}"#);
}

fn stream_wire_engine(v: &Value, p: &Projection, engine: &storage::live::LiveFiles, table: &str, start: i64, end: i64, limit: usize, coverage: Value, out: &mut Vec<u8>) {
    let Some(filters) = build_wire_filters(v, p) else {
        emit_empty_wire(p, coverage, out);
        return;
    };
    let (selected_pos, kinds, time_pos) = wire_positions(p);
    let (chunks, mem_rows) = engine.format_wire(table, start, end, &p.physical, &selected_pos, &kinds, time_pos, &filters, limit);
    emit_wire_chunks(p, chunks, mem_rows, time_pos.is_some(), coverage, out);
}

fn stream_wire_plan(v: &Value, p: &Projection, plan: &storage::live::ScanPlan, limit: usize, coverage: Value, out: &mut Vec<u8>) {
    let Some(filters) = build_wire_filters(v, p) else {
        emit_empty_wire(p, coverage, out);
        return;
    };
    let (selected_pos, kinds, time_pos) = wire_positions(p);
    let (chunks, mem_rows) = plan.format_wire(&selected_pos, &kinds, time_pos, &filters, limit);
    emit_wire_chunks(p, chunks, mem_rows, time_pos.is_some(), coverage, out);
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

#[test]
fn filtered_wire_matches_stream_rows_across_checkpoints() {
    let dir = std::env::temp_dir().join(format!("bt-rm-wire-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(&dir, json!({
        "epochs":[1], "run_id":"rmwire", "origin_us":0, "block_seconds":10
    })).unwrap();
    s.checkpoint().unwrap();
    let columns = crate::schema::builtins().get("runtime_metrics").unwrap().layout();
    let make_row = |t: i64, host: &str, metric: &str, val: f64, unit: Option<&str>| -> Row {
        vec![
            i64cell(t), Some(b"rmwire".to_vec()), Some(b"eu-west".to_vec()),
            Some(host.as_bytes().to_vec()), Some(b"os".to_vec()),
            Some(metric.as_bytes().to_vec()), Some(val.to_be_bytes().to_vec()),
            unit.map(|u| u.as_bytes().to_vec()), Some(b"agent".to_vec()),
        ]
    };
    let rows1 = vec![
        make_row(1_000_000, "app-0a", "cpu_user_pct", 12.5, Some("percent")),
        make_row(1_000_000, "app-0b", "cpu_user_pct", 22.5, Some("percent")),
        make_row(2_000_000, "app-0a", "mem_used_mib", 4096.0, Some("MiB")),
        make_row(2_000_000, "db-0", "cpu_user_pct", 55.0, None),
    ];
    s.engine.as_mut().unwrap().auxiliary("runtime_metrics", rows1, columns.clone());
    s.engine.as_mut().unwrap().checkpoint(json!({}));
    // Second block with only db-0 (tests instant dictionary block pruning when filtering for app-0a!)
    let rows2 = vec![
        make_row(3_000_000, "db-0", "disk_iops", 900.0, Some("iops")),
    ];
    s.engine.as_mut().unwrap().auxiliary("runtime_metrics", rows2, columns.clone());
    s.engine.as_mut().unwrap().checkpoint(json!({}));
    // Unflushed in-memory tail
    let rows3 = vec![
        make_row(4_000_000, "app-0a", "cpu_user_pct", 33.25, Some("percent")),
        make_row(4_000_000, "app-0b", "mem_used_mib", 5120.0, Some("MiB")),
    ];
    s.engine.as_mut().unwrap().auxiliary("runtime_metrics", rows3, columns);

    let queries = [
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"node_name":"app-0a"}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"metric_name":"cpu_user_pct"}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"node_name":["app-0a","db-0"],"metric_name":"cpu_user_pct"}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"unit":null}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"metric_value":4096.0}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"node_name":"missing"}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"unknown_col":"x"}}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"node_name":"app-0a"},"limit":2}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"filters":{"node_name":"app-0a"},"limit":0}),
        json!({"table":"runtime_metrics","start_us":0,"end_us":5_000_000,"columns":["time","metric_name","metric_value"],"filters":{"node_name":"app-0a"}}),
    ];
    for q in &queries {
        let expected = s.read(q).unwrap();
        let mut wire = Vec::new();
        s.read_into(q, Some(&mut wire)).unwrap();
        let got: Value = serde_json::from_slice(&wire).unwrap();
        assert_eq!(got, expected, "read_into wire mismatch for {q}");
        let deferred = s.read_deferred_wire(q).unwrap().unwrap();
        let mut dwire = Vec::new();
        deferred(Some(&mut dwire)).unwrap();
        let dgot: Value = serde_json::from_slice(&dwire).unwrap();
        assert_eq!(dgot, expected, "read_deferred_wire mismatch for {q}");
    }
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn requests_aggregated_1s_honors_bucket_us_live_and_sealed() {
    let dir = std::env::temp_dir().join(format!("bt-agg-bucket-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(&dir, json!({
        "epochs":[1], "run_id":"aggb", "origin_us":0, "block_seconds":10, "connect_null_aggregates":true
    })).unwrap();
    s.checkpoint().unwrap();
    for sec in 0..120i64 {
        let t = sec * 1_000_000 + 100;
        let rows = vec![
            vec![
                i64cell(t), Some(b"aggb".to_vec()), Some(b"eu".to_vec()), Some(b"T1".to_vec()),
                Some(b"S1".to_vec()), Some(vec![1]), i32cell(100), i32cell(200),
                Some(b"200".to_vec()), i32cell(5), i32cell(10), i32cell(20 + (sec % 10) as i32),
            ],
            vec![
                i64cell(t + 10), Some(b"aggb".to_vec()), Some(b"eu".to_vec()), Some(b"T1".to_vec()),
                Some(b"S2".to_vec()), Some(vec![u8::from(sec % 5 != 0)]), i32cell(150), i32cell(250),
                Some(if sec % 5 != 0 { b"200".to_vec() } else { b"500".to_vec() }), None, i32cell(15), i32cell(40),
            ],
        ];
        let decoded = full::Decoded::prepare(BTreeMap::from([("requests_raw".into(), rows)]), "aggb");
        s.accept_decoded(0, 1, (sec + 1) as u64, "b", &[], Some(Ok(decoded))).unwrap();
        s.control("/watermark", json!({"incarnation": s.inc, "source": 0, "epoch": 1, "through": sec + 1, "before_us": (sec + 1) * 1_000_000})).unwrap();
    }
    let check = |s: &State, phase: &str| {
        for (start, width) in [(0, 1_000_000), (0, 60_000_000), (116_000_000, 3_000_000)] {
            let q = json!({"table":"requests_reduced","start_us":start,
                "end_us":120_000_000,"bucket_us":width});
            assert!(s.aligned_reduction(&q, start, 120_000_000));
            let mut raw = q.clone();
            raw["filters"] = json!({"location":"eu"});
            assert!(!s.aligned_reduction(&raw, start, 120_000_000));
            assert!(!s.aligned_reduction(&q, start + 1, 120_000_000));
            let expected = s.read(&raw).unwrap();
            assert_eq!(s.read(&q).unwrap(), expected, "{phase} width {width}");
            let mut wire = Vec::new();
            s.read_into(&q, Some(&mut wire)).unwrap();
            assert_eq!(serde_json::from_slice::<Value>(&wire).unwrap(), expected, "{phase} wire");
        }
        let q1s = json!({"table":"requests_aggregated_1s","start_us":0,"end_us":120_000_000,"histograms":false});
        let q1s_explicit = json!({"table":"requests_aggregated_1s","start_us":0,"end_us":120_000_000,"histograms":false,"bucket_us":1_000_000});
        let r1s = s.read(&q1s).unwrap();
        let r1s_e = s.read(&q1s_explicit).unwrap();
        assert_eq!(r1s["rows"], r1s_e["rows"], "{phase}: bucket_us=1s must match omitted");
        assert_eq!(r1s["rows"].as_array().unwrap().len(), 240, "{phase}: 120s * 2 samplers");

        let q60 = json!({"table":"requests_aggregated_1s","start_us":0,"end_us":120_000_000,"histograms":false,"bucket_us":60_000_000});
        let mut wire = Vec::new();
        s.read_into(&q60, Some(&mut wire)).unwrap();
        let r60: Value = serde_json::from_slice(&wire).unwrap();
        let r60_val = s.read(&q60).unwrap();
        assert_eq!(r60, r60_val, "{phase}: wire and value must match");
        let rows60 = r60["rows"].as_array().unwrap();
        assert_eq!(rows60.len(), 4, "{phase}: expected 4 rolled-up rows, got {}", rows60.len());
        assert_eq!(rows60[0][0], 0);
        assert_eq!(rows60[2][0], 60_000_000);
        let sum_1s: i64 = r1s["rows"].as_array().unwrap().iter().map(|r| r[3].as_i64().unwrap()).sum();
        let sum_60s: i64 = rows60.iter().map(|r| r[3].as_i64().unwrap()).sum();
        assert_eq!(sum_60s, sum_1s, "{phase}: total request count must match");
        let err_1s: i64 = r1s["rows"].as_array().unwrap().iter().map(|r| r[4].as_i64().unwrap()).sum();
        let err_60s: i64 = rows60.iter().map(|r| r[4].as_i64().unwrap()).sum();
        assert_eq!(err_60s, err_1s, "{phase}: total error count must match");
    };
    check(&s, "live_cached");
    s.control("/seal", json!({"incarnation": s.inc, "before_us": 120_000_000, "allow_incomplete": true, "compact": true})).unwrap();
    s.chart_cache.clear();
    check(&s, "sealed_disk");
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn bucketed_connect_correction_excludes_partial_first_second() {
    let dir = std::env::temp_dir().join(format!("bt-connect-bucket-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(&dir, json!({
        "epochs":[1], "run_id":"legacy", "origin_us":0, "block_seconds":10,
        "connect_null_aggregates":false
    })).unwrap();
    s.checkpoint().unwrap();
    for (seq, t) in [(1, 100), (2, 1_000_100)] {
        let body = super::tests::full_batch("legacy", t);
        s.accept_full(0, 1, seq, "test-boundary", &body).unwrap();
    }
    let check = |s: &State| {
        let q = json!({"table":"requests_aggregated_1s","start_us":1,"end_us":2_000_000,
                       "correct_connect":true,"bucket_us":2_000_000});
        let rows = &s.read(&q).unwrap()["rows"];
        assert_eq!(rows[0][3], 1);
        assert_eq!(rows[0][7][2], 1);
        assert_eq!(rows[0][6][2], 17);
    };
    check(&s);
    s.commit_watermark(0, 1, 2, 2_000_000).unwrap();
    s.control("/seal", json!({"incarnation":s.inc,"before_us":2_000_000,
                              "allow_incomplete":true,"compact":true})).unwrap();
    s.chart_cache.clear();
    check(&s);
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn scalar_chart_values_match_serial_and_chunked_json() {
    let labels = BTreeMap::from([
        (0, vec![Some("api\"\nµ".as_bytes().to_vec()), None]),
        (6000, vec![None, Some(b"action".to_vec())]),
    ]);
    let coverage = json!({"sealed":true});
    let stats = ChartStats {
        count: 7, errors: 3, successful: 4, sum: [i64::MAX, -1, 2, 0, 5],
        n: [1, 2, 3, 4, 5], min: None, max: Some(i32::MAX),
    };
    for n in [0, 3, 4095, 4096] {
        let rows: Vec<_> = (0..n).map(|i| (i as i64, [0, 6000, 99][i % 3], stats)).collect();
        let reply = State::render_chart_slice(&labels, coverage.clone(), &rows, None).unwrap();
        let mut bytes = vec![];
        State::render_chart_slice(&labels, coverage.clone(), &rows, Some(&mut bytes)).unwrap();
        assert_eq!(reply, serde_json::from_slice::<Value>(&bytes).unwrap());
        if n > 0 {
            assert_eq!(reply["rows"][0], json!([0, "api\"\nµ", null, 7, 3, 4,
                stats.sum, stats.n, null, i32::MAX, null, null]));
            assert_eq!(reply["rows"][2][1], "99");
        }
    }
}

#[cfg(feature="run-sql")] mod sql;
