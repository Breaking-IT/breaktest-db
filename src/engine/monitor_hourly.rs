//! Mergeable hourly states, published in the same generation as their source samples.
use super::monitor_segments::Rec;
use super::monitor_store::{
    self as store, DAY, ERROR, ERROR_HOURS, Fail, HOUR, ROLLUPS, Res, bad, derived, rollup,
};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path};

/// Rows grouped by key, in the order each key was first seen.
struct Groups {
    index: HashMap<String, usize>,
    rows: Vec<(Vec<Value>, Vec<Value>)>,
}
impl Groups {
    fn new() -> Self {
        Self { index: HashMap::new(), rows: Vec::new() }
    }
    fn entry(&mut self, key: Vec<Value>, initial: impl FnOnce() -> Vec<Value>) -> &mut Vec<Value> {
        let id = serde_json::to_string(&key).unwrap_or_default();
        let at = *self.index.entry(id).or_insert_with(|| {
            self.rows.push((key, initial()));
            self.rows.len() - 1
        });
        &mut self.rows[at].1
    }
    fn into_rows(self) -> Vec<Rec> {
        self.rows.into_iter().map(|(mut key, state)| { key.extend(state); key }).collect()
    }
}
fn hour_of(row: &[Value]) -> Res<Value> {
    let time = row.first().and_then(Value::as_i64).ok_or_else(|| Fail::Bad("sample without a time".into()))?;
    Ok(json!(time.div_euclid(HOUR) * HOUR))
}
fn add(a: &Value, b: &Value) -> Value {
    match (a.as_i64(), b.as_i64()) {
        (Some(a), Some(b)) => json!(a + b),
        _ => json!(a.as_f64().unwrap_or(0.0) + b.as_f64().unwrap_or(0.0)),
    }
}
fn less(a: &Value, b: &Value) -> bool {
    match (a.as_i64(), b.as_i64()) {
        (Some(a), Some(b)) => a < b,
        _ => a.as_f64().unwrap_or(0.0) < b.as_f64().unwrap_or(0.0),
    }
}
fn increment(slot: &mut Value, by: i64) {
    *slot = json!(slot.as_i64().unwrap_or(0) + by);
}
/// The later of two response codes; an absent code never replaces one.
fn last_code(known: &Value, new: &Value) -> Value {
    match (known.as_str(), new.as_str()) {
        (Some(a), Some(b)) => Value::String(a.max(b).to_owned()),
        (None, Some(_)) => new.clone(),
        _ => known.clone(),
    }
}
/// Folds one measurement `[sum, count, min, max]` into another.
fn merge_measure(into: &mut [Value], sum: &Value, count: i64, min: &Value, max: &Value) {
    into[0] = add(&if into[0].is_null() { json!(0) } else { into[0].clone() }, sum);
    increment(&mut into[1], count);
    if into[2].is_null() || less(min, &into[2]) {
        into[2] = min.clone();
    }
    if into[3].is_null() || less(&into[3], max) {
        into[3] = max.clone();
    }
}

/// The hourly stream and states of a batch of detail rows.
///
/// `count_column` is the catalog's `request_count_column`: an imported dataset
/// whose request count only counted rows with a response code keeps that rule.
pub(crate) fn summarize(stream: &str, rows: &[Rec], count_column: &str) -> Res<(String, Vec<Rec>)> {
    let mut groups = Groups::new();
    if stream == ERROR {
        for row in rows {
            if row.len() < 8 {
                return bad("wrong row width");
            }
            let key = vec![hour_of(row)?, row[1].clone(), row[4].clone(), row[5].clone(), row[6].clone()];
            let state = groups.entry(key, || vec![json!(0), Value::Null]);
            increment(&mut state[0], 1);
            state[1] = last_code(&state[1], &row[7]);
        }
        return Ok((ERROR_HOURS.into(), groups.into_rows()));
    }
    let spec = rollup(stream).ok_or_else(|| Fail::Bad("unknown monitoring stream".into()))?;
    let positions: Vec<_> = spec.dims.iter().map(|dim| store::position(stream, dim)).collect();
    let values: Vec<_> = spec.metrics.iter().map(|m| store::position(stream, m)).collect();
    let code = (stream == "requests_raw_sm" && count_column == "response_code")
        .then(|| store::position(stream, "response_code"));
    let browser = stream == "k6_browser_requests_sm";
    let success = store::position(stream, if browser { "browser_http_req_failed" } else { "success" });
    let width = store::columns(stream)?.len();
    for row in rows {
        if row.len() != width {
            return bad("wrong row width");
        }
        let mut key = vec![hour_of(row)?];
        key.extend(positions.iter().map(|&i| row[i].clone()));
        let state = groups.entry(key, || {
            let mut state = vec![json!(0), json!(0), json!(0)];
            for _ in &values {
                state.extend([Value::Null, json!(0), Value::Null, Value::Null]);
            }
            state
        });
        increment(&mut state[0], 1);
        increment(&mut state[1], i64::from(code.is_none_or(|i| !row[i].is_null())));
        increment(&mut state[2], i64::from(row[success] == Value::Bool(browser)));
        for (j, &i) in values.iter().enumerate() {
            let v = &row[i];
            if !v.is_null() {
                merge_measure(&mut state[3 + 4 * j..7 + 4 * j], v, 1, v, v);
            }
        }
    }
    Ok((format!("hours_{stream}"), groups.into_rows()))
}

/// Folds one hourly state of a single closed UTC day into its group. Min/max
/// and denominators are retained across compaction, including sparse or
/// entirely null measurements.
fn merge_state(stream: &str, groups: &mut Groups, mut r: Rec) -> Res<()> {
    let before = groups.rows.len();
    if stream == ERROR_HOURS {
        if r.len() < 2 {
            return bad("wrong row width");
        }
        let state = r.split_off(r.len() - 2);
        let merged = groups.entry(r, || vec![json!(0), Value::Null]);
        increment(&mut merged[0], state[0].as_i64().unwrap_or(0));
        merged[1] = last_code(&merged[1], &state[1]);
    } else {
        let base = stream.strip_prefix("hours_").unwrap_or(stream);
        let dims = 1 + rollup(base).ok_or_else(|| Fail::Bad("unknown monitoring stream".into()))?.dims.len();
        if r.len() < dims + 3 || (r.len() - dims - 3) % 4 != 0 {
            return bad("wrong row width");
        }
        let b = r.split_off(dims);
        let mut inserted = false;
        let a = groups.entry(r, || {
            inserted = true;
            b.clone()
        });
        if !inserted {
            for i in 0..3 {
                increment(&mut a[i], b[i].as_i64().unwrap_or(0));
            }
            for i in (3..a.len()).step_by(4) {
                let count = b[i + 1].as_i64().unwrap_or(0);
                if count != 0 {
                    merge_measure(&mut a[i..i + 4], &b[i], count, &b[i + 2], &b[i + 3]);
                }
            }
        }
    }
    // Only distinct groups retain memory: check as their number grows.
    if groups.rows.len() > before && groups.rows.len() % 4096 == 0 {
        store::headroom("/ingest/batch")?;
    }
    Ok(())
}

/// Folds the days of every closed month into one segment per month.
pub(crate) fn seal_months(tenant: &Path, state: &mut Value, now: i64) -> Res<()> {
    let current = store::month_key(&now.div_euclid(DAY).to_string())?;
    let mut eligible: Vec<String> = ROLLUPS.iter().map(|r| r.view.to_owned()).collect();
    eligible.extend(ROLLUPS.iter().map(|r| derived(r.stream)));
    eligible.push(ERROR_HOURS.into());
    for stream in eligible {
        let mut months = std::collections::BTreeMap::<String, Vec<String>>::new();
        for day in store::periods(state, &stream) {
            if day != "unknown" && !day.starts_with("m-") {
                let month = store::month_key(&day)?;
                if month < current {
                    months.entry(month).or_default().push(day);
                }
            }
        }
        let states = stream.starts_with("hours_") || stream == ERROR_HOURS;
        for (month, mut days) in months {
            days.sort_by_key(|day| day.parse::<i64>().unwrap_or(0));
            let mut sealed = store::Part::create(tenant, &stream, &month)?;
            for day in &days {
                let parts = store::part_names(state, &stream, day);
                if states {
                    let mut groups = Groups::new();
                    for part in &parts {
                        store::read_part(tenant, part, |row| merge_state(&stream, &mut groups, row))?;
                    }
                    for row in groups.into_rows() {
                        sealed.push(&row)?;
                    }
                } else {
                    for part in &parts {
                        store::read_part(tenant, part, |row| sealed.push(&row))?;
                    }
                }
            }
            sealed.seal(state)?;
            if let Some(periods) = state["parts"][&stream].as_object_mut() {
                for day in &days {
                    periods.remove(day);
                }
            }
        }
    }
    Ok(())
}

/// Reads imported hourly results and fills their uncovered groups from native
/// states. Each group retains its own measurement denominator across segments.
pub(crate) fn scan_view(
    tenant: &Path,state: &Value,spec:&store::Rollup,projection:&[&str],
    start:i64,end:Option<i64>,mut visit:impl FnMut(i64,&[Value])
) -> Res<()> {
    use std::collections::BTreeSet;
    let dims=1+spec.dims.len();
    let columns = store::columns(spec.view)?;
    let names:Vec<_>=columns.iter().map(|(name,_)|name.as_str()).collect();
    let indices=projection.iter().map(|col|names.iter().position(|name|name==col).ok_or_else(||Fail::Bad("invalid hourly column".into()))).collect::<Res<Vec<_>>>()?;
    let emit=|time:i64,row:&[Value],visit:&mut dyn FnMut(i64,&[Value])|{
        let projected=indices.iter().map(|&i|row[i].clone()).collect::<Vec<_>>();
        visit(time,&projected);
    };
    let cutoff=state["cutoff"].as_i64();
    let absent=store::names(&state["absent_columns"][spec.view]);
    let key=|row:&[Value]| {
        let vals=names[..dims].iter().zip(row).filter(|(k,_)|!absent.iter().any(|a|a==**k)).map(|(_,v)|v).collect::<Vec<_>>();
        serde_json::to_string(&vals).expect("JSON group")
    };
    let mut covered=BTreeSet::new();
    store::scan_physical_window(tenant,state,spec.view,&names,start,end,|time,row|{
        if cutoff.is_some_and(|c|time<c){covered.insert(key(row));}
        let mut row=row.to_vec();
        for (i,(_,kind)) in columns.iter().enumerate() {
            if kind=="NUMERIC" && let Some(n)=row[i].as_str().and_then(|v|v.parse::<f64>().ok()){row[i]=json!(n);}
        }
        emit(time,&row,&mut visit);
    })?;
    let derived=store::derived(spec.stream);
    let source=store::columns(&derived)?;
    let source_names:Vec<_>=source.iter().map(|(name,_)|name.as_str()).collect();
    let mut groups=Groups::new();
    let mut failure=None;
    store::scan_physical_window(tenant,state,&derived,&source_names,start,end,|time,row|{
        if failure.is_none() && !(cutoff.is_some_and(|c|time<c)&&covered.contains(&key(row))) {
            failure=merge_state(&derived,&mut groups,row.to_vec()).err();
        }
    })?;
    if let Some(error)=failure {return Err(error)}
    for row in groups.into_rows() {
        let mut out=row[..dims].to_vec();
        for (name,_) in &columns[dims..] {
            let val=match name.as_str() {
                "count"=>row[dims+1].clone(),"error_count"=>row[dims+2].clone(),
                col=>{
                    let metric=match col {
                        "mean_response_time"=>"response_time","mean_latency"=>"response_latency",
                        "mean_connect_time"=>"response_connect_time","mean_value"=>"metric_value",
                        "mean_http_req_duration"=>"browser_http_req_duration","data_received"=>"browser_data_received",
                        "bytes_in"=>"response_size","bytes_out"=>"request_size",_=>return bad("unknown hourly measurement"),
                    };
                    let at=dims+3+4*spec.metrics.iter().position(|&m|m==metric).ok_or_else(||store::storage("missing hourly measurement"))?;
                    if col.starts_with("mean_"){
                        match (row[at].as_f64(),row[at+1].as_i64()) {
                            (Some(sum),Some(n)) if n!=0=>json!(sum/n as f64),_=>Value::Null,
                        }
                    } else {row[at].clone()}
                }
            };
            out.push(val);
        }
        emit(row[0].as_i64().ok_or_else(||store::storage("missing bucket"))?,&out,&mut visit);
    }
    Ok(())
}
