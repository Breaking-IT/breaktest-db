//! Additive 1s chart states published at the watermark; no raw payload rewrites.
use super::*;
pub(super) type Groups=BTreeMap<(i64,Row),(i64,i64)>;
// Optional bounded accelerator. Raw data remains canonical, including after
// recovery or cache eviction; never infer completeness from this cache.
// Neighbouring seconds usually have the same labels. Share the key across
// 32 slots so a faster producer doesn't evict all prepared chart data while
// waiting for the slowest watermark. Keep one-off keys sparse.
const SLOTS: usize = u32::BITS as usize;
const MAX_PENDING: usize = 8 << 20;
type Total = (i64, i64);
type Slots = [Total; SLOTS];

enum Values {
    One(Total),
    Many(Box<Slots>),
}
struct Series {
    present: u32,
    values: Values,
}
type Window = BTreeMap<Row, Series>;
type Entries = Vec<((i64, Row), Total)>;

#[derive(Default)]
pub(super) struct Pending {
    floor: i64,
    newest: i64,
    bytes: usize,
    windows: BTreeMap<i64, [Window; 2]>,
}

fn key_charge(key: &Row) -> usize {
    128 + key.len() * 24 + key.iter().flatten().map(Vec::len).sum::<usize>()
}

impl Pending {
    pub(super) fn reset_through(&mut self, time: i64) {
        // A later pending second may belong to another producer. Never
        // treat an evicted second as an empty but complete chart.
        self.windows.clear();
        self.bytes = 0;
        self.floor = self.floor.max(time.max(self.newest).div_euclid(1_000_000) * 1_000_000 + 1_000_000);
    }

    fn add(&mut self, time: i64, which: usize, key: Row, value: Total) {
        if time < self.floor { return; }
        let sec = time / 1_000_000;
        let slot = sec as usize % SLOTS;
        self.newest = self.newest.max(time);
        let window = self.windows.entry(sec / SLOTS as i64).or_default();
        let series = window[which].entry(key).or_insert_with_key(|k| {
            self.bytes += key_charge(k);
            Series { present: 0, values: Values::One((0, 0)) }
        });
        let bit = 1u32 << slot;
        if series.present != 0 && series.present != bit
            && let Values::One(old) = series.values
        {
            let mut slots = Box::new([(0, 0); SLOTS]);
            slots[series.present.trailing_zeros() as usize] = old;
            series.values = Values::Many(slots);
            self.bytes += std::mem::size_of::<Slots>();
        }
        // A group containing only nulls is distinct from an absent group.
        series.present |= bit;
        let total = match &mut series.values {
            Values::One(v) => v,
            Values::Many(slots) => &mut slots[slot],
        };
        total.0 += value.0;
        total.1 += value.1;
        if self.bytes > MAX_PENDING {
            self.reset_through(time);
        }
    }

    fn take(&mut self, time: i64) -> Option<(Entries, Entries)> {
        if time < self.floor { return None; }
        let sec = time / 1_000_000;
        let slot = sec as usize % SLOTS;
        let id = sec / SLOTS as i64;
        let mut out = (Entries::new(), Entries::new());
        if let Some(pair) = self.windows.get_mut(&id) {
            for (window, groups) in pair.iter_mut().zip([&mut out.0, &mut out.1]) {
                groups.reserve(window.len());
                window.retain(|key, series| {
                    let bit = 1u32 << slot;
                    if series.present & bit == 0 { return true; }
                    series.present &= !bit;
                    let value = match &series.values {
                        Values::One(v) => *v,
                        Values::Many(slots) => slots[slot],
                    };
                    groups.push(((time, key.clone()), value));
                    if series.present != 0 { return true; }
                    self.bytes -= key_charge(key);
                    if matches!(series.values, Values::Many(_)) {
                        self.bytes -= std::mem::size_of::<Slots>();
                    }
                    false
                });
            }
            if pair.iter().all(Window::is_empty) { self.windows.remove(&id); }
        }
        Some(out)
    }
}
fn add(groups:&mut Groups,t:i64,key:Row,value:Option<i32>) {
    let g=groups.entry((t.div_euclid(1_000_000)*1_000_000,key)).or_default();
    if let Some(v)=value {g.0+=v as i64;g.1+=1;}
}
fn rows(groups:impl IntoIterator<Item=((i64, Row), Total)>)->Vec<Row> {
    groups.into_iter().map(|((t,key),(sum,n))| {let mut r=Vec::with_capacity(key.len()+3);r.push(i64cell(t));r.extend(key);r.extend([i64cell(sum),i64cell(n)]);r}).collect()
}
fn columns(location:bool)->Vec<(String,String)> {
    let names=if location {vec!["time","sampler_name","transaction_name","location","sum","count"]} else {vec!["time","transaction_name","sum","count"]};
    let last=names.len()-2;
    names.into_iter().enumerate().map(|(i,n)|(n.into(),if i==0 || i>=last {"bigint"}else{"text"}.into())).collect()
}
fn write(s: &mut State, loc: impl IntoIterator<Item=((i64, Row), Total)>, tx: impl IntoIterator<Item=((i64, Row), Total)>) {
    let engine = s.engine.as_mut().unwrap();
    let mut totals = BTreeMap::new();
    let loc = rows(loc.into_iter().inspect(|((time, key), (sum, n))| {
        let g = totals.entry((*time, key[2].clone())).or_insert((0, 0));
        g.0 += sum;
        g.1 += n;
    }));
    if !loc.is_empty() {
        let mut cols = columns(false);
        cols[1].0 = "location".into();
        let totals = totals.into_iter().map(|((t, location), v)| ((t, vec![location]), v));
        engine.auxiliary("location_totals_1s", rows(totals), cols);
        engine.auxiliary("request_locations_1s", loc, columns(true));
    }
    let tx = rows(tx);
    if !tx.is_empty() {
        engine.auxiliary("transaction_charts_1s", tx, columns(false));
    }
}
pub(super) fn close(s:&mut State,second:i64) {
    let _profile=crate::engine::profile::span("chart_close");
    if !s.chart_aggregates {return;}
    let start=second*1_000_000;let end=start+1_000_000;
    if let Some((loc,tx))=s.prepared_charts.take(start) {write(s,loc,tx);return;}
    let _fallback = crate::engine::profile::span("chart_raw_fallback");
    let engine=s.engine.as_ref().unwrap();
    let mut by_series=BTreeMap::<usize,(i64,i64)>::new();
    engine.scan_numeric("requests_raw",start,end,&[0,1,6],|r| {
        let g=by_series.entry(r[1].unwrap() as usize).or_default();
        if let Some(v)=r[2] {g.0+=v;g.1+=1;}
    });
    let mut loc=Groups::new();
    for (id,(sum,n)) in by_series {
        let d=&engine.series.rows[id];let key=vec![d[0].clone(),d[1].clone(),d[4].clone()];
        let g=loc.entry((start,key)).or_default();g.0+=sum;g.1+=n;
    }
    let mut tx=Groups::new();
    engine.scan_projected("transactions",start,end,&[0,3,7],|r|add(&mut tx,int64(&r[0]),vec![r[3].clone()],r[7].as_ref().map(|v|i32v(v))));
    write(s,loc,tx);
}
// Prepared outside the run lock; keys are allocated once per series/second,
// never once per late sample. Classify against the current frontier at commit.
pub(super) fn prepare(raw:&[storage::live::PackedRaw],series:&[Row],transactions:&[Row])->(Groups,Groups) {
    let _profile=crate::engine::profile::span("chart_prepare");
    let mut numeric=BTreeMap::<(i64,i32),(i64,i64)>::new();
    for r in raw {let g=numeric.entry((r.time.div_euclid(1_000_000)*1_000_000,r.series)).or_default();if let Some(v)=r.response(){g.0+=v as i64;g.1+=1;}}
    finish_prepared(numeric,series,transactions)
}
pub(super) fn finish_prepared(numeric:BTreeMap<(i64,i32),(i64,i64)>,series:&[Row],transactions:&[Row])->(Groups,Groups) {
    let mut loc=Groups::new();
    for ((t,id),(sum,n)) in numeric {let d=&series[id as usize];let g=loc.entry((t,vec![d[0].clone(),d[1].clone(),d[4].clone()])).or_default();g.0+=sum;g.1+=n;}
    let mut tx=Groups::new();
    for r in transactions {add(&mut tx,int64(&r[0]),vec![r[3].clone()],r[7].as_ref().map(|v|i32v(v)));}
    (loc,tx)
}
pub(super) fn late_prepared(s:&mut State,mut loc:Groups,mut tx:Groups) {
    let _profile=crate::engine::profile::span("chart_late_commit");
    if !s.chart_aggregates {return;}
    let end=s.frontier*1_000_000;
    // Keep corrections for write() and move pending keys directly into the
    // pending windows. An empty row sorts before any key at the frontier.
    for (which, groups) in [&mut loc, &mut tx].into_iter().enumerate() {
        let pending = if groups.first_key_value().is_some_and(|((t, _), _)| *t < end) {
            groups.split_off(&(end, Vec::new()))
        } else {
            std::mem::take(groups)
        };
        for ((t, k), v) in pending {
            s.prepared_charts.add(t, which, k, v);
        }
    }

    write(s,loc,tx);
}
fn matches(q:&Value,names:&[&str],key:&Row)->bool {
    q["filters"].as_object().is_none_or(|filters| filters.iter().all(|(name,wanted)| {
        let actual=names.iter().position(|&n|n==name).map(|i| {
            if name=="location" {json!(text(&key[i]).filter(|s|!s.is_empty()).unwrap_or_else(||"Unknown".into()))}else{json!(text(&key[i]))}
        }).unwrap_or(Value::Null);
        wanted.as_array().map_or(wanted==&actual,|v|v.contains(&actual))
    }))
}
pub(super) fn query(s:&State,q:&Value)->Result<Value> {
    let engine=s.engine.as_ref().ok_or("409 engine")?;
    let start=q["start_us"].as_i64().unwrap();let end=q["end_us"].as_i64().unwrap();
    let width=q["bucket_us"].as_i64().filter(|&w|w>0).ok_or("400 bucket_us")?;
    let location=q["table"]=="request_locations";
    let left=((start+999_999)/1_000_000)*1_000_000;
    let right=(end/1_000_000*1_000_000).min(s.frontier*1_000_000);
    let use_agg=s.chart_aggregates && q["force_raw"]!=true && width>=1_000_000 && width%1_000_000==0 && left<right;
    let aggregate_rows=std::cell::Cell::new(0usize);let raw_rows=std::cell::Cell::new(0usize);
    let mut groups=BTreeMap::<(i64,String),(i64,i64)>::new();
    let location_only=location && q["filters"].as_object().is_none_or(|f|f.keys().all(|k|k=="location"));
    let mut add=|t:i64,key:Row,sum:i64,n:i64| {
        let names=if location {vec!["sampler_name","transaction_name","location"]}else{vec!["transaction_name"]};
        if !matches(q,&names,&key) {return;}
        let name=text(key.last().unwrap()).filter(|s|!s.is_empty()).unwrap_or_else(||"Unknown".into());
        let k=(t.div_euclid(width)*width,name);
        let g=groups.entry(k).or_default();g.0+=sum;g.1+=n;
    };
    if use_agg {
        engine.scan_range(if location_only {"location_totals_1s"}else if location {"request_locations_1s"}else{"transaction_charts_1s"},left,right,|r| {
            aggregate_rows.set(aggregate_rows.get()+1);let n=r.len();
            let key=if location_only {vec![None,None,r[1].clone()]}else{r[1..n-2].to_vec()};
            add(int64(&r[0]),key,int64(&r[n-2]),int64(&r[n-1]));
        });
    }
    let ranges=if use_agg {vec![(start,left.min(end)),(right.max(start),end)]} else {vec![(start,end)]};
    for (a,b) in ranges.into_iter().filter(|(a,b)|a<b) {
        if location {
            // Precompute filters and labels once; the raw tail groups integer series IDs.
            let mut labels=Vec::<Row>::new();let mut locations=BTreeMap::<String,usize>::new();
            let ids:Vec<_>=engine.series.rows.iter().map(|d| {
                let key=vec![d[0].clone(),d[1].clone(),d[4].clone()];
                if !matches(q,&["sampler_name","transaction_name","location"],&key) {return None;}
                let name=text(&d[4]).filter(|x|!x.is_empty()).unwrap_or_else(||"Unknown".into());
                Some(*locations.entry(name).or_insert_with(|| {let id=labels.len();labels.push(key);id}))
            }).collect();
            // Short, dense charts use bounded numeric buckets, without allocating a
            // row/cell or searching a tree for every sample. Keep a sparse fallback
            // for wide ranges or many locations; neither path changes resolution.
            let first=a.div_euclid(width);let count=(b-1).div_euclid(width)-first+1;
            let dense_size=(count as usize).checked_mul(labels.len()).filter(|n|*n<=200_000);
            let mut dense=dense_size.map(|n|vec![(0i64,0i64,false);n]);
            let mut raw=BTreeMap::<(i64,usize),(i64,i64)>::new();
            let common=ids.first().copied().flatten().filter(|id|ids.iter().all(|x|*x==Some(*id)));
            let columns:&[usize]=if common.is_some() {&[0,6]}else{&[0,1,6]};
            engine.scan_numeric("requests_raw",a,b,columns,|r| {
                raw_rows.set(raw_rows.get()+1);
                let Some(id)=common.or_else(||ids[r[1].unwrap() as usize]) else {return;};
                let time=r[0].unwrap().div_euclid(width);let value=r[r.len()-1];
                if let Some(buckets)=dense.as_mut() {
                    let g=&mut buckets[(time-first) as usize*labels.len()+id];g.2=true;
                    if let Some(v)=value {g.0+=v;g.1+=1;}
                } else {
                    let k=(time*width,id);
                    let g=raw.entry(k).or_default();if let Some(v)=value {g.0+=v;g.1+=1;}
                }
            });
            if let Some(buckets)=dense {
                for (i,(sum,n,present)) in buckets.into_iter().enumerate() {
                    if present {add((first+(i/labels.len()) as i64)*width,labels[i%labels.len()].clone(),sum,n);}
                }
            } else {
                for ((t,id),(sum,n)) in raw {add(t,labels[id].clone(),sum,n);}
            }
        } else {
            engine.scan_projected("transactions",a,b,&[0,3,7],|r| {raw_rows.set(raw_rows.get()+1);add(int64(&r[0]),vec![r[3].clone()],r[7].as_ref().map_or(0,|v|i32v(v) as i64),i64::from(r[7].is_some()));});
        }
    }
    Ok(json!({"read_stats":{"aggregate_rows":aggregate_rows.get(),"raw_rows":raw_rows.get()},"coverage":{"frontier_us":s.frontier*1_000_000,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown},"columns":["time",if location {"location"}else{"transaction_name"},"sum","count"],"rows":groups.into_iter().map(|((t,name),(sum,n))|json!([t,name,sum,n])).collect::<Vec<_>>()}))
}

#[test]
fn mixed_corrections_merge_pending_keys_and_charge_each_once() {
    let dir = std::env::temp_dir().join(format!("bt-chart-merge-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(
        &dir,
        json!({"epochs":[1],"run_id":"chart","block_seconds":10}),
    )
    .unwrap();
    s.checkpoint().unwrap();
    s.close(0, vec![]).unwrap();
    let loc = vec![Some(b"sample".to_vec()), None, Some(b"remote".to_vec())];
    let tx = vec![Some(b"transaction".to_vec())];
    let groups = |key: &Row| {
        Groups::from([
            ((0, key.clone()), (12, 1)),
            ((1_000_000, key.clone()), (7, 1)),
        ])
    };
    for _ in 0..2 {
        late_prepared(&mut s, groups(&loc), groups(&tx));
        let p = &s.prepared_charts;
        assert_eq!(p.windows.len(), 1);
        assert_eq!(p.bytes, key_charge(&loc) + key_charge(&tx));
    }
    let (locations, transactions) = s.prepared_charts.take(1_000_000).unwrap();
    assert_eq!(locations, [((1_000_000, loc), (14, 2))]);
    assert_eq!(transactions, [((1_000_000, tx), (14, 2))]);
    assert_eq!(s.prepared_charts.bytes, 0);
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn staggered_producers_keep_prepared_seconds_within_budget() {
    let mut pending = Pending::default();
    let keys: Vec<Row> = (0..160).map(|id| vec![
        Some(format!("get /catalog/items/{id}").into_bytes()),
        Some(b"browse".to_vec()),
        Some(b"east".to_vec()),
    ]).collect();
    // Two sources advance far beyond the closing watermark. The second
    // sends out of order, with some groups having no non-null observations.
    for sec in 0..750 {
        for key in &keys {
            pending.add(sec * 1_000_000, 0, key.clone(), (11, 1));
        }
    }
    for sec in (0..750).rev() {
        for key in &keys {
            pending.add(sec * 1_000_000, 0, key.clone(), (13, 1));
        }
        if sec % 2 == 1 {
            pending.add(sec * 1_000_000, 1, vec![None], (0, 0));
        }
    }
    assert!(pending.bytes <= MAX_PENDING);
    for sec in 0..750 {
        let t = sec * 1_000_000;
        let (loc, tx) = pending.take(t).expect("no raw fallback for repeated labels");
        assert_eq!(loc.len(), keys.len());
        assert!(loc.iter().all(|((time, _), v)| *time == t && *v == (24, 2)));
        if sec % 2 == 1 {
            assert_eq!(tx, [((t, vec![None]), (0, 0))]);
        } else {
            assert!(tx.is_empty());
        }
    }
    assert!(pending.windows.is_empty());
    assert_eq!(pending.bytes, 0);
}

#[test]
fn overflow_invalidates_later_seconds_from_other_producers() {
    let mut pending = Pending::default();
    pending.add(42_000_000, 0, vec![None], (2, 1));
    for id in 0..9000 {
        pending.add(1_000_000, 1, vec![i64cell(id), Some(vec![0; 1024])], (1, 1));
    }
    pending.add(42_000_000, 0, vec![None], (5, 1));
    assert!(pending.take(42_000_000).is_none());
    pending.add(43_000_000, 0, vec![None], (7, 1));
    assert_eq!(pending.take(43_000_000).unwrap().0, [((43_000_000, vec![None]), (7, 1))]);
}
