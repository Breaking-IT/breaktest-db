//! Same result fields as PostgreSQL transactions_run_aggregated, before API rounding.
use super::*;
#[derive(Default)]
struct Group { count:i64, failed:i64, hist:BTreeMap<i32,u64>, seconds:BTreeMap<i64,i64> }
impl Group {
    fn add(&mut self,t:i64,ok:Option<bool>,rt:Option<i32>) {
        self.count+=1;self.failed+=i64::from(ok==Some(false));
        if ok==Some(true) {
            let second=t.div_euclid(1_000_000);
            *self.seconds.entry(second).or_default()+=1;
            if let Some(rt)=rt {
                *self.hist.entry(rt).or_default()+=1;
            }
        }
    }
    fn row(&self,run:&Value,name:&str)->Value {
        let mut window=std::collections::VecDeque::new();let(mut total,mut peak)=(0i64,0i64);
        for (&t,&n) in &self.seconds {
            while window.front().is_some_and(|&(old,_)|old<t-59) {let (_,n)=window.pop_front().unwrap();total-=n;}
            window.push_back((t,n));total+=n;peak=peak.max(total);
        }
        let n:u64=self.hist.values().sum();
        let sum:i128=self.hist.iter().map(|(&v,&n)|v as i128*n as i128).sum();
        // AVG(integer) is numeric in PG, then cast to the table's float8 column.
        let mut mean=indexed::DecimalMean::default();
        mean.merge_state(&vec![Some(sum.to_string().into_bytes()),i32cell(0),i64cell(n as i64)]);
        let avg=mean.decimal().map(|s|s.parse::<f64>().unwrap());
        let percentiles=stats::percentiles(&self.hist);
        json!([run,name,self.hist.first_key_value().map(|(&v,_)|v as f64),avg,
            percentiles[0],percentiles[1],percentiles[2],percentiles[3],percentiles[4],
            self.hist.last_key_value().map(|(&v,_)|v as f64),peak as f64,self.count,self.failed])
    }
}
#[derive(Default)]
pub(super) struct Groups(BTreeMap<String, Group>);

impl Groups {
    pub(super) fn add(&mut self, row: &Row) {
        let Some(bytes) = row[3].as_deref() else { return };
        let name = std::str::from_utf8(bytes).unwrap();
        self.add_named(name, int64(&row[0]), row[4].as_ref().map(|v| v[0] != 0), row[7].as_ref().map(|v| i32v(v)));
    }

    fn add_named(&mut self, name: &str, t: i64, ok: Option<bool>, rt: Option<i32>) {
        match self.0.get_mut(name) {
            Some(group) => group,
            None => self.0.entry(name.to_owned()).or_default(),
        }.add(t, ok, rt);
    }

    pub(super) fn finish(self, s: &State) -> Value {
        let groups = self.0;
        json!({"columns":["run_id","transaction_name","min_response_time","avg_response_time","p50_response_time","p75_response_time","p90_response_time","p95_response_time","p99_response_time","max_response_time","max_rpm","count","failed_count"],
        "rows":groups.iter().map(|(name,g)|g.row(&s.config["run_id"],name)).collect::<Vec<_>>()})
    }
}

/// Merge integer states before deriving percentiles and rolling peaks. A
/// second may span any number of blocks, even when their times overlap.
#[derive(Default)]
pub(super) struct Sealed {
    pub bounds: Option<(i64, i64)>,
    pub groups: Groups,
    places: std::collections::BTreeSet<String>,
    missing_place: bool,
}

impl Sealed {
    fn include(&mut self, first: i64, last: i64) {
        self.bounds = Some(self.bounds.map_or((first, last),
            |(lo, hi)| (lo.min(first), hi.max(last))));
    }

    fn merge(&mut self, other: Self) {
        if let Some((lo, hi)) = other.bounds { self.include(lo, hi); }
        self.missing_place |= other.missing_place;
        self.places.extend(other.places);
        for (name, group) in other.groups.0 {
            let dst = self.groups.0.entry(name).or_default();
            dst.count += group.count;
            dst.failed += group.failed;
            for (rt, n) in group.hist { *dst.hist.entry(rt).or_default() += n; }
            for (sec, n) in group.seconds { *dst.seconds.entry(sec).or_default() += n; }
        }
    }

    pub(super) fn locations(&self) -> impl Iterator<Item=Option<String>> + '_ {
        self.missing_place.then_some(None).into_iter().chain(self.places.iter().cloned().map(Some))
    }
}

pub(super) fn sealed(plan: &storage::live::ScanPlan, index:Option<&LiveIndex>) -> Sealed {
    if let Some(summary)=index.and_then(|i|i.cache.finish(&i.groups,plan)) {return summary;}
    let Some(ranges) = plan.sealed_ranges() else {
        let mut acc = Sealed::default();
        plan.scan(0, i64::MAX, |row| {
            let time = int64(&row[0]);
            acc.include(time, time);
            match text(&row[2]) {
                Some(place) => { acc.places.insert(place); }
                None => acc.missing_place = true,
            }
            acc.groups.add(&row);
        });
        return acc;
    };
    let ranges: Vec<_> = ranges.collect();
    // Bound per-run scratch and partial aggregates. Small runs stay serial.
    let grant = crate::engine::memory::query::workers((ranges.len() / 8).min(4), 64);
    let workers = grant.width;
    reduce_ranges(&ranges, workers)
}

fn reduce_ranges(ranges: &[(std::path::PathBuf, u64, u64)], workers: usize) -> Sealed {
    let scan = |part: &[(std::path::PathBuf, u64, u64)]| {
        let mut acc = Sealed::default();
        for (file, offset, end) in part {
            codec::read_transaction_summary(file, *offset, *end, |t, location, name, ok, rt| {
                acc.include(t, t);
                match location {
                    Some(loc) if !acc.places.contains(loc) => { acc.places.insert(loc.to_owned()); }
                    None => acc.missing_place = true,
                    _ => {}
                }
                if let Some(name) = name { acc.groups.add_named(name, t, ok, rt); }
            });
        }
        acc
    };
    if workers == 1 || ranges.is_empty() { return scan(ranges); }
    std::thread::scope(|scope| {
        let mut parts = ranges.chunks(ranges.len().div_ceil(workers));
        let first = parts.next().unwrap();
        let jobs: Vec<_> = parts.map(|part| scope.spawn(move || scan(part))).collect();
        let mut total = scan(first);
        for job in jobs { total.merge(job.join().unwrap()); }
        total
    })
}

pub(super) fn calculate(s:&State)->Result<Value> {
    let engine=s.engine.as_ref().ok_or("409 shared engine required")?;
    let mut groups = Groups::default();
    engine.scan_projected("transactions",0,i64::MAX,&[0,3,4,7],|r| groups.add(&r));
    Ok(groups.finish(s))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parallel_transaction_summary_matches_rows_across_overlapping_blocks() {
        let root = std::env::temp_dir().join(format!("bt-tx-parts-{}", now_inc()));
        fs::create_dir(&root).unwrap();
        let config = json!({"epochs":[1],"run_id":"parts","origin_us":0,"block_seconds":10});
        let s = State::empty(&root, config).unwrap();
        let cols = columns(&[
            ("time", "timestamp with time zone"), ("run_id", "text"), ("location", "text"),
            ("transaction_name", "text"), ("success", "boolean"), ("request_size", "integer"),
            ("response_size", "integer"), ("response_time", "integer"),
        ]);
        let mut ranges = Vec::new();
        let mut expected = Groups::default();
        for part in 0..9 {
            let path = root.join(format!("test-{part}"));
            let mut rows = vec![];
            for second in 0..70 {
                let r = vec![
                    i64cell(second * 1_000_000 + part), Some(b"parts".to_vec()),
                    (part != 0).then(|| b"east".to_vec()),
                    (part != 8).then(|| b"checkout".to_vec()),
                    (second != 1).then(|| vec![u8::from(second % 8 != 0)]),
                    None, None, if second == 2 { None } else { i32cell((second - part) as i32) },
                ];
                expected.add(&r);
                rows.push(r);
            }
            codec::write(&mut File::create(&path).unwrap(), &rows, &cols, 1);
            let length = fs::metadata(&path).unwrap().len();
            ranges.push((path, 0, length));
        }
        let expected = expected.finish(&s);
        for workers in [1, 2, 4] {
            let result = reduce_ranges(&ranges, workers);
            assert_eq!(result.bounds, Some((0, 69_000_008)));
            assert_eq!(result.locations().collect::<Vec<_>>(), vec![None, Some("east".to_owned())]);
            assert_eq!(result.groups.finish(&s), expected);
        }
        drop(s);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn saved_charts_match_raw_edges_restarts_and_legacy_bundles() {
        let config = json!({"epochs":[1],"run_id":"saved","origin_us":0,"block_seconds":10});
        let root = std::env::temp_dir().join(format!("bt-saved-tx-{}",now_inc()));
        fs::create_dir(&root).unwrap();
        let mut s = State::empty(&root, config.clone()).unwrap();
        let row = |t, name:Option<&str>, ok:Option<u8>, rt:Option<i32>| vec![
            i64cell(t), Some(b"saved".to_vec()), None, name.map(|n| n.as_bytes().to_vec()),
            ok.map(|v| vec![v]), None, None, rt.map(|v| v.to_be_bytes().to_vec()),
        ];
        let columns = crate::schema::builtins().get("transactions").unwrap().layout();
        for rows in [
            vec![row(10,None,None,None), row(1_000_000,Some("a"),Some(1),Some(0)),
                 row(1_999_999,Some("a"),Some(0),Some(17)), row(90_000_000,Some("b"),None,Some(3))],
            vec![row(1_000_100,Some("a"),Some(1),None), row(1_000_000,None,Some(0),Some(-1)),
                 row(61_000_001,Some("b"),Some(1),Some(5)), row(61_000_002,Some("b"),Some(0),Some(7))],
        ] {
            index_rows(&mut s,&rows);
            s.engine.as_mut().unwrap().auxiliary("transactions",rows,columns.clone());
            // Exercise the sealed reader before checkpointing, first with a
            // buffered tail alone and then with both disk and buffered rows.
            let expected = calculate(&s).unwrap();
            let timings = pooled::timings(&s).unwrap();
            s.sealed = true;
            let plan = s.engine.as_ref().unwrap()
                .plan_projected("transactions", 0, i64::MAX, &[0, 2, 3, 4, 7]);
            assert!(plan.sealed_ranges().is_none());
            let tx = sealed(&plan, s.transaction_index.get());
            assert_eq!(tx.bounds, Some((10, 90_000_000)));
            assert_eq!(tx.locations().collect::<Vec<_>>(), vec![None]);
            assert_eq!(tx.groups.finish(&s), expected);
            assert_eq!(pooled::timings(&s).unwrap(), timings);
            s.sealed = false;
            s.checkpoint().unwrap();
        }
        let mut queries = Vec::new();
        for (start,end) in [(1,61_000_002),(0,91_000_000),(1_000_000,2_000_000),
                            (1_000_100,1_999_999),(1,10),(10,11),(90_000_000,90_000_001)] {
            for (width, origin) in [(1_000_000,0),(0,123),(5_000_000,1_000_000),
                                    (2_000_000,10),(50_000,0)] {
                let q = json!({"table":"transaction_live","start_us":start,"end_us":end,
                               "bucket_us":width,"bucket_origin_us":origin});
                let raw = s.read(&q).unwrap();
                queries.push((q,raw["rows"].clone()));
            }
        }
        s.control("/seal",json!({"incarnation":s.inc,"before_us":0,
            "allow_incomplete":true,"compact":true})).unwrap();
        drop(s);
        let mut restored = State::restore_mode(&root,config,false).unwrap();
        assert!(restored.transaction_index.get().is_some());
        for indexed in [true,false] {
            if !indexed { restored.transaction_index.clear(); }
            for _ in 0..2 {
                for (q,expected) in &queries {
                    let result = restored.read(q).unwrap();
                    assert_eq!(&result["rows"],expected,"{q}");
                    assert_eq!(result["coverage"]["sealed"],true);
                }
            }
            assert_eq!(restored.saved_transactions.get().is_none(), indexed);
        }
        drop(restored);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn invalid_or_oversized_seconds_are_not_served() {
        let mut index = LiveIndex::default();
        assert!(index.encode().is_none());
        assert!(LiveIndex::decode(&Value::Null).is_none());
        assert!(LiveIndex::decode(&json!("not json")).is_none());
        index.charge = INDEX_LIMIT;
        assert!(index.entry((0,None)).is_none());
        let mut value = Live::default();
        value.sample(Some(true), Some(42));
        let entry = ((0,Some("name")),value);
        let duplicate = serde_json::to_string(&[&entry,&entry]).unwrap();
        assert!(LiveIndex::decode(&json!(duplicate)).is_none());
    }
    #[test]
    fn transaction_summary_exceeds_former_64_mib_state_without_dropping_rows() {
        let root=std::env::temp_dir().join(format!("bt-large-transactions-{}",now_inc()));fs::create_dir(&root).unwrap();
        let mut s=State::empty(&root,json!({"epochs":[1],"run_id":"large","origin_us":0,"block_seconds":10})).unwrap();
        let columns=vec![("time","timestamp with time zone"),("run_id","text"),("location","text"),("transaction_name","text"),("success","boolean"),("request_size","integer"),("response_size","integer"),("response_time","integer")].into_iter().map(|(a,b)|(a.into(),b.into())).collect::<Vec<_>>();
        for batch in 0..60 {
            let rows=(0..10_000).map(|j| {let i=batch*10_000+j;vec![i64cell(0),Some(b"large".to_vec()),Some(b"loc".to_vec()),Some(b"tx".to_vec()),Some(vec![1]),i32cell(1),i32cell(2),i32cell(i)]}).collect();
            s.engine.as_mut().unwrap().auxiliary("transactions",rows,columns.clone());
        }
        let result=calculate(&s).unwrap();let row=&result["rows"][0];
        assert_eq!(row[11],600_000);assert_eq!(row[4],299_999.5);assert_eq!(row[9],599_999.0);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn success_nulls_interpolation_and_rolling_boundary() {
        let mut g=Group::default();
        g.add(0,Some(true),Some(0));g.add(59_999_999,Some(true),Some(1));
        g.add(60_000_000,Some(true),Some(1));g.add(60_000_001,Some(true),None);
        g.add(60_000_002,Some(false),Some(900));g.add(60_000_003,None,Some(999));
        let r=g.row(&json!("run"),"tx");
        assert_eq!(r[3].as_f64(),Some(0.6666666666666666));
        assert_eq!(&r.as_array().unwrap()[4..9],vec![json!(1.0);5].as_slice());
        assert_eq!(r[10],3.0);assert_eq!(r[11],6);assert_eq!(r[12],1);
        let mut failed=Group::default();failed.add(0,Some(false),Some(3));
        let r=failed.row(&json!("run"),"failed");assert!(r.as_array().unwrap()[2..10].iter().all(Value::is_null));assert_eq!(r[10],0.0);
        let mut fractional=Group::default();fractional.add(0,Some(true),Some(10));fractional.add(0,Some(true),Some(11));
        let r=fractional.row(&json!("run"),"tx");assert_eq!(r[4],10.5);assert_eq!(r[5],10.75);assert_eq!(r[8],10.99);
    }
}

// Live charts/tables need small grouped reductions, never raw transaction JSON.
pub(super) fn live(s:&State,q:&Value)->Result<Value> {
    if let Some(plan)=minute_plan(s,q)? {return plan();}
    let engine=s.engine.as_ref().unwrap();
    let coverage=json!({"frontier_us":s.frontier*1_000_000,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown});
    if !s.sealed {
        return live_with(q, &mut |start,end,consume| engine.scan_projected("transactions", start, end, &LIVE_COLUMNS, consume), coverage, None);
    }
    let start = q["start_us"].as_i64().ok_or("400 start_us")?;
    let end = q["end_us"].as_i64().ok_or("400 end_us")?;
    let width = q["bucket_us"].as_i64().ok_or("400 bucket_us")?;
    let aligned = index_aligned(width, bucket_origin(q)?);
    let (left, right) = whole_seconds(start, end);
    let index = s.transaction_index.get().filter(|i| !i.groups.is_empty())
        .or_else(|| {
            let cache = s.saved_transactions.get()?.as_ref()?;
            (cache.start <= left && right <= cache.end).then_some(&cache.index)
        });
    let snapshot = index.filter(|_| aligned).map(|i| i.snapshot(left, right));

    // Older, read-only bundles have no persisted seconds. Keep one bounded
    // projection from a broad chart, without scanning beyond its requested
    // range. Never treat a partial edge second as a complete bucket.
    let warm = aligned && right - left >= 60_000_000 && index.is_none()
        && s.saved_transactions.get().is_none();
    let mut pending = warm.then(LiveIndex::default);
    let result = reduce(q, coverage, snapshot, |a, b, groups, bucket| {
        let mut flush = |(at, name): (i64, Option<String>), stats: Live| {
            if left <= at && at < right {
                if let Some(cache) = pending.as_mut() {
                    if let Some(entry) = cache.entry((at, name.clone())) {
                        entry.merge(&stats);
                    } else {
                        pending = None;
                    }
                }
            }
            groups.entry((bucket(at), name)).or_default().merge(&stats);
        };
        // A whole-second group can be merged into any aligned chart. For
        // other widths and shifted origins, group directly at the exact width.
        let mut last: Option<((i64, Option<String>), Live)> = None;
        engine.scan_transaction_timings(a, b, |t, name, ok, rt| {
            let at = if aligned { t.div_euclid(SECOND) * SECOND } else { bucket(t) };
            if last.as_ref().is_none_or(|((time, label), _)| *time != at || label.as_deref() != name) {
                if let Some((key, stats)) = last.take() { flush(key, stats); }
                last = Some(((at, name.map(str::to_owned)), Live::default()));
            }
            last.as_mut().unwrap().1.sample(ok, rt);
        });
        if let Some((key, stats)) = last { flush(key, stats); }
    })?;
    if warm {
        // Concurrent first reads may finish in either order. Only publish a
        // successful scan, or remember that the memory budget was exceeded.
        let _ = s.saved_transactions.set(pending.map(|index| SavedRange {start:left, end:right, index}));
    }
    Ok(result)
}

const SECOND: i64 = 1_000_000;
pub(super) struct SavedRange {
    start: i64,
    end: i64,
    index: LiveIndex,
}

pub(super) fn whole_seconds(start: i64, end: i64) -> (i64, i64) {
    let left = ((start + SECOND - 1) / SECOND * SECOND).min(end);
    (left, (end / SECOND * SECOND).max(left))
}

pub(super) const LIVE_COLUMNS:[usize;4]=[0,3,4,7];
pub(super) fn bucket_origin(q:&Value)->Result<i64> {
    match q.get("bucket_origin_us") {None|Some(Value::Null)=>Ok(0),Some(v)=>v.as_i64().ok_or_else(||"400 bucket_origin_us".into())}
}
/// The 1s transaction index can serve a query only when its buckets are unions of
/// whole, aligned seconds.
pub(super) fn index_aligned(width:i64,origin:i64)->bool {
    width==0 || (width>0 && width%1_000_000==0 && origin.rem_euclid(1_000_000)==0)
}
#[derive(Default,Clone,serde::Serialize,serde::Deserialize)]
pub(super) struct Live {count:i64,passed:i64,failed:i64,n:i64,sum:i64,min:Option<i32>,max:Option<i32>}
impl Live {
    fn add(&mut self,r:&Row) {
        self.sample(r[4].as_ref().map(|v| v[0] != 0), r[7].as_ref().map(|v| i32v(v)));
    }
    fn sample(&mut self, ok: Option<bool>, rt: Option<i32>) {
        self.count += 1;
        self.passed += i64::from(ok == Some(true));
        self.failed += i64::from(ok == Some(false));
        if let Some(x) = rt {
            self.sum += i64::from(x);
            self.n += 1;
            self.min = Some(self.min.map_or(x, |v| v.min(x)));
            self.max = Some(self.max.map_or(x, |v| v.max(x)));
        }
    }
    fn merge(&mut self,b:&Self) {self.count+=b.count;self.passed+=b.passed;self.failed+=b.failed;self.n+=b.n;self.sum+=b.sum;if let Some(v)=b.min {self.min=Some(self.min.map_or(v,|a|a.min(v)));}if let Some(v)=b.max {self.max=Some(self.max.map_or(v,|a|a.max(v)));}}
}
pub(super) type LiveGroups=BTreeMap<(i64,Option<String>),Live>;
#[derive(Default)]
pub(super) struct LiveIndex {groups:LiveGroups,charge:usize,cache:incremental::Cache}

/// The sealed per-second index, decoded on first use. Read-only reopen
/// would otherwise parse megabytes that minute plans usually make
/// unnecessary; every access still observes exactly the decoded value.
#[derive(Default)]
pub(super) struct LazyIndex {
    encoded: std::sync::Mutex<Option<Value>>,
    decoded: std::sync::OnceLock<Option<LiveIndex>>,
}
impl LazyIndex {
    pub(super) fn ready(index: Option<LiveIndex>) -> Self {
        Self { encoded: Default::default(), decoded: std::sync::OnceLock::from(index) }
    }
    pub(super) fn encoded(value: Value) -> Self {
        Self { encoded: std::sync::Mutex::new(Some(value)), decoded: Default::default() }
    }
    pub(super) fn get(&self) -> Option<&LiveIndex> {
        self.decoded.get_or_init(|| {
            let value = self.encoded.lock().unwrap_or_else(|p| p.into_inner()).take()?;
            LiveIndex::decode(&value)
        }).as_ref()
    }
    pub(super) fn get_mut(&mut self) -> Option<&mut LiveIndex> {
        self.get();
        self.decoded.get_mut().unwrap().as_mut()
    }
    pub(super) fn clear(&mut self) {
        *self = Self::ready(None);
    }
}
mod incremental;
const INDEX_LIMIT: usize = 32 * 1024 * 1024;

impl LiveIndex {
    fn entry(&mut self, key: (i64, Option<String>)) -> Option<&mut Live> {
        use std::collections::btree_map::Entry;
        match self.groups.entry(key) {
            Entry::Occupied(e) => Some(e.into_mut()),
            Entry::Vacant(e) => {
                self.charge += 256 + e.key().1.as_ref().map_or(0, String::len);
                (self.charge <= INDEX_LIMIT).then(|| e.insert(Live::default()))
            }
        }
    }

    // One string keeps the checkpoint's JSON tree compact when the manifest
    // is cloned and hashed. The checkpoint already provides zstd and SHA-256.
    pub(super) fn encode(&self) -> Option<Value> {
        if self.groups.is_empty() || self.charge > INDEX_LIMIT { return None; }
        let bytes = serde_json::to_string(&self.groups.iter().collect::<Vec<_>>()).ok()?;
        (bytes.len() <= INDEX_LIMIT).then_some(Value::String(bytes))
    }

    pub(super) fn decode(value: &Value) -> Option<Self> {
        let bytes = value.as_str().filter(|s| s.len() <= INDEX_LIMIT)?;
        let entries: Vec<((i64, Option<String>), Live)> = serde_json::from_str(bytes).ok()?;
        if entries.is_empty() || entries.len() > INDEX_LIMIT / 256 { return None; }
        let mut index = Self::default();
        for (key, stats) in entries {
            if key.0 % SECOND != 0 || stats.count <= 0
                || !(0..=stats.count).contains(&stats.n)
                || !(0..=stats.count).contains(&stats.passed)
                || !(0..=stats.count - stats.passed).contains(&stats.failed)
                || index.groups.contains_key(&key)
            {
                return None;
            }
            *index.entry(key)? = stats;
        }
        Some(index)
    }

    pub(super) fn snapshot(&self,start:i64,end:i64)->LiveGroups {self.groups.range((start,None)..(end,None)).map(|(k,v)|(k.clone(),v.clone())).collect()}
}
pub(super) use incremental::{Prepared, prepare};
pub(super) fn apply_prepared(s: &mut State, prepared: &Prepared) {
    if s.config[MINUTES] == true
        && s.transaction_minutes
            .as_mut()
            .is_some_and(|m| !incremental::apply_prepared_minutes(m, prepared))
    {
        s.transaction_minutes = None;
    }
    if s.transaction_index
        .get_mut()
        .is_some_and(|index| incremental::apply_prepared_index(index, prepared).is_none())
    {
        s.transaction_index.clear();
    }
}
#[cfg(test)]
pub(super) fn index_rows(s:&mut State,rows:&[Row]) {
    if s.config[MINUTES] == true && s.transaction_minutes.as_mut().is_some_and(|m| !m.update(rows)) {
        s.transaction_minutes = None;
    }
    if s.transaction_index.get_mut().is_some_and(|index| incremental::update(index,rows).is_none()) {
        s.transaction_index.clear();
    }
}

/// Shared by the locked path and the plan read after the run lock is released.
pub(super) fn live_with(q:&Value,scan:&mut dyn FnMut(i64,i64,&mut dyn FnMut(Row)),coverage:Value,index:Option<LiveGroups>)->Result<Value> {
    reduce(q, coverage, index, |a,b,groups,bucket| {
        scan(a,b,&mut |r| {
            let key=(bucket(int64(&r[0])),text(&r[3]));
            groups.entry(key).or_default().add(&r);
        });
    })
}

fn reduce(q: &Value, coverage: Value, index: Option<LiveGroups>,
          mut scan: impl FnMut(i64, i64, &mut LiveGroups, &dyn Fn(i64) -> i64)) -> Result<Value> {
    let start=q["start_us"].as_i64().ok_or("400 start_us")?;let end=q["end_us"].as_i64().ok_or("400 end_us")?;
    let width=q["bucket_us"].as_i64().ok_or("400 bucket_us")?;if width<0 {return Err("400 bucket_us".into());}
    // Optional bucket origin: buckets start at `origin + k*width` (e.g. at a test's
    // own start for comparisons) instead of at whole multiples of the width.
    let origin=bucket_origin(q)?;
    let key_of=|t:i64| if width==0 {0} else {(t-origin).div_euclid(width)*width+origin};
    let mut groups=BTreeMap::<(i64,Option<String>),Live>::new();
    let indexed=index.is_some() && index_aligned(width,origin);
    let (left, right) = whole_seconds(start, end);
    if indexed {for ((t,name),g) in index.unwrap() {if t>=left && t<right {groups.entry((key_of(t),name)).or_default().merge(&g);}}}
    let ranges=if indexed && right<=end {vec![(start,left),(right,end)]}else{vec![(start,end)]};
    for (a,b) in ranges.into_iter().filter(|(a,b)|a<b) {
        scan(a, b, &mut groups, &key_of);
    }
    Ok(json!({"columns":["time","transaction_name","count","sum","n","min","max","passed","failed"],"rows":groups.into_iter().map(|((t,name),g)|json!([t,name,g.count,g.sum,g.n,g.min,g.max,g.passed,g.failed])).collect::<Vec<_>>(),"coverage":coverage}))
}

const MINUTE: i64 = 60 * SECOND;
const MINUTES: &str = "transaction_minutes_v1";

// A second independent budget keeps aligned charts fast after the seconds
// index fills. Store replacements only for keys touched since the last cut.
// Late writes replace a minute, so restoring the newest value is sufficient.
#[derive(Default)]
pub(super) struct Minutes {
    index: LiveIndex,
    dirty: std::collections::BTreeSet<(i64, Option<String>)>,
}

impl Minutes {
    // A payload rewrite moves all blocks to the last generation. Replay the
    // original cuts first so an uncovered block still disables this index.
    pub(super) fn rewrite(index: &mut Option<Self>, delta: &mut Value, last: bool) {
        if index.as_mut().is_some_and(|m| !m.restore(delta)) {
            *index = None;
        }
        delta.as_object_mut().unwrap().remove(MINUTES);
        if last && let Some(encoded) = index.take().and_then(|m| m.index.encode()) {
            delta[MINUTES] = encoded;
        }
    }

    #[cfg(test)]
    fn update(&mut self, rows: &[Row]) -> bool {
        for row in rows {
            let key = (int64(&row[0]).div_euclid(MINUTE) * MINUTE, text(&row[3]));
            let Some(group) = self.index.entry(key.clone()) else {
                return false;
            };
            group.add(row);
            self.dirty.insert(key);
            if self.index.charge > INDEX_LIMIT / 4 {
                return false;
            }
        }
        true
    }

    pub(super) fn cut(&mut self, state: &mut Value) {
        if self.dirty.is_empty() {
            return;
        }
        let updates: Vec<_> = self
            .dirty
            .iter()
            .map(|key| (key, &self.index.groups[key]))
            .collect();
        state[MINUTES] = Value::String(serde_json::to_string(&updates).unwrap());
        self.dirty.clear();
    }

    pub(super) fn restore(&mut self, delta: &Value) -> bool {
        let Some(updates) = delta.get(MINUTES) else {
            // Includes old writers and budgets exceeded mid-run. Never
            // promote a partial projection to an authoritative index.
            return !delta["blocks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|b| b["stream"] == "transactions");
        };
        let Some(updated) = LiveIndex::decode(updates) else {
            return false;
        };
        for (key, value) in updated.groups {
            if key.0 % MINUTE != 0 {
                return false;
            }
            let Some(group) = self.index.entry(key) else {
                return false;
            };
            *group = value;
            if self.index.charge > INDEX_LIMIT / 4 {
                return false;
            }
        }
        true
    }
}

pub(super) fn minute_plan(s: &State, q: &Value) -> Result<Option<read::Deferred>> {
    if s.config[MINUTES] != true {
        return Ok(None);
    }
    let width = q["bucket_us"].as_i64().ok_or("400 bucket_us")?;
    if width != 0 && (width < MINUTE || width % MINUTE != 0 || bucket_origin(q)? % MINUTE != 0) {
        return Ok(None);
    }
    let start = q["start_us"].as_i64().ok_or("400 start_us")?;
    let end = q["end_us"].as_i64().ok_or("400 end_us")?;
    let left = start.saturating_add(MINUTE - 1) / MINUTE * MINUTE;
    let right = end / MINUTE * MINUTE;
    if left >= right {
        return Ok(None);
    }
    let engine = s.engine.as_ref().unwrap();
    let Some(minutes) = &s.transaction_minutes else {
        return Ok(None);
    };
    let mut snapshots = vec![minutes.index.snapshot(left, right)];
    let mut raw_edges = Vec::new();
    for (a, b) in [(start, left), (right, end)] {
        if a >= b {
            continue;
        }
        let (sl, sr) = whole_seconds(a, b);
        if sl < sr
            && let Some(sec_index) = s.transaction_index.get().filter(|i| !i.groups.is_empty())
        {
            snapshots.push(sec_index.snapshot(sl, sr));
            if a < sl {
                raw_edges.push((a, sl));
            }
            if sr < b {
                raw_edges.push((sr, b));
            }
        } else {
            raw_edges.push((a, b));
        }
    }
    let edges: Vec<_> = raw_edges
        .into_iter()
        .map(|(a, b)| {
            (
                a,
                b,
                engine.plan_projected("transactions", a, b, &LIVE_COLUMNS),
            )
        })
        .collect();
    let coverage = json!({"frontier_us":s.frontier*SECOND,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown});
    let q = q.clone();
    Ok(Some(Box::new(move || {
        reduce(&q, coverage, None, |_, _, groups, bucket| {
            for snap in &snapshots {
                for ((time, name), stats) in snap {
                    groups
                        .entry((bucket(*time), name.clone()))
                        .or_default()
                        .merge(stats);
                }
            }
            // Intern names so each edge row costs no allocation.
            let mut names: Vec<Option<Vec<u8>>> = vec![None];
            let mut ids = HashMap::<Vec<u8>, usize>::new();
            let mut partial = HashMap::<(i64, usize), Live>::new();
            for (a, b, plan) in &edges {
                plan.scan_transactions(*a, *b, |t, name, ok, rt| {
                    let id = match name {
                        None => 0,
                        Some(name) => match ids.get(name) {
                            Some(&id) => id,
                            None => {
                                names.push(Some(name.to_vec()));
                                ids.insert(name.to_vec(), names.len() - 1);
                                names.len() - 1
                            }
                        },
                    };
                    partial.entry((bucket(t), id)).or_default().sample(ok, rt);
                });
            }
            for ((t, id), stats) in partial {
                groups.entry((t, text(&names[id]))).or_default().merge(&stats);
            }
        })
    })))
}
