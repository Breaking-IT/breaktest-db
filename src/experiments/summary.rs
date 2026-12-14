//! Isolated TestSummary storage adapter. Same 1s state, no coarser temporal levels.
use super::*;
use std::io::{BufRead,BufReader};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize,Ordering};
fn shape(names:&[&str], types:&[&str])->Vec<(String,String)>{names.iter().zip(types).map(|(n,t)|(n.to_string(),t.to_string())).collect()}
fn response_fields(s:&Stats)->Row {
    let h=&s.success;let n=h.total() as i64;let sum=h.iter().map(|(x,n)|x as i64*n as i64).sum();
    let avg=crate::numeric::mean(sum,n).map(|b|String::from_utf8(b).unwrap().parse::<f64>().unwrap().to_be_bytes().to_vec());
    let mut r=vec![h.first().and_then(|(x,_)|i32cell(x)),avg];
    let p=stats::percentiles(h);
    for i in 0..5 {r.push(p[i].as_f64().map(|v|v.to_be_bytes().to_vec()));}
    r.push(h.last().and_then(|(x,_)|i32cell(x)));r
}
pub fn build(files:&mut Files) {
    let groups=dict_read(&files.out.join("groups.zstd"));let mut requests=BTreeMap::<u32,Stats>::new();
    files.scan("run_state",|r|{requests.insert(i32v(r[1].as_ref().unwrap()) as u32,Stats::from_row(&r,false));});
    files.scan("run_histograms",|r|{requests.get_mut(&(i32v(r[1].as_ref().unwrap()) as u32)).unwrap().success=stats::hist_decode(r[3].as_ref().unwrap()).into();});
    let rows:Vec<_>=requests.into_iter().map(|(g,s)|{let mut r=groups[g as usize].clone();r.extend(response_fields(&s));r.extend([i64cell(s.count),i64cell(s.errors)]);r}).collect();
    files.write("summary_requests",&rows,shape(&["sampler","transaction","min","avg","p50","p75","p90","p95","p99","max","count","failed"],&["text","text","integer","double precision","double precision","double precision","double precision","double precision","double precision","integer","bigint","bigint"]));
    build_transactions(files);
    if files.mode=="breaktest-db" {build_metrics(files);}
    for name in files.open.keys().cloned().collect::<Vec<_>>() {files.close(&name);}
}
#[derive(Default)] struct TransactionBuild {
    stats:BTreeMap<Option<Vec<u8>>,Stats>,
    pending:BTreeMap<(i64,Option<Vec<u8>>),(i64,i64,i64,i64,i64)>,
    windows:BTreeMap<Option<Vec<u8>>,(std::collections::VecDeque<(i64,i64)>,i64,i64)>,
}
impl TransactionBuild {
    fn add(&mut self,r:Row) {
        let t=int64(&r[0]);let ok=r[4].as_ref().map(|x|x[0]!=0);
        let x=self.pending.entry((t.div_euclid(1_000_000)*1_000_000,r[3].clone())).or_insert((0,0,t,t,0));
        x.2=x.2.min(t);x.3=x.3.max(t);x.4+=(ok==Some(true)) as i64;
        if let Some(v)=&r[7] {x.0+=i32v(v) as i64;x.1+=1;}
        if r[3].is_some() {let mut compact=vec![None;7];compact[6]=r[7].clone();self.stats.entry(r[3].clone()).or_default().add(&compact,ok);}
    }
    fn flush(&mut self,files:&mut Files,before:i64) {
        let mut rows=vec![];
        while self.pending.first_key_value().is_some_and(|(k,_)|k.0<before) {
            let ((t,name),(sum,n,min,max,ok))=self.pending.pop_first().unwrap();
            if name.is_some() {
                let (window,total,peak)=self.windows.entry(name.clone()).or_default();
                while window.front().is_some_and(|&(old,_)|old<t-59_000_000) {*total-=window.pop_front().unwrap().1;}
                window.push_back((t,ok));*total+=ok;*peak=(*peak).max(*total);
            }
            rows.push(vec![i64cell(t),name,i64cell(sum),i64cell(n),i64cell(min),i64cell(max)]);
            if rows.len()==4096 {Self::write(files,&rows);rows.clear();}
        }
        Self::write(files,&rows);
    }
    fn write(files:&mut Files,rows:&[Row]) {files.write("transactions_1s",rows,shape(&["time","transaction","sum","n","min_time","max_time"],&["timestamp with time zone","text","bigint","bigint","bigint","bigint"]));}
}
fn build_transactions(files:&mut Files) {
    let mut state=TransactionBuild::default();
    if files.mode=="breaktest-db" {
        let mut blocks:Vec<_>=files.blocks.iter().filter(|b|b["stream"]=="transactions").cloned().collect();blocks.sort_by_key(|b|b["min_time"].as_i64().unwrap());
        for b in blocks {
            let min=b["min_time"].as_i64().unwrap().div_euclid(1_000_000)*1_000_000;state.flush(files,min);
            let offset=b["offset"].as_u64().unwrap();let end=offset+b["length"].as_u64().unwrap();
            codec::read_projected_range(&files.out.join(b["file"].as_str().unwrap()),offset,end,&[0,3,4,7],|r|{let mut full=vec![None;8];for (i,v) in [0,3,4,7].into_iter().zip(r){full[i]=v;}state.add(full);});
        }
    } else {files.scan("transactions",|r|state.add(r));}
    state.flush(files,i64::MAX);
    let rows:Vec<_>=state.stats.into_iter().map(|(name,s)|{let peak=state.windows[&name].2;let mut r=vec![name];r.extend(response_fields(&s));r.extend([i64cell(peak),i64cell(s.count),i64cell(s.errors)]);r}).collect();
    files.write("summary_transactions",&rows,shape(&["transaction","min","avg","p50","p75","p90","p95","p99","max","max_rpm","count","failed"],&["text","integer","double precision","double precision","double precision","double precision","double precision","double precision","integer","bigint","bigint","bigint"]));
}
fn flush_metrics(files:&mut Files,seconds:&mut BTreeMap<i64,(i64,indexed::DecimalMean,indexed::DecimalMean)>,before:i64) {
    let mut rows=vec![];
    while seconds.first_key_value().is_some_and(|(t,_)|*t<before) {
        let (t,(n,a,b))=seconds.pop_first().unwrap();let mut r=vec![i64cell(t),i64cell(n)];r.extend(a.state());r.extend(b.state());rows.push(r);
    }
    files.write("request_metrics_1s",&rows,shape(&["time","count","response_sum","response_scale","response_n","connect_sum","connect_scale","connect_n"],&["timestamp with time zone","bigint","text","integer","bigint","text","integer","bigint"]));
}
fn build_metrics(files:&mut Files) {
    use std::io::{Seek,SeekFrom};
    let mut blocks:Vec<_>=files.blocks.iter().filter(|b|b["stream"]=="aggregate_state").cloned().collect();blocks.sort_by_key(|b|b["min_time"].as_i64().unwrap());
    let mut pending=BTreeMap::<(i64,i32),Stats>::new();
    let mut seconds=BTreeMap::<i64,(i64,indexed::DecimalMean,indexed::DecimalMean)>::new();
    let emit=|t:i64,s:Stats,seconds:&mut BTreeMap<i64,(i64,indexed::DecimalMean,indexed::DecimalMean)>| {
        let v=seconds.entry(t).or_default();v.0+=s.count;v.1.add(s.sum[0],s.n[0]);v.2.add(s.sum[2],s.n[2]);
    };
    for b in blocks {
        let min=b["min_time"].as_i64().unwrap();
        while pending.first_key_value().is_some_and(|(k,_)|k.0<min) {let ((t,_),s)=pending.pop_first().unwrap();emit(t,s,&mut seconds);}
        flush_metrics(files,&mut seconds,min);
        let mut f=File::open(files.out.join(b["file"].as_str().unwrap())).unwrap();f.seek(SeekFrom::Start(b["offset"].as_u64().unwrap())).unwrap();
        let (c,_)=codec::numeric_block(&mut f,&[0,1,2,5,6,9,10]);
        for i in 0..c[0].len() {let v=pending.entry((c[0][i].unwrap(),c[1][i].unwrap() as i32)).or_default();v.count+=c[2][i].unwrap();for j in [0,2] {v.sum[j]+=c[5+2*j][i].unwrap();v.n[j]+=c[6+2*j][i].unwrap();}}
    }
    for ((t,_),s) in pending {emit(t,s,&mut seconds);}
    flush_metrics(files,&mut seconds,i64::MAX);
}
fn files(r:&indexed::Reader)->Files {
    Files{shared_segments:false,segment:None,out:r.root.clone(),mode:"breaktest-db".into(),level:3,open:BTreeMap::new(),entries:r.manifest["files"].as_array().unwrap().iter().map(|x|(x["stream"].as_str().unwrap().into(),r.root.join(x["file"].as_str().unwrap()))).collect(),schemas:serde_json::from_value(r.manifest["schemas"].clone()).unwrap(),blocks:r.manifest["blocks"].as_array().unwrap().clone()}
}
fn cell(v:&Option<Vec<u8>>,typ:&str)->Value {
    let Some(v)=v else{return Value::Null};
    match typ {"integer"=>json!(i32v(v)),"bigint"|"timestamp with time zone"=>json!(i64v(v)),"double precision"=>json!(f64::from_be_bytes(v.as_slice().try_into().unwrap())),"boolean"=>json!(v[0]!=0),"uuid"=>{let h=hex::encode(v);json!(format!("{}-{}-{}-{}-{}",&h[..8],&h[8..12],&h[12..16],&h[16..20],&h[20..]))},_=>json!(String::from_utf8(v.clone()).unwrap())}
}
fn scan(r:&indexed::Reader,table:&str,mut f:impl FnMut(Vec<Value>)) {
    let files=files(r);let Some(c)=files.schemas.get(table) else{return};
    files.scan(table,|row|f(row.iter().zip(c).map(|(v,(_,t))|cell(v,t)).collect()));
}
fn projected(r:&indexed::Reader,table:&str,columns:&[usize],mut f:impl FnMut(Vec<Value>)) {
    let files=files(r);let Some(schema)=files.schemas.get(table) else{return};
    for (_,path) in files.entries.iter().filter(|(name,_)|name==table) {
        codec::read_projected(path,columns,|row| {
            // Sparse output preserves schema indices without decoding unused cells.
            let mut values=vec![Value::Null;schema.len()];
            for (&i,v) in columns.iter().zip(row) {values[i]=cell(&v,&schema[i].1);}
            f(values);
        });
    }
}
fn projected_partial(r:&indexed::Reader,seconds:&std::collections::BTreeSet<i64>,mut consume:impl FnMut(Vec<Value>)) {
    let meta=&r.manifest["block_index"]["streams"]["transactions"];
    if meta.is_null() {projected(r,"transactions",&[0,3,7],consume);return;}
    let name=meta["file"].as_str().unwrap();assert_eq!(Path::new(name).components().count(),1);
    let bytes=fs::read(r.root.join(name)).unwrap();assert_eq!(bytes.len() as u64,meta["bytes"].as_u64().unwrap());assert_eq!(hex::encode(Sha256::digest(&bytes)),meta["sha256"].as_str().unwrap());
    let mut raw=vec![];zstd::stream::read::Decoder::new(bytes.as_slice()).unwrap().take((CAP+1) as u64).read_to_end(&mut raw).unwrap();assert!(raw.len()<=CAP);assert_eq!(raw.len() as u64,meta["decoded_bytes"].as_u64().unwrap());
    let blocks:Vec<Value>=serde_json::from_slice(&raw).unwrap();let schema=&files(r).schemas["transactions"];
    for b in blocks {
        let min=b["min_time"].as_i64().unwrap().div_euclid(1_000_000)*1_000_000;let max=b["max_time"].as_i64().unwrap().div_euclid(1_000_000)*1_000_000;
        if seconds.range(min..=max).next().is_none() {continue;}
        let name=b["file"].as_str().unwrap();assert_eq!(Path::new(name).components().count(),1);
        let offset=b["offset"].as_u64().unwrap();let end=offset.checked_add(b["length"].as_u64().unwrap()).unwrap();
        codec::read_projected_range(&r.root.join(name),offset,end,&[0,3,7],|row|{let mut v=vec![Value::Null;schema.len()];for (i,x) in [0,3,7].into_iter().zip(row){v[i]=cell(&x,&schema[i].1);}consume(v);});
    }
}
fn retain_error(rows:&mut BTreeMap<(i64,Option<String>,std::cmp::Reverse<usize>),Value>,v:Vec<Value>,ordinal:usize) {
    let k=(v[0].as_i64().unwrap(),key(&v[15]),std::cmp::Reverse(ordinal));
    rows.insert(k,json!([v[0],v[5],v[4],v[7],v[3],v[15],v[9],v[6],v[11]]));
    if rows.len()>100 {rows.pop_first();}
}
fn key(v:&Value)->Option<String>{v.as_str().map(str::to_string)}
fn bucket(t:i64,g:i64)->i64{(t-172_800_000_000).div_euclid(g*1_000_000)*g*1_000_000+172_800_000_000}
fn query(r:&indexed::Reader,q:&Value)->Value {
    let kind=q["kind"].as_str().unwrap();let start=q["start_us"].as_i64().unwrap_or(i64::MIN);let end=q["end_us"].as_i64().unwrap_or(i64::MAX);let g=q["granularity_seconds"].as_i64().unwrap_or(1);assert!((1..=300).contains(&g));
    if kind=="sampler-statistics" || kind=="transaction-statistics" {
        let mut rows=vec![];scan(r,if kind=="sampler-statistics"{"summary_requests"}else{"summary_transactions"},|mut row|{let i=if kind=="sampler-statistics"{3}else{2};if let Some(s)=row[i].as_str(){row[i]=json!(s.parse::<f64>().unwrap());}rows.push(Value::Array(row));});
        rows.sort_by_key(|v|(key(&v[0]).is_none(),key(&v[0]),kind=="sampler-statistics"&&v[1].is_null(),if kind=="sampler-statistics"{key(&v[1])}else{None}));return Value::Array(rows);
    }
    if kind=="requests-metrics" && r.manifest["schemas"].get("request_metrics_1s").is_some() {
        let mut states=BTreeMap::<i64,(i64,indexed::DecimalMean,indexed::DecimalMean)>::new();
        files(r).scan("request_metrics_1s",|row|{let t=int64(&row[0]);if t>=start&&t<=end {let v=states.entry(bucket(t,g)).or_default();v.0+=int64(&row[1]);v.1.merge_state(&row[2..5]);v.2.merge_state(&row[5..8]);}});
        return json!(states.into_iter().map(|(t,(n,a,b))|json!([t,n as f64/g as f64,a.decimal(),b.decimal()])).collect::<Vec<_>>());
    }
    if kind=="requests-metrics" || kind=="sampler-data" {
        // SQL uses an inclusive upper bound for bucket timestamps.
        let stop=end.div_euclid(1_000_000)*1_000_000+1_000_000;
        let begin=start.div_euclid(1_000_000)*1_000_000+if start.rem_euclid(1_000_000)>0 {1_000_000}else{0};
        let mut answer=r.query(&json!({"start_us":begin,"end_us":stop,"granularity_seconds":g,"by_group":kind=="sampler-data","projection":if kind=="sampler-data"{"sampler"}else{"requests"},"legacy":true,"sql_rows":true}));
        let Value::Array(mut rows)=answer["rows"].take() else {panic!("rows")};
        if kind=="sampler-data" {rows.sort_by(|a,b|(a[0].as_i64(),a[1].is_null(),a[1].as_str(),a[2].is_null(),a[2].as_str()).cmp(&(b[0].as_i64(),b[1].is_null(),b[1].as_str(),b[2].is_null(),b[2].as_str())));}
        return Value::Array(rows);
    }
    if kind=="virtual-users" {
        let mut nodes=BTreeMap::<(i64,Option<String>),Option<i64>>::new();projected(r,"virtual_users",&[0,3,4],|v|{let t=v[0].as_i64().unwrap();if t>=start&&t<=end {let x=nodes.entry((bucket(t,g),key(&v[3]))).or_default();if let Some(n)=v[4].as_i64(){*x=Some(x.map_or(n,|old|old.max(n)));}}});
        let mut totals=BTreeMap::<i64,Option<i64>>::new();for ((t,_),n) in nodes {let x=totals.entry(t).or_default();if let Some(n)=n{*x=Some(x.unwrap_or(0)+n);}}return json!(totals.into_iter().map(|(t,n)|json!([t,n])).collect::<Vec<_>>());
    }
    if kind=="transaction-data" {
        let mut states=BTreeMap::<(i64,Option<String>),(i64,i64)>::new();
        let has=r.manifest["schemas"].get("transactions_1s").is_some();let mut partial=std::collections::BTreeSet::new();
        if has {
            scan(r,"transactions_1s",|v|{let min=v[4].as_i64().unwrap();let max=v[5].as_i64().unwrap();let t=v[0].as_i64().unwrap();
                if min>=start && max<=end {let s=states.entry((bucket(t,g),key(&v[1]))).or_default();s.0+=v[2].as_i64().unwrap();s.1+=v[3].as_i64().unwrap();}
                else if max>=start&&min<=end {partial.insert((t,key(&v[1])));}
            });
        }
        if !has || !partial.is_empty() {
            let consume=|v:Vec<Value>|{let t=v[0].as_i64().unwrap();let name=key(&v[3]);if t>=start&&t<=end && (!has||partial.contains(&(t.div_euclid(1_000_000)*1_000_000,name.clone()))) {let s=states.entry((bucket(t,g),name)).or_default();if let Some(x)=v[7].as_i64(){s.0+=x;s.1+=1;}}};
            if has {projected_partial(r,&partial.iter().map(|(t,_)|*t).collect(),consume);}else{projected(r,"transactions",&[0,3,7],consume);}
        }
        let mut rows:Vec<_>=states.into_iter().map(|((t,n),(s,c))|json!([t,n,crate::numeric::mean(s,c).map(|b|String::from_utf8(b).unwrap()),c as f64/g as f64])).collect();rows.sort_by(|a,b|(a[0].as_i64(),a[1].is_null(),a[1].as_str()).cmp(&(b[0].as_i64(),b[1].is_null(),b[1].as_str())));return Value::Array(rows);
    }
    if kind=="error-counts" {
        let mut counts=BTreeMap::<(i64,Option<String>,Option<String>),i64>::new();projected(r,"requests_error",&[0,6,11],|v|{let t=v[0].as_i64().unwrap();if t>=start&&t<=end {*counts.entry((bucket(t,g),key(&v[6]),key(&v[11]))).or_default()+=1;}});
        let mut rows:Vec<_>=counts.into_iter().map(|((t,c,m),n)|json!([t,c,m,n])).collect();rows.sort_by(|a,b|(a[0].as_i64(),a[1].is_null(),a[1].as_str(),a[2].is_null(),a[2].as_str()).cmp(&(b[0].as_i64(),b[1].is_null(),b[1].as_str(),b[2].is_null(),b[2].as_str())));return Value::Array(rows);
    }
    if kind=="errors-table" {
        let mut rows=BTreeMap::new();let mut ordinal=0;
        projected(r,"requests_error",&[0,3,4,5,6,7,9,11,15],|v|{
            let t=v[0].as_i64().unwrap();if t>=start&&t<=end {retain_error(&mut rows,v,ordinal);}ordinal+=1;
        });
        return Value::Array(rows.into_values().rev().collect());
    }
    panic!("unsupported summary kind {kind}")
}
// Explicit query-shape lanes for this bounded, sealed-run service. This is not
// a general cost estimator: high-cardinality/error-heavy fixtures need admission tuning.
fn small_query(q:&Value)->bool {
    matches!(q["kind"].as_str(),Some("sampler-statistics"|"transaction-statistics"|"virtual-users"))
}
type Reply=(u16,Vec<u8>);
type Job=(Value,Instant,std::sync::mpsc::SyncSender<Reply>);
fn workers(count:usize,run:impl Fn(Value,f64)->Reply+Send+Sync+'static)->std::sync::mpsc::SyncSender<Job> {
    let (jobs,receiver)=std::sync::mpsc::sync_channel::<Job>(8);
    let receiver=Arc::new(std::sync::Mutex::new(receiver));let run=Arc::new(run);
    for _ in 0..count {
        let receiver=receiver.clone();let run=run.clone();
        std::thread::spawn(move||loop {
            let job=receiver.lock().unwrap().recv();
            let Ok((q,enqueued,reply))=job else {break};
            let result=run(q,enqueued.elapsed().as_secs_f64());
            let _=reply.send(result);
        });
    }
    jobs
}
pub fn serve(a:&[String]) {
    assert_eq!(a.len(),3,"summary-serve DIRECTORY 127.0.0.1:PORT");assert!(a[2].starts_with("127.0.0.1:") || (std::env::var("BT_ISOLATED_BENCH").as_deref()==Ok("1") && a[2].starts_with("0.0.0.0:")));
    let r=Arc::new(indexed::Reader::open(Path::new(&a[1])));let listener=TcpListener::bind(&a[2]).unwrap();let active=Arc::new(AtomicUsize::new(0));println!("listening {}",listener.local_addr().unwrap());std::io::stdout().flush().unwrap();
    // Reuse query workers so large result allocations do not accumulate in one
    // allocator arena per connection. Both admission and pending work are bounded.
    // Keep two bulk workers and reserve a third for small queries. Both stores
    // retain the same four-CPU container limit; benchmark the extra arena's RAM.
    let lane=|name:&'static str,count:usize| {
        let r=r.clone();workers(count,move|q,queue_seconds| {
            let result=std::panic::catch_unwind(|| {
                let before=Instant::now();let rows=query(&r,&q);
                let mut answer=json!({"query_seconds":before.elapsed().as_secs_f64(),"queue_seconds":queue_seconds,"lane":name,"usage":usage()});answer["rows"]=rows;
                serde_json::to_vec(&answer).unwrap()
            });
            match result {Ok(body)=>(200,body),Err(_)=>(500,b"{\"error\":\"query failed\"}".to_vec())}
        })
    };
    let large_jobs=lane("large",2);let small_jobs=lane("small",1);
    for socket in listener.incoming() {
        let socket=socket.unwrap();if active.fetch_add(1,Ordering::SeqCst)>=8 {active.fetch_sub(1,Ordering::SeqCst);continue;}
        let large_jobs=large_jobs.clone();let small_jobs=small_jobs.clone();let active=active.clone();std::thread::spawn(move||{
            let _=std::panic::catch_unwind(||{
                socket.set_read_timeout(Some(std::time::Duration::from_secs(60))).unwrap();let mut input=BufReader::new(socket);
                loop {let mut line=String::new();if input.read_line(&mut line).unwrap()==0 {break;}assert!(line.starts_with("POST /query "));let mut len=0;let mut header_bytes=0;
                    loop {line.clear();input.read_line(&mut line).unwrap();header_bytes+=line.len();assert!(header_bytes<8192);if line=="\r\n"{break;}if let Some((k,v))=line.split_once(':'){if k.eq_ignore_ascii_case("content-length"){len=v.trim().parse::<usize>().unwrap();}}}
                    assert!(len>0&&len<=65536);let mut body=vec![0;len];input.read_exact(&mut body).unwrap();let q:Value=serde_json::from_slice(&body).unwrap();
                    let (send,receive)=std::sync::mpsc::sync_channel(1);let jobs=if small_query(&q){&small_jobs}else{&large_jobs};jobs.send((q,Instant::now(),send)).unwrap();let (code,reply)=receive.recv().unwrap();
                    write!(input.get_mut(),"HTTP/1.1 {code} Result\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: keep-alive\r\n\r\n",reply.len()).unwrap();input.get_mut().write_all(&reply).unwrap();input.get_mut().flush().unwrap();
                }
            });active.fetch_sub(1,Ordering::SeqCst);
        });
    }
}

#[cfg(test)] mod tests {
    use super::*;
    #[test] fn one_second_streams_match_raw_edges_and_legacy_means() {
        let root=std::env::temp_dir().join(format!("bt-summary-state-{}",std::process::id()));fs::create_dir(&root).unwrap();
        let mut f=Files{shared_segments:false,segment:None,out:root.clone(),mode:"breaktest-db".into(),level:1,open:BTreeMap::new(),entries:vec![],schemas:BTreeMap::new(),blocks:vec![]};
        let groups=vec![vec![Some(b"a".to_vec()),None],vec![Some(b"b".to_vec()),None]];dict_write(&root.join("groups.zstd"),&groups,1);
        let mut raw=vec![];
        for (t,name,rt,ok) in [(-1,None,None,None),(0,Some("a"),Some(11),Some(true)),(999_999,Some("a"),Some(20),Some(false)),(1_000_000,None,Some(9),Some(true)),(1_000_001,Some("a"),None,None),(2_000_000,Some("a"),Some(-7),Some(true))] {
            raw.push(vec![i64cell(t),None,None,name.map(|x|x.as_bytes().to_vec()),ok.map(|x|vec![x as u8]),None,None,rt.and_then(i32cell)]);
        }
        f.write("transactions",&raw,shape(&["time","run","location","name","success","request_size","response_size","response_time"],&["timestamp with time zone","text","text","text","boolean","integer","integer","integer"]));
        for (t,id,sum,n) in [(0,0,10,3),(0,0,1,1),(0,1,70,2),(1_000_000,0,1,3),(1_000_000,1,0,0)] {
            let mut st=Stats::default();st.count=n.max(1);st.sum[0]=sum;st.n[0]=n;st.sum[2]=sum*3;st.n[2]=n;
            f.write("aggregate_state",&[st.row(t,id,false)],stats::columns(false));
        }
        for name in f.open.keys().cloned().collect::<Vec<_>>() {f.close(&name);}build(&mut f);
        let mut r=indexed::Reader{root:root.clone(),manifest:json!({"block_index":f.persist_index(),"schemas":f.schemas,"blocks":f.blocks,"files":f.entries.iter().map(|(n,p)|json!({"stream":n,"file":p.file_name().unwrap().to_str().unwrap()})).collect::<Vec<_>>()}),groups};
        for g in [1,2,3,60] {for (start,end) in [(-1i64,2_000_000i64),(0,999_999),(1,999_999),(999_999,1_000_000),(1_000_000,1_000_000),(1_000_001,1_000_001),(3_000_000,4_000_000)] {
            for (kind,stream) in [("transaction-data","transactions_1s"),("requests-metrics","request_metrics_1s")] {
                // Legacy aggregate reader requires at least one whole bucket in its range.
                if kind=="requests-metrics" && (start> end.div_euclid(1_000_000)*1_000_000) {continue;}
                let q=json!({"kind":kind,"start_us":start,"end_us":end,"granularity_seconds":g});let fast=query(&r,&q);
                let schema=r.manifest["schemas"].as_object_mut().unwrap().remove(stream).unwrap();let slow=query(&r,&q);r.manifest["schemas"][stream]=schema;
                assert_eq!(fast,slow,"{q}");
            }
        }}
        fs::remove_dir_all(root).unwrap();
    }
    #[test] fn bounded_error_selection_matches_stable_full_sort() {
        let mut all=vec![];let mut selected=BTreeMap::new();
        for i in 0..1000 {
            let mut v=vec![Value::Null;16];v[0]=json!(i%17);v[15]=if i%7==0 {Value::Null}else{json!(format!("id-{}",i%11))};v[9]=json!(i);
            retain_error(&mut selected,v.clone(),i);assert!(selected.len()<=100);
            all.push(json!([v[0],v[5],v[4],v[7],v[3],v[15],v[9],v[6],v[11]]));
        }
        all.sort_by(|a,b|b[0].as_i64().cmp(&a[0].as_i64()).then_with(||b[5].as_str().cmp(&a[5].as_str())));all.truncate(100);
        assert_eq!(selected.into_values().rev().collect::<Vec<_>>(),all);
    }
    #[test] fn blocked_large_worker_does_not_block_small_lane() {
        let (started,ready)=std::sync::mpsc::sync_channel(1);
        let (release,blocked)=std::sync::mpsc::sync_channel(1);
        let blocked=std::sync::Mutex::new(blocked);
        let large=workers(1,move|_,_|{started.send(()).unwrap();blocked.lock().unwrap().recv().unwrap();(200,vec![])});
        let small=workers(1,|_,_|(200,b"small".to_vec()));
        let (send,done)=std::sync::mpsc::sync_channel(1);large.send((json!({}),Instant::now(),send)).unwrap();
        ready.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        let (send,result)=std::sync::mpsc::sync_channel(1);small.send((json!({}),Instant::now(),send)).unwrap();
        let fast=result.recv_timeout(std::time::Duration::from_secs(2));
        release.send(()).unwrap();done.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        assert_eq!(fast.unwrap(),(200,b"small".to_vec()));
    }
    #[test] fn query_lanes_reserve_small_capacity() {
        for kind in ["sampler-statistics","transaction-statistics","virtual-users"] {assert!(small_query(&json!({"kind":kind})));}
        for kind in ["sampler-data","requests-metrics","transaction-data","errors-table","error-counts","unknown"] {assert!(!small_query(&json!({"kind":kind})));}
    }
    #[test] fn summary_response_stats_use_successful_values_only() {
        let mut s=Stats::default();
        for (rt,ok) in [(10,Some(true)),(30,Some(true)),(999,Some(false)),(777,None)] {
            let mut r=vec![None;7];r[6]=i32cell(rt);s.add(&r,ok);
        }
        let fields=response_fields(&s);assert_eq!(fields[0],i32cell(10));assert_eq!(fields[7],i32cell(30));
        assert_eq!(f64::from_be_bytes(fields[1].as_ref().unwrap().as_slice().try_into().unwrap()),20.0);
        assert_eq!(f64::from_be_bytes(fields[2].as_ref().unwrap().as_slice().try_into().unwrap()),20.0);
        assert_eq!(s.count,4);assert_eq!(s.errors,1);
        let mut failed=Stats::default();let mut r=vec![None;7];r[6]=i32cell(999);failed.add(&r,Some(false));
        assert!(response_fields(&failed).iter().all(Option::is_none));
    }
}
