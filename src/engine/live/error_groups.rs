//! Small error-chart reductions; response bodies and identifiers are never decoded.
use super::*;
#[cfg(test)]
pub(super) fn query(s:&State,q:&Value)->Result<Value> { query_into(s, q, None) }
pub(super) fn query_into(s:&State,q:&Value,wire:Option<&mut Vec<u8>>)->Result<Value> {
    let coverage=json!({"frontier_us":s.frontier*1_000_000,"sealed":s.sealed,"gaps":s.gaps,"unknown":s.unknown});
    let engine = s.engine.as_ref().unwrap();
    let start = q["start_us"].as_i64().unwrap();
    let end = q["end_us"].as_i64().unwrap();
    let width = q["bucket_us"].as_i64().filter(|x|*x>0).ok_or("400 error bucket")?;
    let mut acc = codec::ErrorGroupAcc::default();
    if let Some((left, right)) = span(s, q, start, end) {
        let _span = crate::engine::profile::span("error_chart_seconds");
        for (a, b) in [(start, left), (right, end)] {
            if a < b {
                engine.reduce_error_groups("requests_error", a, b, columns(q), width, false, &mut acc);
            }
        }
        engine.reduce_error_groups(STREAM, left, right, aggregated_columns(q), width, true, &mut acc);
        return finish_acc(q, acc, coverage, wire);
    }
    engine.reduce_error_groups("requests_error", start, end, columns(q), width, false, &mut acc);
    finish_acc(q, acc, coverage, wire)
}

pub(super) fn finish_acc(q: &Value, acc: codec::ErrorGroupAcc, coverage: Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
    let names = match q["group_by"].as_str() {
        Some("node") => json!(["time","location","node_name","count"]),
        Some("type") => json!(["time","response_code","response_message","count"]),
        _ => json!(["time","location","node_name","sampler_name","response_code","response_message","count"]),
    };
    let labels = acc.labels;
    let mut groups: Vec<_> = acc.groups.into_iter().collect();
    // Byte order of UTF-8 labels is their string order.
    groups.sort_unstable_by(|((a, x), _), ((b, y), _)| (a, &labels[*x as usize]).cmp(&(b, &labels[*y as usize])));
    if let Some(out) = wire {
        let escaped: Vec<Vec<u8>> = labels.iter().map(|cols| {
            let mut b = Vec::new();
            for c in cols {
                b.push(b',');
                match c {
                    Some(v) => serde_json::to_writer(&mut b, std::str::from_utf8(v).unwrap()).unwrap(),
                    None => b.extend_from_slice(b"null"),
                }
            }
            b
        }).collect();
        out.extend_from_slice(br#"{"columns":"#);
        serde_json::to_writer(&mut *out, &names).unwrap();
        out.extend_from_slice(br#","coverage":"#);
        serde_json::to_writer(&mut *out, &coverage).unwrap();
        out.extend_from_slice(br#","rows":["#);
        out.reserve(groups.len().saturating_mul(64));
        let mut ibuf = itoa::Buffer::new();
        for (i, ((t, id), n)) in groups.into_iter().enumerate() {
            if i > 0 { out.push(b','); }
            out.push(b'[');
            out.extend_from_slice(ibuf.format(t).as_bytes());
            out.extend_from_slice(&escaped[id as usize]);
            out.push(b',');
            out.extend_from_slice(ibuf.format(n).as_bytes());
            out.push(b']');
        }
        out.extend_from_slice(b"]}");
        return Ok(Value::Null);
    }
    Ok(json!({
        "columns": names,
        "rows": groups.into_iter().map(|((t, id), n)| {
            let mut row = vec![json!(t)];
            row.extend(labels[id as usize].iter().map(|x| json!(text(x))));
            row.push(json!(n));
            row
        }).collect::<Vec<_>>(),
        "coverage": coverage
    }))
}
pub(super) fn columns(q:&Value)->&'static [usize] {
    match q["group_by"].as_str() {Some("node")=>&[0,2,3],Some("type")=>&[0,6,11],_=>&COLUMNS}
}
pub(super) const COLUMNS:[usize;6]=[0,2,3,5,6,11];
/// STREAM columns read for a node or type chart: time, both labels, count.
pub(super) fn aggregated_columns(q:&Value)->&'static [usize] {
    if q["group_by"]=="node" {&[0,1,2,5]} else {&[0,3,4,5]}
}
/// Error counts per (second, location, node, response code, response message):
/// both live error charts read this instead of every raw error row. Prepared
/// outside the run lock and written beside the raw rows, so it is immediate.
pub(super) const STREAM:&str="error_counts_1s";
/// Run config flag: every requests_error batch of this run also wrote STREAM.
pub(super) const FLAG:&str="error_aggregates_v1";
pub(super) fn stream_columns()->Vec<(String,String)> {
    [("time","bigint"),("location","text"),("node_name","text"),("response_code","text"),("response_message","text"),("count","bigint")]
        .into_iter().map(|(a,b)|(a.into(),b.into())).collect()
}
pub(super) fn stream_rows(rows:&[Row])->Vec<Row> {
    if rows.is_empty() { return Vec::new(); }
    let mut groups=HashMap::<(i64,[Option<&[u8]>;4]),i64,crate::engine::FxBuild>::default();
    for r in rows {
        *groups.entry((int64(&r[0]).div_euclid(1_000_000)*1_000_000,[2,3,6,11].map(|i|r[i].as_deref()))).or_default()+=1;
    }
    let mut entries: Vec<_> = groups.into_iter().collect();
    entries.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    entries.into_iter().map(|((t,labels),n)|{
        let mut row=Vec::with_capacity(6);
        row.push(i64cell(t));
        for l in labels { row.push(l.map(<[u8]>::to_vec)); }
        row.push(i64cell(n));
        row
    }).collect()
}
/// Whole seconds a node/type chart can read from STREAM; edges stay raw.
// Older clears could leave error_counts_1s (including messages) behind.
// Only sealed runs have a complete inventory. Live rows may still be buffered.
pub(super) fn enabled(state: &State) -> bool {
    state.config[FLAG] == true
        && (!state.sealed || state.engine.as_ref().is_some_and(|e| e.has_error_blocks()))
}
pub(super) fn span(state:&State,q:&Value,start:i64,end:i64)->Option<(i64,i64)> {
    if !enabled(state) || q["force_raw"]==true || !matches!(q["group_by"].as_str(),Some("node"|"type")) {return None;}
    q["bucket_us"].as_i64().filter(|w|*w>0 && w%1_000_000==0)?;
    let left=(start+999_999).div_euclid(1_000_000)*1_000_000;let right=end.div_euclid(1_000_000)*1_000_000;
    (left<right).then_some((left,right))
}
#[cfg(test)]
pub(super) fn from_scan(q:&Value,scan:&mut dyn FnMut(i64,i64,&mut dyn FnMut(Row)),coverage:Value)->Result<Value> {
    from_scan_with(q,scan,None,coverage)
}
#[cfg(test)]
pub(super) fn from_scan_with(q:&Value,scan:&mut dyn FnMut(i64,i64,&mut dyn FnMut(Row)),aggregated:Option<&mut dyn FnMut(&mut dyn FnMut(Row))>,coverage:Value)->Result<Value> {
    let start=q["start_us"].as_i64().unwrap();let end=q["end_us"].as_i64().unwrap();
    let width=q["bucket_us"].as_i64().filter(|x|*x>0).ok_or("400 error bucket")?;
    // Few distinct label sets: intern them by their bytes (moved out of the
    // row, looked up without allocating) and count per (bucket, label set).
    let mut ids=HashMap::<Vec<Option<Vec<u8>>>,u32>::new();
    let mut labels=Vec::<Vec<Option<Vec<u8>>>>::new();
    let mut groups=HashMap::<(i64,u32),i64>::new();
    let mut add=|time:i64,r:&mut Row,columns:&[usize],n:i64| {
        let mut key:[Option<Vec<u8>>;5]=Default::default();
        for (slot,&i) in key.iter_mut().zip(columns) {*slot=r[i].take();}
        let key=&key[..columns.len()];
        let id=match ids.get(key) {
            Some(&id)=>id,
            None=>{let id=labels.len() as u32;labels.push(key.to_vec());ids.insert(key.to_vec(),id);id}
        };
        *groups.entry((time.div_euclid(width)*width,id)).or_default()+=n;
    };
    let raw=&columns(q)[1..];
    scan(start,end,&mut |mut r| add(int64(&r[0]),&mut r,raw,1));
    if let Some(aggregated)=aggregated {
        let names:&[usize]=if q["group_by"]=="node" {&[1,2]} else {&[3,4]};
        aggregated(&mut |mut r| {let n=r[5].as_ref().map_or(0,|v|i64v(v));add(int64(&r[0]),&mut r,names,n)});
    }
    let names=match q["group_by"].as_str() {
        Some("node")=>json!(["time","location","node_name","count"]),
        Some("type")=>json!(["time","response_code","response_message","count"]),
        _=>json!(["time","location","node_name","sampler_name","response_code","response_message","count"]),
    };
    // Byte order of UTF-8 labels is their string order.
    let mut groups:Vec<_>=groups.into_iter().collect();
    groups.sort_unstable_by(|((a,x),_),((b,y),_)|(a,&labels[*x as usize]).cmp(&(b,&labels[*y as usize])));
    Ok(json!({"columns":names,
        "rows":groups.into_iter().map(|((t,id),n)| {let mut row=vec![json!(t)];row.extend(labels[id as usize].iter().map(|x|json!(text(x))));row.push(json!(n));row}).collect::<Vec<_>>(),
        "coverage":coverage}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn node_reduction_ignores_high_cardinality_error_details() {
        let q=json!({"start_us":0,"end_us":2_000_000,"bucket_us":100_000,"group_by":"node"});
        assert_eq!(columns(&q),&[0,2,3]);
        let result=from_scan(&q,&mut |_,_,consume| {
            for i in 0..250_000 {
                let mut row=vec![None;12];
                row[0]=Some((i as i64%2*100_000).to_be_bytes().to_vec());
                row[2]=Some(b"Cape Town".to_vec());row[3]=Some(b"generator".to_vec());
                row[5]=Some(format!("sampler-{i}").into_bytes());
                row[11]=Some(format!("unique response {i}").into_bytes());
                consume(row);
            }
        },json!({})).unwrap();
        assert_eq!(result["rows"].as_array().unwrap().len(),2);
        assert_eq!(result["rows"][0][3],125_000);
        assert_eq!(result["rows"][1][3],125_000);
    }
}
