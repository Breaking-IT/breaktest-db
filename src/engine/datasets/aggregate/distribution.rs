//! Treat a grouped COUNT(*) as a sparse, lossless frequency table. This
//! keeps coverage checks and edge replay identical to ordinary queries.
use super::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Distribution {
    field: String,
    percentiles: Vec<u8>,
    max_bins: usize,
    #[serde(default)]
    histogram: bool,
}

impl Dataset {
    pub(super) fn distribution(&self, q: &Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
        let d: Distribution = serde_json::from_value(q["distribution"].clone())
            .map_err(|_| "400 invalid distribution")?;
        if !(1..=100_000).contains(&d.max_bins)
            || d.percentiles.len() > 64
            || q.get("aggregates").is_some()
            || q.get("format").is_some()
            || q.get("profile").is_some()
        {
            return Err("400 invalid distribution options".into());
        }
        let plan = q["table"]
            .as_str()
            .and_then(|t| self.plans.get(t))
            .ok_or("400 table")?;
        if !plan.columns.iter().any(|(name, ty)| {
            name == &d.field
                && matches!(
                    ty.as_str(),
                    "smallint" | "integer" | "bigint" | "uint32" | "uint64"
                )
        }) {
            return Err("400 expected integer distribution field".into());
        }
        let mut dims = match q.get("group_by") {
            None => vec![],
            Some(v) => v
                .as_array()
                .filter(|a| !a.is_empty())
                .ok_or("400 group_by")?
                .clone(),
        };
        let prefix = 1 + dims.len();
        let mut columns = vec![json!("time")];
        columns.extend_from_slice(&dims);
        let mut labels = vec![
            json!("count"),
            json!("null_count"),
            json!("distinct"),
            json!("iqr"),
        ];
        for &p in &d.percentiles {
            if p > 100 {
                return Err("400 percentile requires 0..100".into());
            }
            labels.push(json!(format!("p{p}")));
        }
        if d.histogram {
            labels.push(json!("histogram"));
        }
        for label in labels {
            if columns.contains(&label) {
                return Err("400 ambiguous distribution column".into());
            }
            columns.push(label);
        }
        let mut base = q.clone();
        base.as_object_mut().unwrap().remove("distribution");
        dims.push(json!(d.field));
        base["group_by"] = Value::Array(dims);
        base["aggregates"] = json!([["count", "*"]]);
        let mut result = self.aggregate_core(&base, None, None)?;
        let width = columns.len();
        result["columns"] = Value::Array(columns);
        if q["explain"] != "plan" {
            let input = result["rows"].take();
            let rows = input.as_array().ok_or("503 missing frequencies")?;
            let mut cells = 0;
            let mut out = vec![];
            // The final dimension sorts within each (time, user key) run.
            // Decode integer order explicitly, independent of codec order.
            for group in rows
                .chunk_by(|a, b| a.as_array().unwrap()[..prefix] == b.as_array().unwrap()[..prefix])
            {
                let mut bins = BTreeMap::new();
                let (mut count, mut nulls) = (0u64, 0u64);
                for r in group {
                    let n = r[prefix + 1].as_u64().ok_or("503 invalid frequency")?;
                    if r[prefix].is_null() {
                        nulls = n;
                        continue;
                    }
                    let x = samples::integer(&r[prefix]).ok_or("503 invalid bin")?;
                    count = count.checked_add(n).ok_or("400 frequency overflow")?;
                    bins.insert(x, n);
                    if bins.len() > d.max_bins {
                        return Err("400 distribution exceeds max_bins".into());
                    }
                }
                cells += width + if d.histogram { 2 * bins.len() } else { 0 };
                if cells > MAX_CELLS {
                    return Err(LIMIT.into());
                }
                let rank = |p: u8| {
                    let mut left = ((count as u128 * p as u128).div_ceil(100) as u64).max(1);
                    for (&x, &n) in &bins {
                        if left <= n {
                            return Some(x);
                        }
                        left -= n;
                    }
                    None
                };
                let mut row = group[0].as_array().unwrap()[..prefix].to_vec();
                row.extend([
                    json!(count),
                    json!(nulls),
                    json!(bins.len()),
                    json!(rank(75).zip(rank(25)).map(|(a, b)| a - b)),
                ]);
                row.extend(d.percentiles.iter().map(|&p| json!(rank(p))));
                if d.histogram {
                    row.push(Value::Array(
                        bins.into_iter().map(|(x, n)| json!([x, n])).collect(),
                    ));
                }
                out.push(Value::Array(row));
            }
            result["rows"] = Value::Array(out);
        }
        finish_response(result, None, None, wire)
    }
}
