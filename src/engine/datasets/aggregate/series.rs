//! Transform finished buckets, keeping the rollup planner and one snapshot
//! for both sides of a comparison. No changes to the ordinary streaming path.
use super::*;

type Buckets = BTreeMap<i64, Row>;
#[derive(Default)]
struct Series {
    dimensions: Row,
    current: Buckets,
    baseline: Buckets,
}

fn shift(compare: &Value, start: i64, end: i64, ticks: i64) -> Result<i64> {
    let obj = compare.as_object().ok_or("400 invalid compare")?;
    let delta = if obj.len() == 1 && obj.contains_key("shift") {
        let v = &compare["shift"];
        if let Some(n) = v.as_i64() {
            n
        } else {
            let s = v.as_str().ok_or("400 invalid shift")?;
            let factor = match s.as_bytes().last() {
                Some(b's') => 1,
                Some(b'm') => 60,
                Some(b'h') => 3600,
                Some(b'd') => 86400,
                Some(b'w') => 604800,
                _ => return Err("400 expected shift in ticks or s/m/h/d/w".into()),
            };
            s[..s.len() - 1]
                .parse::<i64>()
                .ok()
                .and_then(|n| n.checked_mul(factor)?.checked_mul(ticks))
                .ok_or("400 invalid shift")?
        }
    } else {
        let a = compare["start"].as_i64().ok_or("400 compare start")?;
        let b = compare["end"].as_i64().ok_or("400 compare end")?;
        if obj.len() != 2 || a < 0 || Some(b) != a.checked_add(end - start) {
            return Err("400 comparison requires equal duration".into());
        }
        a - start
    };
    if start.checked_add(delta).is_none_or(|x| x < 0) || end.checked_add(delta).is_none() {
        return Err("400 comparison bounds".into());
    }
    Ok(delta)
}

fn number(n: f64) -> Result<Value> {
    if !n.is_finite() {
        return Err("400 calculated result overflow".into());
    }
    Ok(json!(n))
}

fn difference(left: &Value, right: &Value, a: f64, b: f64) -> f64 {
    match (samples::integer(left), samples::integer(right)) {
        (Some(x), Some(y)) => (x - y) as f64,
        _ => a - b,
    }
}

enum Operand {
    Column(usize),
    Constant(Value),
}
impl Operand {
    fn get<'a>(&'a self, row: &'a Row) -> &'a Value {
        match self {
            Self::Column(i) => &row[*i],
            Self::Constant(n) => n,
        }
    }
}
struct Formula {
    left: Operand,
    op: String,
    right: Operand,
}
fn formulas(input: Option<&Value>, labels: &mut Vec<String>) -> Result<Vec<Formula>> {
    let Some(input) = input else {
        return Ok(vec![]);
    };
    let mut out = vec![];
    for spec in input
        .as_array()
        .filter(|a| (1..=32).contains(&a.len()))
        .ok_or("400 invalid calculate")?
    {
        let a = spec
            .as_array()
            .filter(|a| a.len() == 4)
            .ok_or("400 expected [alias,left,operator,right]")?;
        let name = a[0]
            .as_str()
            .filter(|s| valid(s) && !labels.iter().any(|l| l == s))
            .ok_or("400 invalid calculated label")?;
        let op = a[2]
            .as_str()
            .filter(|s| {
                matches!(
                    *s,
                    "+" | "-"
                        | "*"
                        | "/"
                        | "%"
                        | "lag"
                        | "lead"
                        | "difference"
                        | "moving_avg"
                        | "moving_sum"
                        | "derivative"
                        | "non_negative_derivative"
                )
            })
            .ok_or("400 invalid arithmetic operator")?;
        if matches!(
            op,
            "lag"
                | "lead"
                | "difference"
                | "moving_avg"
                | "moving_sum"
                | "derivative"
                | "non_negative_derivative"
        ) && (!a[1].is_string() || !a[3].as_u64().is_some_and(|n| (1..=100_000).contains(&n)))
        {
            return Err("400 expected numeric series and window of 1..100000".into());
        }
        let operand = |v: &Value| {
            v.is_number()
                .then(|| Operand::Constant(v.clone()))
                .or_else(|| {
                    labels
                        .iter()
                        .position(|l| Some(l.as_str()) == v.as_str())
                        .map(Operand::Column)
                })
                .ok_or("400 unknown operand")
        };
        out.push(Formula {
            left: operand(&a[1])?,
            op: op.into(),
            right: operand(&a[3])?,
        });
        labels.push(name.into());
    }
    Ok(out)
}

// Use a prefix of the current block and a suffix of the previous one.
// Each point is added at most twice. No subtraction of expired readings
// from a running total, which could lose a small value after a large spike.
fn window(b: &mut Buckets, col: usize, op: &str, n: usize, ticks: f64) -> Result<()> {
    let values: Vec<_> = b
        .values()
        .map(|row| &row[col])
        .map(|v| {
            if v.is_null() || v.is_number() {
                Ok(v.clone())
            } else {
                Err("400 window requires numeric input".to_owned())
            }
        })
        .collect::<Result<_>>()?;
    let times: Vec<_> = if op.ends_with("derivative") {
        b.keys().copied().collect()
    } else {
        vec![]
    };
    let mut suffix = Vec::new();
    let mut prefix = (0., 0usize);
    for (i, row) in b.values_mut().enumerate() {
        let prev = i.checked_sub(n).map(|k| &values[k]);
        let result = match op {
            "lag" => prev.cloned().unwrap_or_default(),
            "lead" => values.get(i + n).cloned().unwrap_or_default(),
            "derivative" | "non_negative_derivative" => {
                match (values[i].as_f64(), prev.and_then(Value::as_f64)) {
                    (Some(a), Some(z)) => {
                        let delta = difference(&values[i], prev.unwrap(), a, z);
                        if delta < 0. && op == "non_negative_derivative" {
                            Value::Null
                        } else {
                            number(delta / (times[i].abs_diff(times[i - n]) as f64 / ticks))?
                        }
                    }
                    _ => Value::Null,
                }
            }
            "difference" => match (values[i].as_f64(), prev.and_then(Value::as_f64)) {
                (Some(a), Some(z)) => number(difference(&values[i], prev.unwrap(), a, z))?,
                _ => Value::Null,
            },
            _ => {
                if i % n == 0 {
                    prefix = (0., 0);
                    suffix.clear();
                    let mut acc = (0., 0usize);
                    for x in values[i.saturating_sub(n - 1)..i].iter().rev() {
                        if let Some(v) = x.as_f64() {
                            acc.0 += v;
                            acc.1 += 1;
                        }
                        suffix.push(acc);
                    }
                }
                if let Some(v) = values[i].as_f64() {
                    prefix.0 += v;
                    prefix.1 += 1;
                }
                let (sum, count) = suffix.pop().unwrap_or_default();
                let count = count + prefix.1;
                if count == 0 {
                    Value::Null
                } else {
                    number((sum + prefix.0) / if op == "moving_avg" { count as f64 } else { 1. })?
                }
            }
        };
        row.push(result);
    }
    Ok(())
}

fn transform(
    b: &mut Buckets,
    fill: &str,
    first: i64,
    end: i64,
    width: i64,
    n: usize,
    ticks: f64,
    calcs: &[Formula],
    bytes: &mut usize,
) -> Result<()> {
    if fill != "none" {
        let mut t = first;
        while t < end {
            if !b.contains_key(&t) {
                let left = b.range(..t).next_back();
                let right = b.range(t..).next();
                let row = match (fill, left, right) {
                    ("zero", _, _) => vec![json!(0); n],
                    ("previous", Some((_, row)), _) => {
                        for v in row.iter().filter(|v| !v.is_number() && !v.is_null()) {
                            *bytes += serde_json::to_vec(v).map_err(storage)?.len();
                            if *bytes > MAX_PAYLOAD {
                                return Err(LIMIT.into());
                            }
                        }
                        row.clone()
                    }
                    ("linear", Some((&a, x)), Some((&z, y))) => {
                        let f = (t as i128 - a as i128) as f64 / (z as i128 - a as i128) as f64;
                        x.iter()
                            .zip(y)
                            .map(|(x, y)| match (x.as_f64(), y.as_f64()) {
                                (Some(x), Some(y)) => number(x * (1. - f) + y * f),
                                _ => Ok(Value::Null),
                            })
                            .collect::<Result<Row>>()?
                    }
                    _ => vec![Value::Null; n],
                };
                b.insert(t, row);
            }
            let Some(next) = t.checked_add(width) else {
                break;
            };
            t = next;
        }
    }
    for c in calcs {
        if let (Operand::Column(col), Operand::Constant(n)) = (&c.left, &c.right)
            && matches!(
                c.op.as_str(),
                "lag"
                    | "lead"
                    | "difference"
                    | "moving_avg"
                    | "moving_sum"
                    | "derivative"
                    | "non_negative_derivative"
            )
        {
            window(b, *col, &c.op, n.as_u64().unwrap() as usize, ticks)?;
            continue;
        }
        for row in b.values_mut() {
            let (left, right) = (c.left.get(row), c.right.get(row));
            let v = match (left.as_f64(), right.as_f64()) {
                (Some(a), Some(b)) => match c.op.as_str() {
                    "+" => number(a + b)?,
                    "-" => number(difference(left, right, a, b))?,
                    "*" => number(a * b)?,
                    "/" if b != 0. => number(a / b)?,
                    "%" if b != 0. => number(a / b * 100.)?,
                    _ => Value::Null,
                },
                _ => Value::Null,
            };
            row.push(v);
        }
    }
    Ok(())
}

impl Dataset {
    pub(super) fn series(&self, q: &Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
        let table = q["table"].as_str().ok_or("400 table")?;
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        let columnar = columnar(q)?;
        let fill = match q.get("fill") {
            None => "none",
            Some(v) => v
                .as_str()
                .filter(|s| matches!(*s, "none" | "null" | "zero" | "previous" | "linear"))
                .ok_or("400 invalid fill")?,
        };
        let mut base = q.clone();
        let obj = base.as_object_mut().unwrap();
        for k in ["compare", "fill", "calculate", "format"] {
            obj.remove(k);
        }
        let mut query = Query::compile(plan, &base)?;
        let snapshot = self.snapshot(table);
        let resolution = query.resolve(&base, table, &snapshot)?;
        base.as_object_mut().unwrap().remove("prefer_rollups");
        let (start, end, width) = (query.start, query.end, query.interval);
        if base.as_object_mut().unwrap().remove("max_points").is_some() {
            base["interval"] = json!(width);
        }
        let delta = q
            .get("compare")
            .map(|c| shift(c, start, end, plan.time.0))
            .transpose()?;
        let first = query.lower(start)?;
        let mut labels = query.columns[1..].to_vec();
        let n = labels.len();
        let calc = formulas(q.get("calculate"), &mut labels)?;
        let measures = labels.len();
        if delta.is_some() {
            for name in labels.clone() {
                labels.extend([
                    format!("baseline_{name}"),
                    format!("difference_{name}"),
                    format!("percent_change_{name}"),
                ]);
            }
        }
        let dims = q["group_by"].as_array().map_or(0, Vec::len);
        let cells = dims + labels.len();
        let mut groups = BTreeMap::<crate::Row, Series>::new();
        let mut result = json!({});
        if q.get("max_points").is_some() {
            result["bucket_interval"] = json!(width);
        }
        if let Some(r) = resolution {
            result["resolution"] = r;
        }
        let mut columns = vec![json!("time")];
        if let Some(names) = q["group_by"].as_array() {
            columns.extend(names.iter().cloned());
        }
        columns.extend(labels.iter().map(|s| json!(s)));
        if columns
            .iter()
            .filter_map(Value::as_str)
            .collect::<BTreeSet<_>>()
            .len()
            != columns.len()
        {
            return Err("400 invalid or duplicate output label".into());
        }
        let dim_cols = if dims == 0 {
            vec![]
        } else {
            rollup::dimensions(
                &serde_json::from_value::<Vec<String>>(q["group_by"].clone()).map_err(storage)?,
                &plan.columns,
            )?
        };
        for (side, d) in [Some(0), delta].into_iter().flatten().enumerate() {
            if side == 1 {
                let obj = base.as_object_mut().unwrap();
                for k in ["start_us", "end_us", "origin_us"] {
                    obj.remove(k);
                }
                base["start"] = json!(start + d);
                base["end"] = json!(end + d);
                base["origin"] =
                    json!((query.origin as i128 + d as i128).rem_euclid(width as i128) as i64);
            }
            let mut answer = self.aggregate_core(&base, None, Some(&snapshot))?;
            for k in ["plan", "profile"] {
                if let Some(v) = answer.get_mut(k) {
                    result[if side == 0 {
                        k.to_string()
                    } else {
                        format!("baseline_{k}")
                    }] = v.take();
                }
            }
            for item in answer["rows"].as_array_mut().unwrap() {
                let row = item.as_array_mut().unwrap();
                let t = row[0]
                    .as_i64()
                    .unwrap()
                    .checked_sub(d)
                    .ok_or("400 shifted bucket overflow")?;
                let values = row.split_off(1 + dims);
                let key = dim_cols
                    .iter()
                    .zip(&row[1..])
                    .map(|(&c, v)| segments::cell(v, &plan.columns[c].1))
                    .collect::<Result<_>>()?;
                let group = groups.entry(key).or_insert_with(|| Series {
                    dimensions: row.split_off(1),
                    ..Default::default()
                });
                if side == 0 {
                    group.current.insert(t, values);
                } else {
                    group.baseline.insert(t, values);
                }
            }
        }
        if dims == 0 && groups.is_empty() {
            groups.insert(vec![], Series::default());
        }
        let steps = (end as i128 - first as i128 + width as i128 - 1) / width as i128;
        let max_rows = 100_000.min(MAX_CELLS / cells);
        if fill != "none" && steps * groups.len() as i128 > max_rows as i128 {
            return Err(LIMIT.into());
        }
        let mut output = vec![];
        let mut bytes = 0;
        for (id, group) in groups.values_mut().enumerate() {
            if id % 1024 == 0 {
                memory::admit("/query")?;
            }
            transform(
                &mut group.current,
                fill,
                first,
                end,
                width,
                n,
                plan.time.0 as f64,
                &calc,
                &mut bytes,
            )?;
            if delta.is_some() {
                transform(
                    &mut group.baseline,
                    fill,
                    first,
                    end,
                    width,
                    n,
                    plan.time.0 as f64,
                    &calc,
                    &mut bytes,
                )?;
                for &t in group.baseline.keys() {
                    group
                        .current
                        .entry(t)
                        .or_insert_with(|| vec![Value::Null; measures]);
                }
            }
            if group.current.len() + output.len() > max_rows {
                return Err(LIMIT.into());
            }
            let dim_bytes = serde_json::to_vec(&group.dimensions)
                .map_err(storage)?
                .len();
            bytes += dim_bytes.saturating_mul(group.current.len());
            if bytes > MAX_PAYLOAD {
                return Err(LIMIT.into());
            }
            for (t, mut values) in std::mem::take(&mut group.current) {
                if delta.is_some() {
                    let old = group
                        .baseline
                        .remove(&t)
                        .unwrap_or_else(|| vec![Value::Null; measures]);
                    for (i, v) in old.into_iter().enumerate() {
                        let (diff, pct) = match (values[i].as_f64(), v.as_f64()) {
                            (Some(a), Some(b)) => {
                                let delta = difference(&values[i], &v, a, b);
                                (
                                    number(delta)?,
                                    if b == 0. {
                                        Value::Null
                                    } else {
                                        number(delta / b * 100.)?
                                    },
                                )
                            }
                            _ => (Value::Null, Value::Null),
                        };
                        values.extend([v, diff, pct]);
                    }
                }
                output.push((t, id, values));
            }
        }
        output.sort_unstable_by_key(|(t, id, _)| (*t, *id));
        result["columns"] = Value::Array(columns);
        let keys: Vec<_> = groups.into_values().map(|g| g.dimensions).collect();
        if columnar {
            let mut times = vec![];
            let mut offsets = vec![0];
            let mut ids = vec![];
            let mut values = vec![vec![]; labels.len()];
            for (t, id, row) in output {
                if times.last() != Some(&t) {
                    if !times.is_empty() {
                        offsets.push(ids.len());
                    }
                    times.push(t);
                }
                ids.push(id);
                for (col, v) in values.iter_mut().zip(row) {
                    col.push(v);
                }
            }
            if !ids.is_empty() {
                offsets.push(ids.len());
            }
            result["times"] = json!(times);
            result["offsets"] = json!(offsets);
            result["groups"] = if ids.is_empty() {
                json!([])
            } else {
                json!(keys)
            };
            result["group_ids"] = json!(ids);
            result["values"] = Value::Array(values.into_iter().map(Value::Array).collect());
        } else {
            result["rows"] = Value::Array(
                output
                    .into_iter()
                    .map(|(t, id, values)| {
                        Value::Array(
                            std::iter::once(json!(t))
                                .chain(keys[id].iter().cloned())
                                .chain(values)
                                .collect(),
                        )
                    })
                    .collect(),
            );
        }
        finish_response(result, None, None, wire)
    }
}
