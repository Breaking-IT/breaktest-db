use super::*;
type Identity = (i64, String, Tags);
pub(super) type Sample = (i64, Value);

impl Reader<'_> {
    /// Push time and tag filters down to the storage engine. A selector can
    /// locate the edge cheaply, then reread just that tick for field updates.
    pub(super) fn points(
        &self,
        p: &Parser,
        measurement: Option<&str>,
        edge: Option<(&str, &str)>,
        field: Option<&str>,
    ) -> Result<Vec<(Identity, Fields)>> {
        let mut points = Vec::new();
        if p.start < 0 || p.start >= p.end {
            return Ok(points);
        }
        let schema = &self.layout;
        let mut filters = Vec::new();
        if let Some(m) = measurement {
            filters.push(json!([schema.measurement, "eq", m]))
        }
        for c in &p.predicates {
            if c.op == "in"
                && let Some(column) = schema.tags.get(&c.key)
            {
                filters.push(json!([column, "in", c.value]));
            }
            if matches!(c.op.as_str(), "=" | "==") && c.value.is_string() {
                if measurement.is_none() && c.key == "_measurement" {
                    filters.push(json!([schema.measurement, "eq", c.value]))
                }
                if let Some(column) = schema.tags.get(&c.key) {
                    filters.push(json!([column, "eq", c.value]))
                }
            }
        }
        let mut body = json!({"table":schema.table,"start":p.start,"end":p.end});
        if let Some((selector, field)) = edge
            && let Some(column) = schema.fields.get(field)
            && p.predicates.iter().all(|c| {
                schema.tags.contains_key(&c.key)
                    && matches!(c.op.as_str(), "=" | "==")
                    && c.value.is_string()
            })
        {
            let mut probe = body.clone();
            let mut where_ = filters.clone();
            where_.push(json!([column, "is_not_null"]));
            probe["filters"] = json!(where_);
            probe["columns"] = json!(["time"]);
            probe["limit"] = json!(1);
            probe["order"] = json!(if selector == "last" { "desc" } else { "asc" });
            let r = self.read("query", probe)?;
            let Some(t) = r["rows"][0][0].as_i64() else {
                return Ok(points);
            };
            body["start"] = json!(t);
            body["end"] = json!(t.saturating_add(1));
        }
        // Preserve every identity tag and any fields used by predicates.
        // A sparse update without the requested field cannot change its value,
        // unless a predicate also depends on the other fields at this tick.
        let field = field.filter(|_| {
            p.predicates.iter().all(|c| {
                schema.tags.contains_key(&c.key)
                    || (measurement.is_none()
                        && matches!(
                            c.key.as_str(),
                            "_field" | "_measurement" | "_time" | "_value"
                        ))
            })
        });
        let projected: Vec<_> = schema
            .fields
            .iter()
            .filter(|(k, _)| field.is_none_or(|f| f == k.as_str()))
            .collect();
        if let Some(column) = field.and_then(|k| schema.fields.get(k)) {
            filters.push(json!([column, "is_not_null"]));
        }
        if !filters.is_empty() {
            body["filters"] = Value::Array(filters)
        }
        let mut columns = vec!["time", schema.measurement.as_str()];
        columns.extend(schema.tags.values().map(String::as_str));
        columns.extend(projected.iter().map(|(_, column)| column.as_str()));
        columns.extend(schema.extra.as_deref());
        body["columns"] = json!(columns);
        let mut r = self.read("query", body)?;
        let rows = r["rows"].as_array_mut().ok_or(BAD)?;
        let mut cells = 0;
        let mut budget = 32usize << 20;
        for (i, row) in rows.iter_mut().enumerate() {
            if i % 2048 == 0 {
                memory::admit("/query")?;
            }
            let t = row[0].as_i64().ok_or(BAD)?;
            let row = row.as_array_mut().ok_or(BAD)?;
            if row.len() != columns.len() {
                return Err(BAD.into());
            }
            let unit = row[1].as_str().ok_or(BAD)?.to_owned();
            let mut tags = Tags::new();
            let mut fields = Fields::new();
            let mut rest = row[2..].iter_mut().map(Value::take);
            for (key, v) in schema.tags.keys().zip(&mut rest) {
                if let Value::String(v) = v {
                    tags.insert(key.clone(), v);
                } else if !v.is_null() {
                    return Err(BAD.into());
                }
            }
            for (key, v) in projected.iter().map(|(key, _)| *key).zip(&mut rest) {
                if !v.is_null() {
                    let v = if schema.legacy && key == "value" {
                        json!(v.as_f64().ok_or(BAD)?)
                    } else {
                        v
                    };
                    fields.insert(key.clone(), v);
                }
            }
            if let Some(Value::Object(extra)) = rest.next() {
                for (k, v) in extra {
                    if let Some(tag) = k.strip_prefix(&schema.prefix) {
                        tags.entry(tag.to_owned())
                            .or_insert(v.as_str().ok_or(BAD)?.to_owned());
                    } else if field.is_none_or(|f| f == k) {
                        fields.entry(k).or_insert(v);
                    }
                }
            }
            cells += tags.len() + fields.len();
            if cells > 1_000_000 {
                return Err(LIMIT.into());
            }
            let bytes = unit.len()
                + tags.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
                + fields
                    .iter()
                    .map(|(k, v)| k.len() + v.as_str().map_or(8, str::len))
                    .sum::<usize>();
            budget = budget.checked_sub(bytes).ok_or(LIMIT)?;
            if !fields.is_empty() {
                points.push(((t, unit, tags), fields));
            }
        }
        // Raw reads are ordered by time. Stable ordering preserves the last
        // write for each field even when updates straddle a storage flush.
        // Avoid allocating a tree node per observation on long range scans.
        points.sort_by(|a, b| a.0.cmp(&b.0));
        points.dedup_by(|later, earlier| {
            if later.0 != earlier.0 {
                return false;
            }
            earlier.1.append(&mut later.1);
            true
        });
        Ok(points)
    }
}

pub(super) fn reducer(f: &str) -> bool {
    matches!(
        f,
        "first"
            | "last"
            | "min"
            | "max"
            | "count"
            | "mean"
            | "sum"
            | "spread"
            | "median"
            | "stddev"
            | "integral"
            | "difference"
            | "derivative"
    )
}
pub(super) fn selected<'a>(f: &str, values: impl Iterator<Item = &'a Value>) -> Result<usize> {
    let mut best: Option<(usize, &Value)> = None;
    for (i, v) in values.enumerate() {
        let replace = if let Some((_, old)) = &best {
            let cmp = parse::compare(v, old).ok_or(BAD)?;
            match f {
                "first" => false,
                "last" => true,
                "max" => cmp.is_gt(),
                "min" => cmp.is_lt(),
                _ => return Err(BAD.into()),
            }
        } else {
            true
        };
        if replace {
            best = Some((i, v))
        }
    }
    best.map(|(i, _)| i).ok_or_else(|| BAD.into())
}
pub(super) fn reduce(f: &str, rows: &[Sample], unit: i64) -> Result<Vec<Sample>> {
    if rows.is_empty() {
        return Ok(vec![]);
    }
    if matches!(f, "first" | "last" | "min" | "max") {
        let i = selected(f, rows.iter().map(|(_, v)| v))?;
        return Ok(vec![rows[i].clone()]);
    }
    if f == "count" {
        return Ok(vec![(0, json!(rows.len()))]);
    }
    if f == "sum" && rows.iter().all(|(_, v)| v.is_i64() || v.is_u64()) {
        // Preserve integer field precision beyond the 53-bit float mantissa.
        let sum: i128 = rows
            .iter()
            .map(|(_, v)| {
                v.as_i64()
                    .map(i128::from)
                    .unwrap_or_else(|| i128::from(v.as_u64().unwrap()))
            })
            .sum();
        let value = i64::try_from(sum)
            .map(Value::from)
            .or_else(|_| u64::try_from(sum).map(Value::from))
            .map_err(|_| BAD)?;
        return Ok(vec![(0, value)]);
    }
    if f == "median" {
        let mut nums = rows
            .iter()
            .map(|r| r.1.as_f64().ok_or(BAD))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let n = nums.len();
        let (left, mid, _) = nums.select_nth_unstable_by(n / 2, f64::total_cmp);
        let value = if n % 2 == 1 {
            *mid
        } else {
            *mid / 2. + left.iter().copied().fold(f64::NEG_INFINITY, f64::max) / 2.
        };
        return Ok(vec![(0, json!(value))]);
    }
    if f == "stddev" {
        if rows.len() < 2 {
            return Ok(vec![]);
        }
        let (mut mean, mut m2) = (0., 0.);
        for (i, (_, v)) in rows.iter().enumerate() {
            let x = v.as_f64().ok_or(BAD)?;
            let d = x - mean;
            mean += d / (i + 1) as f64;
            m2 += d * (x - mean);
        }
        let sd = (m2 / (rows.len() - 1) as f64).sqrt();
        if !sd.is_finite() {
            return Err(BAD.into());
        }
        return Ok(vec![(0, json!(sd))]);
    }
    let mut total = 0.;
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    let mut previous = None;
    let mut out = vec![];
    for (t, v) in rows {
        let n = v.as_f64().ok_or(BAD)?;
        min = min.min(n);
        max = max.max(n);
        if matches!(f, "sum" | "mean") {
            total += n
        }
        if let Some((a, x)) = previous
            && *t > a
        {
            let dt = (*t - a) as f64;
            match f {
                "difference" => out.push((*t, json!(n - x))),
                "derivative" => out.push((*t, json!((n - x) * unit as f64 / dt))),
                "integral" => total += dt * (x + n) / (2. * unit as f64),
                _ => {}
            }
        }
        previous = Some((*t, n));
    }
    let val = match f {
        "difference" | "derivative" => return Ok(out),
        "integral" | "sum" => total,
        "mean" => total / rows.len() as f64,
        "spread" => max - min,
        _ => return Err(BAD.into()),
    };
    if !val.is_finite() {
        return Err(BAD.into());
    }
    Ok(vec![(0, json!(val))])
}
