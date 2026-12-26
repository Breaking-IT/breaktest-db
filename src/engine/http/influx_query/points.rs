use super::*;
type Identity = (i64, String, Tags);
pub(super) type Sample = (i64, Value);
const TAGS: [&str; 3] = ["domain", "entity_id", "friendly_name"];

impl Reader<'_> {
    /// Push time and tag filters down to the storage engine. A selector can
    /// locate the edge cheaply, then reread just that tick for field updates.
    pub(super) fn points(
        &self,
        p: &Parser,
        measurement: Option<&str>,
        edge: Option<(&str, &str)>,
    ) -> Result<BTreeMap<Identity, Fields>> {
        let mut points = BTreeMap::new();
        if p.start < 0 || p.start >= p.end {
            return Ok(points);
        }
        let mut filters = Vec::new();
        if let Some(m) = measurement {
            filters.push(json!(["unit", "eq", m]))
        }
        for c in &p.predicates {
            if matches!(c.op.as_str(), "=" | "==") && c.value.is_string() {
                if measurement.is_none() && c.key == "_measurement" {
                    filters.push(json!(["unit", "eq", c.value]))
                }
                if TAGS.contains(&c.key.as_str()) {
                    filters.push(json!([c.key, "eq", c.value]))
                }
            }
        }
        let mut body = json!({"table":"samples","start":p.start,"end":p.end});
        if let Some((selector, field)) = edge
            && matches!(field, "state" | "value")
            && p.predicates.iter().all(|c| {
                TAGS.contains(&c.key.as_str())
                    && matches!(c.op.as_str(), "=" | "==")
                    && c.value.is_string()
            })
        {
            let mut probe = body.clone();
            let mut where_ = filters.clone();
            where_.push(json!([field, "is_not_null"]));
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
        if !filters.is_empty() {
            body["filters"] = Value::Array(filters)
        }
        body["columns"] = json!([
            "time",
            "unit",
            "domain",
            "entity_id",
            "friendly_name",
            "value",
            "state",
            "attributes"
        ]);
        let mut r = self.read("query", body)?;
        let rows = r["rows"].as_array_mut().ok_or(BAD)?;
        let mut cells = 0;
        let mut budget = 32usize << 20;
        for (i, row) in rows.iter_mut().enumerate() {
            if i % 2048 == 0 {
                memory::admit("/query")?;
            }
            let t = row[0].as_i64().ok_or(BAD)?;
            let unit = row[1].as_str().ok_or(BAD)?.to_owned();
            let mut tags = Tags::new();
            for (j, key) in TAGS.iter().enumerate() {
                if let Value::String(v) = row[j + 2].take() {
                    tags.insert(key.to_string(), v);
                }
            }
            let mut fields = Fields::new();
            if let Value::Object(extra) = row[7].take() {
                for (k, v) in extra {
                    if let Some(tag) = k.strip_prefix("tag:") {
                        tags.insert(tag.to_owned(), v.as_str().ok_or(BAD)?.to_owned());
                    } else {
                        fields.insert(k, v);
                    }
                }
            }
            if !row[5].is_null() {
                fields.insert("value".into(), json!(row[5].as_f64().ok_or(BAD)?));
            }
            if !row[6].is_null() {
                fields.insert("state".into(), row[6].take());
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
            points
                .entry((t, unit, tags))
                .or_insert_with(Fields::new)
                .extend(fields);
        }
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
