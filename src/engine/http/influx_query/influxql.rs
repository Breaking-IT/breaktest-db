use super::*;
mod native;

pub(super) fn run(
    reader: &Reader,
    p: Parser<'_>,
    epoch: Option<&str>,
    has_db: bool,
) -> Result<Value> {
    let mut p = p;
    let series = if p.take("show") {
        show(reader, &mut p)?
    } else {
        if !has_db {
            return Err("400 database required".into());
        }
        p.need("select")?;
        let select = Select::parse(&mut p)?;
        select.execute(reader, &p, epoch.map(parse::unit).transpose()?)?
    };
    let mut result = json!({"statement_id":0});
    if !series.is_empty() {
        result["series"] = Value::Array(series)
    }
    Ok(json!({"results":[result]}))
}

fn show(reader: &Reader, p: &mut Parser) -> Result<Vec<Value>> {
    if p.take("databases") {
        p.done()?;
        reader.check()?;
        return Ok(vec![
            json!({"name":"databases","columns":["name"],"values":reader.visible.iter().map(|s|[s]).collect::<Vec<_>>()}),
        ]);
    }
    if p.take("measurements") {
        p.done()?;
        let names = reader.read(
            "tags",
            json!({"tag":reader.layout.measurement,"table":reader.layout.table,"start":0,"end":i64::MAX}),
        )?;
        if names["truncated"] == true {
            return Err(LIMIT.into());
        }
        let mut values = names["values"]
            .as_array()
            .ok_or(BAD)?
            .iter()
            .filter_map(Value::as_str)
            .map(|s| [s])
            .collect::<Vec<_>>();
        values.sort();
        return Ok(if values.is_empty() {
            vec![]
        } else {
            vec![json!({"name":"measurements","columns":["name"],"values":values})]
        });
    }
    let field = p.take("field");
    if !field {
        p.need("tag")?
    }
    let values = !field && p.take("values");
    if !values {
        p.need("keys")?;
    }
    let measurement = if p.take("from") {
        Some(p.name()?)
    } else {
        None
    };
    let key = if values {
        p.expect("with key =")?;
        let key = p.name()?;
        if p.take("where") {
            p.conditions(false, 0)?;
        }
        Some(key)
    } else {
        None
    };
    p.done()?;
    // Distinct tag values do not depend on field overwrites. The native
    // grouped planner can discover them without loading every physical row.
    if let (Some(key), Some(name)) = (&key, &measurement)
        && let Some(column) = reader.layout.tags.get(key)
        && p.predicates.is_empty()
        && p.start < p.end
        && !reader.layout.legacy
    {
        let response = reader.read(
            "tags",
            json!({
                "table": reader.layout.table, "tag":column, "start":p.start,"end":p.end,
                "filters":[[reader.layout.measurement,"eq",name]]
            }),
        );
        match response {
            Ok(data) => {
                let mut values = data["values"]
                    .as_array()
                    .ok_or(BAD)?
                    .iter()
                    .map(|v| v.as_str().ok_or(BAD))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                values.sort_unstable();
                if values.is_empty() {
                    return Ok(vec![]);
                }
                return Ok(vec![json!({"name":name,"columns":["key","value"],
                    "values":values.into_iter().map(|v|[key.as_str(),v]).collect::<Vec<_>>()})]);
            }
            Err(e) if e == "400 unknown tag" => {}
            Err(e) => return Err(e),
        }
    }
    let mut sets: BTreeMap<String, BTreeSet<Vec<String>>> = BTreeMap::new();
    for ((_, name, tags), fields) in reader.points(p, measurement.as_deref(), None, None)? {
        let keys = sets.entry(name).or_default();
        if let Some(key) = &key {
            if let Some(value) = tags.get(key)
                && p.predicates
                    .iter()
                    .all(|c| c.matches(tags.get(&c.key).map(|s| json!(s)).as_ref()))
            {
                keys.insert(vec![key.clone(), value.clone()]);
            }
        } else if field {
            for (k, v) in fields {
                let kind = match v {
                    Value::Bool(_) => "boolean",
                    Value::String(_) => "string",
                    Value::Number(n) if n.is_f64() => "float",
                    Value::Number(_) => "integer",
                    _ => return Err(BAD.into()),
                };
                keys.insert(vec![k, kind.into()]);
            }
        } else {
            keys.extend(tags.into_keys().map(|k| vec![k]));
        }
    }
    let cols = if values {
        vec!["key", "value"]
    } else if field {
        vec!["fieldKey", "fieldType"]
    } else {
        vec!["tagKey"]
    };
    Ok(sets
        .into_iter()
        .filter(|(_, keys)| !keys.is_empty())
        .map(|(name, keys)| json!({"name":name,"columns":cols,"values":keys}))
        .collect())
}

struct Measure {
    op: String,
    field: String,
    label: String,
}

struct Select {
    measures: Vec<Measure>,
    measurement: String,
    field: String,
    alias: String,
    projection: Vec<(String, String)>,
    percentile: Option<f64>,
    function: String,
    group: Vec<String>,
    all_tags: bool,
    width: Option<i64>,
    fill: Value,
    desc: bool,
    offset: usize,
    limit: usize,
    unit: i64,
}
impl Select {
    fn parse(p: &mut Parser) -> Result<Self> {
        let wildcard = p.take("*");
        let name = if wildcard { String::new() } else { p.name()? };
        let mut percentile = None;
        let mut unit = SECOND;
        let (function, field) = if p.take("(") {
            let f = name.to_ascii_lowercase();
            if f != "percentile" && !points::reducer(&f) {
                return Err(BAD.into());
            }
            let field = p.name()?;
            if f == "percentile" {
                p.need(",")?;
                let q = p.pop()?.parse::<f64>().map_err(|_| BAD)?;
                if !(0.0..=100.0).contains(&q) {
                    return Err(BAD.into());
                }
                percentile = Some(q);
            }
            if matches!(f.as_str(), "derivative" | "integral") && p.take(",") {
                unit = parse::duration(p.pop()?)?
            }
            p.need(")")?;
            (f, field)
        } else {
            (String::new(), name)
        };
        let alias = if p.take("as") {
            p.name()?
        } else if function.is_empty() {
            field.clone()
        } else {
            function.clone()
        };
        let mut projection = Vec::new();
        if wildcard && !alias.is_empty() {
            return Err(BAD.into());
        }
        if function.is_empty() && !wildcard {
            projection.push((field.clone(), alias.clone()));
            while p.take(",") {
                if projection.len() >= 64 {
                    return Err(LIMIT.into());
                }
                let name = p.name()?;
                let label = if p.take("as") {
                    p.name()?
                } else {
                    name.clone()
                };
                projection.push((name, label));
            }
        }
        let mut measures = vec![];
        if !function.is_empty() {
            measures.push(Measure {
                op: function.clone(),
                field: field.clone(),
                label: alias.clone(),
            });
            while p.take(",") {
                if measures.len() >= 64 {
                    return Err(LIMIT.into());
                }
                let op = p.name()?.to_ascii_lowercase();
                p.need("(")?;
                let field = p.name()?;
                p.need(")")?;
                let label = if p.take("as") {
                    p.name()?
                } else {
                    let mut label = op.clone();
                    let mut i = 1;
                    while measures.iter().any(|m| m.label == label) {
                        label = format!("{op}_{i}");
                        i += 1;
                    }
                    label
                };
                if measures.iter().any(|m| m.label == label) {
                    return Err(BAD.into());
                }
                measures.push(Measure { op, field, label });
            }
            if measures.len() > 1
                && measures
                    .iter()
                    .any(|m| !matches!(m.op.as_str(), "max" | "min" | "sum" | "count" | "mean"))
            {
                return Err(BAD.into());
            }
        }
        p.need("from")?;
        let mut measurement = p.name()?;
        if p.take(".") {
            if measurement != "autogen" {
                return Err(BAD.into());
            }
            measurement = p.name()?;
        }
        if p.take("where") {
            p.conditions(false, 0)?
        }
        let mut group = vec![];
        let mut all_tags = false;
        let mut width = None;
        let mut fill = Value::Null;
        if p.take("group") {
            p.need("by")?;
            loop {
                if p.take("time") {
                    if width.is_some()
                        || matches!(
                            function.as_str(),
                            "" | "derivative" | "difference" | "integral"
                        )
                    {
                        return Err(BAD.into());
                    }
                    p.need("(")?;
                    width = Some(parse::duration(p.pop()?)?);
                    p.need(")")?;
                } else if p.take("*") {
                    if all_tags || !group.is_empty() {
                        return Err(BAD.into());
                    }
                    all_tags = true;
                } else {
                    if all_tags {
                        return Err(BAD.into());
                    }
                    group.push(p.name()?);
                    if group.len() > 16 {
                        return Err(LIMIT.into());
                    }
                }
                if !p.take(",") {
                    break;
                }
            }
            if p.take("fill") {
                if width.is_none() {
                    return Err(BAD.into());
                }
                p.need("(")?;
                fill = if p.take("previous") {
                    json!("previous")
                } else if p.take("none") {
                    json!("none")
                } else if p.take("null") {
                    Value::Null
                } else {
                    let sign = if p.take("-") { -1. } else { 1. };
                    json!(sign * p.pop()?.parse::<f64>().map_err(|_| BAD)?)
                };
                p.need(")")?;
            }
        }
        let desc = if p.take("order") {
            p.expect("by time")?;
            if p.take("desc") {
                true
            } else {
                p.take("asc");
                false
            }
        } else {
            false
        };
        let limit = if p.take("limit") { p.number()? } else { ROWS };
        let offset = if p.take("offset") { p.number()? } else { 0 };
        p.done()?;
        Ok(Self {
            measures,
            measurement,
            field,
            alias,
            projection,
            percentile,
            function,
            group,
            all_tags,
            width,
            fill,
            desc,
            limit,
            offset,
            unit,
        })
    }

    fn reduce(&self, rows: &[Sample]) -> Result<Vec<Sample>> {
        if let Some(q) = self.percentile {
            let rank = (rows.len() as f64 * q / 100.).round() as usize;
            if rank == 0 {
                return Ok(vec![]);
            }
            let mut ordered: Vec<_> = rows.iter().collect();
            if ordered.iter().any(|r| !r.1.is_number()) {
                return Err(BAD.into());
            }
            let (_, item, _) = ordered.select_nth_unstable_by(rank - 1, |a, b| {
                parse::compare(&a.1, &b.1).unwrap().then(a.0.cmp(&b.0))
            });
            return Ok(vec![(item.0, item.1.clone())]);
        }
        reduce(&self.function, rows, self.unit)
    }

    fn raw(&self, reader: &Reader, p: &Parser, epoch: Option<i64>) -> Result<Vec<Value>> {
        let latest = self.desc
            && self.limit == 1
            && self.offset == 0
            && self.projection.is_empty()
            && (!self.group.is_empty() || self.all_tags);
        if !latest && (self.all_tags || !self.group.is_empty()) {
            return Err(BAD.into());
        }
        if self.projection.is_empty()
            && let Some(result) = self.fast_rows(reader, p, epoch, latest)?
        {
            return Ok(result);
        }
        let mut rows = Vec::new();
        let mut keys = BTreeSet::new();
        let mut tag_keys = BTreeSet::new();
        for ((t, _, tags), fields) in reader.points(p, Some(&self.measurement), None, None)? {
            if !p.predicates.iter().all(|c| match tags.get(&c.key) {
                Some(s) => c.matches(Some(&json!(s))),
                None => c.matches(fields.get(&c.key)),
            }) {
                continue;
            }
            if self.projection.is_empty() {
                keys.extend(fields.keys().cloned());
                tag_keys.extend(tags.keys().cloned());
                if keys.len() + tag_keys.len() > 256 {
                    return Err(LIMIT.into());
                }
            } else if !self.projection.iter().any(|(k, _)| fields.contains_key(k)) {
                continue;
            }
            rows.push((t, tags, fields));
        }
        if self.desc {
            rows.reverse();
        }
        let mut columns = vec![String::from("time")];
        if self.projection.is_empty() {
            columns.extend(keys.union(&tag_keys).cloned());
            columns.extend(keys.intersection(&tag_keys).map(|k| format!("{k}_1")));
        } else {
            columns.extend(self.projection.iter().map(|(_, a)| a.clone()));
        }
        let mut values = Vec::new();
        let mut output = vec![];
        let mut seen = BTreeSet::new();
        let header = self.measurement.len() + columns.iter().map(String::len).sum::<usize>();
        for (t, tags, fields) in
            rows.into_iter()
                .skip(self.offset)
                .take(if latest { ROWS } else { self.limit })
        {
            if (values.len() + output.len() + 1) * columns.len() > 1_000_000 {
                return Err(LIMIT.into());
            }
            let mut row = vec![epoch.map_or_else(|| json!(stamp(t)), |scale| json!(t / scale))];
            if self.projection.is_empty() {
                for k in keys.union(&tag_keys) {
                    row.push(if keys.contains(k) {
                        fields.get(k).cloned().unwrap_or_default()
                    } else {
                        json!(tags.get(k))
                    });
                }
                for k in keys.intersection(&tag_keys) {
                    row.push(json!(tags.get(k)));
                }
            } else {
                for (k, _) in &self.projection {
                    row.push(fields.get(k).cloned().unwrap_or_else(|| json!(tags.get(k))));
                }
            }
            if latest {
                let key: Tags = tags
                    .into_iter()
                    .filter(|(k, _)| self.all_tags || self.group.contains(k))
                    .collect();
                if seen.insert(key.clone()) {
                    if header.saturating_mul(seen.len()) > BYTES {
                        return Err(LIMIT.into());
                    }
                    output.push(json!({"name":self.measurement,"tags":key,"columns":columns,"values":[row]}))
                }
            } else {
                values.push(row);
            }
        }
        if latest {
            return Ok(output);
        }
        if values.is_empty() {
            return Ok(vec![]);
        }
        Ok(vec![
            json!({"name":self.measurement,"columns":columns,"values":values}),
        ])
    }

    fn execute(&self, reader: &Reader, p: &Parser, epoch: Option<i64>) -> Result<Vec<Value>> {
        if self.function.is_empty() && self.projection.len() != 1 {
            return self.raw(reader, p, epoch);
        }
        if let Some(result) = self.aggregate_query(reader, p, epoch)? {
            return Ok(result);
        }
        let edge = if self.width.is_none()
            && !self.all_tags
            && self.group.is_empty()
            && matches!(self.function.as_str(), "first" | "last")
        {
            Some((self.function.as_str(), self.field.as_str()))
        } else {
            None
        };
        let mut groups: BTreeMap<Tags, Vec<Sample>> = BTreeMap::new();
        let end = if self.width.is_some() && p.end == i64::MAX {
            p.now + 1
        } else {
            p.end
        };
        for ((t, _, mut tags), mut fields) in
            reader.points(p, Some(&self.measurement), edge, Some(&self.field))?
        {
            if t >= end
                || !p.predicates.iter().all(|c| match tags.get(&c.key) {
                    Some(s) => c.matches(Some(&json!(s))),
                    None => c.matches(fields.get(&c.key)),
                })
            {
                continue;
            }
            if let Some(value) = fields.remove(&self.field) {
                if !self.all_tags {
                    tags.retain(|k, _| self.group.contains(k));
                }
                groups.entry(tags).or_default().push((t, value));
            }
        }
        let mut output = vec![];
        let mut remaining = ROWS;
        let mut budget = BYTES;
        for (tags, rows) in groups {
            let mut rows = if let Some(width) = self.width {
                let first = p.start / width * width;
                let count = ((end - 1 - first) / width + 1) as usize;
                remaining = remaining.checked_sub(count).ok_or(LIMIT)?;
                self.buckets(rows, first, width, count, &mut budget)?
            } else if self.function.is_empty() {
                rows
            } else {
                let mut values = self.reduce(&rows)?;
                if matches!(
                    self.function.as_str(),
                    "sum" | "count" | "mean" | "spread" | "median" | "stddev"
                ) {
                    for row in &mut values {
                        row.0 = p.start;
                    }
                }
                values
            };
            if self.desc {
                rows.reverse()
            }
            let values: Vec<_> = rows
                .into_iter()
                .skip(self.offset)
                .take(self.limit)
                .map(|(t, v)| {
                    let ts = epoch.map_or_else(|| json!(stamp(t)), |scale| json!(t / scale));
                    Value::Array(vec![ts, v])
                })
                .collect();
            if values.is_empty() {
                continue;
            }
            budget = budget
                .checked_sub(self.alias.len() + self.measurement.len() + 64)
                .ok_or(LIMIT)?;
            let mut item = json!({"name":self.measurement,"columns":["time",self.alias]});
            item["values"] = Value::Array(values);
            if !tags.is_empty() {
                item["tags"] = json!(tags)
            }
            output.push(item);
        }
        Ok(output)
    }

    fn buckets(
        &self,
        rows: Vec<Sample>,
        first: i64,
        width: i64,
        count: usize,
        budget: &mut usize,
    ) -> Result<Vec<Sample>> {
        let mut out = vec![];
        let mut previous = Value::Null;
        let mut left = 0;
        for n in 0..count {
            let t = first + n as i64 * width;
            let right = left + rows[left..].partition_point(|(x, _)| *x < t.saturating_add(width));
            let value = if right > left {
                let v = self
                    .reduce(&rows[left..right])?
                    .pop()
                    .map_or(Value::Null, |x| x.1);
                left = right;
                previous = v.clone();
                v
            } else if self.fill == "none" {
                continue;
            } else if self.fill == "previous" {
                previous.clone()
            } else if self.fill.is_null() && self.function == "count" {
                json!(0)
            } else {
                self.fill.clone()
            };
            *budget = budget
                .checked_sub(32 + value.as_str().map_or(0, str::len))
                .ok_or(LIMIT)?;
            out.push((t, value));
        }
        Ok(out)
    }
}
