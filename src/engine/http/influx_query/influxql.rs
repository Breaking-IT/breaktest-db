use super::*;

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
            json!({"name":"databases","columns":["name"],"values":[[reader.id]]}),
        ]);
    }
    if p.take("measurements") {
        p.done()?;
        let names = reader.read(
            "tags",
            json!({"tag":"unit","table":"samples","start":0,"end":i64::MAX}),
        )?;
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
    p.need("keys")?;
    let measurement = if p.take("from") {
        Some(p.name()?)
    } else {
        None
    };
    p.done()?;
    let mut sets: BTreeMap<String, BTreeSet<Vec<String>>> = BTreeMap::new();
    for ((_, name, tags), fields) in reader.points(p, measurement.as_deref(), None)? {
        let keys = sets.entry(name).or_default();
        if field {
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
    let cols = if field {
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

struct Select {
    measurement: String,
    field: String,
    alias: String,
    function: String,
    group: Vec<String>,
    width: Option<i64>,
    fill: Value,
    desc: bool,
    offset: usize,
    limit: usize,
    unit: i64,
}
impl Select {
    fn parse(p: &mut Parser) -> Result<Self> {
        let name = p.name()?;
        let mut unit = SECOND;
        let (function, field) = if p.take("(") {
            let f = name.to_ascii_lowercase();
            if !points::reducer(&f) {
                return Err(BAD.into());
            }
            let field = p.name()?;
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
                } else {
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
            measurement,
            field,
            alias,
            function,
            group,
            width,
            fill,
            desc,
            limit,
            offset,
            unit,
        })
    }

    fn execute(&self, reader: &Reader, p: &Parser, epoch: Option<i64>) -> Result<Vec<Value>> {
        let edge = if self.width.is_none()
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
        for ((t, _, mut tags), mut fields) in reader.points(p, Some(&self.measurement), edge)? {
            if t >= end
                || !p.predicates.iter().all(|c| match tags.get(&c.key) {
                    Some(s) => c.matches(Some(&json!(s))),
                    None => c.matches(fields.get(&c.key)),
                })
            {
                continue;
            }
            if let Some(value) = fields.remove(&self.field) {
                tags.retain(|k, _| self.group.contains(k));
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
                let mut values = reduce(&self.function, &rows, self.unit)?;
                if matches!(self.function.as_str(), "sum" | "count" | "mean" | "spread") {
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
                let (_, v) = reduce(&self.function, &rows[left..right], self.unit)?
                    .pop()
                    .ok_or(BAD)?;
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
