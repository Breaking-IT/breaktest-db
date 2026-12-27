//! Translate only operations whose point and native semantics agree.
use super::*;
use crate::engine::datasets::influx_read::InfluxScan;
type Buckets = BTreeMap<Tags, BTreeMap<i64, Vec<Value>>>;

fn timestamp(t: i64, epoch: Option<i64>) -> Value {
    epoch.map_or_else(|| json!(stamp(t)), |scale| json!(t / scale))
}

impl Select {
    fn scan(&self, reader: &Reader, p: &Parser) -> Result<Option<(InfluxScan, Vec<Value>)>> {
        let schema = &reader.layout;
        if schema.legacy || reader.db.readonly || p.start < 0 || p.start >= p.end {
            return Ok(None);
        }
        let store = reader.db.datasets.get_or_init(Default::default);
        // Recheck the dataset grant and open the catalog on the first read.
        reader.read("status", json!({}))?;
        let hint = self.group.first().or_else(|| {
            p.predicates
                .iter()
                .find(|c| schema.tags.contains_key(&c.key))
                .map(|c| &c.key)
        });
        let Some(scan) = store.influx_scan(
            &reader.id,
            schema,
            &self.measurement,
            hint.map(String::as_str),
        )?
        else {
            return Ok(None);
        };
        let mut filters = vec![];
        for c in &p.predicates {
            if let Some(col) = schema.tags.get(&c.key) {
                let op = match c.op.as_str() {
                    "=" | "==" if c.value.is_string() => "eq",
                    "in" => "in",
                    _ => return Ok(None),
                };
                filters.push(json!([col, op, c.value]));
            } else if let Some(col) = schema.fields.get(&c.key)
                && matches!(
                    scan.mapped_kind(col),
                    Some("smallint" | "integer" | "bigint")
                )
                && let Some(n) = c.value.as_f64()
                && n.fract() == 0.
                && n.abs() < 4503599627370496.
            {
                if matches!(scan.mapped_kind(col), Some("smallint"))
                    && i16::try_from(n as i64).is_err()
                    || matches!(scan.mapped_kind(col), Some("integer"))
                        && i32::try_from(n as i64).is_err()
                {
                    return Ok(None);
                }
                let op = match c.op.as_str() {
                    ">" => "gt",
                    ">=" => "gte",
                    "<" => "lt",
                    "<=" => "lte",
                    _ => return Ok(None),
                };
                filters.push(json!([col, op, n as i64]));
            } else {
                return Ok(None);
            }
        }
        if scan.mixed {
            if filters.len() >= 32 {
                return Ok(None);
            }
            filters.push(json!([schema.measurement, "eq", self.measurement]));
        }
        Ok(Some((scan, filters)))
    }

    pub(super) fn fast_rows(
        &self,
        reader: &Reader,
        p: &Parser,
        epoch: Option<i64>,
        latest: bool,
    ) -> Result<Option<Vec<Value>>> {
        let schema = &reader.layout;
        if self.all_tags
            || self.group.len() > 1
            || schema.fields.is_empty()
            || schema.fields.keys().any(|k| schema.tags.contains_key(k))
        {
            return Ok(None);
        }
        let Some((scan, filters)) = self.scan(reader, p)? else {
            return Ok(None);
        };
        let mut cols = vec!["time".to_string()];
        let mut labels = cols.clone();
        let mut keys = schema.tags.iter().chain(&schema.fields).collect::<Vec<_>>();
        keys.sort_by_key(|(k, _)| *k);
        for (k, v) in keys {
            if scan.mapped_kind(v).is_none() {
                return Ok(None);
            }
            cols.push(v.clone());
            labels.push(k.clone());
        }
        let group = if latest {
            let Some(col) = schema.tags.get(&self.group[0]) else {
                return Ok(None);
            };
            if !scan.unique_tag(col) {
                return Ok(None);
            }
            Some(col.as_str())
        } else {
            None
        };
        let filters = (!filters.is_empty()).then_some(Value::Array(filters));
        let mut rows = scan.rows(&cols, filters.as_ref(), p.start, p.end, group)?;
        if rows.is_empty() {
            return Ok(Some(vec![]));
        }
        let positions = schema
            .tags
            .keys()
            .map(|k| labels.iter().position(|v| v == k).unwrap())
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| {
            a[0].as_i64().cmp(&b[0].as_i64()).then_with(|| {
                positions
                    .iter()
                    .map(|&i| a[i].as_str())
                    .cmp(positions.iter().map(|&i| b[i].as_str()))
            })
        });
        if self.desc {
            rows.reverse()
        }
        for r in &mut rows {
            r[0] = timestamp(r[0].as_i64().ok_or(BAD)?, epoch)
        }
        if latest {
            let i = labels.iter().position(|k| k == &self.group[0]).ok_or(BAD)?;
            let mut out = vec![];
            let header = self.measurement.len() + labels.iter().map(String::len).sum::<usize>();
            if header.saturating_mul(rows.len()) > BYTES {
                return Err(LIMIT.into());
            }
            for row in rows {
                out.push(json!({"name":self.measurement,"tags":{(self.group[0].clone()):row[i]},"columns":labels,"values":[row]}))
            }
            return Ok(Some(out));
        }
        let values: Vec<_> = rows
            .into_iter()
            .skip(self.offset)
            .take(self.limit)
            .collect();
        if values.is_empty() {
            return Ok(Some(vec![]));
        }
        let mut series = json!({"name":self.measurement,"columns":labels});
        series["values"] = Value::Array(values.into_iter().map(Value::Array).collect());
        Ok(Some(vec![series]))
    }

    fn native_buckets(
        &self,
        reader: &Reader,
        p: &Parser,
        end: i64,
        width: i64,
    ) -> Result<Option<Buckets>> {
        if self.all_tags || self.measures.is_empty() {
            return Ok(None);
        }
        let schema = &reader.layout;
        let Some((scan, filters)) = self.scan(reader, p)? else {
            return Ok(None);
        };
        let mut group = vec![];
        for name in &self.group {
            let Some(col) = schema.tags.get(name) else {
                return Ok(None);
            };
            if scan.mapped_kind(col) != Some("text") {
                return Ok(None);
            }
            group.push(col);
        }
        let mut specs = vec![];
        for m in &self.measures {
            let Some(col) = schema.fields.get(&m.field) else {
                return Ok(None);
            };
            if !matches!(
                scan.mapped_kind(col),
                Some(
                    "smallint"
                        | "integer"
                        | "bigint"
                        | "uint32"
                        | "uint64"
                        | "real"
                        | "double precision"
                )
            ) {
                return Ok(None);
            }
            let op = if m.op == "mean" { "avg" } else { &m.op };
            let spec = json!([op, col]);
            if specs.contains(&spec) {
                return Ok(None);
            }
            specs.push(spec);
        }
        let mut q = json!({"table":schema.table,"start":p.start,"end":end,"interval":width,"aggregates":specs});
        if self.width.is_none() {
            q["origin"] = json!(p.start)
        }
        if !group.is_empty() {
            q["group_by"] = json!(group)
        }
        if !filters.is_empty() {
            q["filters"] = Value::Array(filters)
        }
        let mut result = scan.aggregate(&q)?;
        let mut out = Buckets::new();
        for row in result["rows"].as_array_mut().ok_or(BAD)? {
            let row = row.as_array_mut().ok_or(BAD)?;
            let t = row[0].as_i64().ok_or(BAD)?;
            let mut tags = Tags::new();
            for (i, k) in self.group.iter().enumerate() {
                tags.insert(k.clone(), row[1 + i].as_str().ok_or(BAD)?.into());
            }
            out.entry(tags)
                .or_default()
                .insert(t, row.split_off(1 + group.len()));
        }
        Ok(Some(out))
    }

    // Sparse and corrected points must be merged before reducing any field.
    // All expressions use the same logical point stream.
    fn logical_buckets(
        &self,
        reader: &Reader,
        p: &Parser,
        end: i64,
        width: i64,
    ) -> Result<Buckets> {
        let mut groups = BTreeMap::<(Tags, i64), Vec<Vec<Sample>>>::new();
        let mut cells = 0;
        for ((t, _, mut tags), fields) in reader.points(p, Some(&self.measurement), None, None)? {
            if t >= end
                || !p.predicates.iter().all(|c| match tags.get(&c.key) {
                    Some(s) => c.matches(Some(&json!(s))),
                    None => c.matches(fields.get(&c.key)),
                })
            {
                continue;
            }
            if !self.all_tags {
                tags.retain(|k, _| self.group.contains(k))
            }
            if !self.measures.iter().any(|m| fields.contains_key(&m.field)) {
                continue;
            }
            let bucket = if self.width.is_none() {
                p.start
            } else {
                t / width * width
            };
            if groups.len() * self.measures.len() > 500000 {
                return Err(LIMIT.into());
            }
            let slot = groups
                .entry((tags, bucket))
                .or_insert_with(|| vec![vec![]; self.measures.len()]);
            for (i, m) in self.measures.iter().enumerate() {
                if let Some(v) = fields.get(&m.field) {
                    cells += 1;
                    if cells > 500000 {
                        return Err(LIMIT.into());
                    }
                    if !(v.is_number() || m.op == "count") {
                        return Err(BAD.into());
                    }
                    slot[i].push((
                        t,
                        if m.op == "count" {
                            Value::Null
                        } else {
                            v.clone()
                        },
                    ));
                }
            }
        }
        let mut out = Buckets::new();
        for ((tags, t), samples) in groups {
            let mut values = vec![];
            for (m, s) in self.measures.iter().zip(samples) {
                values.push(
                    reduce(&m.op, &s, SECOND)?
                        .pop()
                        .map_or(Value::Null, |x| x.1),
                )
            }
            out.entry(tags).or_default().insert(t, values);
        }
        Ok(out)
    }

    pub(super) fn aggregate_query(
        &self,
        reader: &Reader,
        p: &Parser,
        epoch: Option<i64>,
    ) -> Result<Option<Vec<Value>>> {
        if self.measures.is_empty()
            || self.measures.len() == 1
                && ((self.width.is_none() && matches!(self.function.as_str(), "max" | "min"))
                    || !matches!(
                        self.function.as_str(),
                        "max" | "min" | "sum" | "count" | "mean"
                    ))
        {
            return Ok(None);
        }
        let end = if p.end == i64::MAX && self.width.is_some() {
            p.now + 1
        } else {
            p.end
        };
        if p.start < 0 || p.start >= end {
            return Err(BAD.into());
        }
        let width = self.width.unwrap_or(end - p.start);
        let groups = match self.native_buckets(reader, p, end, width)? {
            Some(g) => g,
            None if self.measures.len() == 1 => return Ok(None),
            None => self.logical_buckets(reader, p, end, width)?,
        };
        let mut columns = vec!["time".to_string()];
        columns.extend(self.measures.iter().map(|m| m.label.clone()));
        let mut output = vec![];
        let first = if self.width.is_none() {
            p.start
        } else {
            p.start / width * width
        };
        let count = ((end - 1 - first) / width + 1) as usize;
        let mut remaining = ROWS.min(1000000 / columns.len());
        let header = self.measurement.len() + columns.iter().map(String::len).sum::<usize>();
        let mut budget = BYTES;
        for (tags, mut buckets) in groups {
            let sparse = self.fill == "none";
            let n = if sparse { buckets.len() } else { count };
            remaining = remaining.checked_sub(n).ok_or(LIMIT)?;
            let mut previous = vec![Value::Null; self.measures.len()];
            let mut rows = vec![];
            let times: Vec<i64> = if sparse {
                buckets.keys().copied().collect()
            } else {
                (0..count).map(|i| first + i as i64 * width).collect()
            };
            for t in times {
                let mut values = buckets
                    .remove(&t)
                    .unwrap_or_else(|| vec![Value::Null; self.measures.len()]);
                for (i, v) in values.iter_mut().enumerate() {
                    if !v.is_null() {
                        previous[i] = v.clone()
                    } else if self.fill == "previous" {
                        *v = previous[i].clone()
                    } else if !sparse && !self.fill.is_null() {
                        *v = self.fill.clone()
                    } else if self.measures[i].op == "count" {
                        *v = json!(0)
                    }
                }
                let mut row = vec![timestamp(t, epoch)];
                row.extend(values);
                rows.push(Value::Array(row));
            }
            if self.desc {
                rows.reverse()
            }
            let rows: Vec<_> = rows
                .into_iter()
                .skip(self.offset)
                .take(self.limit)
                .collect();
            if rows.is_empty() {
                continue;
            }
            budget = budget.checked_sub(header).ok_or(LIMIT)?;
            let mut item = json!({"name":self.measurement,"columns":columns});
            if !tags.is_empty() {
                item["tags"] = json!(tags)
            }
            item["values"] = Value::Array(rows);
            output.push(item);
        }
        Ok(Some(output))
    }
}
