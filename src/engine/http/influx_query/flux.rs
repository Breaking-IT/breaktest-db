//! Parse Flux pipelines into a finite set of operations. No script evaluation.
use super::*;
mod csv;
type Table = Vec<Fields>;
type Keys = BTreeSet<String>;

enum Step {
    Group(Keys),
    Keep(Keys),
    MapTime,
    Sort(Vec<String>, bool),
    Limit(usize, usize),
    Tail(usize, usize),
    Window(i64, String),
    Reduce(String, i64),
}

fn allowed(name: &str) -> bool {
    matches!(
        name,
        "min" | "max" | "first" | "last" | "count" | "mean" | "sum"
    )
}

fn stage(p: &mut Parser, name: &str) -> Result<Step> {
    if name == "map" {
        p.expect("fn : ( r ) => ( { _value : r . _time } ) )")?;
        return Ok(Step::MapTime);
    }
    let mut columns = None;
    let (mut n, mut offset, mut desc, mut width, mut function, mut empty) =
        (None, 0, false, None, None, true);
    let mut seen = BTreeSet::new();
    if !p.take(")") {
        loop {
            let arg = p.pop()?;
            if !seen.insert(arg) {
                return Err(BAD.into());
            }
            p.need(":")?;
            match (name, arg) {
                ("group" | "keep" | "sort", "columns") => {
                    p.need("[")?;
                    let mut keys = vec![];
                    if !p.take("]") {
                        loop {
                            if keys.len() >= 64 {
                                return Err(LIMIT.into());
                            }
                            keys.push(p.name()?);
                            if p.take("]") {
                                break;
                            }
                            p.need(",")?;
                        }
                    }
                    columns = Some(keys)
                }
                ("limit" | "tail", "n") => n = Some(p.number()?),
                ("limit" | "tail", "offset") => offset = p.number()?,
                ("sort", "desc") | ("aggregateWindow", "createEmpty") => {
                    let value = p.pop()?.parse::<bool>().map_err(|_| BAD)?;
                    if arg == "desc" {
                        desc = value
                    } else {
                        empty = value
                    }
                }
                ("aggregateWindow", "every") | ("integral", "unit") => {
                    width = Some(parse::duration(p.pop()?)?)
                }
                ("aggregateWindow", "fn") => function = Some(p.name()?),
                (_, "column") if (allowed(name) || name == "integral") && p.name()? == "_value" => {
                }
                _ => return Err(BAD.into()),
            }
            if p.take(")") {
                break;
            }
            p.need(",")?;
        }
    }
    Ok(match name {
        "group" => Step::Group(columns.unwrap_or_default().into_iter().collect()),
        "keep" => Step::Keep(columns.ok_or(BAD)?.into_iter().collect()),
        "sort" => Step::Sort(columns.unwrap_or_else(|| vec!["_value".into()]), desc),
        "tail" => Step::Tail(n.ok_or(BAD)?, offset),
        "limit" => Step::Limit(n.ok_or(BAD)?, offset),
        "aggregateWindow" => {
            let f = function.filter(|s| allowed(s)).ok_or(BAD)?;
            if f == "count" && empty {
                return Err("400 window count requires createEmpty: false".into());
            }
            Step::Window(width.ok_or(BAD)?, f)
        }
        "integral" => Step::Reduce(name.into(), width.ok_or(BAD)?),
        f if allowed(f) => Step::Reduce(f.into(), SECOND),
        _ => return Err(BAD.into()),
    })
}

fn pipeline(p: &mut Parser, id: &str) -> Result<(Vec<Step>, String)> {
    while p.take("import") {
        let name = p.name()?;
        if !matches!(name.as_str(), "strings" | "regexp") {
            return Err(BAD.into());
        }
        p.imports.insert(name);
    }
    p.expect("from ( bucket :")?;
    if p.name()? != id {
        return Err("400 unknown bucket".into());
    }
    p.expect(") |> range ( start :")?;
    p.start = p.instant(true)?;
    p.end = if p.take(",") {
        p.expect("stop :")?;
        p.instant(true)?
    } else {
        p.now
    };
    if p.start < 0 || p.start >= p.end {
        return Err("400 invalid range".into());
    }
    p.need(")")?;
    let mut result = String::from("_result");
    let mut steps = vec![];
    while p.take("|>") {
        let name = p.pop()?;
        p.need("(")?;
        if name == "yield" {
            if !p.take(")") {
                p.expect("name :")?;
                result = p.name()?;
                p.need(")")?;
            }
            break;
        } else if name == "filter" && steps.is_empty() {
            p.expect("fn : ( r ) =>")?;
            p.conditions(true, 0)?;
            p.need(")")?;
        } else {
            if steps.len() >= 32 {
                return Err(LIMIT.into());
            }
            steps.push(stage(p, name)?)
        }
    }
    p.done()?;
    Ok((steps, result))
}

fn group(rows: impl Iterator<Item = Fields>, keys: &Keys) -> Result<Vec<Table>> {
    let mut tables = Vec::<Table>::new();
    let mut ids = HashMap::new();
    for row in rows {
        // Include key names so an absent tag is distinct from an empty tag.
        let key = serde_json::to_vec(
            &(row
                .iter()
                .filter(|(k, _)| keys.contains(*k))
                .collect::<Vec<_>>()),
        )
        .map_err(|_| BAD)?;
        let i = *ids.entry(key).or_insert_with(|| {
            tables.push(vec![]);
            tables.len() - 1
        });
        tables[i].push(row);
    }
    Ok(tables)
}

fn summary(rows: &[Fields], keys: &Keys, f: &str, unit: i64) -> Result<Fields> {
    if matches!(f, "first" | "last" | "min" | "max") {
        let i = points::selected(
            f,
            rows.iter().map(|r| r.get("_value").unwrap_or(&Value::Null)),
        )?;
        if !rows[i].contains_key("_value") {
            return Err(BAD.into());
        }
        return Ok(rows[i].clone());
    }
    if f == "integral" && (!keys.contains("_start") || !keys.contains("_stop")) {
        return Err(BAD.into());
    }
    let mut samples = Vec::with_capacity(rows.len());
    for r in rows {
        let t = if f == "integral" {
            time(r, "_time")?
        } else {
            0
        };
        samples.push((t, r.get("_value").ok_or(BAD)?.clone()));
    }
    let (_, val) = reduce(f, &samples, unit)?.pop().ok_or(BAD)?;
    let mut r = rows[0].clone();
    r.retain(|k, _| keys.contains(k));
    r.insert("_value".into(), val);
    Ok(r)
}

fn time(row: &Fields, name: &str) -> Result<i64> {
    row.get(name)
        .and_then(Value::as_i64)
        .ok_or_else(|| BAD.into())
}

fn transform(mut rows: Table, keys: &Keys, step: &Step) -> Result<Table> {
    match step {
        Step::Sort(cols, desc) => {
            for col in cols {
                let first = rows[0].get(col).ok_or(BAD)?;
                if rows
                    .iter()
                    .any(|r| r.get(col).and_then(|v| parse::compare(first, v)).is_none())
                {
                    return Err(BAD.into());
                }
            }
            rows.sort_by(|a, b| {
                let mut ord = std::cmp::Ordering::Equal;
                for col in cols {
                    ord = if matches!(col.as_str(), "_time" | "_start" | "_stop") {
                        a[col].as_i64().cmp(&b[col].as_i64())
                    } else {
                        parse::compare(&a[col], &b[col]).unwrap_or(std::cmp::Ordering::Equal)
                    };
                    if !ord.is_eq() {
                        break;
                    }
                }
                if *desc { ord.reverse() } else { ord }
            });
            Ok(rows)
        }
        Step::Tail(n, off) => {
            let end = rows.len().saturating_sub(*off);
            rows.truncate(end);
            Ok(rows.split_off(end.saturating_sub(*n)))
        }
        Step::Limit(n, off) => Ok(rows.into_iter().skip(*off).take(*n).collect()),
        Step::Reduce(f, unit) => Ok(vec![summary(&rows, keys, f, *unit)?]),
        Step::Window(w, f) => {
            let mut buckets: BTreeMap<i64, Table> = BTreeMap::new();
            for row in rows {
                let t = time(&row, "_time")?;
                buckets.entry(t / w * w).or_default().push(row);
            }
            let mut out = vec![];
            for (t, bucket) in buckets {
                let stop = time(&bucket[0], "_stop")?;
                let mut r = summary(&bucket, keys, f, SECOND)?;
                r.retain(|k, _| k == "_value" || keys.contains(k));
                r.insert("_time".into(), json!(t.saturating_add(*w).min(stop)));
                out.push(r)
            }
            Ok(out)
        }
        _ => Err(BAD.into()),
    }
}

pub(super) fn run(reader: &Reader, mut p: Parser) -> Result<Vec<u8>> {
    if p.take("buckets") {
        p.expect("( )")?;
        p.done()?;
        reader.check()?;
        return csv::encode(
            vec![
                reader
                    .visible
                    .iter()
                    .map(|name| Fields::from([("name".into(), json!(name))]))
                    .collect(),
            ],
            &Keys::new(),
            false,
            "_result",
        );
    }
    let (steps, result) = pipeline(&mut p, &reader.bucket)?;
    let mut keys = Keys::from([
        "_start".into(),
        "_stop".into(),
        "_measurement".into(),
        "_field".into(),
    ]);
    let mut rows = vec![];
    let mut cells = 0;
    let mut budget = BYTES * 2;
    let field = p
        .predicates
        .iter()
        .find(|c| c.key == "_field" && c.op == "==")
        .and_then(|c| c.value.as_str());
    for ((t, m, tags), fields) in reader.points(&p, None, None, field)? {
        if tags
            .keys()
            .any(|k| k.starts_with('_') || matches!(k.as_str(), "table" | "result"))
        {
            return Err(BAD.into());
        }
        keys.extend(tags.keys().cloned());
        if keys.len() > 64 {
            return Err(LIMIT.into());
        }
        let mut row: Fields = tags
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect();
        row.insert("_time".into(), json!(t));
        row.insert("_measurement".into(), json!(m));
        row.insert("_start".into(), json!(p.start));
        row.insert("_stop".into(), json!(p.end));
        for (k, v) in fields {
            row.insert("_field".into(), Value::String(k));
            row.insert("_value".into(), v);
            if p.predicates.iter().all(|c| c.matches(row.get(&c.key))) {
                cells += row.len();
                if cells > 1_000_000 || rows.len() >= ROWS {
                    return Err(LIMIT.into());
                }
                let bytes: usize = row
                    .iter()
                    .map(|(k, v)| k.len() + v.as_str().map_or(0, str::len))
                    .sum();
                budget = budget.checked_sub(bytes).ok_or(LIMIT)?;
                if rows.len() % 2048 == 0 {
                    memory::admit("/query")?
                }
                rows.push(row.clone());
            }
        }
    }
    let mut tables = group(rows.into_iter(), &keys)?;
    let mut mapped = false;
    for step in steps {
        memory::admit("/query")?;
        match step {
            Step::Group(cols) => {
                keys = cols;
                tables = group(tables.into_iter().flatten(), &keys)?
            }
            Step::Keep(cols) => {
                keys.retain(|k| cols.contains(k));
                tables = group(
                    tables.into_iter().flatten().map(|mut row| {
                        row.retain(|k, _| cols.contains(k));
                        row
                    }),
                    &keys,
                )?
            }
            Step::MapTime => {
                keys.clear();
                mapped = true;
                let mut out = vec![];
                for row in tables.into_iter().flatten() {
                    out.push(Fields::from([(
                        "_value".into(),
                        json!(time(&row, "_time")?),
                    )]))
                }
                tables = vec![out]
            }
            _ => {
                tables = tables
                    .into_iter()
                    .filter(|t| !t.is_empty())
                    .map(|r| transform(r, &keys, &step))
                    .collect::<Result<_>>()?;
            }
        }
    }
    csv::encode(tables, &keys, mapped, &result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_cross_bucket_reads_or_arbitrary_flux() {
        for q in [
            r#"from(bucket:"other") |> range(start:-1h)"#,
            r#"from(bucket:"ha") |> range(start:-1h) |> to(bucket:"other")"#,
            r#"from(bucket:"ha") |> range(start:-1h) |> map(fn:(r) => r)"#,
            r#"from(bucket:"ha") |> range(start:-1h) |> aggregateWindow(every:0s,fn:mean)"#,
            r#"import "http" from(bucket:"ha") |> range(start:-1h)"#,
        ] {
            assert!(pipeline(&mut Parser::new(q).unwrap(), "ha").is_err());
        }
    }

    #[test]
    fn csv_escapes_text_and_preserves_nanoseconds() {
        let row = Fields::from([
            ("_time".into(), json!(1)),
            ("_value".into(), json!("a,\"b\"\n")),
        ]);
        let result = String::from_utf8(
            csv::encode(vec![vec![row]], &Keys::new(), false, "_result").unwrap(),
        )
        .unwrap();
        assert!(result.contains("1970-01-01T00:00:00.000000001Z"));
        assert!(result.contains("\"a,\"\"b\"\"\n\""));
    }
}
