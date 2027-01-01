//! Annotated CSV expected by the InfluxDB v2 client.
use super::*;

fn line(out: &mut String, items: impl IntoIterator<Item = String>) -> Result<()> {
    for (i, s) in items.into_iter().enumerate() {
        if i != 0 {
            out.push(',')
        }
        if s.contains([',', '"', '\r', '\n']) {
            out.push('"');
            out.push_str(&s.replace('"', "\"\""));
            out.push('"')
        } else {
            out.push_str(&s)
        }
        if out.len() > BYTES {
            return Err(LIMIT.into());
        }
    }
    out.push_str("\r\n");
    Ok(())
}
fn kind(v: &Value) -> Result<&'static str> {
    match v {
        Value::Bool(_) => Ok("boolean"),
        Value::String(_) => Ok("string"),
        Value::Number(n) if n.is_f64() => Ok("double"),
        Value::Number(n) if n.is_i64() => Ok("long"),
        Value::Number(_) => Ok("unsignedLong"),
        _ => Err(BAD.into()),
    }
}
pub(super) fn encode(
    tables: Vec<Table>,
    keys: &Keys,
    mapped: bool,
    result: &str,
) -> Result<Vec<u8>> {
    let mut out = String::new();
    for (i, rows) in tables.into_iter().filter(|r| !r.is_empty()).enumerate() {
        let mut cols = BTreeMap::new();
        for row in &rows {
            for (k, v) in row {
                let ty = if matches!(k.as_str(), "_start" | "_stop" | "_time")
                    || (mapped && k == "_value")
                {
                    "dateTime:RFC3339"
                } else {
                    kind(v)?
                };
                if cols.insert(k.as_str(), ty).is_some_and(|prev| prev != ty) {
                    return Err("400 mixed column types".into());
                }
            }
        }
        if cols.len() > 72 || cols.is_empty() {
            return Err(BAD.into());
        }
        let prefix = |cells: [&str; 3]| cells.map(str::to_string).into_iter();
        line(
            &mut out,
            prefix(["#datatype", "string", "long"]).chain(cols.values().map(|t| t.to_string())),
        )?;
        line(
            &mut out,
            prefix(["#group", "false", "false"])
                .chain(cols.keys().map(|k| keys.contains(*k).to_string())),
        )?;
        line(
            &mut out,
            prefix(["#default", result, ""]).chain(cols.keys().map(|_| String::new())),
        )?;
        line(
            &mut out,
            prefix(["", "result", "table"]).chain(cols.keys().map(|k| k.to_string())),
        )?;
        for row in &rows {
            let mut cells = vec![String::new(), String::new(), i.to_string()];
            for (&k, &ty) in &cols {
                cells.push(match row.get(k) {
                    None => String::new(),
                    Some(v) if ty == "dateTime:RFC3339" => stamp(v.as_i64().ok_or(BAD)?),
                    Some(Value::String(s)) => s.clone(),
                    Some(v) => v.to_string(),
                });
            }
            line(&mut out, cells)?;
        }
        out.push_str("\r\n");
    }
    Ok(out.into_bytes())
}
