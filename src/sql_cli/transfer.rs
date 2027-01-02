use super::*;
use csv::StringRecord;
use std::{fs::File, io::Read};

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

pub(super) fn tabular(v: Value) -> Result<()> {
    let mut out = io::stdout().lock();
    let columns = v["columns"].as_array().ok_or("expected tabular result")?;
    let mut csv =
        crate::csv_output::Output::new(&mut out, columns.iter().filter_map(Value::as_str), vec![])?;
    for r in v["rows"].as_array().ok_or("expected rows")? {
        csv.row(r.as_array().ok_or("invalid result row")?)?;
    }
    csv.finish()
}

pub(super) fn export(client: &Client, db: &str, table: &str, path: &str) -> Result<()> {
    output(path, |out| export_to(client, db, table, out))
}

pub(super) fn export_to(client: &Client, db: &str, table: &str, out: &mut dyn Write) -> Result<()> {
    match client {
        Client::Local(store) => store.export_csv(db, table, out)?,
        Client::Remote(..) => {
            let mut body = client.request(
                &format!("/datasets/{db}/export"),
                json!({"table":table}).to_string().as_bytes(),
            )?;
            io::copy(&mut body.as_reader(), out).map_err(err)?;
        }
    }
    out.flush().map_err(err)
}

fn output(path: &str, write: impl FnOnce(&mut (dyn Write + Send)) -> Result<()>) -> Result<()> {
    if path == "-" {
        let mut out = io::BufWriter::new(io::stdout());
        write(&mut out)?;
        return out.flush().map_err(err);
    }
    let mut f = File::create_new(path).map_err(err)?;
    if let Err(e) = write(&mut f) {
        drop(f);
        let _ = std::fs::remove_file(path);
        return Err(e);
    }
    Ok(())
}

#[cfg(feature = "parquet-export")]
pub(super) fn parquet(client: &Client, db: &str, table: &str, path: &str) -> Result<()> {
    output(path, |out| {
        if let Client::Local(store) = client {
            return store.export_parquet(db, table, out);
        }
        // Existing servers already stream a typed, lossless CSV snapshot.
        // Keep Parquet codecs and row-group buffers on the requesting machine.
        let mut schema = client.run(Some(db), &format!("DESCRIBE \"{table}\""))?;
        let fields: Vec<crate::parquet_output::Field> =
            serde_json::from_value(schema["rows"].take()).map_err(err)?;
        let mut body = client.request(
            &format!("/datasets/{db}/export"),
            &serde_json::to_vec(&json!({"table":table})).map_err(err)?,
        )?;
        let mut input = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(body.as_reader().take(MAX_RECORD));
        let mut row = StringRecord::new();
        if !read(&mut input, &mut row)? || !row.iter().eq(fields.iter().map(|f| f.0.as_str())) {
            return Err("schema changed during export".into());
        }
        let mut writer = crate::parquet_output::Output::new(out, &fields)?;
        while read(&mut input, &mut row)? {
            let cells = row
                .iter()
                .zip(&fields)
                .map(|(s, (name, kind, null))| {
                    cell(s, kind, *null).ok_or_else(|| format!("invalid {kind} in {name}"))
                })
                .collect::<Result<_>>()?;
            writer.row(cells)?;
        }
        writer.finish()
    })
}

const MAX_RECORD: u64 = 8 << 20;
fn read<R: Read>(input: &mut csv::Reader<io::Take<R>>, row: &mut StringRecord) -> Result<bool> {
    input.get_mut().set_limit(MAX_RECORD);
    let ok = input.read_record(row).map_err(err)?;
    if input.get_ref().limit() == 0 {
        return Err("CSV record exceeds 8 MiB".into());
    }
    Ok(ok)
}

fn infer(sample: &[StringRecord], i: usize) -> &'static str {
    let mut kind = "";
    for row in sample {
        let v = &row[i];
        if v.is_empty() || v == r"\N" {
            continue;
        }
        let next = if matches!(v, "true" | "false") {
            "boolean"
        } else if v.parse::<i64>().is_ok_and(|n| n.to_string() == v) {
            "int64"
        } else if v.contains(['.', 'e', 'E']) && v.parse::<f64>().is_ok_and(f64::is_finite) {
            "float64"
        } else {
            return "text";
        };
        kind = match (kind, next) {
            ("", _) => next,
            (a, b) if a == b => a,
            ("int64", "float64") | ("float64", "int64") => "float64",
            _ => return "text",
        };
    }
    if kind.is_empty() { "text" } else { kind }
}

fn timestamp(s: &str, kind: &str) -> Option<i64> {
    if let Ok(t) = s.parse::<i64>() {
        return (t >= 0).then_some(t);
    }
    let dt = chrono::DateTime::parse_from_rfc3339(s).ok()?;
    let ns = i128::from(dt.timestamp()) * 1_000_000_000 + i128::from(dt.timestamp_subsec_nanos());
    let width = match kind {
        "timestamp_s" => 1_000_000_000,
        "timestamp_ms" => 1_000_000,
        "timestamp_us" => 1000,
        "timestamp_ns" => 1,
        _ => return None,
    };
    if ns < 0 || ns % width != 0 {
        return None;
    }
    i64::try_from(ns / width).ok()
}

fn cell(s: &str, kind: &str, nullable: bool) -> Option<Value> {
    if s == r"\N" || s.is_empty() && kind != "text" && kind != "binary" {
        return nullable.then_some(Value::Null);
    }
    let v = match kind {
        k if k.starts_with("timestamp_") => Value::from(timestamp(s, k)?),
        "int16" => Value::from(s.parse::<i16>().ok()?),
        "int32" => Value::from(s.parse::<i32>().ok()?),
        "int64" => Value::from(s.parse::<i64>().ok()?),
        "uint32" => Value::from(s.parse::<u32>().ok()?),
        "uint64" => Value::from(s.parse::<u64>().ok()?),
        "boolean" => Value::Bool(s.parse().ok()?),
        "float32" | "float64" => {
            let n = s.parse::<f64>().ok()?;
            if !n.is_finite() || kind == "float32" && !(n as f32).is_finite() {
                return None;
            }
            Value::from(n)
        }
        "json" => serde_json::from_str(s).ok()?,
        _ => Value::String(if s.starts_with(r"\\") { &s[1..] } else { s }.to_owned()),
    };
    Some(v)
}

// A rejection for flush backlog is known to precede admission. Never replay a
// batch on socket errors, timeouts or unknown commit outcomes.
fn flush(client: &Client, path: &str, bytes: &mut Vec<u8>, n: usize) -> Result<()> {
    bytes.extend_from_slice(b"]}");
    for step in 0..=8 {
        match client.send_bytes(path, bytes) {
            Ok(v) if v["accepted"].as_u64() == Some(n as u64) => return Ok(()),
            Ok(_) => return Err("unexpected import acknowledgement".into()),
            Err(e) if step < 8 && e.starts_with("429") && e.ends_with("dataset flush backlog") => {
                std::thread::sleep(Duration::from_millis(2 << step))
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

pub(super) fn import(
    client: &Client,
    db: &str,
    table: &str,
    path: &str,
    batch_size: usize,
    create: Option<&str>,
) -> Result<usize> {
    if matches!(client, Client::Remote(_, _, _, true)) {
        return Err("import requires write access".into());
    }
    let source: Box<dyn Read> = if path == "-" {
        Box::new(io::stdin())
    } else {
        Box::new(File::open(path).map_err(err)?)
    };
    import_from(client, db, table, source, batch_size, create)
}

pub(super) fn import_from(
    client: &Client,
    db: &str,
    table: &str,
    source: impl Read,
    batch_size: usize,
    create: Option<&str>,
) -> Result<usize> {
    if matches!(client, Client::Remote(_, _, _, true)) {
        return Err("import requires write access".into());
    }
    let mut input = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_reader(source.take(MAX_RECORD));
    let mut header = StringRecord::new();
    if !read(&mut input, &mut header)? || !(2..=64).contains(&header.len()) {
        return Err("expected CSV header with 2..64 fields".into());
    }
    let names: Vec<_> = header
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .collect();
    if names.iter().any(|n| !identifier(n))
        || names
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != names.len()
    {
        return Err("expected unique column names using letters, digits or underscores".into());
    }
    let mut sample = vec![];
    if let Some(unit) = create {
        if !matches!(unit, "s" | "ms" | "us" | "ns") || !names.iter().any(|s| s == "time") {
            return Err("expected a time column and --time-unit s, ms, us or ns".into());
        }
        let mut size = 0;
        while sample.len() < 512 && size < 1 << 20 {
            let mut r = StringRecord::new();
            if !read(&mut input, &mut r)? {
                break;
            }
            size += r.as_slice().len();
            sample.push(r);
        }
        if sample.is_empty() {
            return Err("cannot infer a table from a header alone".into());
        }
        let index = names.iter().position(|v| v == "time").unwrap();
        let kind = format!("timestamp_{unit}");
        for (i, row) in sample.iter().enumerate() {
            if timestamp(&row[index], &kind).is_none() {
                return Err(format!(
                    "CSV record {}, column time: expected {kind}",
                    i + 2
                ));
            }
        }
        let mut columns = vec![format!("time {kind}")];
        for (i, name) in names.iter().enumerate().filter(|(_, name)| *name != "time") {
            columns.push(format!("\"{name}\" {}", infer(&sample, i)));
        }
        client.run(
            Some(db),
            &format!("CREATE TABLE \"{table}\" ({})", columns.join(",")),
        )?;
    }
    let description = client.run(Some(db), &format!("DESCRIBE \"{table}\""))?;
    let fields = description["rows"].as_array().ok_or("expected schema")?;
    if fields.len() != names.len() {
        return Err("CSV columns do not match table".into());
    }
    let mut mapping = vec![];
    for f in fields {
        let i = names
            .iter()
            .position(|name| f[0] == *name)
            .ok_or_else(|| format!("missing CSV column {}", f[0]))?;
        mapping.push((i, f[1].as_str().ok_or("invalid type")?, f[2] == true));
    }
    let endpoint = format!("/datasets/{db}/import");
    let prefix = format!("{{\"table\":\"{table}\",\"rows\":[");
    let mut bytes = prefix.as_bytes().to_vec();
    let mut encoded = Vec::new();
    let mut confirmed = 0;
    let load = || -> Result<()> {
        let mut n = 0;
        let mut row = StringRecord::new();
        let mut sample = sample.into_iter();
        loop {
            if let Some(r) = sample.next() {
                row = r;
            } else if !read(&mut input, &mut row)? {
                break;
            }
            encoded.clear();
            encoded.push(b'[');
            for (j, &(i, kind, nullable)) in mapping.iter().enumerate() {
                let v = cell(&row[i], kind, nullable).ok_or_else(|| {
                    format!(
                        "CSV record {}, column {}: expected {kind}",
                        confirmed + n + 2,
                        names[i]
                    )
                })?;
                if j > 0 {
                    encoded.push(b',');
                }
                serde_json::to_writer(&mut encoded, &v).map_err(err)?;
            }
            encoded.push(b']');
            if encoded.len() + prefix.len() + 2 > 8 << 20 {
                return Err("single encoded row exceeds 8 MiB".into());
            }
            if n > 0 && bytes.len() + encoded.len() + 3 > 2 << 20 {
                flush(client, &endpoint, &mut bytes, n)?;
                confirmed += n;
                n = 0;
                bytes.truncate(prefix.len());
            }
            if n != 0 {
                bytes.push(b',');
            }
            bytes.extend_from_slice(&encoded);
            n += 1;
            if n == batch_size {
                flush(client, &endpoint, &mut bytes, n)?;
                confirmed += n;
                n = 0;
                bytes.truncate(prefix.len());
            }
        }
        if n > 0 {
            flush(client, &endpoint, &mut bytes, n)?;
            confirmed += n;
        }
        Ok(())
    };
    let result = load();
    // Offline read-only opens see published blocks, without replaying the WAL.
    // Publish once per file, including successful batches before a bad record.
    if confirmed > 0 && matches!(client, Client::Local(_)) {
        let flushed = match client.send(&format!("/datasets/{db}/tables/{table}/flush"), json!({}))
        {
            Err(e) if e.starts_with("409") && e.contains("immutable profile") => {
                client.send(&format!("/datasets/{db}/flush"), json!({}))
            }
            other => other,
        };
        if let Err(e) = flushed {
            let reason = result.err().map(|s| format!("{s}. ")).unwrap_or_default();
            return Err(format!(
                "{reason}Flush failed: {e} ({confirmed} rows acknowledged)"
            ));
        }
    }
    result.map_err(|e| format!("{e} ({confirmed} rows acknowledged)"))?;
    Ok(confirmed)
}
