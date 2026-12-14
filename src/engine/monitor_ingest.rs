//! Read the existing JMeter binary COPY and k6 CSV wire formats.
use super::monitor_segments::Rec;
use super::monitor_store::{self as store, Fail, Res, bad};
use serde_json::{Value, json};
use std::io::Read;

const MAX: usize = 32 * 1024 * 1024;
const SAMPLES: [&str; 5] =
    ["requests_raw_sm", "transactions_sm", "requests_error_sm", "k6_browser_requests_sm", "custom_metrics_sm"];
/// 2000-01-01, the epoch of PostgreSQL binary timestamps, in microseconds since 1970.
const POSTGRES_EPOCH: i64 = 946_684_800_000_000;

/// One field as it arrived: text from CSV, or a value decoded from binary COPY.
enum Field {
    Null,
    Text(String),
    Value(Value),
}
impl Field {
    fn text(&self) -> Option<&str> {
        match self {
            Field::Text(text) => Some(text),
            Field::Value(Value::String(text)) => Some(text),
            _ => None,
        }
    }
}

/// The stored value of a field for a column kind.
fn canonical(field: Field, kind: &str) -> Res<Value> {
    let text = match field {
        Field::Null => return Ok(Value::Null),
        Field::Value(value) => return Ok(value),
        Field::Text(text) => text,
    };
    Ok(match kind {
        "TIMESTAMPTZ" => json!(store::iso_micros(&text)?),
        "INTEGER" | "BIGINT" => {
            let value: i64 = grouped(&text)
                .and_then(|digits| digits.parse().ok())
                .ok_or_else(|| Fail::Bad("invalid integer".into()))?;
            // A value the column cannot hold can never be stored: refuse it for good.
            if kind == "INTEGER" && i32::try_from(value).is_err() {
                return bad("integer out of range");
            }
            json!(value)
        }
        "DOUBLE" => finite(
            grouped(&text).and_then(|digits| digits.parse().ok()).ok_or_else(|| Fail::Bad("invalid number".into()))?,
        )?,
        "BOOLEAN" => match text.to_lowercase().as_str() {
            "true" | "t" | "1" => json!(true),
            "false" | "f" | "0" => json!(false),
            _ => return bad("invalid boolean"),
        },
        _ => Value::String(text),
    })
}
/// Numeric text without its digit-group underscores, as Python's `int` and
/// `float` read it: an underscore must sit between two digits.
fn grouped(text: &str) -> Option<String> {
    let text = text.trim();
    let bytes = text.as_bytes();
    let between_digits = |at: usize| {
        at > 0 && bytes[at - 1].is_ascii_digit() && bytes.get(at + 1).is_some_and(u8::is_ascii_digit)
    };
    (0..bytes.len()).filter(|&at| bytes[at] == b'_').all(between_digits).then(|| text.replace('_', ""))
}
fn finite(value: f64) -> Res<Value> {
    if value.is_finite() { Ok(json!(value)) } else { bad("number is not finite") }
}

/// Rows of a PostgreSQL binary COPY stream holding the given column kinds.
fn binary_rows(data: &[u8], kinds: &[&str], mut visit: impl FnMut(Vec<Field>) -> Res<()>) -> Res<()> {
    let mut at = 0;
    let mut read = |n: usize| -> Res<&[u8]> {
        if n > MAX {
            return bad("invalid COPY field size");
        }
        let value = data.get(at..at + n).ok_or_else(|| Fail::Bad("truncated COPY".into()))?;
        at += n;
        Ok(value)
    };
    let mut header = b"PGCOPY\n\xff\r\n\0".to_vec();
    header.extend([0; 8]);
    if read(19)? != header {
        return bad("invalid COPY header");
    }
    loop {
        let size = i16::from_be_bytes(read(2)?.try_into().unwrap());
        if size == -1 {
            if read(1).is_ok() {
                return bad("trailing COPY data");
            }
            return Ok(());
        }
        if size < 0 || size as usize != kinds.len() {
            return bad("COPY schema mismatch");
        }
        let mut row = Vec::with_capacity(kinds.len());
        for kind in kinds {
            let n = i32::from_be_bytes(read(4)?.try_into().unwrap());
            if n == -1 {
                row.push(Field::Null);
                continue;
            }
            if n < 0 {
                return bad("invalid COPY field size");
            }
            let raw = read(n as usize)?;
            let fixed = |width: usize| {
                if raw.len() == width { Ok(raw) } else { bad("invalid COPY field size") }
            };
            row.push(Field::Value(match *kind {
                "TIMESTAMPTZ" => json!(
                    i64::from_be_bytes(fixed(8)?.try_into().unwrap())
                        .checked_add(POSTGRES_EPOCH)
                        .ok_or_else(|| Fail::Bad("timestamp out of range".into()))?
                ),
                "UUID" => {
                    let h = hex::encode(fixed(16)?);
                    json!(format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]))
                }
                "INTEGER" => json!(i32::from_be_bytes(fixed(4)?.try_into().unwrap())),
                "DOUBLE" => finite(f64::from_be_bytes(fixed(8)?.try_into().unwrap()))?,
                "BOOLEAN" => json!(fixed(1)?[0] != 0),
                "VARCHAR" => json!(
                    std::str::from_utf8(raw).map_err(|_| Fail::Bad("invalid COPY text".into()))?
                ),
                _ => return bad("unsupported COPY column"),
            }));
        }
        visit(row)?;
    }
}

/// Rows of CSV text. An empty field is null unless it was quoted.
///
/// A record ends at `\n`, `\r` or `\r\n` outside quotes; an empty line is a
/// record without fields. Inside quotes `""` is one quote. Rows are visited
/// as they end, so a damaged batch fails before later rows are parsed; a row
/// with more than `width` fields fails at the delimiter that starts its first
/// excess field.
fn csv_rows(text: &str, width: usize, mut visit: impl FnMut(Vec<Field>) -> Res<()>) -> Res<()> {
    let mut row = Vec::new();
    let mut field = String::new();
    let (mut quoted, mut in_quotes, mut started) = (false, false, false);
    let mut chars = text.chars().peekable();
    let finish = |row: &mut Vec<Field>, field: &mut String, quoted: &mut bool| {
        if row.len() == width {
            return Err(Fail::Forbidden("scenario outside assignment".into()));
        }
        let text = std::mem::take(field);
        row.push(if text.is_empty() && !*quoted { Field::Null } else { Field::Text(text) });
        *quoted = false;
        Ok(())
    };
    while let Some(c) = chars.next() {
        if in_quotes {
            if c != '"' {
                field.push(c);
            } else if chars.peek() == Some(&'"') {
                chars.next();
                field.push('"');
            } else {
                in_quotes = false;
            }
            continue;
        }
        match c {
            '"' if field.is_empty() && !quoted => {
                (quoted, in_quotes, started) = (true, true, true);
            }
            ',' => {
                finish(&mut row, &mut field, &mut quoted)?;
                // Another field follows, so the row is already too wide.
                if row.len() == width {
                    return Err(Fail::Forbidden("scenario outside assignment".into()));
                }
                started = true;
            }
            '\r' | '\n' => {
                if c == '\r' && chars.peek() == Some(&'\n') {
                    chars.next();
                }
                if started || !field.is_empty() {
                    finish(&mut row, &mut field, &mut quoted)?;
                }
                visit(std::mem::take(&mut row))?;
                started = false;
            }
            _ => field.push(c),
        }
    }
    if started || !field.is_empty() {
        finish(&mut row, &mut field, &mut quoted)?;
        visit(row)?;
    }
    Ok(())
}

fn decompress(encoding: &str, data: &[u8]) -> Res<Vec<u8>> {
    let mut out = Vec::new();
    let limit = MAX as u64 + 1;
    // The body never touches storage here: it is the batch that is damaged.
    let damaged = |_| Fail::Bad("invalid compressed batch".into());
    match encoding {
        "identity" => return Ok(data.to_vec()),
        // A producer may write several gzip members into one body.
        "gzip" => {
            flate2::read::MultiGzDecoder::new(data).take(limit).read_to_end(&mut out).map_err(damaged)?;
        }
        // A frame's window never needs to exceed the body it decodes to. A
        // one-shot frame declares the whole body as its window, so the limit
        // is the body limit; the decoded size is bounded separately below.
        "zstd" => {
            let mut decoder = zstd::Decoder::new(data).map_err(damaged)?;
            decoder.window_log_max(MAX.ilog2()).map_err(damaged)?;
            decoder.take(limit).read_to_end(&mut out).map_err(damaged)?;
        }
        _ => return bad("unknown content encoding"),
    }
    Ok(out)
}
fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    haystack[from..].windows(needle.len()).position(|w| w == needle).map(|at| at + from)
}
/// The boundary of a `multipart/mixed` or `multipart/form-data` content type.
fn boundary(content_type: &str) -> Option<&str> {
    let lower = content_type.to_ascii_lowercase();
    let rest = ["multipart/mixed;", "multipart/form-data;"]
        .iter()
        .find_map(|prefix| lower.starts_with(prefix).then(|| &content_type[prefix.len()..]))?;
    let rest = rest.trim_start();
    let rest = rest.get(..9).filter(|key| key.eq_ignore_ascii_case("boundary="))
        .map(|_| &rest[9..])?;
    let rest = rest.strip_prefix('"').unwrap_or(rest);
    let rest = rest.strip_suffix('"').unwrap_or(rest);
    let valid = (1..=80).contains(&rest.chars().count())
        && rest.chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'));
    valid.then_some(rest)
}
/// The `(table, format, payload)` parts of a multipart batch.
fn parts(headers: &Value, body: &[u8]) -> Res<Vec<(String, String, Vec<u8>)>> {
    let data = decompress(headers["content-encoding"].as_str().unwrap_or("identity"), body)?;
    let boundary = boundary(headers["content-type"].as_str().unwrap_or(""))
        .filter(|_| data.len() <= MAX)
        .ok_or_else(|| Fail::Bad("invalid multipart batch".into()))?;
    let boundary = [b"--", boundary.as_bytes()].concat();
    let first = [&boundary[..], b"\r\n"].concat();
    let last = [b"\r\n", &boundary[..], b"--\r\n"].concat();
    if !data.starts_with(&first) || !data.ends_with(&last) || data.len() < first.len() + last.len() {
        return bad("incomplete multipart batch");
    }
    let body = &data[first.len()..data.len() - last.len()];
    let separator = [b"\r\n", &boundary[..], b"\r\n"].concat();
    let mut found = Vec::new();
    let mut at = 0;
    loop {
        let end = find(body, &separator, at).unwrap_or(body.len());
        let part = &body[at..end];
        let split = find(part, b"\r\n\r\n", 0).ok_or_else(|| Fail::Bad("invalid multipart part".into()))?;
        let meta = std::str::from_utf8(&part[..split])
            .ok()
            .filter(|meta| meta.is_ascii())
            .ok_or_else(|| Fail::Bad("invalid multipart part".into()))?
            .to_lowercase();
        let mut table = None;
        let mut format = None;
        for line in meta.split("\r\n") {
            let (name, value) =
                line.split_once(':').ok_or_else(|| Fail::Bad("invalid multipart part".into()))?;
            match name {
                "x-table" => table = Some(value.trim().to_owned()),
                "x-format" => format = Some(value.trim().to_owned()),
                _ => {}
            }
        }
        let (Some(table), Some(format)) = (table, format) else {
            return bad("invalid multipart part");
        };
        let table = table.strip_prefix("public.").unwrap_or(&table).to_owned();
        found.push((table, format, part[split + 4..].to_vec()));
        if end == body.len() {
            return Ok(found);
        }
        at = end + separator.len();
    }
}

/// Every `(stream, row)` of a sample batch, checked against the producer's assignment.
pub(crate) fn decode(headers: &Value, body: &[u8], scenario: &Value, run: &str) -> Res<Vec<(String, Rec)>> {
    let mut decoded = Vec::new();
    for (table, format, payload) in parts(headers, body)? {
        if !SAMPLES.contains(&table.as_str()) {
            return bad("unknown monitoring stream");
        }
        let spec = store::columns(&table)?;
        let kinds: Vec<&str> = spec.iter().map(|(_, kind)| kind.as_str()).collect();
        let scenario_at = store::position(&table, "scenario_name");
        let run_at = spec.iter().position(|(name, _)| name == "run_id");
        let accept = |row: Vec<Field>| -> Res<()> {
            if row.len() != spec.len() || row[scenario_at].text() != scenario.as_str() {
                return Err(Fail::Forbidden("scenario outside assignment".into()));
            }
            if run_at.is_some_and(|at| row[at].text() != Some(run)) {
                return Err(Fail::Forbidden("run outside assignment".into()));
            }
            let row = row.into_iter().zip(&kinds).map(|(v, kind)| canonical(v, kind));
            decoded.push((table.clone(), row.collect::<Res<Rec>>()?));
            // Retained rows are the batch's memory: stop once the process is at its budget.
            if decoded.len() % 4096 == 0 {
                store::headroom("/ingest/batch")?;
            }
            Ok(())
        };
        match format.as_str() {
            "binary" => binary_rows(&payload, &kinds, accept)?,
            "csv" => csv_rows(
                std::str::from_utf8(&payload).map_err(|_| Fail::Bad("invalid CSV text".into()))?,
                spec.len(),
                accept,
            )?,
            _ => return bad("unknown COPY format"),
        }
    }
    Ok(decoded)
}

#[cfg(test)]
pub(crate) fn damaged_body_is_refused(encoding: &str) -> bool {
    matches!(decompress(encoding, b"not compressed"), Err(Fail::Bad(_)))
}
#[cfg(test)]
pub(crate) fn decompressed_size(encoding: &str, body: &[u8]) -> Res<usize> {
    decompress(encoding, body).map(|out| out.len())
}
#[cfg(test)]
pub(crate) fn number(text: &str, kind: &str) -> Res<Value> {
    canonical(Field::Text(text.into()), kind)
}
