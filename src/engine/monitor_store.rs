//! The per-tenant monitoring store: an atomically published catalog (`native.json`)
//! over immutable segments, held in independently retained UTC partitions.
//!
//! The on-disk format is shared with the TimescaleDB copier and with earlier
//! releases, which read and append to the same volume. Catalog sections this
//! release does not know are kept as they are.
use super::monitor_segments::{self, Rec};
use serde_json::{Map, Value, json};
use std::{
    fs::{self, File},
    io::{Read, Write},
    os::fd::AsRawFd,
    path::Path,
    sync::LazyLock,
};

pub(crate) const DAY: i64 = 86_400_000_000;
pub(crate) const HOUR: i64 = DAY / 24;
pub(crate) const RAW: [&str; 4] = ["requests_raw_sm", "transactions_sm", "k6_browser_requests_sm", "custom_metrics_sm"];
pub(crate) const ERROR: &str = "requests_error_sm";
pub(crate) const ERROR_HOURS: &str = "monitor_error_hours";

/// Why a monitoring request failed. A producer drops a batch refused with 4xx
/// and retries one refused with 5xx, so only a request that can never succeed
/// is `Bad`, `Forbidden` or `Missing`; a full disk or damaged storage is
/// `Storage` and leaves the batch to be retried.
#[derive(Debug)]
pub(crate) enum Fail {
    Bad(String),
    Forbidden(String),
    Missing(String),
    Storage(String),
}
pub(crate) type Res<T> = Result<T, Fail>;
impl Fail {
    pub(crate) fn code(&self) -> u16 {
        match self {
            Fail::Bad(_) => 400,
            Fail::Forbidden(_) => 403,
            Fail::Missing(_) => 404,
            Fail::Storage(_) => 503,
        }
    }
    pub(crate) fn reason(&self) -> &str {
        match self {
            Fail::Bad(m) | Fail::Forbidden(m) | Fail::Missing(m) | Fail::Storage(m) => m,
        }
    }
}
impl From<std::io::Error> for Fail {
    fn from(e: std::io::Error) -> Self {
        Fail::Storage(e.to_string())
    }
}
pub(crate) fn bad<T>(reason: &str) -> Res<T> {
    Err(Fail::Bad(reason.into()))
}
/// Ends a request with a retryable failure once the process is at its memory
/// budget. `path` is "/query" for reads or "/ingest/batch" for writes.
pub(crate) fn headroom(path: &str) -> Res<()> {
    if super::memory::sustain(path) { Ok(()) } else { Err(Fail::Storage("process memory pressure".into())) }
}
pub(crate) fn storage(reason: impl ToString) -> Fail {
    Fail::Storage(reason.to_string())
}

/// A raw sample stream, the hourly view the controller reads for it, the
/// dimensions its hourly state is grouped by and the measurements it keeps.
pub(crate) struct Rollup {
    pub(crate) stream: &'static str,
    pub(crate) view: &'static str,
    pub(crate) dims: &'static [&'static str],
    pub(crate) metrics: &'static [&'static str],
}
pub(crate) const ROLLUPS: [Rollup; 4] = [
    Rollup {
        stream: "custom_metrics_sm",
        view: "custom_metrics_1h_sm",
        dims: &["scenario_name", "thread_group_name", "metric_name", "unit"],
        metrics: &["metric_value"],
    },
    Rollup {
        stream: "requests_raw_sm",
        view: "requests_aggregated_1h_sm",
        dims: &["scenario_name", "thread_group_name", "transaction_name", "sampler_name"],
        metrics: &[
            "response_time",
            "response_latency",
            "response_connect_time",
            "response_size",
            "request_size",
        ],
    },
    Rollup {
        stream: "transactions_sm",
        view: "transactions_aggregated_1h_sm",
        dims: &["scenario_name", "thread_group_name", "transaction_name"],
        metrics: &["response_time"],
    },
    Rollup {
        stream: "k6_browser_requests_sm",
        view: "k6_browser_requests_1h_sm",
        dims: &[
            "scenario_name",
            "scheme",
            "hostname",
            "path",
            "name",
            "method",
            "resource_type",
            "status",
        ],
        metrics: &["browser_http_req_duration", "browser_data_received"],
    },
];
pub(crate) fn rollup(stream: &str) -> Option<&'static Rollup> {
    ROLLUPS.iter().find(|r| r.stream == stream)
}
/// The stream holding the hourly state of a detail stream.
pub(crate) fn derived(stream: &str) -> String {
    if stream == ERROR { ERROR_HOURS.into() } else { format!("hours_{stream}") }
}

pub(crate) type Columns = Vec<(String, String)>;
struct Ordered(Vec<(String, Columns)>);
impl<'de> serde::Deserialize<'de> for Ordered {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Streams;
        impl<'de> serde::de::Visitor<'de> for Streams {
            type Value = Ordered;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("streams and their columns")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Ordered, A::Error> {
                let mut streams = Vec::new();
                while let Some(entry) = map.next_entry::<String, Columns>()? {
                    streams.push(entry);
                }
                Ok(Ordered(streams))
            }
        }
        d.deserialize_map(Streams)
    }
}
/// Every stream and its `(column, kind)` list, in declaration order: the
/// stored streams, then the hourly error state, then the hourly sample states.
static SCHEMA: LazyLock<Vec<(String, Columns)>> = LazyLock::new(|| {
    let Ordered(mut streams) =
        serde_json::from_str(include_str!("monitor_schema.json")).expect("monitoring schema");
    let pair = |name: &str, kind: &str| (name.to_owned(), kind.to_owned());
    streams.push((
        ERROR_HOURS.into(),
        vec![
            pair("bucket", "TIMESTAMPTZ"),
            pair("scenario_name", "VARCHAR"),
            pair("thread_group_name", "VARCHAR"),
            pair("transaction_name", "VARCHAR"),
            pair("sampler_name", "VARCHAR"),
            pair("count", "BIGINT"),
            pair("last_code", "VARCHAR"),
        ],
    ));
    for rollup in &ROLLUPS {
        let source = &streams.iter().find(|(name, _)| name == rollup.stream).expect("stream").1;
        let kind = |column: &str| {
            source.iter().find(|(name, _)| name == column).expect("column").1.clone()
        };
        let mut columns = vec![pair("bucket", "TIMESTAMPTZ")];
        columns.extend(rollup.dims.iter().map(|dim| (dim.to_string(), kind(dim))));
        columns.extend(["samples", "count", "error_count"].map(|name| pair(name, "BIGINT")));
        for metric in rollup.metrics {
            let typ = if kind(metric) == "DOUBLE" { "DOUBLE" } else { "BIGINT" };
            for function in ["sum", "count", "min", "max"] {
                let typ = if function == "count" { "BIGINT" } else { typ };
                columns.push(pair(&format!("{metric}_{function}"), typ));
            }
        }
        streams.push((format!("hours_{}", rollup.stream), columns));
    }
    streams
});
pub(crate) fn schema() -> &'static [(String, Columns)] {
    &SCHEMA
}
pub(crate) fn columns(stream: &str) -> Res<&'static Columns> {
    SCHEMA
        .iter()
        .find(|(name, _)| name == stream)
        .map(|(_, columns)| columns)
        .ok_or_else(|| Fail::Bad("unknown monitoring stream".into()))
}
pub(crate) fn position(stream: &str, column: &str) -> usize {
    columns(stream)
        .ok()
        .and_then(|columns| columns.iter().position(|(name, _)| name == column))
        .expect("monitoring column")
}
/// The segment codec's name for a column kind.
pub(crate) fn codec_kind(kind: &str) -> &'static str {
    match kind {
        "TIMESTAMPTZ" => "timestamp with time zone",
        "BIGINT" => "bigint",
        "INTEGER" => "integer",
        "DOUBLE" => "double precision",
        "BOOLEAN" => "boolean",
        "NUMERIC" => "numeric",
        "BLOB" => "bytea",
        _ => "text",
    }
}

pub(crate) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}
pub(crate) fn period_of(time: &Value) -> String {
    time.as_i64().map_or("unknown".into(), |t| t.div_euclid(DAY).to_string())
}
fn date(day: i64) -> Res<chrono::NaiveDate> {
    i32::try_from(day + 719_163)
        .ok()
        .and_then(chrono::NaiveDate::from_num_days_from_ce_opt)
        .ok_or_else(|| Fail::Bad("date out of range".into()))
}
/// The catalog key of the sealed month a UTC day belongs to.
pub(crate) fn month_key(day: &str) -> Res<String> {
    let day: i64 = day.parse().map_err(|_| Fail::Bad("invalid monitoring period".into()))?;
    Ok(date(day)?.format("m-%Y-%m").to_string())
}
/// `[start, end)` in microseconds of a day or sealed month; `None` for rows without a time.
pub(crate) fn period_bounds(period: &str) -> Res<Option<(i64, i64)>> {
    use chrono::Datelike;
    if period == "unknown" {
        return Ok(None);
    }
    let invalid = || Fail::Bad("invalid monitoring period".into());
    if let Some(month) = period.strip_prefix("m-") {
        let (year, month) = month.split_once('-').ok_or_else(invalid)?;
        let (year, month): (i32, u32) =
            (year.parse().map_err(|_| invalid())?, month.parse().map_err(|_| invalid())?);
        let first = |year, month| {
            chrono::NaiveDate::from_ymd_opt(year, month, 1)
                .map(|d| (d.num_days_from_ce() as i64 - 719_163) * DAY)
                .ok_or_else(invalid)
        };
        let next = if month == 12 { first(year + 1, 1)? } else { first(year, month + 1)? };
        return Ok(Some((first(year, month)?, next)));
    }
    let start = period.parse::<i64>().map_err(|_| invalid())?.checked_mul(DAY).ok_or_else(invalid)?;
    Ok(Some((start, start + DAY)))
}
/// ISO 8601 with a `+00:00` offset; the fraction is written only when it is not zero.
pub(crate) fn date_string(micros: i64) -> Res<String> {
    let instant = chrono::DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| Fail::Bad("date out of range".into()))?;
    let fraction = micros.rem_euclid(1_000_000);
    let mut text = instant.format("%Y-%m-%dT%H:%M:%S").to_string();
    if fraction != 0 {
        text += &format!(".{fraction:06}");
    }
    Ok(text + "+00:00")
}
/// An ISO 8601 date and time: the wall-clock microseconds since 1970 and the
/// UTC offset in microseconds when the text carries one.
///
/// Accepts what the producers and the controller send: a calendar or ISO week date, any one
/// character before the time, `HH[:MM[:SS[.fraction]]]` and `Z`, `±HH`,
/// `±HHMM` or `±HH:MM[:SS[.fraction]]`.
pub(crate) fn parse_iso(text: &str) -> Option<(i64, Option<i64>)> {
    use chrono::Datelike;
    let b = text.as_bytes();
    let digits = |from: usize, n: usize| -> Option<i64> {
        let part = b.get(from..from + n)?;
        part.iter().all(u8::is_ascii_digit).then(|| part.iter().fold(0, |v, d| v * 10 + (d - b'0') as i64))
    };
    let year = digits(0, 4)?;
    let extended = b.get(4) == Some(&b'-');
    let date = if b.get(4 + extended as usize) == Some(&b'W') {
        // An ISO week date, `YYYY-Www[-D]` or `YYYYWww[D]`. Where the date
        // ends follows Python's `datetime.fromisoformat`.
        let end = if extended {
            if b.get(8) == Some(&b'-') {
                if b.get(10).is_some_and(u8::is_ascii_digit) { 8 } else { 10 }
            } else {
                8
            }
        } else {
            let digits_end = (7..b.len()).find(|&i| !b[i].is_ascii_digit()).unwrap_or(b.len());
            if digits_end < 9 { digits_end } else if digits_end % 2 == 0 { 7 } else { 8 }
        };
        let week = digits(5 + extended as usize, 2)?;
        let weekday = match end - 7 - extended as usize {
            0 => 1,
            1 if !extended => digits(7, 1)?,
            2 if extended && b[8] == b'-' => digits(9, 1)?,
            _ => return None,
        };
        let date = chrono::NaiveDate::from_isoywd_opt(
            year as i32,
            u32::try_from(week).ok()?,
            chrono::Weekday::try_from(u8::try_from(weekday).ok()?.checked_sub(1)?).ok()?,
        )?;
        (date, end)
    } else {
        let (month, day, end) = if extended {
            if b.get(7) != Some(&b'-') {
                return None;
            }
            (digits(5, 2)?, digits(8, 2)?, 10)
        } else {
            (digits(4, 2)?, digits(6, 2)?, 8)
        };
        (chrono::NaiveDate::from_ymd_opt(year as i32, month as u32, day as u32)?, end)
    };
    let (date, mut at) = date;
    let days = date.num_days_from_ce() as i64 - 719_163;
    let (mut hour, mut minute, mut second, mut micro) = (0, 0, 0, 0);
    let mut offset = None;
    if at < b.len() {
        // The separator is one character of any kind.
        at += text[at..].chars().next()?.len_utf8();
        hour = digits(at, 2)?;
        at += 2;
        let extended = b.get(at) == Some(&b':');
        let field = |at: &mut usize| -> Option<Option<i64>> {
            if extended {
                if b.get(*at) != Some(&b':') {
                    return Some(None);
                }
                *at += 1;
            } else if !b.get(*at).is_some_and(u8::is_ascii_digit) {
                return Some(None);
            }
            let value = digits(*at, 2)?;
            *at += 2;
            Some(Some(value))
        };
        if let Some(value) = field(&mut at)? {
            minute = value;
            if let Some(value) = field(&mut at)? {
                second = value;
                if matches!(b.get(at), Some(b'.' | b',')) {
                    at += 1;
                    let start = at;
                    while b.get(at).is_some_and(u8::is_ascii_digit) {
                        if at - start < 6 {
                            micro = micro * 10 + (b[at] - b'0') as i64;
                        }
                        at += 1;
                    }
                    if at == start {
                        return None;
                    }
                    for _ in at - start..6 {
                        micro *= 10;
                    }
                }
            }
        }
        if hour > 23 || minute > 59 || second > 59 {
            return None;
        }
        match b.get(at) {
            None => {}
            Some(b'Z') if at + 1 == b.len() => offset = Some(0),
            Some(sign @ (b'+' | b'-')) => {
                at += 1;
                let hours = digits(at, 2)?;
                at += 2;
                let colon = b.get(at) == Some(&b':');
                let mut seconds = hours * 3600;
                for scale in [60, 1] {
                    if matches!(b.get(at), None | Some(b'.' | b',')) {
                        break;
                    }
                    if colon {
                        if b.get(at) != Some(&b':') {
                            return None;
                        }
                        at += 1;
                    }
                    seconds += digits(at, 2)? * scale;
                    at += 2;
                }
                // Python also reads a fraction of the offset's seconds.
                let mut micros = seconds * 1_000_000;
                if matches!(b.get(at), Some(b'.' | b',')) {
                    at += 1;
                    let start = at;
                    let mut fraction = 0;
                    while b.get(at).is_some_and(u8::is_ascii_digit) {
                        if at - start < 6 {
                            fraction = fraction * 10 + (b[at] - b'0') as i64;
                        }
                        at += 1;
                    }
                    if at == start {
                        return None;
                    }
                    for _ in (at - start).min(6)..6 {
                        fraction *= 10;
                    }
                    micros += fraction;
                }
                if at != b.len() {
                    return None;
                }
                offset = Some(if *sign == b'-' { -micros } else { micros });
            }
            Some(_) => return None,
        }
    }
    Some((days * DAY + ((hour * 60 + minute) * 60 + second) * 1_000_000 + micro, offset))
}
/// Microseconds since 1970 UTC. A time without an offset is UTC.
pub(crate) fn iso_micros(text: &str) -> Res<i64> {
    parse_iso(text)
        .map(|(wall, offset)| wall - offset.unwrap_or(0))
        .ok_or_else(|| Fail::Bad("invalid timestamp".into()))
}

/// A section of the catalog as an object, created when it is absent.
pub(crate) fn object<'a>(value: &'a mut Value, key: &str) -> Res<&'a mut Map<String, Value>> {
    let slot = value
        .as_object_mut()
        .ok_or_else(|| storage("invalid monitoring catalog"))?
        .entry(key)
        .or_insert_with(|| json!({}));
    slot.as_object_mut().ok_or_else(|| storage("invalid monitoring catalog"))
}
/// The segment names the catalog lists for one period of a stream.
pub(crate) fn part_names(state: &Value, stream: &str, period: &str) -> Vec<String> {
    names(&state["parts"][stream][period])
}
pub(crate) fn names(parts: &Value) -> Vec<String> {
    parts.as_array().into_iter().flatten().filter_map(|v| v.as_str().map(str::to_owned)).collect()
}
/// The periods of a stream, in catalog order.
pub(crate) fn periods(state: &Value, stream: &str) -> Vec<String> {
    state["parts"][stream].as_object().map(|m| m.keys().cloned().collect()).unwrap_or_default()
}

fn sync_dir(path: &Path) -> std::io::Result<()> {
    File::open(path)?.sync_all()
}
fn random_hex() -> std::io::Result<String> {
    let mut bytes = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(hex::encode(bytes))
}
/// Replaces the catalog atomically: readers see the previous or the new one, never a part.
pub(crate) fn publish(path: &Path, data: &Value) -> Res<()> {
    let parent = path.parent().ok_or_else(|| storage("invalid catalog path"))?;
    let pending = parent.join(format!(".pending-{}", random_hex()?));
    let written = (|| {
        // Assignments and run metadata belong to the customer: owner-only, as
        // the Python store's temporary file was.
        let mut file = {
            use std::os::unix::fs::OpenOptionsExt;
            File::options().write(true).create_new(true).mode(0o600).open(&pending)?
        };
        file.write_all(&serde_json::to_vec(data).map_err(std::io::Error::other)?)?;
        file.sync_all()?;
        fs::rename(&pending, path)?;
        sync_dir(parent)
    })();
    if written.is_err() {
        let _ = fs::remove_file(&pending);
    }
    Ok(written?)
}
pub(crate) fn initial(customer: &str) -> Value {
    json!({
        "version": 2,
        "customer_id": customer,
        "parts": {},
        "assignments": {},
        "receipts": {},
        "coverage": {},
        "screenshots": {},
        "runs": {},
        "request_count_column": "*",
        "cutoff": null,
        "expired": {},
    })
}
/// Held until dropped. Advisory `flock` locks, as the copier and earlier releases take them.
pub(crate) struct Lock(#[allow(dead_code)] File);
fn flock(file: &File, operation: libc::c_int) -> std::io::Result<()> {
    loop {
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}
/// Readers pin the immutable generation. Writers only need to wait for readers
/// when unlinking superseded segments, not when publishing new samples.
pub(crate) fn locked(tenant: &Path, write: bool) -> Res<Lock> {
    let file = File::open(tenant.join(if write { ".migration.lock" } else { ".sweep.lock" }))?;
    flock(&file, if write { libc::LOCK_EX } else { libc::LOCK_SH })?;
    Ok(Lock(file))
}
/// A catalog that cannot be read is damaged storage, never a bad request:
/// the producer must keep its batch and retry.
pub(crate) fn catalog(tenant: &Path) -> Res<Value> {
    let customer = tenant.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let data: Value = serde_json::from_slice(&fs::read(tenant.join("native.json"))?)
        .map_err(|_| storage("damaged monitoring catalog"))?;
    checked(customer, data)
}
/// A catalog read from disk, if it is whole and belongs to `customer`.
pub(crate) fn checked(customer: &str, data: Value) -> Res<Value> {
    // Every catalog is published whole, so a missing or mistyped section is damage too.
    let template = initial(customer);
    let whole = data["version"] == 2
        && data["customer_id"] == customer
        && template.as_object().into_iter().flatten().all(|(key, section)| {
            data.get(key).is_some_and(|found| !section.is_object() || found.is_object())
        });
    if !whole {
        return Err(storage("invalid monitoring catalog"));
    }
    listed(&data)?;
    Ok(data)
}
/// Every segment the catalog lists. A damaged inventory fails as a whole, so a
/// segment it may still mean is never treated as unlisted and swept.
pub(crate) fn listed(state: &Value) -> Res<std::collections::HashSet<&str>> {
    let damaged = || storage("invalid monitoring catalog");
    let mut live = std::collections::HashSet::new();
    for periods in state["parts"].as_object().ok_or_else(damaged)?.values() {
        for parts in periods.as_object().ok_or_else(damaged)?.values() {
            for part in parts.as_array().ok_or_else(damaged)? {
                live.insert(part.as_str().filter(|part| valid_segment(part)).ok_or_else(damaged)?);
            }
        }
    }
    Ok(live)
}
pub(crate) fn valid_segment(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}
/// Adds one immutable segment to a period of a stream.
pub(crate) struct Part {
    writer: monitor_segments::Writer,
    name: String,
    stream: String,
    period: String,
    root: std::path::PathBuf,
}
impl Part {
    /// Names are never reused, including after expiration or a failed checkpoint.
    pub(crate) fn create(tenant: &Path, stream: &str, period: &str) -> Res<Self> {
        let root = tenant.join("segments");
        match fs::create_dir(&root) {
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e.into()),
            _ => {}
        }
        let name = random_hex()?;
        let schema =
            columns(stream)?.iter().map(|(k, t)| (k.clone(), codec_kind(t).to_owned())).collect();
        let writer = monitor_segments::Writer::create(&root.join(&name), schema).map_err(storage)?;
        Ok(Self { writer, name, stream: stream.into(), period: period.into(), root })
    }
    pub(crate) fn push(&mut self, row: &[Value]) -> Res<()> {
        let weight = row.iter().map(|v| v.as_str().map_or(8, str::len)).sum();
        self.writer.push(row, weight).map_err(storage)
    }
    /// Seals the segment, lists it in the catalog and returns its row count.
    pub(crate) fn seal(self, state: &mut Value) -> Res<u64> {
        let fingerprint = self.writer.finish().map_err(storage)?;
        let period = object(state, "parts")?
            .entry(self.stream)
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .ok_or_else(|| storage("invalid monitoring catalog"))?
            .entry(self.period)
            .or_insert_with(|| json!([]));
        period
            .as_array_mut()
            .ok_or_else(|| storage("invalid monitoring catalog"))?
            .push(Value::String(self.name));
        sync_dir(&self.root)?;
        fingerprint["rows"].as_u64().ok_or_else(|| storage("invalid segment seal"))
    }
}
pub(crate) fn write_part(
    tenant: &Path,
    state: &mut Value,
    stream: &str,
    period: &str,
    rows: &[Rec],
) -> Res<u64> {
    let mut part = Part::create(tenant, stream, period)?;
    for row in rows {
        part.push(row)?;
    }
    part.seal(state)
}
pub(crate) fn read_part(
    tenant: &Path,
    name: &str,
    mut visit: impl FnMut(Rec) -> Res<()>,
) -> Res<()> {
    if !valid_segment(name) {
        return bad("invalid segment identity");
    }
    let mut failed = None;
    monitor_segments::rows(&tenant.join("segments").join(name), |row| {
        visit(row).map_err(|fail| {
            failed = Some(fail);
            String::new()
        })
    })
    .map_err(|reason| failed.take().unwrap_or_else(|| storage(reason)))
}
pub(crate) fn row_count(tenant: &Path, name: &str) -> Res<u64> {
    if !valid_segment(name) {
        return bad("invalid segment identity");
    }
    monitor_segments::row_count(&tenant.join("segments").join(name)).map_err(storage)
}
/// A query may use the first populated field as a dimension (e.g. a legacy
/// group missing from older samples). Aliases can only refer to physical fields.
pub(crate) type Aliases = std::collections::BTreeMap<String, Vec<String>>;

pub(crate) fn scan_fields(
    tenant:&Path,state:&Value,stream:&str,columns:&[&str],aliases:&Aliases,
    start:i64,end:Option<i64>,mut visit:impl FnMut(i64,&[Value]),
) -> Res<()> {
    if aliases.is_empty() {return scan_window(tenant,state,stream,columns,start,end,visit)}
    let schema=self::columns(stream)?;
    let mut physical=vec![columns[0]];
    let mut indices=Vec::new();
    for &col in columns {
        let options=aliases.get(col).map(|list|list.iter().map(String::as_str).collect()).unwrap_or_else(||vec![col]);
        if options.is_empty() {return bad("missing coalesce columns")}
        let mut positions=Vec::new();
        for field in options {
            if !schema.iter().any(|(name,_)|name==field){return bad("invalid coalesce column")}
            let pos=physical.iter().position(|&n|n==field).unwrap_or_else(||{physical.push(field);physical.len()-1});
            positions.push(pos);
        }
        indices.push(positions);
    }
    scan_window(tenant,state,stream,&physical,start,end,|time,row|{
        let projected=indices.iter().map(|options|options.iter().find_map(|&i|(!row[i].is_null()).then(||row[i].clone())).unwrap_or(Value::Null)).collect::<Vec<_>>();
        visit(time,&projected);
    })
}
/// Scan a time-partitioned stream. The first projected column is its event time.
pub(crate) fn scan_window(
    tenant: &Path, state: &Value, stream: &str, columns: &[&str],
    start: i64, end: Option<i64>, visit: impl FnMut(i64, &[Value]),
) -> Res<()> {
    if let Some(spec) = ROLLUPS.iter().find(|r| r.view == stream) {
        return super::monitor_hourly::scan_view(tenant,state,spec,columns,start,end,visit);
    }
    scan_physical_window(tenant,state,stream,columns,start,end,visit)
}

pub(crate) fn scan_physical_window(
    tenant: &Path, state: &Value, stream: &str, columns: &[&str],
    start: i64, end: Option<i64>, mut visit: impl FnMut(i64, &[Value]),
) -> Res<()> {
    for period in periods(state, stream) {
        if let Some((lo, hi)) = period_bounds(&period)? {
            if hi <= start || end.is_some_and(|end| lo >= end) { continue }
        }
        for part in part_names(state, stream, &period) {
            if !valid_segment(&part) { return bad("invalid segment identity") }
            monitor_segments::projected_rows(&tenant.join("segments").join(part), columns, start, end, |row| {
                if let Some(t) = row[0].as_i64().filter(|&t| t >= start && end.is_none_or(|e| t < e)) {
                    visit(t, row);
                }
            }).map_err(storage)?;
        }
    }
    if stream == "sm_runs" {
        let fields = self::columns(stream)?;
        let positions = columns.iter().map(|name| fields.iter().position(|(field, _)| field == name))
            .collect::<Vec<_>>();
        for run in state["assignments"].as_object().into_iter().flatten().map(|(_, run)| run) {
            if run["done"] == true { continue }
            if let Some(row) = run["row"].as_array() {
                if let Some(time) = row.first().and_then(Value::as_i64).filter(|&t| t >= start && end.is_none_or(|e| t < e)) {
                    let projection = positions.iter().map(|p| p.and_then(|i| row.get(i)).cloned().unwrap_or(Value::Null)).collect::<Vec<_>>();
                    visit(time, &projection);
                }
            }
        }
    }
    Ok(())
}
/// Every row the catalog lists for a stream.
pub(crate) fn rows(
    tenant: &Path,
    state: &Value,
    stream: &str,
    mut visit: impl FnMut(Rec) -> Res<()>,
) -> Res<()> {
    for period in periods(state, stream) {
        for part in part_names(state, stream, &period) {
            read_part(tenant, &part, &mut visit)?;
        }
    }
    Ok(())
}
/// Size-tiered merges bound write amplification for a busy UTC day.
pub(crate) fn compact(tenant: &Path, state: &mut Value, stream: &str, day: &str) -> Res<()> {
    let parts = part_names(state, stream, day);
    if parts.len() < 16 {
        return Ok(());
    }
    let mut levels = std::collections::BTreeMap::<u32, Vec<String>>::new();
    for part in &parts {
        let bits = u64::BITS - row_count(tenant, part)?.leading_zeros();
        levels.entry(bits / 4).or_default().push(part.clone());
    }
    let Some(group) = levels.into_values().find(|group| group.len() >= 16) else {
        return Ok(());
    };
    let mut merged = Part::create(tenant, stream, day)?;
    for part in &group {
        read_part(tenant, part, |row| merged.push(&row))?;
    }
    merged.seal(state)?;
    if let Some(listed) = state["parts"][stream][day].as_array_mut() {
        listed.retain(|name| !name.as_str().is_some_and(|name| group.iter().any(|g| g == name)));
    }
    Ok(())
}
/// Unlinks the segments the catalog no longer lists.
///
/// A backup or a reader pins the generation it is reading with a shared lock.
/// Without `wait` such a generation is left for a later sweep: superseded
/// segments are only garbage.
pub(crate) fn sweep(tenant: &Path, state: &Value, wait: bool) -> Res<()> {
    let live = listed(state)?;
    let lock = File::options().append(true).create(true).open(tenant.join(".sweep.lock"))?;
    match flock(&lock, libc::LOCK_EX | if wait { 0 } else { libc::LOCK_NB }) {
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(()),
        other => other?,
    }
    let folders = match fs::read_dir(tenant.join("segments")) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        other => other?,
    };
    for folder in folders {
        let folder = folder?;
        if folder.file_type()?.is_dir() && !live.contains(folder.file_name().to_str().unwrap_or("")) {
            fs::remove_dir_all(folder.path())?;
        }
    }
    Ok(())
}
