//! Schema-bound Influx line protocol. Only an explicitly configured bucket
//! can receive writes. Unknown columns require a nullable influx_extra JSON column.
use super::*;
use influxdb_line_protocol::{FieldValue, parse_lines};
use std::io::Read;

const LIMIT: usize = 8 << 20;

fn options(path: &str) -> Result<(&str, i64)> {
    let (route, query) = path.split_once('?').ok_or("400 bucket required")?;
    let mut bucket = None;
    let mut precision = None;
    let selector = match route {
        "/write" => "db",
        "/api/v2/write" => "bucket",
        _ => return Err("404 write route".into()),
    };
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').ok_or("400 malformed write options")?;
        match key {
            k if k == selector && bucket.is_none() && valid(value) => bucket = Some(value),
            "precision" if precision.is_none() => {
                precision = Some(match value {
                    "ns" | "n" => 1_000_000_000,
                    "us" | "u" => 1_000_000,
                    "ms" => 1000,
                    "s" => 1,
                    _ => return Err("400 unsupported precision".into()),
                })
            }
            "org" | "orgID" => {}
            _ => return Err("400 invalid write option".into()),
        }
    }
    Ok((
        bucket.ok_or("400 bucket required")?,
        precision.unwrap_or(1_000_000_000),
    ))
}

fn batch(dataset: &Dataset, body: &[u8], precision: i64) -> Result<(Batch, bool)> {
    let text = std::str::from_utf8(body).map_err(|_| "400 expected UTF-8")?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(storage)?
        .as_nanos() as i128;
    let mut rows = Batch::new();
    let mut retry = true;
    let mut cells = 0;
    for (i, item) in parse_lines(text).enumerate() {
        let line = item.map_err(|_| format!("400 invalid line protocol point {}", i + 1))?;
        let name = line.series.measurement.as_str();
        let plan = dataset.plans.get(name).ok_or("400 unknown measurement")?;
        cells += plan.columns.len();
        if i >= 65536 || cells > 1_000_000 {
            return Err("413 too many cells".into());
        }
        let ns = match line.timestamp {
            Some(t) if t >= 0 => i128::from(t) * (1_000_000_000 / precision) as i128,
            Some(_) => return Err("400 negative timestamp".into()),
            None => {
                retry = false;
                now
            }
        };
        let tick = i64::try_from(ns / (1_000_000_000 / plan.time.0) as i128)
            .map_err(|_| "400 timestamp overflow")?;
        let mut row = vec![Value::Null; plan.columns.len()];
        row[0] = Value::from(tick);
        let extra = plan
            .columns
            .iter()
            .position(|(n, t)| n == "influx_extra" && t == "json");
        let mut other = serde_json::Map::new();
        let mut put = |k: &str, v: Value| -> Result<()> {
            if let Some(j) = plan.columns.iter().position(|(name, _)| name == k) {
                if j == 0 || Some(j) == extra || !row[j].is_null() {
                    return Err("400 reserved or duplicate key".into());
                }
                row[j] = v;
            } else if extra.is_none() || other.insert(k.to_owned(), v).is_some() {
                return Err("400 unknown or duplicate key".into());
            }
            Ok(())
        };
        for (k, v) in line.series.tag_set.into_iter().flatten() {
            put(k.as_str(), Value::from(v.as_str()))?;
        }
        for (k, v) in line.field_set {
            let value = match v {
                FieldValue::I64(x) => Value::from(x),
                FieldValue::U64(x) => Value::from(x),
                FieldValue::F64(x) if x.is_finite() => Value::from(x),
                FieldValue::F64(_) => return Err("400 non-finite value".into()),
                FieldValue::Boolean(x) => Value::from(x),
                FieldValue::String(x) => Value::from(x.as_str()),
            };
            put(k.as_str(), value)?;
        }
        if let Some(j) = extra
            && !other.is_empty()
        {
            row[j] = Value::Object(other);
        }
        rows.entry(name.to_owned()).or_default().push(row);
    }
    Ok((rows, retry))
}

impl Dataset {
    fn buffered_influx(&self, rows: Batch, retry: bool) -> Result<()> {
        use sha2::{Digest, Sha256};

        // Prepare every table before taking the lock. A rejected request must
        // never expose a prefix, even if a flush races with ingestion.
        let mut tables = Vec::with_capacity(rows.len());
        let mut digest = Sha256::new();
        let mut encoded = Vec::new();
        let mut total = 2;
        for (name, mut batch) in rows {
            self.validate(&name, &mut batch)?;
            let count = batch.len();
            encoded.clear();
            serde_json::to_writer(&mut encoded, &batch).map_err(storage)?;
            let bytes = encoded.len() + name.len() + 3 + usize::from(!tables.is_empty());
            total += bytes;
            if total > 16 << 20 {
                return Err("413 expanded batch too large".into());
            }
            if retry {
                digest.update(name.as_bytes());
                digest.update([0]);
                digest.update(&encoded);
            }
            let prepared = if let Some(partition) = &self.profile.settings.partition {
                Some(buffer::prepare(
                    &self.plans[&name],
                    std::mem::take(&mut batch),
                    partition == "month",
                )?)
            } else {
                None
            };
            tables.push((name, batch, prepared, count, bytes));
        }
        let key = retry.then(|| <[u8; 32]>::from(digest.finalize()));
        let mut state = self.state.lock().unwrap();
        if key.is_some_and(|k| state.influx_retries.contains(&k)) {
            return Ok(());
        }
        self.check_append(&state)?;
        for (name, batch, prepared, count, bytes) in tables {
            self.push_table(&mut state.active, &name, batch, prepared, count, bytes);
        }
        // Aligned flushes can split a request. Never persist its retry key
        // independently of the rows that are still buffered.
        if let Some(key) = key {
            if state.influx_retries.len() == 128 {
                state.influx_retries.pop_front();
            }
            state.influx_retries.push_back(key);
        }
        Ok(())
    }
}

impl Store {
    pub(crate) fn influx_write(
        &self,
        root: &Path,
        path: &str,
        encoding: &str,
        body: &[u8],
        allowed: &str,
    ) -> Result<()> {
        let (id, precision) = options(path)?;
        if id != allowed {
            return Err("403 bucket not allowed".into());
        }
        let mut decoded = Vec::new();
        let body = match encoding {
            "gzip" => {
                flate2::read::MultiGzDecoder::new(body)
                    .take(LIMIT as u64 + 1)
                    .read_to_end(&mut decoded)
                    .map_err(|_| "400 invalid gzip")?;
                decoded.as_slice()
            }
            "" | "identity" => body,
            _ => return Err("415 unsupported encoding".into()),
        };
        if body.len() > LIMIT {
            return Err("413 line protocol batch too large".into());
        }
        let d = {
            let mut catalog = self.catalog.datasets.lock().unwrap();
            if let Some(d) = catalog.get(id) {
                d.clone()
            } else {
                let d = Arc::new(Dataset::open(
                    root.join(".datasets").join(format!("dataset-{id}")),
                    false,
                )?);
                catalog.insert(id.into(), d.clone());
                d
            }
        };
        self.wake();
        let (rows, retry) = batch(&d, body, precision)?;
        if !rows.is_empty() {
            if d.profile.settings.durable_writes {
                d.durable_batch(rows, retry, None)?;
            } else {
                d.buffered_influx(rows, retry)?;
            }
            self.wake();
        }
        Ok(())
    }
}
