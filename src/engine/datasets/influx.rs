//! Schema-bound Influx line protocol. Only an explicitly configured bucket
//! can receive writes. Unmapped inputs are rejected unless explicitly handled.
use super::*;
use influxdb_line_protocol::{FieldValue, parse_lines};
use std::io::Read;

fn options(path: &str) -> Result<(&str, i64)> {
    let (route, query) = path.split_once('?').ok_or("400 bucket required")?;
    let mut bucket = None;
    let mut precision = None;
    let (mut rp, mut consistency) = (false, false);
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
                    "" if route == "/write" => 1_000_000_000,
                    "ns" | "n" => 1_000_000_000,
                    "us" | "u" => 1_000_000,
                    "ms" => 1000,
                    "s" => 1,
                    _ => return Err("400 unsupported precision".into()),
                })
            }
            // The InfluxDB 1.x Go client sends both defaults, even when unset.
            "rp" if route == "/write" && !rp && matches!(value, "" | "autogen") => rp = true,
            "consistency" if route == "/write" && !consistency && value.is_empty() => {
                consistency = true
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

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Route {
    #[serde(default)]
    capture_measurement: bool,
    #[serde(default)]
    ignore_unknown_measurements: bool,
    #[serde(default)]
    ignore_measurements: BTreeSet<String>,
    default_table: Option<String>,
    measurement_column: Option<String>,
    #[serde(default)]
    normalize_keys: NormalizeKeys,
    #[serde(default)]
    collision: Collision,
    #[serde(default)]
    allow: BTreeMap<String, BTreeSet<String>>,
    #[serde(default, deserialize_with = "nonempty_tables")]
    tables: BTreeMap<String, Mapping>,
    #[serde(default)]
    projections: Vec<Projection>,
}
// A TOML writer without a table list retains the old schema-wide behavior.
// Reject an explicitly empty list so removing the last rule cannot widen access.
fn nonempty_tables<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, Mapping>, D::Error> {
    let tables = BTreeMap::<String, Mapping>::deserialize(deserializer)?;
    if tables.is_empty() {
        return Err(serde::de::Error::custom("empty influx table allowlist"));
    }
    Ok(tables)
}

mod mapping;
pub(crate) use mapping::NormalizeKeys;
#[cfg(feature = "influx-query")]
pub(crate) use mapping::QueryLayout;
use mapping::{Collision, Mapper, Mapping};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
    source: String,
    target: String,
    matches: BTreeMap<String, String>,
    fields: Vec<String>,
}

#[derive(Default)]
pub(super) struct Recent {
    seen: std::collections::HashSet<[u8; 32]>,
    queue: std::collections::VecDeque<[u8; 32]>,
    warmed: BTreeSet<String>,
}
// Reuse a single row buffer per batch. Feeding SHA-256 once per JSON
// token is particularly costly on the many short fields in telemetry.
fn fingerprint(name: &str, row: &Row, scratch: &mut Vec<u8>) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    scratch.clear();
    scratch.extend_from_slice(name.as_bytes());
    scratch.push(0);
    serde_json::to_writer(&mut *scratch, row).expect("serializable row");
    Sha256::digest(scratch.as_slice()).into()
}
impl Recent {
    fn record(&mut self, key: [u8; 32]) {
        if self.seen.insert(key) {
            self.queue.push_back(key);
            if self.queue.len() > 65536 {
                self.seen.remove(&self.queue.pop_front().unwrap());
            }
        }
    }
    fn warm(&mut self, db: &Dataset, route: &Route) -> Result<()> {
        // Only consult this writer's dataset. A reload can add tables while
        // earlier routes on the same dataset have already warmed their cache.
        for name in route
            .tables
            .keys()
            .chain(route.projections.iter().map(|p| &p.target))
        {
            if self.warmed.contains(name) {
                continue;
            }
            let now = derived::now_us();
            let unit = db.plans.get(name).ok_or("503 unknown route table")?.time.0;
            let tick = |us: i64| ((us as i128 * unit as i128) / 1_000_000) as i64;
            let mut scratch = Vec::new();
            for row in db.range(name, tick(now - 120_000_000), tick(now + 1_000_000))? {
                self.record(fingerprint(name, &row, &mut scratch));
            }
            self.warmed.insert(name.clone());
        }
        Ok(())
    }
}

#[derive(Default)]
struct WriteCounts {
    points: usize,
    duplicates: usize,
    ignored_points: usize,
    dropped_keys: usize,
}

// Skipping an unknown measurement must not turn malformed input into a
// successful write. Tags and fields have separate line-protocol namespaces.
fn check_ignored(line: &influxdb_line_protocol::ParsedLine<'_>) -> Result<()> {
    if line.timestamp.is_some_and(|t| t < 0) {
        return Err("400 negative timestamp".into());
    }
    let mut keys = BTreeSet::new();
    for (key, _) in line.series.tag_set.iter().flatten() {
        if !keys.insert(key.as_str()) {
            return Err("400 unknown or duplicate key".into());
        }
    }
    keys.clear();
    for (key, value) in &line.field_set {
        if matches!(value, influxdb_line_protocol::FieldValue::F64(v) if !v.is_finite()) {
            return Err("400 non-finite value".into());
        }
        if !keys.insert(key.as_str()) {
            return Err("400 unknown or duplicate key".into());
        }
    }
    Ok(())
}

fn batch(
    dataset: &Dataset,
    body: &[u8],
    precision: i64,
    route: Option<&Route>,
) -> Result<(Batch, bool, WriteCounts)> {
    let text = std::str::from_utf8(body).map_err(|_| "400 expected UTF-8")?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(storage)?
        .as_nanos() as i128;
    let mut rows = Batch::new();
    let mut retry = true;
    let mut cells = 0;
    let mut counts = WriteCounts::default();
    let mut mappers = BTreeMap::new();
    let default = route.and_then(|r| r.default_table.as_deref().map(|name| (r, name)));
    if let Some((_, target)) = default {
        let (name, plan) = dataset
            .plans
            .get_key_value(target)
            .ok_or("503 unknown route table")?;
        mappers.insert(name, Mapper::new(plan, name, route)?);
    }
    for (i, item) in parse_lines(text).enumerate() {
        let line = item.map_err(|_| format!("400 invalid line protocol point {}", i + 1))?;
        let measurement = line.series.measurement.as_str();
        let fallback =
            default.filter(|(r, _)| r.capture_measurement || !r.tables.contains_key(measurement));
        let target = fallback.map_or(measurement, |(_, name)| name);
        let destination = dataset.plans.get_key_value(target);
        // Keep both budgets effective even for a request made entirely of skips.
        cells += destination.map_or_else(|| line.column_count(), |(_, p)| p.columns.len());
        if i >= 65536 || cells > 1_000_000 {
            return Err("413 too many cells".into());
        }
        let Some((name, plan)) = destination else {
            if route.is_some_and(|r| {
                !r.tables.contains_key(target)
                    && (r.ignore_unknown_measurements || r.ignore_measurements.contains(target))
            }) {
                check_ignored(&line)?;
                counts.ignored_points += 1;
                continue;
            }
            return Err("400 unknown measurement".into());
        };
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
        let mapper = match mappers.entry(name) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(Mapper::new(plan, name, route)?)
            }
            std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
        };
        let dropped = mapper.fill(&mut row, &line, fallback.is_some())?;
        cells += dropped;
        if cells > 1_000_000 {
            return Err("413 too many cells".into());
        }
        counts.dropped_keys += dropped;
        counts.points += 1;
        if let Some(r) = route {
            let get = |key: &str| {
                plan.columns
                    .iter()
                    .position(|(n, _)| n == key)
                    .map(|i| &row[i])
                    .ok_or("503 unknown route column")
            };
            for (column, permitted) in &r.allow {
                if !get(column)?.as_str().is_some_and(|v| permitted.contains(v)) {
                    return Err("403 column value not allowed".into());
                }
            }
            for p in r.projections.iter().filter(|p| p.source == *name) {
                if p.matches
                    .iter()
                    .any(|(k, v)| get(k).ok().and_then(Value::as_str) != Some(v))
                {
                    continue;
                }
                let dest = dataset
                    .plans
                    .get(&p.target)
                    .ok_or("503 unknown projection table")?;
                if dest.time.0 != plan.time.0 || dest.columns.len() != p.fields.len() + 1 {
                    return Err("503 invalid projection".into());
                }
                let mut projected = vec![json!(tick)];
                for (field, (_, kind)) in p.fields.iter().zip(&dest.columns[1..]) {
                    let value = get(field)?;
                    projected.push(
                        if let ("bigint", Some(text)) = (kind.as_str(), value.as_str()) {
                            json!(text.parse::<i64>().map_err(|_| "400 projection overflow")?)
                        } else {
                            value.clone()
                        },
                    );
                }
                rows.entry(p.target.clone()).or_default().push(projected);
            }
        }
        rows.entry(name.to_owned()).or_default().push(row);
    }
    Ok((rows, retry, counts))
}

impl Dataset {
    fn buffered_influx(&self, rows: Batch, retry: bool) -> Result<bool> {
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
            return Ok(true);
        }
        state = self.admit_append(state)?;
        // A space wait releases the mutex. A concurrent retry may have
        // committed while this request waited for a buffer swap.
        if key.is_some_and(|k| state.influx_retries.contains(&k)) {
            return Ok(true);
        }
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
        Ok(false)
    }
}

mod routing;
use routing::JsonRoute;
pub(super) use routing::{Stats, Writer, Writers};

#[derive(Clone)]
pub(super) struct RouteCache {
    bytes: Vec<u8>,
    routes: Arc<Writers>,
}

impl Store {
    pub(crate) fn write_limit(&self) -> usize {
        self.runtime
            .as_ref()
            .map_or(crate::engine::MAX_REQUEST_BYTES, |r| r.limit)
    }

    pub(super) fn load_routes(&self, path: &Path) -> Result<Arc<Writers>> {
        // Check the actual contents on every request. Revocations can have
        // the same file length and modification time as the previous rules.
        let bytes = fs::read(path).map_err(|_| "503 route file unavailable")?;
        let mut cache = self.routes.lock().unwrap();
        if let Some(entry) = cache.as_ref()
            && entry.bytes == bytes
        {
            return Ok(entry.routes.clone());
        }
        let routes = Arc::new(
            routing::resolve(&bytes, cache.as_ref().map(|c| c.routes.as_ref()))
                .map_err(|_| "503 invalid route file")?,
        );
        self.check_writer_tokens(&routes)
            .map_err(|_| "503 invalid route file")?;
        *cache = Some(RouteCache {
            bytes,
            routes: routes.clone(),
        });
        Ok(routes)
    }

    pub(crate) fn influx_status(&self) -> Value {
        let writers;
        let routes = if let Some(map) = self.runtime.as_ref().and_then(|r| r.writers.as_ref()) {
            map
        } else if std::env::var_os("BREAKTEST_DB_INFLUX_ROUTES").is_some() {
            // Diagnostics must stay available if a replacement file is malformed.
            writers = self
                .routes
                .lock()
                .unwrap()
                .as_ref()
                .map(|cache| cache.routes.clone());
            let Some(ref routes) = writers else {
                return json!({});
            };
            routes
        } else {
            return match std::env::var("BREAKTEST_DB_INFLUX_BUCKET") {
                Ok(id) if valid(&id) => json!({&id: self.influx_stats.snapshot(&id)}),
                _ => json!({}),
            };
        };
        Value::Object(
            routes
                .iter()
                .map(|(key, writer)| (key.clone(), writer.stats.snapshot(&writer.dataset)))
                .collect(),
        )
    }

    fn with_writer<T>(
        &self,
        bucket: &str,
        authorize: impl Fn(Option<&str>) -> bool,
        apply: impl FnOnce(&str, Option<&Route>, &Stats) -> Result<T>,
    ) -> Result<T> {
        let json;
        let writers = if let Some(toml) = self.runtime.as_ref().and_then(|r| r.writers.as_ref()) {
            toml
        } else if let Some(path) = std::env::var_os("BREAKTEST_DB_INFLUX_ROUTES") {
            json = self.load_routes(Path::new(&path))?;
            &json
        } else {
            let id = std::env::var("BREAKTEST_DB_INFLUX_BUCKET")
                .map_err(|_| "404 write endpoint disabled")?;
            if !valid(&id) {
                return Err("503 invalid destination".into());
            }
            if self.runtime.is_none()
                && let Ok(token) = std::env::var("BREAKTEST_DB_INFLUX_TOKEN")
            {
                self.check_writer_token(&token)
                    .map_err(|_| "503 invalid writer credentials")?;
            }
            if !authorize(None) {
                return Err("403 write token required".into());
            }
            if id != bucket {
                return Err("403 bucket not allowed".into());
            }
            return apply(&id, None, &self.influx_stats);
        };
        let writer = writers.get(bucket).ok_or("403 bucket not allowed")?;
        if !authorize(Some(&writer.token)) {
            return Err("403 write token required".into());
        }
        apply(&writer.dataset, writer.route.as_ref(), &writer.stats)
    }

    /// Return only reversible layout metadata. Reading still requires the
    /// destination dataset grant, independently of the writer credential.
    #[cfg(feature = "influx-query")]
    pub(crate) fn influx_layout(&self, bucket: &str) -> Result<(String, QueryLayout)> {
        self.with_writer(
            bucket,
            |_| true,
            |id, route, _| {
                let route = route.ok_or("503 missing Influx mapping")?;
                Ok((id.into(), QueryLayout::from_route(route)?))
            },
        )
    }

    pub(crate) fn influx_write(
        &self,
        root: &Path,
        path: &str,
        encoding: &str,
        body: &[u8],
        authorize: impl Fn(Option<&str>) -> bool,
    ) -> Result<()> {
        let (bucket, precision) = options(path)?;
        let limit = self.write_limit();
        if body.len() > limit {
            return Err("413 write budget".into());
        }
        self.with_writer(bucket, authorize, |id, route, stats| {
            let mut decoded = Vec::new();
            let body = match encoding {
                "gzip" => {
                    flate2::read::MultiGzDecoder::new(body)
                        .take(limit as u64 + 1)
                        .read_to_end(&mut decoded)
                        .map_err(|_| "400 invalid gzip")?;
                    decoded.as_slice()
                }
                "" | "identity" => body,
                _ => return Err("415 unsupported encoding".into()),
            };
            if body.len() > limit {
                return Err("413 line protocol batch too large".into());
            }
            let result = self.ingest_points(root, id, body, precision, route, false);
            stats.record(body, &result);
            result.map(|_| ())
        })
    }

    // Only the offline importer can use this entry point. It targets a fresh
    // store and preserves all source points, including identical repetitions.
    pub(crate) fn influx_import(
        &self,
        root: &Path,
        dataset: &str,
        body: &[u8],
        precision: i64,
        route: &Value,
    ) -> Result<usize> {
        let spec: JsonRoute =
            serde_json::from_value(route.clone()).map_err(|_| "invalid import route")?;
        if !valid(dataset)
            || spec.dataset.as_deref().is_some_and(|id| id != dataset)
            || !matches!(precision, 1 | 1_000 | 1_000_000 | 1_000_000_000)
        {
            return Err("invalid import parameters".into());
        }
        let route = spec.route.checked(false)?;
        self.ingest_points(root, dataset, body, precision, route.as_ref(), true)
            .map(|counts| counts.points)
    }

    fn ingest_points(
        &self,
        root: &Path,
        id: &str,
        body: &[u8],
        precision: i64,
        route: Option<&Route>,
        importing: bool,
    ) -> Result<WriteCounts> {
        let d = {
            let mut catalog = self.catalog.datasets.lock().unwrap();
            if let Some(d) = catalog.get(id) {
                d.clone()
            } else {
                let d = Arc::new(Dataset::open(
                    root.join(".datasets").join(format!("dataset-{id}")),
                    false,
                    self.policy(id),
                )?);
                catalog.insert(id.into(), d.clone());
                d
            }
        };
        self.wake();
        let (mut rows, retry, mut counts) = batch(&d, body, precision, route)?;
        let retry = retry && !importing;
        let mut recent = None;
        let mut pending = std::collections::HashSet::new();
        if let Some(route) = route.filter(|_| !importing) {
            let mut cache = d.points.lock().unwrap();
            cache.warm(&d, route)?;
            let mut scratch = Vec::new();
            for (name, data) in &mut rows {
                d.validate(name, data)?;
                let before = data.len();
                data.retain(|row| {
                    let key = fingerprint(name, row, &mut scratch);
                    !cache.seen.contains(&key) && pending.insert(key)
                });
                if route.tables.contains_key(name) {
                    counts.duplicates += before - data.len();
                }
            }
            rows.retain(|_, data| !data.is_empty());
            recent = Some(cache);
        }
        if !rows.is_empty() {
            let duplicate = if d.effective.durable_writes {
                d.durable_batch(rows, retry, None)
                    .map(|v| v["duplicate"] == true)
            } else {
                d.buffered_influx(rows, retry)
            };
            d.record_rejection(&duplicate);
            let duplicate = duplicate?;
            if duplicate {
                counts.duplicates = counts.points;
            }
            if let Some(mut cache) = recent {
                for key in pending {
                    cache.record(key)
                }
            }
            self.wake();
        }
        Ok(counts)
    }
}
