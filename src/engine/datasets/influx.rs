//! Schema-bound Influx line protocol. Only an explicitly configured bucket
//! can receive writes. Unmapped keys require a JSON overflow column.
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Route {
    token: String,
    #[serde(default)]
    allow: BTreeMap<String, BTreeSet<String>>,
    tables: BTreeMap<String, Mapping>,
    #[serde(default)]
    projections: Vec<Projection>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    #[serde(default)]
    aliases: BTreeMap<String, String>,
    #[serde(default)]
    extra: Option<String>,
}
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
    initialized: bool,
}
fn fingerprint(name: &str, row: &Row) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(name);
    digest.update([0]);
    // digest 0.11 hashers no longer implement io::Write.
    struct Feed<'a>(&'a mut Sha256);
    impl std::io::Write for Feed<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> { self.0.update(bytes); Ok(bytes.len()) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    serde_json::to_writer(Feed(&mut digest), row).expect("serializable row");
    digest.finalize().into()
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
    fn warm(&mut self, db: &Dataset, routes: &BTreeMap<String, Route>) -> Result<()> {
        if self.initialized {
            return Ok(());
        }
        let now = derived::now_us();
        let names: BTreeSet<_> = routes
            .values()
            .flat_map(|r| {
                r.tables
                    .keys()
                    .chain(r.projections.iter().map(|p| &p.target))
            })
            .collect();
        for name in names {
            let unit = db.plans.get(name).ok_or("503 unknown route table")?.time.0;
            let tick = |us: i64| ((us as i128 * unit as i128) / 1_000_000) as i64;
            for row in db.range(name, tick(now - 120_000_000), tick(now + 1_000_000))? {
                self.record(fingerprint(name, &row));
            }
        }
        self.initialized = true;
        Ok(())
    }
}

fn batch(
    dataset: &Dataset,
    body: &[u8],
    precision: i64,
    route: Option<&Route>,
) -> Result<(Batch, bool)> {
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
        let mapping = route
            .map(|r| r.tables.get(name).ok_or("403 measurement not allowed"))
            .transpose()?;
        let overflow = mapping.and_then(|m| m.extra.as_deref());
        let extra = plan
            .columns
            .iter()
            .position(|(n, t)| n == overflow.unwrap_or("influx_extra") && t == "json");
        if overflow.is_some() && extra.is_none() {
            return Err("503 invalid overflow column".into());
        }
        let mut other = serde_json::Map::new();
        let mut put = |k: &str, mut v: Value| -> Result<()> {
            let field = mapping
                .and_then(|m| m.aliases.get(k))
                .map_or(k, String::as_str);
            if let Some(j) = plan.columns.iter().position(|(name, _)| name == field) {
                if j == 0 || Some(j) == extra || !row[j].is_null() {
                    return Err("400 reserved or duplicate key".into());
                }
                if mapping.is_some() && plan.columns[j].1 == "decimal" && v.is_number() {
                    v = Value::String(v.to_string());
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
            && (!other.is_empty() || overflow.is_some())
        {
            row[j] = Value::Object(other);
        }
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
            for p in r.projections.iter().filter(|p| p.source == name) {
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

type Routes = BTreeMap<String, Route>;

pub(super) struct RouteCache {
    bytes: Vec<u8>,
    routes: Arc<Routes>,
}

impl Store {
    pub(crate) fn write_limit(&self) -> usize {
        self.runtime.as_ref().map_or(LIMIT, |r| r.limit)
    }

    fn load_routes(&self, path: &Path) -> Result<Arc<Routes>> {
        // Check the actual contents on every request. Revocations can have
        // the same file length and modification time as the previous rules.
        let bytes = fs::read(path).map_err(|_| "503 route file unavailable")?;
        let mut cache = self.routes.lock().unwrap();
        if let Some(entry) = cache.as_ref()
            && entry.bytes == bytes
        {
            return Ok(entry.routes.clone());
        }
        let routes: Arc<Routes> =
            Arc::new(serde_json::from_slice(&bytes).map_err(|_| "503 invalid route file")?);
        *cache = Some(RouteCache {
            bytes,
            routes: routes.clone(),
        });
        Ok(routes)
    }

    pub(crate) fn influx_write(
        &self,
        root: &Path,
        path: &str,
        encoding: &str,
        body: &[u8],
        authorize: impl Fn(Option<&str>) -> bool,
    ) -> Result<()> {
        let (id, precision) = options(path)?;
        let limit = self.write_limit();
        if body.len() > limit {
            return Err("413 write budget".into());
        }
        let mut routes = None;
        let mut route = None;
        let destination;
        let id = if let Some(writers) = self.runtime.as_ref().and_then(|r| r.writers.as_ref()) {
            let (target, token) = writers.get(id).ok_or("403 bucket not allowed")?;
            if !authorize(Some(token)) {
                return Err("403 write token required".into());
            }
            target.as_str()
        } else {
            destination = std::env::var("BREAKTEST_DB_INFLUX_BUCKET")
                .map_err(|_| "404 write endpoint disabled")?;
            if !valid(&destination) {
                return Err("503 invalid destination".into());
            }
            if let Some(path) = std::env::var_os("BREAKTEST_DB_INFLUX_ROUTES") {
                routes = Some(self.load_routes(Path::new(&path))?);
                let r = routes
                    .as_ref()
                    .unwrap()
                    .get(id)
                    .ok_or("403 bucket not allowed")?;
                if !authorize(Some(&r.token)) {
                    return Err("403 write token required".into());
                }
                route = Some(r);
            } else {
                if !authorize(None) {
                    return Err("403 write token required".into());
                }
                if id != destination {
                    return Err("403 bucket not allowed".into());
                }
            }
            destination.as_str()
        };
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
        let (mut rows, retry) = batch(&d, body, precision, route)?;
        let mut recent = None;
        let mut pending = std::collections::HashSet::new();
        if let Some(routes) = &routes {
            let mut cache = d.points.lock().unwrap();
            cache.warm(&d, routes)?;
            for (name, data) in &mut rows {
                d.validate(name, data)?;
                data.retain(|row| {
                    let key = fingerprint(name, row);
                    !cache.seen.contains(&key) && pending.insert(key)
                });
            }
            rows.retain(|_, data| !data.is_empty());
            recent = Some(cache);
        }
        if !rows.is_empty() {
            if d.effective.durable_writes {
                d.durable_batch(rows, retry, None)?;
            } else {
                d.buffered_influx(rows, retry)?;
            }
            if let Some(mut cache) = recent {
                for key in pending {
                    cache.record(key)
                }
            }
            self.wake();
        }
        Ok(())
    }
}
