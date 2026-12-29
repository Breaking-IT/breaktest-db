//! Standalone runtime policy. Never serialize this into a profile or catalog.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    server: Server,
    readers: Option<Vec<Reader>>,
    #[serde(default)]
    storage: Overrides,
    #[serde(default)]
    databases: BTreeMap<String, Database>,
    #[serde(default)]
    ingestion: Ingestion<Endpoint>,
}

#[derive(Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Server {
    pub data_dir: PathBuf,
    pub listen: String,
    pub max_connections: Option<usize>,
    #[serde(default, deserialize_with = "memory_limit")]
    pub memory_limit: Option<u64>,
    pub shutdown_timeout_seconds: Option<u64>,
}

fn memory_limit<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<u64>, D::Error> {
    Quantity::deserialize(d)?
        .parse(
            &[("B", 1), ("KiB", 1024), ("MiB", 1 << 20), ("GiB", 1 << 30)],
            1 << 20,
            u64::MAX,
            "memory_limit",
        )
        .map(Some)
        .map_err(serde::de::Error::custom)
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ingestion<T> {
    influxdb: Option<T>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    #[serde(default)]
    allow_query_password: bool,
    enabled: bool,
    max_request_size: Option<Quantity>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Writer {
    enabled: bool,
    bucket: Option<String>,
    token_env: Option<String>,
    #[serde(flatten)]
    route: influx::Route,
}

// Flatten only into a strict map of policy keys. Unknown settings must fail
// before the listener starts, including for databases that do not exist yet.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Database {
    #[serde(default)]
    ingestion: Ingestion<Writer>,
    #[serde(flatten)]
    storage: Overrides,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Durability {
    Buffered,
    Sync,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Quantity {
    Number(u64),
    Text(String),
}

impl Quantity {
    fn parse(&self, units: &[(&str, u64)], min: u64, max: u64, key: &str) -> Result<u64> {
        let value = match self {
            Self::Number(n) => Some(*n),
            Self::Text(s) => units.iter().find_map(|(unit, mul)| {
                let digits = s.strip_suffix(unit)?;
                if !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                digits.parse::<u64>().ok()?.checked_mul(*mul)
            }),
        };
        value
            .filter(|v| (min..=max).contains(v))
            .ok_or_else(|| format!("invalid {key} (expected {min}..={max} in base units)"))
    }
    fn bytes(&self, key: &str, min: u64, max: u64) -> Result<usize> {
        self.parse(
            &[("B", 1), ("KiB", 1024), ("MiB", 1 << 20), ("GiB", 1 << 30)],
            min,
            max,
            key,
        )
        .map(|v| v as usize)
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Overrides {
    auto_compact_after: Option<u64>,
    durability: Option<Durability>,
    #[serde(alias = "flush_ms")]
    flush_interval: Option<Quantity>,
    flush_bytes: Option<Quantity>,
    flush_rows: Option<usize>,
}

impl Overrides {
    fn resolve(self, mut base: Policy) -> Result<Policy> {
        if let Some(limit) = self.auto_compact_after {
            base.compact_after = limit;
        }
        if let Some(mode) = self.durability {
            base.durable = Some(matches!(mode, Durability::Sync));
        }
        if let Some(q) = self.flush_interval {
            base.ms = Some(q.parse(
                &[
                    ("ms", 1),
                    ("s", 1000),
                    ("m", 60000),
                    ("h", 3600000),
                    ("d", 86400000),
                ],
                100,
                604800000,
                "flush_interval",
            )?);
        }
        if let Some(q) = self.flush_bytes {
            base.bytes = Some(q.bytes("flush_bytes", 1024, 64 << 20)?);
        }
        if let Some(n) = self.flush_rows {
            if !(1..=1_000_000).contains(&n) {
                return Err("invalid flush_rows".into());
            }
            base.rows = Some(n);
        }
        Ok(base)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reader {
    token_env: String,
    datasets: Vec<String>,
}

type ReadGrants = BTreeMap<[u8; 32], BTreeSet<String>>;

fn read_grants(readers: Vec<Reader>) -> Result<ReadGrants> {
    use sha2::{Digest, Sha256};
    let mut grants = BTreeMap::new();
    for reader in readers {
        let key = reader.token_env;
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err("invalid reader token_env".into());
        }
        let secret = std::env::var(&key)
            .ok()
            .filter(|s| s.len() >= 32 && s.trim() == s)
            .ok_or_else(|| format!("missing or short reader token in {key}"))?;
        if std::env::var("BREAKTEST_DB_ADMIN_TOKEN").as_ref() == Ok(&secret) {
            return Err("reader token must differ from administrator token".into());
        }
        let mut ids = BTreeSet::new();
        if reader.datasets.is_empty()
            || reader
                .datasets
                .into_iter()
                .any(|id| !valid(&id) || !ids.insert(id))
        {
            return Err("readers require distinct valid dataset names".into());
        }
        if grants.insert(Sha256::digest(secret).into(), ids).is_some() {
            return Err("duplicate reader token, list its datasets together".into());
        }
    }
    Ok(grants)
}

type Reload = fn(&std::sync::RwLock<Store>) -> Result<Value>;

pub(super) struct Runtime {
    // Set only with a configuration file. The shared dispatcher calls through
    // this pointer, so embedded programs do not link the parser.
    reload: Reload,
    pub(super) compaction_enabled: bool,
    readers: Option<ReadGrants>,
    pub(super) defaults: Policy,
    pub(super) policies: BTreeMap<String, Policy>,
    pub(super) writers: Option<influx::Writers>,
    pub(super) limit: usize,
    pub(super) connections: Option<usize>,
    path: Arc<str>,
    server: Server,
    query_password: bool,
}

impl Store {
    pub(crate) fn configured(path: &str) -> Result<(Server, Self)> {
        let text = fs::read_to_string(path).map_err(|e| format!("cannot read config: {e}"))?;
        let file: FileConfig =
            toml::from_str(&text).map_err(|e| format!("invalid configuration: {}", e.message()))?;
        let server = file.server;
        if server.data_dir.as_os_str().is_empty()
            || std::net::ToSocketAddrs::to_socket_addrs(&server.listen).is_err()
            || server.max_connections.is_some_and(|n| n < 37)
            || server
                .shutdown_timeout_seconds
                .is_some_and(|n| !(1..=300).contains(&n))
        {
            return Err("invalid server settings".into());
        }
        let defaults = file.storage.resolve(Policy::default())?;
        let mut policies = BTreeMap::new();
        let endpoint = file.ingestion.influxdb;
        let mut writers = endpoint.as_ref().map(|_| BTreeMap::new());
        let enabled = endpoint.as_ref().is_some_and(|e| e.enabled);
        let query_password = enabled && endpoint.as_ref().is_some_and(|e| e.allow_query_password);
        let limit = endpoint
            .and_then(|e| e.max_request_size)
            .map(|q| {
                q.bytes(
                    "max_request_size",
                    1,
                    crate::engine::MAX_REQUEST_BYTES as u64,
                )
            })
            .transpose()?
            .unwrap_or(crate::engine::MAX_REQUEST_BYTES);
        for (id, db) in file.databases {
            if !valid(&id) {
                return Err(format!("invalid database id {id}"));
            }
            let policy = db
                .storage
                .resolve(defaults)
                .map_err(|e| format!("{id}: {e}"))?;
            policies.insert(id.clone(), policy);
            if let Some(writer) = db.ingestion.influxdb {
                let targets = writers.as_mut().ok_or("missing [ingestion.influxdb]")?;
                if !writer.enabled || !enabled {
                    continue;
                }
                let bucket = writer.bucket.unwrap_or_else(|| id.clone());
                let resolved = influx::Writer::configured(id, writer.token_env, writer.route)?;
                if !valid(&bucket) {
                    return Err("invalid bucket".into());
                }
                if targets.insert(bucket, resolved).is_some() {
                    return Err("duplicate influx bucket".into());
                }
            }
        }
        let readers = file.readers.map(read_grants).transpose()?;
        let runtime = Runtime {
            reload: reload_file,
            compaction_enabled: defaults.compact_after > 0
                || policies.values().any(|policy| policy.compact_after > 0),
            readers,
            defaults,
            policies,
            writers,
            limit,
            connections: server.max_connections,
            path: path.into(),
            server: server.clone(),
            query_password,
        };
        let mut store = Self::default();
        store.runtime = Some(runtime);
        if let Some(writers) = store.runtime.as_ref().and_then(|r| r.writers.as_ref()) {
            store.check_writer_tokens(writers)?;
        } else if std::env::var_os("BREAKTEST_DB_INFLUX_ROUTES").is_none()
            && std::env::var_os("BREAKTEST_DB_INFLUX_BUCKET").is_some()
            && let Ok(secret) = std::env::var("BREAKTEST_DB_INFLUX_TOKEN")
        {
            store.check_writer_token(&secret)?;
        }
        let mapped: BTreeMap<_, _> = store
            .runtime
            .as_ref()
            .and_then(|r| r.writers.as_ref())
            .into_iter()
            .flat_map(|writers| writers.values())
            .filter_map(|writer| {
                writer
                    .route
                    .as_ref()
                    .map(|route| (writer.dataset.as_str(), route))
            })
            .collect();
        let parent = server.data_dir.join(".datasets");
        if parent.try_exists().map_err(storage)? {
            for entry in fs::read_dir(parent).map_err(storage)? {
                let entry = entry.map_err(storage)?;
                let name = entry.file_name();
                let Some(id) = name
                    .to_str()
                    .and_then(|n| n.strip_prefix("dataset-"))
                    .filter(|id| valid(id))
                else {
                    continue;
                };
                let bytes = fs::read(entry.path().join("profile.json")).map_err(storage)?;
                let mut profile: Profile = serde_json::from_slice(&bytes).map_err(storage)?;
                if let Some(route) = mapped.get(id) {
                    Index::load_schema(&entry.path(), &mut profile)?;
                    route
                        .validate_schema(&profile)
                        .map_err(|e| format!("{id}: {e}"))?;
                }
                store
                    .policy(id)
                    .apply(&profile.settings)
                    .map_err(|e| format!("{id}: {e}"))?;
            }
        }
        Ok((server, store))
    }
    /// None selects legacy environment grants. An explicitly empty list denies all readers.
    pub(crate) fn reader_granted(&self, id: &str, digest: &[u8; 32]) -> Option<bool> {
        let readers = self.runtime.as_ref()?.readers.as_ref()?;
        Some(readers.get(digest).is_some_and(|ids| ids.contains(id)))
    }

    pub(super) fn check_writer_tokens(&self, writers: &influx::Writers) -> Result<()> {
        for writer in writers.values() {
            self.check_writer_token(&writer.token)?;
        }
        Ok(())
    }

    pub(super) fn check_writer_token(&self, secret: &str) -> Result<()> {
        use sha2::{Digest, Sha256};
        let reader = if let Some(grants) = self.runtime.as_ref().and_then(|r| r.readers.as_ref()) {
            let digest: [u8; 32] = Sha256::digest(secret).into();
            grants.contains_key(&digest)
        } else {
            std::env::var("BREAKTEST_DB_DATASET_READ_TOKEN").as_deref() == Ok(secret)
        };
        if reader || std::env::var("BREAKTEST_DB_ADMIN_TOKEN").as_deref() == Ok(secret) {
            return Err("write token must differ from administrator and reader tokens".into());
        }
        Ok(())
    }

    pub(crate) fn influx_enabled(&self) -> bool {
        if let Some(writers) = self.runtime.as_ref().and_then(|r| r.writers.as_ref()) {
            return !writers.is_empty();
        }
        std::env::var_os("BREAKTEST_DB_INFLUX_ROUTES").is_some()
            || (std::env::var_os("BREAKTEST_DB_INFLUX_BUCKET").is_some()
                && std::env::var_os("BREAKTEST_DB_INFLUX_TOKEN").is_some())
    }

    pub(crate) fn max_connections(&self) -> Option<usize> {
        self.runtime.as_ref()?.connections
    }
}

fn reload_file(store: &std::sync::RwLock<Store>) -> Result<Value> {
    let path = store.read().unwrap().config_path()?;
    let (_, candidate) = Store::configured(&path).map_err(|_| "400 invalid configuration")?;
    // Never queue an exclusive waiter behind a backpressured append.
    // Leave the read path open while looking for a quiet moment.
    for _ in 0..100 {
        if let Ok(mut active) = store.try_write() {
            if !Arc::ptr_eq(&path, &active.config_path()?) {
                return Err("409 configuration changed during reload".into());
            }
            return active.reload(candidate);
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Err("409 server busy, retry reload".into())
}

// New schema-only requests may omit thresholds supplied by TOML. Use fixed
// legacy fallback values in the on-disk profile so old readers can open it.
// Never copy the operator's current policy into the catalog fingerprint.
pub(super) fn create_profile(bytes: &[u8], policy: Policy) -> Result<Profile> {
    let mut body: Value = serde_json::from_slice(bytes).map_err(|_| "400 dataset profile")?;
    let fields = body.as_object_mut().ok_or("400 dataset profile")?;
    let settings = fields
        .entry("settings")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or("400 dataset settings")?;
    if policy.ms.is_some() && !settings.contains_key("seal_interval_ms") {
        settings.entry("flush_ms").or_insert(json!(60_000));
    }
    if policy.bytes.is_some() && !settings.contains_key("max_buffer_bytes") {
        settings.entry("flush_bytes").or_insert(json!(8 << 20));
    }
    if policy.rows.is_some() {
        settings.entry("flush_rows").or_insert(json!(50_000));
    }
    serde_json::from_value(body).map_err(|_| "400 dataset profile".into())
}

impl Store {
    fn config_path(&self) -> Result<Arc<str>> {
        let runtime = self.runtime.as_ref().ok_or("409 no configuration")?;
        Ok(runtime.path.clone())
    }

    pub(crate) fn reloader(&self) -> Result<Reload> {
        self.runtime
            .as_ref()
            .map(|r| r.reload)
            .ok_or_else(|| "409 server started without --config".into())
    }

    pub(crate) fn query_password(&self) -> bool {
        self.runtime.as_ref().map_or_else(
            || std::env::var("BREAKTEST_DB_INFLUX_QUERY_PASSWORD").as_deref() == Ok("1"),
            |r| r.query_password,
        )
    }

    // The database holds its exclusive request guard. Keep the existing worker,
    // locks and buffers. Flush only owners whose storage policy is changing.
    fn reload(&mut self, mut candidate: Self) -> Result<Value> {
        let current = self.runtime.as_ref().ok_or("409 no configuration")?;
        let incoming = candidate.runtime.as_ref().ok_or("409 no candidate")?;
        if current.server != incoming.server {
            return Err("409 server settings require restart".into());
        }
        if incoming.writers.is_none()
            && let Some(path) = std::env::var_os("BREAKTEST_DB_INFLUX_ROUTES")
        {
            *candidate.routes.get_mut().unwrap() = self.routes.get_mut().unwrap().clone();
            let routes = candidate
                .load_routes(Path::new(&path))
                .map_err(|_| "400 invalid routes")?;
            candidate
                .check_writer_tokens(&routes)
                .map_err(|_| "400 conflicting route credentials")?;
        }
        let _scan = self
            .catalog
            .maintenance
            .try_lock()
            .map_err(|_| "409 maintenance busy")?;
        let mut catalog = self.catalog.datasets.lock().unwrap();
        if let Some(writers) = &incoming.writers {
            for writer in writers.values() {
                if let Some(db) = catalog.get(&writer.dataset)
                    && let Some(route) = &writer.route
                {
                    route
                        .validate_schema(&db.profile)
                        .map_err(|_| "400 incompatible route")?;
                }
            }
        }
        let mut changes = vec![];
        for (id, db) in catalog.iter() {
            let policy = candidate.policy(id).apply(&db.profile.settings)?;
            if db.effective != policy {
                if Arc::strong_count(db) != 1 || Arc::weak_count(db) != 0 {
                    return Err("409 dataset busy".into());
                }
                changes.push((id.clone(), policy));
            }
        }
        for (id, _) in &changes {
            catalog[id].persist(false)?;
        }
        let mut next = candidate.runtime.take().unwrap();
        if let (Some(old), Some(new)) = (&current.writers, &mut next.writers) {
            for (bucket, writer) in new {
                if let Some(previous) = old.get(bucket).filter(|v| v.dataset == writer.dataset) {
                    writer.stats = previous.stats.clone();
                }
            }
        }
        for (id, policy) in changes {
            let db = Arc::get_mut(catalog.get_mut(&id).unwrap()).unwrap();
            db.direct_commit = policy.durable_writes
                && db.profile.lifecycle == "continuous"
                && wal::direct_enabled();
            db.effective = policy;
        }
        self.runtime = Some(next);
        *self.routes.get_mut().unwrap() = candidate.routes.get_mut().unwrap().take();
        Ok(json!({"reloaded":true}))
    }
}
