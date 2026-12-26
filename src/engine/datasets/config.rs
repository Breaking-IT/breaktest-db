//! Standalone runtime policy. Never serialize this into a profile or catalog.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    server: Server,
    #[serde(default)]
    storage: Overrides,
    #[serde(default)]
    databases: BTreeMap<String, Database>,
    #[serde(default)]
    ingestion: Ingestion<Endpoint>,
}

#[derive(Deserialize)]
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
    enabled: bool,
    max_request_size: Option<Quantity>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Writer {
    enabled: bool,
    bucket: Option<String>,
    token_env: Option<String>,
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
    durability: Option<Durability>,
    #[serde(alias = "flush_ms")]
    flush_interval: Option<Quantity>,
    flush_bytes: Option<Quantity>,
    flush_rows: Option<usize>,
}

impl Overrides {
    fn resolve(self, mut base: Policy) -> Result<Policy> {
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

pub(super) struct Runtime {
    pub(super) defaults: Policy,
    pub(super) policies: BTreeMap<String, Policy>,
    pub(super) writers: Option<BTreeMap<String, (String, String)>>,
    pub(super) limit: usize,
    pub(super) connections: Option<usize>,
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
        let limit = endpoint
            .and_then(|e| e.max_request_size)
            .map(|q| q.bytes("max_request_size", 1, crate::engine::MAX_REQUEST_BYTES as u64))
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
                let key = writer.token_env.ok_or("missing token_env")?;
                if !valid(&bucket)
                    || key.is_empty()
                    || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    return Err("invalid bucket or token_env".into());
                }
                let token = std::env::var(key)
                    .ok()
                    .filter(|t| t.len() >= 32)
                    .ok_or_else(|| format!("missing or short write token for {id}"))?;
                if targets.insert(bucket, (id, token)).is_some() {
                    return Err("duplicate influx bucket".into());
                }
            }
        }
        let runtime = Runtime {
            defaults,
            policies,
            writers,
            limit,
            connections: server.max_connections,
        };
        let mut store = Self::default();
        store.runtime = Some(runtime);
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
                let profile: Profile = serde_json::from_slice(&bytes).map_err(storage)?;
                store
                    .policy(id)
                    .apply(&profile.settings)
                    .map_err(|e| format!("{id}: {e}"))?;
            }
        }
        Ok((server, store))
    }
    pub(crate) fn max_connections(&self) -> Option<usize> {
        self.runtime.as_ref()?.connections
    }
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
