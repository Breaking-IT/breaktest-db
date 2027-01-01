//! Resolve writer credentials and mappings once, before accepting any points.
use super::*;

pub(in crate::engine::datasets) type Writers = BTreeMap<String, Writer>;

pub(in crate::engine::datasets) struct Writer {
    pub(in crate::engine::datasets) dataset: String,
    pub(in crate::engine::datasets) token: String,
    pub(in crate::engine::datasets) route: Option<Route>,
    pub(in crate::engine::datasets) stats: Arc<Stats>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JsonRoute {
    #[serde(default, deserialize_with = "explicit_destination")]
    pub(super) dataset: Option<String>,
    token: Option<String>,
    token_env: Option<String>,
    #[serde(flatten)]
    pub(super) route: Route,
}

// Explicit null is a configuration error, never a request to use a fallback.
fn explicit_destination<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

fn token(key: Option<String>) -> Result<String> {
    let name = key.ok_or("missing token_env")?;
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err("invalid token_env".into());
    }
    std::env::var(name)
        .ok()
        .filter(|value| value.len() >= 32 && value.trim() == value)
        .ok_or_else(|| "missing or short write token".into())
}

impl Route {
    // Static TOML mappings can be compiled during startup when a profile
    // already exists. New datasets and hot-reloaded JSON compile on use.
    pub(in crate::engine::datasets) fn validate_schema(&self, profile: &Profile) -> Result<()> {
        let plans = profile.compile()?;
        for name in self.tables.keys() {
            let plan = plans.get(name).ok_or("unknown route table")?;
            Mapper::new(plan, name, Some(self))?;
        }
        Ok(())
    }

    pub(super) fn checked(self, allow_plain: bool) -> Result<Option<Self>> {
        if self.capture_measurement && (self.measurement_column.is_none() || self.tables.len() != 1)
        {
            return Err("capture_measurement requires a single dynamic table".into());
        }
        if self
            .default_table
            .as_ref()
            .is_some_and(|table| !valid(table) || !self.tables.contains_key(table))
            || self.measurement_column.as_ref().is_some_and(|column| {
                self.default_table.is_none() || !valid(column) || column == "time"
            })
        {
            return Err("invalid default table or measurement column".into());
        }
        if self.tables.is_empty()
            && allow_plain
            && !self.ignore_unknown_measurements
            && self.ignore_measurements.is_empty()
            && self.allow.is_empty()
            && self.projections.is_empty()
            && self.normalize_keys == NormalizeKeys::default()
            && self.collision == Collision::default()
        {
            // Existing TOML routes allow the complete schema and retry ordered batches.
            return Ok(None);
        }
        if self.tables.is_empty()
            || self.ignore_measurements.iter().any(String::is_empty)
            || self.tables.keys().any(|table| !valid(table))
            || self
                .allow
                .iter()
                .any(|(key, values)| !valid(key) || values.is_empty())
        {
            return Err("invalid influx table policy".into());
        }
        for projection in &self.projections {
            if !self.tables.contains_key(&projection.source)
                || !valid(&projection.target)
                || self.tables.contains_key(&projection.target)
                || projection.fields.is_empty()
                || projection
                    .fields
                    .iter()
                    .chain(projection.matches.keys())
                    .any(|field| !valid(field))
            {
                return Err("invalid influx projection".into());
            }
        }
        Ok(Some(self))
    }
}

impl Writer {
    pub(in crate::engine::datasets) fn configured(
        dataset: String,
        key: Option<String>,
        route: Route,
    ) -> Result<Self> {
        Ok(Self {
            token: token(key).map_err(|e| format!("{e} for {dataset}"))?,
            dataset,
            route: route.checked(true)?,
            stats: Default::default(),
        })
    }
}

// A duplicate JSON bucket would silently replace the first writer's credentials.
#[derive(Deserialize)]
struct FileRoutes(#[serde(deserialize_with = "unique_buckets")] BTreeMap<String, JsonRoute>);

fn unique_buckets<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, JsonRoute>, D::Error> {
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = BTreeMap<String, JsonRoute>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("distinct influx buckets")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut buckets = BTreeMap::new();
            while let Some((bucket, route)) = map.next_entry()? {
                if buckets.insert(bucket, route).is_some() {
                    return Err(serde::de::Error::custom("duplicate bucket"));
                }
            }
            Ok(buckets)
        }
    }
    d.deserialize_map(Visitor)
}

pub(super) fn resolve(bytes: &[u8], old: Option<&Writers>) -> Result<Writers> {
    let FileRoutes(raw) = serde_json::from_slice(bytes).map_err(|_| "invalid route JSON")?;
    let fallback = std::env::var("BREAKTEST_DB_INFLUX_BUCKET").ok();
    let mut writers = Writers::new();
    for (name, spec) in raw {
        let dataset = spec
            .dataset
            .or_else(|| fallback.clone())
            .ok_or("missing dataset")?;
        if !valid(&name) || !valid(&dataset) {
            return Err("invalid bucket or dataset".into());
        }
        let token = match (spec.token, spec.token_env) {
            (Some(value), None) if value.len() >= 32 && value.trim() == value => value,
            (None, key) => token(key)?,
            _ => return Err("invalid route token".into()),
        };
        let stats = old
            .and_then(|m| m.get(&name))
            .filter(|writer| writer.dataset == dataset)
            .map(|writer| writer.stats.clone())
            .unwrap_or_default();
        writers.insert(
            name,
            Writer {
                dataset,
                token,
                stats,
                route: spec.route.checked(false)?,
            },
        );
    }
    Ok(writers)
}

#[derive(Default)]
pub(in crate::engine::datasets) struct Stats(Mutex<Counters>);

#[derive(Default, Serialize)]
struct Counters {
    accepted_requests: u64,
    rejected_requests: u64,
    accepted_points: u64,
    rejected_points: u64,
    duplicate_points: u64,
    dropped_keys: u64,
    ignored_points: u64,
    unknown_measurements: u64,
    unknown_keys: u64,
    mapping_collisions: u64,
    last_write_us: Option<i64>,
    #[serde(skip)]
    first: Option<Instant>,
}

impl Stats {
    pub(super) fn record(&self, body: &[u8], result: &Result<WriteCounts>) {
        // Count input lines only on rejection. No raw LP values, keys, or credentials
        // are retained, and the set of counters is bounded by the configuration.
        let rejected = if result.is_err() {
            body.split(|&v| v == b'\n')
                .map(<[u8]>::trim_ascii)
                .filter(|line| !line.is_empty() && line[0] != b'#')
                .count() as u64
        } else {
            0
        };
        let mut c = self.0.lock().unwrap();
        c.first.get_or_insert_with(Instant::now);
        match result {
            Ok(counts) => {
                c.accepted_requests += 1;
                c.accepted_points += (counts.points - counts.duplicates) as u64;
                c.duplicate_points += counts.duplicates as u64;
                c.dropped_keys += counts.dropped_keys as u64;
                c.ignored_points += counts.ignored_points as u64;
                c.last_write_us = Some(derived::now_us());
            }
            Err(error) => {
                c.rejected_requests += 1;
                c.rejected_points += rejected;
                match error.as_str() {
                    "400 unknown measurement" | "403 measurement not allowed" => {
                        c.unknown_measurements += 1
                    }
                    "400 reserved or duplicate key" => c.mapping_collisions += 1,
                    "400 unknown or duplicate key" => c.unknown_keys += 1,
                    _ => {}
                }
            }
        }
    }

    pub(super) fn snapshot(&self, dataset: &str) -> Value {
        let c = self.0.lock().unwrap();
        let mut status = json!(&*c);
        status["dataset"] = json!(dataset);
        let seconds = c
            .first
            .map_or(1., |time| time.elapsed().as_secs_f64().max(1.));
        status["points_per_second"] = json!(c.accepted_points as f64 / seconds);
        status
    }
}
