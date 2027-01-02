//! Application-defined datasets. Independent of native run locks, timers and retention.
//! Publication is atomic across all tables and levels of a flush.
mod aggregate;
mod analytics;
pub(super) mod bucket_runs;
mod gaps;
pub(super) mod latest_skip;
mod numeric;
mod predicate;
mod projected;
mod raw_selection;
pub(super) mod scan_stats;
#[cfg(feature = "sql")]
mod sql;
pub(super) mod text_skip;
mod transform;
#[cfg(feature = "pgwire")]
pub(crate) use sql::postgres;
#[cfg(feature = "studio")]
pub(crate) use sql::studio_projection;
#[cfg(feature = "run-sql")]
pub(crate) use sql::{RunInput, run_sql};

mod buffer;
#[cfg(feature = "server")]
mod config;
mod container;
#[cfg(feature = "server")]
pub(crate) use container::bulk_import;
mod dense;
#[cfg(feature = "server")]
mod derived;
mod filters;
mod group_commit;
#[cfg(feature = "server")]
pub(super) mod influx;
#[cfg(feature = "influx-query")]
pub(super) mod influx_read;
mod maintenance;
#[cfg(feature = "server")]
mod metrics;
mod raw;
mod repair;
mod rollup;
mod tags;
mod time;
mod wal;
use container::Index;
pub(super) mod types;
use super::monitor_segments as segments;
use crate::platform::{publish, sync_directory};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, mpsc},
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, String>;
type Row = Vec<Value>;
type Batch = BTreeMap<String, Vec<Row>>;
type Tables = BTreeMap<String, Vec<(String, String, bool)>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u32,
    lifecycle: String,
    tables: Tables,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    tags: BTreeMap<String, Vec<String>>,
    settings: Settings,
    #[serde(default)]
    rollups: BTreeMap<String, Rollup>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    aggregate_rollups: BTreeMap<String, rollup::Spec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    grouped_rollups: BTreeMap<String, rollup::GroupedSpec>,
    // Reproduce the original field order for historical catalog fingerprints.
    // Discard the stamp immediately after verifying the catalog.
    #[serde(
        default,
        rename = "breaktest_db_version",
        skip_serializing_if = "Option::is_none"
    )]
    legacy_stamp: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_version",
        skip_serializing_if = "Option::is_none"
    )]
    storage_format_version: Option<u32>,
}

// Only a missing field denotes a legacy layout. Explicit null is invalid.
fn present_version<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<u32>, D::Error> {
    u32::deserialize(d).map(Some)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(alias = "seal_interval_ms")]
    flush_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    partition: Option<String>,
    #[serde(default = "default_limit")]
    max_file_bytes: u64,
    #[serde(default = "default_rows")]
    max_block_rows: usize,
    flush_rows: usize,
    #[serde(alias = "max_buffer_bytes")]
    flush_bytes: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    align_rollups: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    durable_writes: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rollup {
    dimension: String,
    field: String,
    #[serde(default)]
    intervals_us: Vec<i64>,
    #[serde(default)]
    intervals: Vec<i64>,
}

fn default_limit() -> u64 {
    1 << 30
}
fn default_rows() -> usize {
    8192
}
struct Plan {
    time: time::Time,
    columns: segments::Schema,
    required: Vec<bool>,
    rollup: Option<(usize, usize, Vec<i64>)>,
    summaries: Option<rollup::Levels>,
    grouped: Option<rollup::GroupedLevels>,
}

fn columnar(q: &Value) -> Result<bool> {
    match q.get("format") {
        None => Ok(false),
        Some(Value::String(s)) if s == "rows" => Ok(false),
        Some(Value::String(s)) if s == "columnar" => Ok(true),
        _ => Err("400 invalid dataset response format".into()),
    }
}

fn query_result(columns: Value, rows: Vec<Row>, transpose: bool) -> Value {
    let mut result = json!({"columns":columns});
    if transpose {
        let mut data = vec![Vec::new(); columns.as_array().unwrap().len()];
        for row in rows {
            for (col, v) in data.iter_mut().zip(row) {
                col.push(v);
            }
        }
        result["data"] = Value::Array(data.into_iter().map(Value::Array).collect());
    } else {
        result["rows"] = Value::Array(rows.into_iter().map(Value::Array).collect());
    }
    result
}

pub(super) fn valid(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

impl Profile {
    fn layout(&self) -> u32 {
        if !self.grouped_rollups.is_empty() {
            4
        } else if !self.aggregate_rollups.is_empty() {
            3
        } else if self.settings.partition.is_some() {
            2
        } else {
            1
        }
    }

    fn stamp(&mut self) {
        self.storage_format_version = Some(self.layout());
    }

    fn compile(&self) -> Result<BTreeMap<String, Plan>> {
        let s = &self.settings;
        if self.version != 1
            || !matches!(self.lifecycle.as_str(), "bounded" | "continuous")
            || !(100..=604_800_000).contains(&s.flush_ms)
            || !matches!(s.partition.as_deref(), None | Some("year" | "month"))
            || (s.partition.is_some() && self.lifecycle != "continuous")
            || !(1..=8192).contains(&s.max_block_rows)
            || !(65536..=1 << 40).contains(&s.max_file_bytes)
            || !(1..=1_000_000).contains(&s.flush_rows)
            || !(1024..=64 << 20).contains(&s.flush_bytes)
            || !(1..=64).contains(&self.tables.len())
            || (s.durable_writes && (s.partition.is_none() || s.align_rollups))
            || (s.align_rollups && self.layout() < 3)
            || (self.layout() >= 3 && s.partition.is_none())
            || self
                .aggregate_rollups
                .keys()
                .chain(self.grouped_rollups.keys())
                .chain(self.tags.keys())
                .any(|k| !self.tables.contains_key(k))
            || self.rollups.keys().any(|k| !self.tables.contains_key(k))
        {
            return Err("400 invalid dataset profile".into());
        }
        let mut plans = BTreeMap::new();
        for (name, fields) in &self.tables {
            if !valid(name) || !(2..=64).contains(&fields.len()) {
                return Err("400 invalid table".into());
            }
            let time = time::Time::parse(&fields[0].1)?;
            let mut seen = BTreeSet::new();
            let mut columns = vec![];
            let mut required = vec![];
            for (i, (field, ty, nullable)) in fields.iter().enumerate() {
                if !valid(field) || !seen.insert(field) {
                    return Err("400 invalid column".into());
                }
                let kind = match (i, ty.as_str()) {
                    (0, _) if !nullable && field == "time" => "timestamp with time zone",
                    (1.., "int16") => "smallint",
                    (1.., "float32") => "real",
                    (
                        1..,
                        "uint32" | "uint64" | "decimal" | "uuid" | "uuid_v7" | "binary" | "json",
                    ) => ty.as_str(),
                    (1.., "int32") => "integer",
                    (1.., "int64") => "bigint",
                    (1.., "float64") => "double precision",
                    (1.., "text") => "text",
                    (1.., "boolean") => "boolean",
                    _ => return Err("400 invalid type or time column".into()),
                };
                columns.push((field.clone(), kind.into()));
                required.push(!nullable);
            }
            if let Some(tags) = self.tags.get(name) {
                rollup::dimensions(tags, &columns)?;
            }
            let rollup = if let Some(spec) = self.rollups.get(name) {
                let dim = fields
                    .iter()
                    .position(|(n, t, null)| n == &spec.dimension && t == "text" && !null)
                    .ok_or("400 rollup dimension")?;
                let value = fields
                    .iter()
                    .position(|(n, t, _)| {
                        n == &spec.field
                            && matches!(
                                t.as_str(),
                                "int16"
                                    | "int32"
                                    | "int64"
                                    | "uint32"
                                    | "uint64"
                                    | "float32"
                                    | "float64"
                            )
                    })
                    .ok_or("400 rollup field")?;
                if !spec.intervals.is_empty() && !spec.intervals_us.is_empty() {
                    return Err("400 ambiguous intervals".into());
                }
                let levels = if spec.intervals.is_empty() {
                    spec.intervals_us
                        .iter()
                        .map(|&us| time.micros(us))
                        .collect::<Result<Vec<_>>>()?
                } else {
                    spec.intervals.clone()
                };
                if !(1..=8).contains(&levels.len())
                    || levels[0] <= 0
                    || levels.windows(2).any(|p| p[1] <= p[0] || p[1] % p[0] != 0)
                {
                    return Err("400 invalid rollup intervals".into());
                }
                Some((dim, value, levels))
            } else {
                None
            };
            plans.insert(
                name.clone(),
                Plan {
                    time,
                    grouped: self
                        .grouped_rollups
                        .get(name)
                        .map(|spec| spec.compile(&columns, time))
                        .transpose()?,
                    summaries: self
                        .aggregate_rollups
                        .get(name)
                        .map(|spec| spec.compile(&columns, time))
                        .transpose()?,
                    columns,
                    required,
                    rollup,
                },
            );
        }
        Ok(plans)
    }
}

fn storage(e: impl std::fmt::Display) -> String {
    format!("503 dataset: {e}")
}
fn write_json(path: &Path, v: &impl Serialize) -> Result<()> {
    let mut f = File::create_new(path).map_err(storage)?;
    serde_json::to_writer(&mut f, v).map_err(storage)?;
    f.sync_all().map_err(storage)
}

#[derive(Default)]
struct Buffer {
    checkpoint: Option<wal::Checkpoint>,
    rows: Batch,
    chunks: BTreeMap<String, Vec<Arc<buffer::Chunk>>>,
    count: usize,
    bytes: usize,
    since: Option<Instant>,
    charges: BTreeMap<String, Vec<(usize, usize, Instant)>>,
}

impl Buffer {
    // At a size-triggered publication prefer the widest grouped level,
    // otherwise the widest global level. A timer or explicit drain always
    // takes everything, including any previously retained suffix.
    fn freeze_aligned(&mut self, plans: &BTreeMap<String, Plan>) -> Self {
        let mut tail = Self::default();
        for (name, chunks) in &mut self.chunks {
            let plan = &plans[name];
            let Some(level) = plan
                .grouped
                .as_ref()
                .map(|g| &g.measures)
                .or(plan.summaries.as_ref())
            else {
                continue;
            };
            let suffix = buffer::take_tail(chunks, *level.widths.last().unwrap(), level.origin);
            if suffix.is_empty() {
                continue;
            }
            let mut remaining: usize = suffix.iter().map(|c| c.len()).sum();
            tail.count += remaining;
            let charges = self.charges.get_mut(name).unwrap();
            let mut start = charges.len();
            while remaining > 0 {
                start -= 1;
                let (n, bytes, at) = &mut charges[start];
                // Conservatively charge the entire crossing request until
                // its last row is persisted. Keep its original age too.
                *n = remaining.min(*n);
                remaining -= *n;
                tail.bytes += *bytes;
                tail.since = Some(tail.since.map_or(*at, |t| t.min(*at)));
            }
            tail.charges.insert(name.clone(), charges.split_off(start));
            tail.chunks.insert(name.clone(), suffix);
        }
        self.chunks.retain(|_, v| !v.is_empty());
        self.count -= tail.count;
        self.bytes -= tail.bytes;
        std::mem::replace(self, tail)
    }
}

#[derive(Default)]
struct State {
    rejected: u64,
    // Direct raw rows are already published. Bound how long their grouped
    // summaries can remain outstanding, even if the last producer goes idle.
    deferred_since: Option<Instant>,
    #[cfg(feature = "server")]
    compact_attempts: BTreeMap<u32, u64>,
    checkpoint_sync: bool,
    coalescer: group_commit::Coalescer,
    committing: bool,
    waiting_for_space: usize,
    #[cfg(test)]
    space_wait_for_test: Option<Duration>,
    preparing: usize,
    pipeline_remaining: usize,
    #[cfg(feature = "server")]
    influx_retries: std::collections::VecDeque<[u8; 32]>,
    active: Buffer,
    frozen: Option<Arc<Buffer>>,
    generations: Vec<PathBuf>,
    index: Option<Arc<Index>>,
    sealed: bool,
    sealing: bool,
    error: Option<String>,
}

impl State {
    fn deferred_due(&self, ms: u64) -> bool {
        self.deferred_since
            .is_some_and(|t| t.elapsed() >= Duration::from_millis(ms))
    }
}

struct Snapshot {
    paths: Vec<PathBuf>,
    frozen: Option<Arc<Buffer>>,
    active: Vec<Row>,
    index: Option<Arc<Index>>,
    chunks: Vec<Arc<buffer::Chunk>>,
}

fn raw_segment(path: &Path, table: &str) -> Result<Option<PathBuf>> {
    let raw = path.join(format!("rows-{table}"));
    if !raw.try_exists().map_err(storage)? {
        let names: Vec<String> =
            serde_json::from_slice(&fs::read(path.join("tables.json")).map_err(storage)?)
                .map_err(storage)?;
        if names.iter().any(|name| name == table) {
            return Err("503 missing dataset segment".into());
        }
        return Ok(None);
    }
    Ok(Some(raw))
}

// Keep the catalog fingerprint and the original embedded-client defaults
// stable even when the standalone writer uses different runtime settings.
#[derive(Clone, Copy, Default)]
struct Policy {
    compact_after: u64,
    ms: Option<u64>,
    rows: Option<usize>,
    bytes: Option<usize>,
    durable: Option<bool>,
}

#[derive(Serialize, PartialEq)]
struct Effective {
    #[serde(skip_serializing_if = "is_disabled")]
    auto_compact_after: u64,
    flush_ms: u64,
    flush_rows: usize,
    flush_bytes: usize,
    durable_writes: bool,
}

fn is_disabled(limit: &u64) -> bool {
    *limit == 0
}

impl Policy {
    fn apply(self, s: &Settings) -> Result<Effective> {
        let durable_writes = self.durable.unwrap_or(s.durable_writes);
        if durable_writes && (s.partition.is_none() || s.align_rollups) {
            return Err(
                "400 sync durability requires calendar storage without aligned rollups".into(),
            );
        }
        Ok(Effective {
            auto_compact_after: self.compact_after,
            flush_ms: self.ms.unwrap_or(s.flush_ms),
            flush_rows: self.rows.unwrap_or(s.flush_rows),
            flush_bytes: self.bytes.unwrap_or(s.flush_bytes),
            durable_writes,
        })
    }
}

// Release the advisory lock explicitly at final Dataset destruction. On Unix
// a concurrent fork can briefly inherit the open file description before exec;
// closing our descriptor alone then leaves a transient writer lock behind.
struct WriterLock(File);

impl Drop for WriterLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

#[cfg(all(test, unix))]
#[test]
fn writer_lock_releases_even_with_inherited_descriptor() {
    let path = std::env::temp_dir().join(format!("dataset-unlock-{}", std::process::id()));
    let f = File::options()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    f.try_lock().unwrap();
    let inherited = f.try_clone().unwrap();
    let guard = WriterLock(f);
    let successor = File::options().write(true).open(&path).unwrap();
    assert!(successor.try_lock().is_err());
    drop(guard);
    successor.try_lock().unwrap();
    drop(inherited);
    drop(successor);
    fs::remove_file(path).unwrap();
}

struct Dataset {
    wal_queue: wal::Queue,
    committed: std::sync::Condvar,
    space: std::sync::Condvar,
    prepared: std::sync::Condvar,
    direct_commit: bool,
    direct_delta: bool,
    direct_rollups: bool,
    direct_accumulate: bool,
    recovered_seq: u64,
    effective: Effective,
    root: PathBuf,
    profile: Profile,
    plans: BTreeMap<String, Plan>,
    state: Mutex<State>,
    #[cfg(feature = "server")]
    windows: Option<derived::Windows>,
    #[cfg(feature = "server")]
    points: Mutex<influx::Recent>,
    flush: Mutex<()>,
    latest: Mutex<Option<raw::Tail>>,
    preview: Mutex<Option<maintenance::Preview>>,
    _owner: Option<WriterLock>,
}

impl Dataset {
    fn open(root: PathBuf, readonly: bool, policy: Policy) -> Result<Self> {
        Self::open_policy(root, readonly, policy, wal::direct_enabled())
    }

    #[cfg(test)]
    fn open_with_direct(root: PathBuf, readonly: bool, direct: bool) -> Result<Self> {
        Self::open_policy(root, readonly, Policy::default(), direct)
    }

    fn open_policy(root: PathBuf, readonly: bool, policy: Policy, direct: bool) -> Result<Self> {
        if !root.is_dir() {
            return Err("404 dataset".into());
        }
        let owner = if readonly {
            None
        } else {
            let f = crate::platform::private_options()
                .write(true)
                .create(true)
                .truncate(false)
                .open(root.join("writer.lock"))
                .map_err(storage)?;
            f.try_lock()
                .map_err(|_| "409 dataset already has a writer")?;
            Some(WriterLock(f))
        };
        let mut profile: Profile =
            serde_json::from_slice(&fs::read(root.join("profile.json")).map_err(storage)?)
                .map_err(storage)?;
        // Unversioned profiles predate the field. Their partition setting identifies the layout.
        if (profile.layout() >= 3 && profile.storage_format_version.is_none())
            || profile
                .storage_format_version
                .is_some_and(|v| v != profile.layout())
        {
            return Err("409 unsupported dataset storage format version".into());
        }

        let effective = policy.apply(&profile.settings)?;
        let mut has_wal = false;
        let mut state = State::default();
        for e in fs::read_dir(&root).map_err(storage)? {
            let path = e.map_err(storage)?.path();
            has_wal |= path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("write-") && n.ends_with(".wal"));
            if path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("generation-")
            {
                state.generations.push(path);
            }
        }
        state.generations.sort();
        for (i, p) in state.generations.iter().enumerate() {
            if *p != root.join(format!("generation-{i:020}")) || !p.is_dir() {
                return Err("503 missing dataset generation".into());
            }
        }
        if profile.settings.partition.is_some() {
            state.index = Some(Arc::new(Index::open(&root, &profile, readonly)?));
        }
        if let Some(index) = &state.index {
            index.apply_schema(&mut profile)?;
        }
        let plans = profile.compile().map_err(storage)?;
        if let Some(index) = &mut state.index {
            Arc::make_mut(index).bind_analytic_schemas(&plans);
        }
        profile.legacy_stamp = None;
        let marker = root.join("sealed.json");
        if marker.try_exists().map_err(storage)? {
            let seal: Value =
                serde_json::from_slice(&fs::read(marker).map_err(storage)?).map_err(storage)?;
            if seal["generations"] != state.generations.len() {
                return Err("503 incomplete sealed dataset".into());
            }
            state.sealed = true;
        }
        let mut dataset = Self {
            wal_queue: wal::Queue::default(),
            direct_commit: effective.durable_writes && profile.lifecycle == "continuous" && direct,
            direct_delta: std::env::var_os("BREAKTEST_DB_DIRECT_DELTA").as_deref()
                == Some("1".as_ref()),
            direct_rollups: std::env::var_os("BREAKTEST_DB_DIRECT_ROLLUPS").as_deref()
                == Some("1".as_ref()),
            direct_accumulate: std::env::var_os("BREAKTEST_DB_DIRECT_ACCUMULATE").as_deref()
                == Some("1".as_ref()),
            recovered_seq: 0,
            committed: std::sync::Condvar::new(),
            space: std::sync::Condvar::new(),
            prepared: std::sync::Condvar::new(),
            effective,
            #[cfg(feature = "server")]
            windows: if readonly {
                None
            } else {
                derived::Windows::open(&root, &plans)?
            },
            #[cfg(feature = "server")]
            points: Default::default(),
            root,
            profile,
            plans,
            state: Mutex::new(state),
            flush: Mutex::new(()),
            latest: Default::default(),
            preview: Default::default(),
            _owner: owner,
        };
        // Resolve a previous writer's direct catalog before switching modes
        // or replaying WAL. Read-only opens never publish a checkpoint.
        if !readonly {
            dataset.finish_direct()?;
        }
        if !readonly && (dataset.effective.durable_writes || has_wal) {
            if dataset.profile.settings.partition.is_none()
                || dataset.profile.settings.align_rollups
            {
                return Err("503 WAL incompatible with dataset layout".into());
            }
            dataset.recovered_seq = dataset.recover_wal()?;
            // Complete the previous sync writer's checkpoint before admitting
            // any buffered requests, even when starting without a config.
            if (!dataset.effective.durable_writes || dataset.direct_commit)
                && dataset.state.get_mut().unwrap().active.count > 0
            {
                dataset.persist(false)?;
            }
        }
        Ok(dataset)
    }

    fn record_rejection<T>(&self, result: &Result<T>) {
        if result.as_ref().is_err_and(|e| e.starts_with("429 ")) {
            self.state.lock().unwrap().rejected += 1;
        }
    }

    fn check_append(&self, state: &State) -> Result<()> {
        self.check_append_after(state, 0, 0)
    }

    fn check_append_after(&self, state: &State, rows: usize, bytes: usize) -> Result<()> {
        if state.sealed || state.sealing {
            return Err("409 sealed or sealing".into());
        }
        if state.error.is_some()
            || state.active.bytes + bytes >= 2 * self.effective.flush_bytes
            || state.active.count + rows >= self.effective.flush_rows * 2
        {
            return Err("429 dataset flush backlog".into());
        }
        Ok(())
    }

    fn validate(&self, table: &str, rows: &mut [Row]) -> Result<()> {
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        for row in rows {
            if row.len() != plan.columns.len() {
                return Err("400 row width".into());
            }
            for (i, v) in row.iter_mut().enumerate() {
                let valid = if v.is_null() {
                    !plan.required[i]
                } else {
                    types::normalize(v, &plan.columns[i].1)
                };
                if !valid {
                    return Err(format!("400 invalid column {}", plan.columns[i].0));
                }
            }
        }
        Ok(())
    }

    fn append(&self, table: &str, mut rows: Vec<Row>, bytes: usize) -> Result<Value> {
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        if rows.is_empty() || rows.len() > 65536 || bytes > super::MAX_REQUEST_BYTES {
            return Err("400 invalid batch size".into());
        }
        if self.effective.durable_writes {
            return self.durable_batch(BTreeMap::from([(table.to_owned(), rows)]), false, None);
        }
        self.validate(table, &mut rows)?;
        let count = rows.len();
        let prepared = if let Some(partition) = &self.profile.settings.partition {
            Some(buffer::prepare(
                plan,
                std::mem::take(&mut rows),
                partition == "month",
            )?)
        } else {
            None
        };
        self.accept(table, rows, prepared, count, bytes)
    }

    fn accept(
        &self,
        table: &str,
        rows: Vec<Row>,
        prepared: Option<buffer::Prepared>,
        count: usize,
        bytes: usize,
    ) -> Result<Value> {
        let mut state = self.state.lock().unwrap();
        state = self.admit_append(state)?;
        self.push_table(&mut state.active, table, rows, prepared, count, bytes);
        Ok(json!({"accepted":count}))
    }

    fn push_table(
        &self,
        a: &mut Buffer,
        table: &str,
        rows: Vec<Row>,
        prepared: Option<buffer::Prepared>,
        count: usize,
        bytes: usize,
    ) {
        a.since.get_or_insert_with(Instant::now);
        a.bytes += bytes;
        a.count += count;
        if self.profile.settings.align_rollups {
            a.charges
                .entry(table.to_owned())
                .or_default()
                .push((count, bytes, Instant::now()));
        }
        if let Some(data) = prepared {
            buffer::append(
                a.chunks.entry(table.to_owned()).or_default(),
                data,
                self.profile.settings.max_block_rows,
            );
        } else {
            a.rows.entry(table.to_owned()).or_default().extend(rows);
        }
    }

    fn due(&self) -> bool {
        let state = self.state.lock().unwrap();
        if self.direct_commit && state.committing && state.error.is_none() {
            return false;
        }
        let a = &state.active;
        let s = &self.effective;
        state.frozen.is_some()
            || state.checkpoint_sync
            || state.deferred_due(s.flush_ms)
            || a.count >= s.flush_rows
            || a.bytes >= super::ingest_buffer::dataset(s.flush_bytes, a.since, a.bytes)
            || a.since
                .is_some_and(|t| t.elapsed() >= Duration::from_millis(s.flush_ms))
    }

    fn write(&self, buffer: &Buffer, target: &Path) -> Result<()> {
        let stage = self.root.join(".pending");
        if stage.exists() {
            fs::remove_dir_all(&stage).map_err(storage)?;
        }
        fs::create_dir(&stage).map_err(storage)?;
        for (name, rows) in &buffer.rows {
            let plan = &self.plans[name];
            let mut w = segments::Writer::dataset(
                &stage.join(format!("rows-{name}")),
                plan.columns.clone(),
            )
            .map_err(storage)?;
            for row in rows {
                w.push(row, serde_json::to_vec(row).map_err(storage)?.len())
                    .map_err(storage)?;
            }
            w.finish().map_err(storage)?;
            if let Some((dim, val, levels)) = &plan.rollup {
                for &width in levels {
                    let mut groups = Groups::new();
                    for row in rows {
                        add(&mut groups, row, *dim, *val, width);
                    }
                    let columns = [
                        ("time", "timestamp with time zone"),
                        ("key", "text"),
                        ("sum", "double precision"),
                        ("count", "bigint"),
                        ("min", "double precision"),
                        ("max", "double precision"),
                    ];
                    let mut w = segments::Writer::dataset(
                        &stage.join(format!("agg-{name}-{width}")),
                        super::columns(&columns),
                    )
                    .map_err(storage)?;
                    for ((time, key), a) in groups {
                        let row = vec![
                            json!(time),
                            json!(key),
                            json!(a.sum),
                            json!(a.count),
                            json!(a.min),
                            json!(a.max),
                        ];
                        w.push(&row, 64 + row[1].as_str().unwrap().len())
                            .map_err(storage)?;
                    }
                    w.finish().map_err(storage)?;
                }
            }
        }
        write_json(
            &stage.join("tables.json"),
            &buffer.rows.keys().collect::<Vec<_>>(),
        )?;
        crate::platform::sync_directory(&stage).map_err(storage)?;
        publish(&stage, target).map_err(storage)
    }

    // One writer per dataset. Readers see either the frozen rows or the published
    // generation. A failed publication keeps the frozen rows available for retry.
    fn persist(&self, seal: bool) -> Result<()> {
        self.publish_buffer(seal, false)
    }

    fn publish_buffer(&self, seal: bool, background: bool) -> Result<()> {
        self.publish_through(seal, background, None)
    }

    fn publish_through(&self, seal: bool, background: bool, seq: Option<u64>) -> Result<()> {
        let _gate = self.flush.lock().unwrap_or_else(|e| e.into_inner());
        if seal && self.profile.lifecycle != "bounded" {
            return Err("409 continuous dataset".into());
        }
        let mut state = self.state.lock().unwrap();
        // A concurrent background or explicit flush can cover our entire group.
        if background && self.direct_commit && state.committing && state.error.is_none() {
            return Ok(());
        }
        if state.sealed || seq.is_some_and(|s| state.published(s)) {
            return Ok(());
        }
        state.sealing = seal;
        // Retry any previous failure, then cover the active buffer at entry.
        let attempts = if state.frozen.is_some() && state.active.count > 0 {
            2
        } else {
            1
        };
        for _ in 0..attempts {
            if state.frozen.is_none() {
                if state.active.count == 0 {
                    break;
                }
                let settings = &self.profile.settings;
                let active = &mut state.active;
                let mut frozen = if background
                    && settings.align_rollups
                    && active.since.is_some_and(|t| {
                        t.elapsed() < Duration::from_millis(self.effective.flush_ms)
                    }) {
                    active.freeze_aligned(&self.plans)
                } else {
                    std::mem::take(active)
                };
                // A single oversized bucket must still make progress.
                if frozen.count == 0 {
                    frozen = std::mem::take(active);
                }
                state.frozen = Some(Arc::new(frozen));
                // The new buffer is available before disk I/O. Only admission
                // waiters can proceed here; acknowledgements still require sync.
                if state.waiting_for_space != 0 {
                    self.space.notify_all();
                }
            }
            let rows = state.frozen.clone().unwrap();
            let target = self
                .root
                .join(format!("generation-{:020}", state.generations.len()));
            let index = state.index.clone();
            let previous = index
                .as_ref()
                .and_then(|i| i.checkpoint.as_ref())
                .map_or(0, |m| m.seq);
            let retry = state.error.is_some();
            drop(state);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match index {
                Some(i) => container::commit(self, &i, &rows, retry).map(|v| Some(Arc::new(v))),
                None => self.write(&rows, &target).map(|_| None),
            }))
            .unwrap_or_else(|_| Err("503 dataset encoding failed".into()));
            // The container commits and syncs the catalog before returning.
            // On a mode change, only recovered batches have WAL files to retire.
            if result.is_ok()
                && let Some(mark) = &rows.checkpoint
            {
                let last = if self.direct_commit {
                    mark.seq.min(self.recovered_seq)
                } else {
                    mark.seq
                };
                if last > previous {
                    self.retire_wal(previous, last);
                }
            }
            state = self.state.lock().unwrap();
            if let Err(e) = result {
                state.sealing = false;
                state.error = Some(e.clone());
                self.space.notify_all();
                return Err(e);
            }
            state.frozen = None;
            if let Some(index) = result.unwrap() {
                if index.deferred.is_some() {
                    state.deferred_since.get_or_insert_with(Instant::now);
                } else {
                    state.deferred_since = None;
                }
                state.index = Some(index)
            } else {
                state.generations.push(target);
            }
        }
        state.sealing = false;
        if state.index.is_none() {
            sync_directory(&self.root).map_err(storage)?;
        }
        state.error = None;
        if seal {
            let stage = self.root.join(".sealing");
            if stage.exists() {
                fs::remove_file(&stage).map_err(storage)?;
            }
            write_json(&stage, &json!({"generations":state.generations.len()}))?;
            publish(&stage, self.root.join("sealed.json")).map_err(storage)?;
            state.sealed = true;
            sync_directory(&self.root).map_err(storage)?;
        }
        if seq.is_none()
            && (!background || state.deferred_due(self.effective.flush_ms) || state.checkpoint_sync)
        {
            drop(state);
            self.finish_direct()?;
        }
        Ok(())
    }

    // Only on exclusive writer open or under the flush lock. Keep serving the
    // old immutable index while writing the consolidated summary blocks.
    fn finish_direct(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return Err("409 outstanding publication, retry flush".into());
        }
        if let Some(index) = state.index.clone().filter(|i| i.needs_checkpoint()) {
            drop(state);
            let next = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                container::checkpoint(self, &index)
            }))
            .map_err(|_| storage("dataset checkpoint failed"))??;
            state = self.state.lock().unwrap();
            // The replacement is visible even if the final directory sync
            // fails. A retry must never truncate its newly published blocks.
            state.index = Some(Arc::new(next));
            state.deferred_since = None;
            state.checkpoint_sync = true;
        }
        if state.checkpoint_sync {
            drop(state);
            sync_directory(&self.root).map_err(storage)?;
            self.state.lock().unwrap().checkpoint_sync = false;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Aggregate {
    sum: f64,
    count: i64,
    min: Option<f64>,
    max: Option<f64>,
}
type Groups = BTreeMap<(i64, String), Aggregate>;
impl Aggregate {
    fn merge(&mut self, sum: f64, count: i64, min: Option<f64>, max: Option<f64>) {
        self.sum += sum;
        self.count += count;
        if let Some(v) = min {
            self.min = Some(self.min.map_or(v, |x| x.min(v)));
        }
        if let Some(v) = max {
            self.max = Some(self.max.map_or(v, |x| x.max(v)));
        }
    }
}
fn add(groups: &mut Groups, row: &Row, dim: usize, val: usize, width: i64) {
    let t = row[0].as_i64().unwrap();
    let a = groups
        .entry((t - t % width, row[dim].as_str().unwrap().to_owned()))
        .or_default();
    if let Some(v) = row[val].as_f64() {
        a.merge(v, 1, Some(v), Some(v));
    }
}

impl Dataset {
    fn snapshot(&self, table: &str) -> Snapshot {
        let state = self.state.lock().unwrap();
        // Direct batches are visible only after the catalog publication barrier.
        if self.direct_commit {
            return Snapshot {
                paths: state.generations.clone(),
                index: state.index.clone(),
                frozen: None,
                active: Vec::new(),
                chunks: Vec::new(),
            };
        }
        Snapshot {
            paths: state.generations.clone(),
            frozen: state.frozen.clone(),
            active: state.active.rows.get(table).cloned().unwrap_or_default(),
            index: state.index.clone(),
            chunks: state.active.chunks.get(table).cloned().unwrap_or_default(),
        }
    }

    fn analytical_query(&self, table: &str, q: &Value) -> Result<Value> {
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        let (start, end, interval) = plan.time.bounds(q)?;
        let transpose = columnar(q)?;
        let rollup = if let Some(width) = interval {
            let (dim, val, levels) = plan.rollup.as_ref().ok_or("400 no rollups")?;
            if !levels.contains(&width) {
                return Err("400 unknown interval".into());
            }
            Some((*dim, *val, width))
        } else {
            None
        };
        let transforms = transform::compile(plan, q, interval.is_some())?;
        let mut selection = raw_selection::Selection::new(plan, q, interval.is_some())?;
        let mut rows = vec![];
        let mut groups = Groups::new();
        let mut snapshot = self.snapshot(table);
        // Keep legacy generations ahead of the indexed stream for timestamp ties.
        if snapshot.paths.is_empty()
            && selection.needs_projection()
            && let Some(index) = snapshot.index.take()
        {
            selection.indexed(&index, &self.root, table, plan, start..end, &mut rows)?;
        }
        let mut visits = 0usize;
        let mut accept = |row: &Row, aggregate: bool| -> Result<()> {
            let t = row[0].as_i64().ok_or("503 invalid timestamp")?;
            if t < start || t >= end {
                return Ok(());
            }
            if let Some((dim, val, width)) = rollup {
                if aggregate {
                    let key = row[1].as_str().ok_or("503 invalid dimension")?;
                    let sum = row[2].as_f64().ok_or("503 invalid sum")?;
                    let n = row[3].as_i64().ok_or("503 invalid count")?;
                    groups.entry((t, key.into())).or_default().merge(
                        sum,
                        n,
                        row[4].as_f64(),
                        row[5].as_f64(),
                    );
                } else {
                    add(&mut groups, row, dim, val, width);
                }
            } else {
                selection.accept(row, t, &mut rows)?;
            }
            let n = groups.len() + rows.len();
            if n > 100_000 {
                return Err("400 narrow dataset query".into());
            }
            visits += 1;
            if visits % 1024 == 0 {
                super::memory::admit("/query")?;
            }
            Ok(())
        };
        self.scan_rows(
            snapshot,
            table,
            plan,
            start,
            Some(end),
            interval,
            &mut accept,
        )?;
        if let Some((dim, _, _)) = rollup {
            let rows: Vec<_> = groups
                .into_iter()
                .map(|((t, key), a)| {
                    vec![
                        json!(t),
                        Value::String(key),
                        json!(a.count),
                        json!(a.sum),
                        json!(a.min),
                        json!(a.max),
                        json!((a.count > 0).then(|| a.sum / a.count as f64)),
                    ]
                })
                .collect();
            Ok(query_result(
                json!([
                    "time",
                    plan.columns[dim].0,
                    "count",
                    "sum",
                    "min",
                    "max",
                    "avg"
                ]),
                rows,
                transpose,
            ))
        } else {
            // Transforms consume chronological rows. latest_by returns null first, then key order.
            if selection.latest_column().is_none() || !transforms.is_empty() {
                rows.sort_by_key(|r| r[0].as_i64());
            }
            if rows.len() * transforms.len() > 500_000 {
                return Err("400 narrow transform query".into());
            }
            let mut columns: Vec<_> = plan.columns.iter().map(|c| &c.0).collect();
            for transform in &transforms {
                transform.apply(&mut rows, plan)?;
                columns.push(&transform.label);
            }
            if let Some(i) = selection.latest_column() {
                rows.sort_unstable_by(|a, b| a[i].as_str().cmp(&b[i].as_str()));
            }
            Ok(query_result(json!(columns), rows, transpose))
        }
    }

    fn query(&self, table: &str, q: &Value) -> Result<Value> {
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        let (start, end, interval) = plan.time.bounds(q)?;
        let dictionary = q.get("format").and_then(Value::as_str) == Some("dictionary");
        let transpose = !dictionary && columnar(q)?;
        if dictionary
            || [
                "columns",
                "filters",
                "order_by",
                "order",
                "limit",
                "offset",
                "latest_by",
            ]
            .iter()
            .any(|k| q.get(*k).is_some())
        {
            if interval.is_some() {
                return Err("400 row options require a raw query".into());
            }
            return self.select_rows(table, plan, q, start, end, transpose);
        }
        let rollup = if let Some(width) = interval {
            let (dim, val, levels) = plan.rollup.as_ref().ok_or("400 no rollups")?;
            if !levels.contains(&width) {
                return Err("400 unknown interval".into());
            }
            Some((*dim, *val, width))
        } else {
            None
        };
        let Snapshot {
            paths,
            frozen,
            active,
            index,
            chunks,
        } = self.snapshot(table);
        let mut rows = vec![];
        let mut groups = Groups::new();
        // Disk decoders already own each row. Only clone borrowed live rows
        // when they actually become part of the raw response.
        use std::borrow::Cow;
        let mut accept = |row: Cow<'_, Row>, aggregate: bool| -> Result<()> {
            let t = row[0].as_i64().ok_or("503 invalid timestamp")?;
            if t < start || t >= end {
                return Ok(());
            }
            if let Some((dim, val, width)) = rollup {
                if aggregate {
                    let key = row[1].as_str().ok_or("503 invalid dimension")?;
                    let sum = row[2].as_f64().ok_or("503 invalid sum")?;
                    let n = row[3].as_i64().ok_or("503 invalid count")?;
                    groups.entry((t, key.into())).or_default().merge(
                        sum,
                        n,
                        row[4].as_f64(),
                        row[5].as_f64(),
                    );
                } else {
                    add(&mut groups, &row, dim, val, width);
                }
            } else {
                rows.push(row.into_owned());
            }
            let n = groups.len() + rows.len();
            if n > 100_000 {
                return Err("400 narrow dataset query".into());
            }
            if n % 1024 == 0 {
                super::memory::admit("/query")?;
            }
            Ok(())
        };
        for path in paths {
            let Some(raw) = raw_segment(&path, table)? else {
                continue;
            };
            if let Some((_, _, width)) = rollup
                && start % width == 0
                && end % width == 0
            {
                segments::range_rows(
                    &path.join(format!("agg-{table}-{width}")),
                    Some(start),
                    Some(end - 1),
                    |r| accept(Cow::Owned(r), true),
                )?;
            } else {
                segments::range_rows(&raw, Some(start), Some(end - 1), |r| {
                    accept(Cow::Owned(r), false)
                })?;
            }
        }
        if let Some(index) = index {
            // Only incomplete edge buckets need raw data. Never double count a
            // block straddling a boundary: the reader also filters individual rows.
            let mut scan = |width, lo, hi| {
                if lo >= hi {
                    return Ok(());
                }
                if width == 0 && interval.is_some() && index.retained(table, lo, hi) {
                    return Err("409 raw data expired for partial bucket".into());
                }
                index.scan(&self.root, table, width, plan, lo, hi, |r| {
                    accept(Cow::Owned(r), width != 0)
                })
            };
            if let Some(width) = interval.filter(|_| index.clean(table, start, end)) {
                let lo = start.saturating_add((width - start % width) % width);
                let hi = end - end % width;
                if lo < hi {
                    scan(0, start, lo)?;
                    scan(width, lo, hi)?;
                    scan(0, hi, end)?;
                } else {
                    scan(0, start, end)?;
                }
            } else {
                scan(0, start, end)?;
            }
        }
        for chunk in frozen
            .iter()
            .filter_map(|b| b.chunks.get(table))
            .flatten()
            .chain(&chunks)
        {
            chunk.visit(plan, start, end, |r| accept(Cow::Borrowed(r), false))?;
        }
        if let Some(b) = frozen
            && let Some(data) = b.rows.get(table)
        {
            for row in data {
                accept(Cow::Borrowed(row), false)?;
            }
        }
        for row in &active {
            accept(Cow::Borrowed(row), false)?;
        }
        if let Some((dim, _, _)) = rollup {
            let rows: Vec<_> = groups
                .into_iter()
                .map(|((t, key), a)| {
                    vec![
                        json!(t),
                        Value::String(key),
                        json!(a.count),
                        json!(a.sum),
                        json!(a.min),
                        json!(a.max),
                        json!((a.count > 0).then(|| a.sum / a.count as f64)),
                    ]
                })
                .collect();
            Ok(query_result(
                json!([
                    "time",
                    plan.columns[dim].0,
                    "count",
                    "sum",
                    "min",
                    "max",
                    "avg"
                ]),
                rows,
                transpose,
            ))
        } else {
            rows.sort_by_key(|r| r[0].as_i64());
            Ok(query_result(
                json!(plan.columns.iter().map(|c| &c.0).collect::<Vec<_>>()),
                rows,
                transpose,
            ))
        }
    }
}

#[derive(Default)]
struct Catalog {
    datasets: Mutex<BTreeMap<String, Arc<Dataset>>>,
    // Maintenance snapshots own dataset references until the scan finishes.
    // Always acquire before datasets. Foreground reads and appends skip this lock.
    maintenance: Mutex<()>,
    compaction: Mutex<()>,
}

#[derive(Default)]
pub(crate) struct Store {
    #[cfg(feature = "influx-native")]
    immutable: bool,
    #[cfg(feature = "server")]
    runtime: Option<config::Runtime>,
    catalog: Arc<Catalog>,
    #[cfg(feature = "server")]
    routes: Mutex<Option<influx::RouteCache>>,
    #[cfg(feature = "server")]
    influx_stats: influx::Stats,
    #[cfg(feature = "server")]
    row_counts: Mutex<BTreeMap<String, u64>>,
    #[cfg(feature = "influx-query")]
    influx_proof: Mutex<Option<influx_read::Proof>>,
    compactor: OnceLock<(mpsc::Sender<()>, std::thread::JoinHandle<()>)>,
    worker: OnceLock<(mpsc::SyncSender<()>, std::thread::JoinHandle<()>)>,
}

fn snapshot(catalog: &Catalog) -> Vec<Arc<Dataset>> {
    catalog.datasets.lock().unwrap().values().cloned().collect()
}

impl Store {
    fn parse_profile(&self, _id: &str, bytes: &[u8]) -> Result<Profile> {
        #[cfg(feature = "server")]
        if self.runtime.is_some() {
            return config::create_profile(bytes, self.policy(_id));
        }
        serde_json::from_slice(bytes).map_err(|_| "400 dataset profile".into())
    }

    fn policy(&self, _id: &str) -> Policy {
        #[cfg(feature = "server")]
        if let Some(runtime) = &self.runtime {
            return runtime
                .policies
                .get(_id)
                .copied()
                .unwrap_or(runtime.defaults);
        }
        Policy::default()
    }
    fn wake(&self) {
        #[cfg(feature = "server")]
        if self.runtime.as_ref().is_some_and(|r| r.compaction_enabled) {
            self.compactor.get_or_init(|| {
                let (tx, rx) = mpsc::channel();
                let catalog = self.catalog.clone();
                let handle = std::thread::spawn(move || {
                    while let Err(mpsc::RecvTimeoutError::Timeout) =
                        rx.recv_timeout(Duration::from_secs(1))
                    {
                        let _gate = catalog.compaction.lock().unwrap();
                        let ids: Vec<_> =
                            catalog.datasets.lock().unwrap().keys().cloned().collect();
                        for id in ids {
                            let Some(dataset) = catalog.datasets.lock().unwrap().get(&id).cloned()
                            else {
                                continue;
                            };
                            if let Err(e) = dataset.compact_closed() {
                                eprintln!("dataset {id} background compaction: {e}");
                            }
                        }
                    }
                });
                (tx, handle)
            });
        }
        let (tx, _) = self.worker.get_or_init(|| {
            let (tx, rx) = mpsc::sync_channel(1);
            let catalog = self.catalog.clone();
            let handle = std::thread::spawn(move || {
                while !matches!(
                    rx.recv_timeout(Duration::from_millis(100)),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ) {
                    let _scan = catalog.maintenance.lock().unwrap();
                    for dataset in snapshot(&catalog) {
                        if dataset.due()
                            && let Err(e) = dataset.publish_buffer(false, true)
                        {
                            eprintln!("dataset flush: {e}");
                        }
                        #[cfg(feature = "server")]
                        if let Some(windows) = &dataset.windows {
                            windows.maintain(&dataset);
                        }
                    }
                }
            });
            (tx, handle)
        });
        let _ = tx.try_send(());
    }

    /// Publish pending rows and release every writer lock. Requires that no
    /// request is active: another process may open the datasets on return.
    pub(crate) fn close(&self) -> Result<()> {
        let _compaction = self.catalog.compaction.lock().unwrap();
        let _scan = self.catalog.maintenance.lock().unwrap();
        let mut datasets = self.catalog.datasets.lock().unwrap();
        if self.worker.get().is_some() {
            for dataset in datasets.values() {
                dataset.persist(false)?;
            }
        }
        datasets.clear();
        Ok(())
    }

    fn acquire(
        &self,
        mut catalog: std::sync::MutexGuard<'_, BTreeMap<String, Arc<Dataset>>>,
        dir: PathBuf,
        key: &str,
        readonly: bool,
    ) -> Result<Arc<Dataset>> {
        // Only the explicit immutable snapshot gateway can reuse open readers.
        // Ordinary read-only SQL must see newly published generations.
        #[cfg(feature = "influx-native")]
        if readonly && self.immutable {
            if let Some(dataset) = catalog.get(key) {
                return Ok(dataset.clone());
            }
            let dataset = Arc::new(Dataset::open(dir, true, self.policy(key))?);
            if catalog.len() >= 8 {
                catalog.pop_first();
            }
            catalog.insert(key.into(), dataset.clone());
            return Ok(dataset);
        }
        let dataset = if readonly {
            Arc::new(Dataset::open(dir, readonly, self.policy(key))?)
        } else if let Some(d) = catalog.get(key) {
            d.clone()
        } else {
            let d = Arc::new(Dataset::open(dir, readonly, self.policy(key))?);
            catalog.insert(key.into(), d.clone());
            d
        };
        drop(catalog);
        if !readonly && dataset.effective.durable_writes {
            self.wake();
        }
        Ok(dataset)
    }

    pub(crate) fn dispatch(
        &self,
        root: &Path,
        path: &str,
        bytes: &[u8],
        readonly: bool,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let mut parts = path.trim_start_matches('/').split('/');
        let (_, Some(id), Some(op)) = (parts.next(), parts.next(), parts.next()) else {
            return Err("404 dataset route".into());
        };
        if !valid(id) {
            return Err("400 dataset id".into());
        }
        if let Some(_table) = parts.next() {
            #[cfg(feature = "sql")]
            if op == "tables"
                && valid(_table)
                && let (
                    Some(action @ ("query" | "aggregate" | "append" | "status" | "flush")),
                    None,
                ) = (parts.next(), parts.next())
            {
                let db = sql::namespace(root, id)?;
                return self.operation(
                    &db,
                    _table,
                    &format!("{id}/{_table}"),
                    action,
                    bytes,
                    readonly,
                    wire,
                );
            }
            return Err("404 dataset route".into());
        }
        #[cfg(feature = "sql")]
        if op == "import" {
            return self.import_rows(root, id, bytes, readonly);
        }
        self.operation(root, id, id, op, bytes, readonly, wire)
    }

    // SQL namespaces use a separate cache key per table. Legacy datasets
    // retain their original key, writer lock and on-disk profile.
    fn operation(
        &self,
        root: &Path,
        id: &str,
        key: &str,
        op: &str,
        bytes: &[u8],
        readonly: bool,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        if readonly && !matches!(op, "query" | "aggregate" | "status" | "tags") {
            return Err("403 read-only".into());
        }
        let parent = root.join(".datasets");
        let dir = parent.join(format!("dataset-{id}"));
        // An upgrade must release the old writer lock before reopening. Wait for
        // internal scans so that strong_count only detects real concurrent users.
        let _upgrade =
            matches!(op, "upgrade" | "alter").then(|| self.catalog.maintenance.lock().unwrap());
        let mut catalog = self.catalog.datasets.lock().unwrap();
        if op == "create" {
            if bytes.len() > 128 * 1024 {
                return Err("413 profile".into());
            }
            let mut profile = self.parse_profile(id, bytes)?;
            if profile.lifecycle == "continuous" {
                profile
                    .settings
                    .partition
                    .get_or_insert_with(|| "year".into());
            }
            if profile.legacy_stamp.is_some() || profile.storage_format_version.is_some() {
                return Err("400 storage versions are assigned by BreakTest DB".into());
            }
            profile.compile()?;
            self.policy(id).apply(&profile.settings)?;
            profile.stamp();
            if dir.try_exists().map_err(storage)? {
                return Err("409 dataset exists".into());
            }
            fs::create_dir_all(&parent).map_err(storage)?;
            sync_directory(root).map_err(storage)?;
            let stage = parent.join(format!(".creating-{id}"));
            if stage.exists() {
                fs::remove_dir_all(&stage).map_err(storage)?;
            }
            fs::create_dir(&stage).map_err(storage)?;
            write_json(&stage.join("profile.json"), &profile)?;
            if profile.settings.partition.is_some() {
                Index::init(&stage, &profile)?;
            }
            sync_directory(&stage).map_err(storage)?;
            publish(stage, &dir).map_err(storage)?;
            sync_directory(&parent).map_err(storage)?;
            return Ok(json!({"created":id}));
        }
        if op == "alter" {
            if !catalog.contains_key(id) {
                catalog.insert(
                    id.into(),
                    Arc::new(Dataset::open(dir, false, self.policy(id))?),
                );
            }
            let dataset = Arc::get_mut(catalog.get_mut(id).unwrap()).ok_or("409 dataset busy")?;
            return dataset.alter(bytes);
        }
        if op == "upgrade" {
            if serde_json::from_slice::<Value>(bytes).ok() != Some(json!({})) {
                return Err("400 upgrade expects an empty object".into());
            }
            if let Some(dataset) = catalog.get(id) {
                if Arc::strong_count(dataset) != 1 {
                    return Err("409 dataset busy".into());
                }
                dataset.persist(false)?;
                catalog.remove(id);
            }
            let mut dataset = Dataset::open(dir.clone(), false, Policy::default())?;
            if dataset.profile.lifecycle != "continuous" {
                return Err("409 only continuous datasets can upgrade".into());
            }
            if dataset.profile.settings.partition.is_some() {
                return Ok(json!({"upgraded":false}));
            }
            dataset.profile.settings.partition = Some("year".into());
            dataset.profile.stamp();
            Index::init(&dir, &dataset.profile)?;
            sync_directory(&dir).map_err(storage)?;
            let tmp = dir.join(".profile.pending");
            if tmp.try_exists().map_err(storage)? {
                fs::remove_file(&tmp).map_err(storage)?;
            }
            write_json(&tmp, &dataset.profile)?;
            publish(tmp, dir.join("profile.json")).map_err(storage)?;
            sync_directory(&dir).map_err(storage)?;
            return Ok(json!({"upgraded":true}));
        }
        let dataset = self.acquire(catalog, dir, key, readonly)?;
        #[cfg(feature = "server")]
        if dataset.windows.is_some() {
            self.wake();
        }
        if !readonly
            && (dataset.effective.durable_writes || dataset.effective.auto_compact_after > 0)
        {
            self.wake();
        }
        if op == "append" {
            let result = (|| {
                // Avoid parsing and preparing a rejected batch. Always recheck
                // under the writer lock because other appends can race this one.
                drop(dataset.admit_append(dataset.state.lock().unwrap())?);
                #[derive(Deserialize)]
                struct Append {
                    #[serde(default, deserialize_with = "wal::request_id")]
                    request_id: Option<String>,
                    table: String,
                    rows: Vec<Row>,
                }
                if bytes.len() > super::MAX_REQUEST_BYTES {
                    return Err("400 invalid batch size".into());
                }
                if bytes.starts_with(b"BTC") {
                    let answer = dataset.append_columns(bytes)?;
                    self.wake();
                    return Ok(answer);
                }
                if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
                    return Err("400 expected object".into());
                }
                if let Some(result) = dataset.append_dense_json(bytes) {
                    let answer = result?;
                    self.wake();
                    return Ok(answer);
                }
                let batch: Append =
                    serde_json::from_slice(bytes).map_err(|_| "400 invalid append")?;
                let answer = if let Some(id) = batch.request_id {
                    dataset.request_batch(BTreeMap::from([(batch.table, batch.rows)]), &id)?
                } else {
                    dataset.append(&batch.table, batch.rows, bytes.len())?
                };
                self.wake();
                return Ok(answer);
            })();
            dataset.record_rejection(&result);
            return result;
        }
        if matches!(op, "distinct" | "delete" | "compact") {
            if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
                return Err("400 expected object".into());
            }
            return dataset.maintenance(op, bytes);
        }
        let mut body: Value = serde_json::from_slice(bytes).map_err(|_| "400 JSON")?;
        if !body.is_object() {
            return Err("400 expected object".into());
        }
        if matches!(op, "query" | "aggregate" | "tags") {
            dataset.resolve_tag_names(&mut body)?;
        }
        match op {
            "tags" => dataset.discover_tags(body),
            "aggregate" if analytical_options(&dataset, &body, false, key != id) => {
                dataset.analytics(&body, wire)
            }
            "query" if analytical_options(&dataset, &body, true, key != id) => {
                dataset.analytical_query(body["table"].as_str().ok_or("400 table")?, &body)
            }
            "aggregate" => dataset.aggregate(&body, wire),
            "query" => dataset.query(body["table"].as_str().ok_or("400 table")?, &body),
            "flush" | "seal" => {
                dataset.persist(op == "seal")?;
                Ok(json!({"flushed":true}))
            }
            "status" => {
                let state = dataset.state.lock().unwrap();
                #[cfg(feature = "server")]
                let windows = dataset.windows.as_ref().map(
                    |w| json!({"through_us":w.through(),"error":w.error.lock().unwrap().clone()}),
                );
                #[cfg(not(feature = "server"))]
                let windows = Value::Null;
                let mut status = json!({"windows":windows,"profile":dataset.profile,"sealed":state.sealed,"generations":state.generations.len() as u64+state.index.as_ref().map_or(0,|i|i.commits),
                    "legacy_generations":state.generations.len(),
                    "container_files":state.index.as_ref().map_or(0,|i|i.files()),
                    "container_bytes":state.index.as_ref().map_or(0,|i|i.bytes()),
                    "pending_rows":state.active.count+state.frozen.as_ref().map_or(0,|f|f.count),"error":state.error});
                let index = state.index.clone();
                drop(state);
                if let Some(request) = body.get("storage_stats")
                    && request.as_bool().ok_or("400 invalid storage_stats")?
                {
                    status["storage_stats"] = json!(index.as_ref().map(|i| i.storage_stats()));
                }
                if let Some(request) = body.get("maintenance_plan")
                    && request.as_bool().ok_or("400 invalid maintenance_plan")?
                {
                    status["maintenance_plan"] =
                        index.as_ref().map_or(Value::Null, |i| i.maintenance_plan());
                }
                #[cfg(feature = "server")]
                if self.runtime.is_some() {
                    status["effective_settings"] = json!(&dataset.effective);
                    return Ok(status);
                }
                Ok(status)
            }
            _ => Err("404 dataset operation".into()),
        }
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        if let Some((tx, worker)) = self.compactor.take() {
            drop(tx);
            let _ = worker.join();
        }
        if let Some((tx, worker)) = self.worker.take() {
            drop(tx);
            let _ = worker.join();
            for dataset in snapshot(&self.catalog) {
                if let Err(e) = dataset.persist(false) {
                    eprintln!("dataset shutdown: {e}");
                }
            }
        }
    }
}

#[test]
fn slow_append_uses_configured_backlog_while_flush_is_frozen() {
    let root = std::env::temp_dir().join(format!("dataset-backlog-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    write_json(
        &root.join("profile.json"),
        &json!({
            "version":1,"lifecycle":"continuous",
            "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":64 << 20},
            "tables":{"check":[["time","timestamp_s",false],["value","int32",false]]}
        }),
    )
    .unwrap();
    let dataset = Dataset::open(root.clone(), false, Policy::default()).unwrap();
    let mut state = dataset.state.lock().unwrap();
    state.active.since = Some(Instant::now() - Duration::from_secs(30));
    state.active.bytes = 32 << 20;
    drop(state);
    assert!(dataset.due());
    let mut state = dataset.state.lock().unwrap();
    state.frozen = Some(Arc::new(Buffer::default()));
    dataset.check_append(&state).unwrap();
    state.active.bytes = (128 << 20) - 1;
    dataset.check_append(&state).unwrap();
    state.active.bytes += 1;
    assert_eq!(
        dataset.check_append(&state).unwrap_err(),
        "429 dataset flush backlog"
    );
    drop(state);
    drop(dataset);
    fs::remove_dir_all(root).unwrap();
}

impl Dataset {
    // One snapshot covers committed, frozen and pending rows. Streaming
    // consumers do not need to retain, sort or page through the full result.
    fn scan_snapshot(
        &self,
        table: &str,
        plan: &Plan,
        start: i64,
        end: Option<i64>,
        interval: Option<i64>,
        accept: impl FnMut(&Row, bool) -> Result<()>,
    ) -> Result<()> {
        self.scan_rows(
            self.snapshot(table),
            table,
            plan,
            start,
            end,
            interval,
            accept,
        )
    }

    fn scan_rows(
        &self,
        snapshot: Snapshot,
        table: &str,
        plan: &Plan,
        start: i64,
        end: Option<i64>,
        interval: Option<i64>,
        mut accept: impl FnMut(&Row, bool) -> Result<()>,
    ) -> Result<()> {
        let Snapshot {
            paths,
            frozen,
            active,
            index,
            chunks,
        } = snapshot;
        for path in paths {
            let Some(raw) = raw_segment(&path, table)? else {
                continue;
            };
            if let (Some(width), Some(end)) = (interval, end)
                && start % width == 0
                && end % width == 0
            {
                segments::range_rows(
                    &path.join(format!("agg-{table}-{width}")),
                    Some(start),
                    Some(end - 1),
                    |r| accept(&r, true),
                )?;
            } else {
                segments::range_rows(&raw, Some(start), end.map(|t| t - 1), |r| accept(&r, false))?;
            }
        }
        if let Some(index) = index {
            // Only incomplete edge buckets need raw data. Never double count a
            // block straddling a boundary: the reader also filters individual rows.
            let mut scan = |width, lo, hi| {
                if lo >= hi {
                    return Ok(());
                }
                index.analytical_scan(&self.root, table, width, plan, lo, Some(hi), |r| {
                    accept(r, width != 0)
                })
            };
            if let (Some(width), Some(end)) = (interval, end) {
                let lo = start.saturating_add((width - start % width) % width);
                let hi = end - end % width;
                if lo < hi {
                    scan(0, start, lo)?;
                    scan(width, lo, hi)?;
                    scan(0, hi, end)?;
                } else {
                    scan(0, start, end)?;
                }
            } else {
                index.analytical_scan(&self.root, table, 0, plan, start, end, |r| {
                    accept(r, false)
                })?;
            }
        }
        for chunk in frozen
            .iter()
            .filter_map(|b| b.chunks.get(table))
            .flatten()
            .chain(&chunks)
        {
            chunk.visit_until(plan, start, end, |r| accept(r, false))?;
        }
        if let Some(b) = frozen
            && let Some(data) = b.rows.get(table)
        {
            for row in data {
                accept(row, false)?;
            }
        }
        for row in &active {
            accept(row, false)?;
        }
        Ok(())
    }
}

/// Both planners have the same integer output schema here. Use the same
/// bounded, projected reduction as SQL for ordinary raw integer charts,
/// including integer-key frequency tables and text-prefix filters.
fn shared_integer_scan(plan: &Plan, q: &Value) -> bool {
    if plan.rollup.is_some() || plan.summaries.is_some() || plan.grouped.is_some()
        || q.get("explain").is_some() || q.get("profile").is_some()
        || q.get("fill").is_some() || q["use_block_stats"] == false
    {
        return false;
    }
    let kind = |name: &Value| plan.columns.iter()
        .find(|(column, _)| name == column).map(|(_, ty)| ty.as_str());
    let integer = |name: &Value| matches!(kind(name), Some("integer" | "bigint" | "smallint"));
    let Some(specs) = q["aggregates"].as_array() else { return false };
    if specs.is_empty() || !specs.iter().all(|spec| {
        spec.as_array().is_some_and(|pair| pair.len() == 2 && match pair[0].as_str() {
            Some("count") => pair[1] == "*" || integer(&pair[1]),
            Some("sum" | "avg") => integer(&pair[1]),
            _ => false,
        })
    }) {
        return false;
    }
    if let Some(keys) = q.get("group_by")
        && !keys.as_array().is_some_and(|keys| keys.len() == 1
            && (integer(&keys[0]) || kind(&keys[0]) == Some("text")))
    {
        return false;
    }
    q.get("filters").is_none_or(|filters| filters.as_array().is_some_and(|items| {
        !items.is_empty() && items.iter().all(|f| f.as_array().is_some_and(|p| {
            p.len() == 3 && kind(&p[0]) == Some("text") &&
                matches!(p[1].as_str(), Some("starts_with" | "not_starts_with")) && p[2].is_string()
        }))
    }))
}

// Use the same series postings and bucket-local slots as InfluxQL for
// equivalent raw integer queries. Keep analytical extensions, diagnostics,
// filter limits and rollup selection on their existing paths.
fn series_scan(plan: &Plan, q: &Value) -> bool {
    if plan.rollup.is_some() || plan.summaries.is_some() || plan.grouped.is_some()
        || !q.as_object().is_some_and(|o| o.keys().all(|k| matches!(k.as_str(),
            "table" | "start" | "end" | "interval" | "origin" | "aggregates" | "group_by" | "filters")))
    {
        return false;
    }
    let kind = |key: &Value| plan.columns.iter()
        .find(|(name, _)| key == name).map(|(_, ty)| ty.as_str());
    match (q.get("filters"), q.get("group_by")) {
        (Some(filters), None) => {
            let Some([term]) = filters.as_array().map(Vec::as_slice) else { return false };
            if kind(&term[0]) != Some("text") || !match term[1].as_str() {
                Some("eq") => term[2].is_string(),
                Some("in") => term[2].as_array().is_some_and(|values|
                    (1..=1024).contains(&values.len()) && values.iter().all(|v|
                        v.as_str().is_some_and(|s| s.len() <= 65536))),
                _ => false,
            } {
                return false;
            }
        }
        (None, Some(keys)) if matches!(keys.as_array().map(Vec::as_slice),
            Some([key]) if kind(key) == Some("text")) => {}
        _ => return false,
    }
    q["aggregates"].as_array().is_some_and(|specs| !specs.is_empty() && specs.iter().all(|spec| {
        spec.as_array().is_some_and(|pair| pair.len() == 2 &&
            matches!(pair[0].as_str(), Some("min" | "max" | "sum" | "avg" | "count")) &&
            (matches!(kind(&pair[1]), Some("integer" | "bigint" | "smallint"))
             || pair[0] == "count" && pair[1] == "*"))
    }))
}

// Preserve the release planner for calendar, lifecycle and advanced aggregate
// requests. Only use the optimized analytical reader for its own vocabulary.
fn analytical_options(db: &Dataset, q: &Value, raw: bool, namespace: bool) -> bool {
    if namespace {
        return true;
    }
    let Some(table) = q["table"].as_str() else {
        return false;
    };
    let Some(plan) = db.plans.get(table) else {
        return false;
    };
    if q["explain"] == "plan" || q["format"] == "dictionary" {
        return false;
    }
    if !q.as_object().is_some_and(|obj| {
        obj.keys().all(|key| match key.as_str() {
            "table" | "start" | "start_us" | "end" | "end_us" | "interval" | "interval_us"
            | "filters" | "format" => true,
            "transforms" | "latest_by" => raw,
            "origin" | "origin_us" | "aggregates" | "group_by" | "order" | "limit" | "explain"
            | "profile" | "use_block_stats" | "use_rollups" | "fill" => !raw,
            _ => false,
        })
    }) {
        return false;
    }
    if q["filters"].as_array().is_some_and(|filters| {
        filters.iter().any(|f| {
            match f[1].as_str() {
                // The analytical raw reader only accepts text lists. The
                // grouped reader also supports integer lists. Both cap them at
                // 1024, while the original JSON reader accepts up to 65536.
                Some("in" | "not_in") => {
                    let kind = plan.columns.iter().find(|(name, _)| f[0] == *name)
                        .map(|(_, ty)| ty.as_str());
                    f[2].as_array().is_some_and(|xs| xs.len() > 1024)
                        || match kind {
                            Some("text") => false,
                            Some("smallint" | "integer" | "bigint" | "uint32" | "uint64") => raw,
                            _ => true,
                        }
                }
                Some("is_null" | "is_not_null") => raw,
                Some("eq" | "ne" | "gt" | "lt") => plan.columns.iter().any(|(name, ty)| {
                    f[0] == *name && !matches!(ty.as_str(),
                        "text" | "smallint" | "integer" | "bigint" | "uint32" | "uint64"
                        | "double precision" | "real")
                }),
                // Fractional percentiles require the interpolating reader.
                // Ordinary inclusive bounds still use the release planner.
                Some("gte" | "lte") => raw || !q["aggregates"].as_array().is_some_and(|specs| {
                    specs.iter().any(|s| s[0] == "percentile" && s[2].is_f64())
                }),
                Some("regex" | "ends_with" | "not_ends_with") => true,
                _ => false,
            }
        })
    }) {
        return false;
    }
    if raw {
        return q.get("latest_by").is_some()
            || q.get("transforms").is_some()
            || q["filters"].as_array().is_some_and(|filters| {
                filters.iter().any(|f| {
                    matches!(
                        f[1].as_str(),
                        Some(
                            "between"
                                | "not_between"
                                | "ge"
                                | "le"
                                | "like"
                                | "not_like"
                                | "regexp"
                                | "not_regexp"
                                | "ilike"
                                | "not_ilike"
                                | "in"
                                | "not_in"
                        )
                    )
                })
            });
    }
    let mut extended = false;
    let mut legacy_stat = false;
    for spec in q["aggregates"].as_array().into_iter().flatten() {
        match spec[0].as_str() {
            Some(
                "count" | "sum" | "min" | "max" | "avg" | "first" | "last" | "delta" | "rate"
                ,
            ) if spec.as_array().is_some_and(|v| v.len() == 2) => (),
            Some("median" | "variance" | "stddev") => legacy_stat = true,
            Some("percentile") if spec[2].is_f64() => extended = true,
            Some(
                "first_time" | "last_time" | "min_time" | "max_time" | "var_samp"
                | "var_pop" | "stddev_samp" | "stddev_pop",
            ) => extended = true,
            _ => return false,
        }
    }
    if extended || q.get("order").is_some() || q.get("limit").is_some() {
        return true;
    }
    // Existing dataset JSON uses nearest-rank median and population moments.
    // A faster numeric or dictionary filter must not switch those semantics.
    // SQL-only filter operators still need the extended reader.
    if legacy_stat {
        return q["filters"].as_array().is_some_and(|filters| {
            filters.iter().any(|f| matches!(
                f[1].as_str(),
                Some("between" | "not_between" | "ge" | "le" | "like" | "not_like"
                    | "regexp" | "not_regexp" | "ilike" | "not_ilike")
            ))
        });
    }
    if series_scan(plan, q) {
        return false;
    }
    if shared_integer_scan(plan, q) {
        return true;
    }

    if q["filters"].as_array().is_some_and(|filters| {
        filters.iter().any(|f| {
            let kind = plan
                .columns
                .iter()
                .find(|(name, _)| f[0] == *name)
                .map(|(_, ty)| ty.as_str());
            matches!(
                f[1].as_str(),
                Some(
                    "between"
                        | "not_between"
                        | "ge"
                        | "le"
                        | "like"
                        | "not_like"
                        | "regexp"
                        | "not_regexp"
                        | "ilike"
                        | "not_ilike"
                )
            ) || matches!(f[1].as_str(), Some("gt" | "lt" | "in" | "not_in"))
                && matches!(
                    kind,
                    Some(
                        "integer"
                            | "bigint"
                            | "smallint"
                            | "uint32"
                            | "uint64"
                            | "real"
                            | "double precision"
                    )
                )
                && plan.summaries.is_none()
                && plan.grouped.is_none()
                || plan.summaries.is_none()
                    && plan.grouped.is_none()
                    && kind == Some("text")
                    && matches!(f[1].as_str(), Some("eq" | "ne" | "in" | "not_in"))
                    && q.get("group_by").is_none()
        })
    }) {
        return true;
    }
    false
}
