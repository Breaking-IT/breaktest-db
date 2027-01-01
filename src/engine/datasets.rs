//! Application-defined datasets. Independent of native run locks, timers and retention.
//! Publication is atomic across all tables and levels of a flush.
mod aggregate;
mod buffer;
pub(super) mod bucket_runs;
mod container;
mod dense;
mod group_commit;
pub(super) mod latest_skip;
#[cfg(feature = "server")]
mod influx;
mod numeric;
mod predicate;
mod projected;
mod raw_selection;
mod transform;
mod gaps;
pub(super) mod text_skip;
#[cfg(feature = "sql")]
mod sql;
#[cfg(feature = "run-sql")]
pub(crate) use sql::{run_sql, RunInput};
#[cfg(feature = "pgwire")]
pub(crate) use sql::postgres;
#[cfg(feature = "studio")]
pub(crate) use sql::studio_projection;
mod rollup;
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

fn valid(name: &str) -> bool {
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
    committing: bool,
    waiting_for_space: usize,
    preparing: usize,
    pipeline_remaining: usize,
    active: Buffer,
    frozen: Option<Arc<Buffer>>,
    generations: Vec<PathBuf>,
    index: Option<Arc<Index>>,
    sealed: bool,
    sealing: bool,
    error: Option<String>,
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

struct Dataset {
    root: PathBuf,
    profile: Profile,
    plans: BTreeMap<String, Plan>,
    state: Mutex<State>,
    flush: Mutex<()>,
    committed: std::sync::Condvar,
    space: std::sync::Condvar,
    prepared: std::sync::Condvar,
    direct_commit: bool,
    recovered_seq: u64,
    _owner: Option<File>,
}

impl Dataset {
    fn open(root: PathBuf, readonly: bool) -> Result<Self> {
        Self::open_with_direct(root, readonly, wal::direct_enabled())
    }

    fn open_with_direct(root: PathBuf, readonly: bool, direct: bool) -> Result<Self> {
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
            Some(f)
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
        let plans = profile.compile().map_err(storage)?;
        let mut state = State::default();
        for e in fs::read_dir(&root).map_err(storage)? {
            let path = e.map_err(storage)?.path();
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
            direct_commit: profile.settings.durable_writes
                && profile.lifecycle == "continuous"
                && direct,
            recovered_seq: 0,
            committed: std::sync::Condvar::new(),
            space: std::sync::Condvar::new(),
            prepared: std::sync::Condvar::new(),
            root,
            profile,
            plans,
            state: Mutex::new(state),
            flush: Mutex::new(()),
            _owner: owner,
        };
        if !readonly && dataset.profile.settings.durable_writes {
            dataset.recovered_seq = dataset.recover_wal()?;
            // Direct readers only consult published data. Make any previously
            // acknowledged WAL suffix visible before admitting fresh writes.
            if dataset.direct_commit && dataset.state.get_mut().unwrap().active.count > 0 {
                dataset.persist(false)?;
            }
        }
        Ok(dataset)
    }

    fn check_append(&self, state: &State) -> Result<()> {
        if state.sealed || state.sealing {
            return Err("409 sealed or sealing".into());
        }
        if state.error.is_some()
            || state.active.bytes
                >= 2 * super::ingest_buffer::dataset(
                    self.profile.settings.flush_bytes,
                    state.active.since,
                    state.active.bytes,
                )
            || state.active.count >= self.profile.settings.flush_rows * 2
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
        if rows.is_empty() || rows.len() > 65536 || bytes > 8 << 20 {
            return Err("400 invalid batch size".into());
        }
        if self.profile.settings.durable_writes {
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
        self.check_append(&state)?;
        let a = &mut state.active;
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
        Ok(json!({"accepted":count}))
    }

    fn due(&self) -> bool {
        let state = self.state.lock().unwrap();
        // A direct publisher already owns this work. Queueing a background
        // flush behind it can grab the next group ahead of waiting producers.
        if self.direct_commit && state.committing && state.error.is_none() {
            return false;
        }
        let a = &state.active;
        let s = &self.profile.settings;
        state.frozen.is_some()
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
                    && active
                        .since
                        .is_some_and(|t| t.elapsed() < Duration::from_millis(settings.flush_ms))
                {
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
        // Direct batches are not durable until publication and may still fail.
        // Leave the previous committed snapshot readable throughout the flush.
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
        self.scan_rows(self.snapshot(table), table, plan, start, end, interval, accept)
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
                index.scan(&self.root, table, width, plan, lo, Some(hi), |r| {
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
                index.scan(&self.root, table, 0, plan, start, end, |r| accept(r, false))?;
            }
        }
        for chunk in frozen
            .iter()
            .filter_map(|b| b.chunks.get(table))
            .flatten()
            .chain(&chunks)
        {
            chunk.visit(plan, start, end, |r| accept(r, false))?;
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

    fn query(&self, table: &str, q: &Value) -> Result<Value> {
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
        if snapshot.paths.is_empty() && selection.needs_projection()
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
        self.scan_rows(snapshot, table, plan, start, Some(end), interval, &mut accept)?;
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
            if rows.len() * transforms.len() > 500_000 {
                return Err("400 narrow transform query".into());
            }
            let mut columns: Vec<_> = plan.columns.iter().map(|c| &c.0).collect();
            for transform in &transforms {
                transform.apply(&mut rows, plan)?;
                columns.push(&transform.label);
            }
            Ok(query_result(json!(columns), rows, transpose))
        }
    }
}

#[derive(Default)]
struct Catalog {
    datasets: Mutex<BTreeMap<String, Arc<Dataset>>>,
    // Maintenance snapshots own dataset references until the scan finishes.
    // Always acquire before datasets. Foreground reads and appends skip this lock.
    maintenance: Mutex<()>,
}

#[derive(Default)]
pub(crate) struct Store {
    #[cfg(feature = "influx-native")]
    immutable: bool,
    catalog: Arc<Catalog>,
    worker: OnceLock<(mpsc::SyncSender<()>, std::thread::JoinHandle<()>)>,
}

fn snapshot(catalog: &Catalog) -> Vec<Arc<Dataset>> {
    catalog.datasets.lock().unwrap().values().cloned().collect()
}

impl Store {
    fn wake(&self) {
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
                    }
                }
            });
            (tx, handle)
        });
        let _ = tx.try_send(());
    }

    pub(crate) fn drain(&self) -> Result<()> {
        if self.worker.get().is_some() {
            let _scan = self.catalog.maintenance.lock().unwrap();
            for dataset in snapshot(&self.catalog) {
                dataset.persist(false)?;
            }
        }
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
            let dataset = Arc::new(Dataset::open(dir, true)?);
            if catalog.len() >= 8 {
                catalog.pop_first();
            }
            catalog.insert(key.into(), dataset.clone());
            return Ok(dataset);
        }
        let dataset = if readonly {
            Arc::new(Dataset::open(dir, readonly)?)
        } else if let Some(d) = catalog.get(key) {
            d.clone()
        } else {
            let d = Arc::new(Dataset::open(dir, readonly)?);
            catalog.insert(key.into(), d.clone());
            d
        };
        drop(catalog);
        if !readonly && dataset.profile.settings.durable_writes {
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
            if op == "tables" && valid(_table)
                && let (Some(action @ ("query" | "aggregate" | "append" | "status" | "flush")), None) =
                    (parts.next(), parts.next())
            {
                let db = sql::namespace(root, id)?;
                return self.operation(&db, _table, &format!("{id}/{_table}"), action, bytes, readonly, wire);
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
        if readonly && !matches!(op, "query" | "aggregate" | "status") {
            return Err("403 read-only".into());
        }
        let parent = root.join(".datasets");
        let dir = parent.join(format!("dataset-{id}"));
        // An upgrade must release the old writer lock before reopening. Wait for
        // internal scans so that strong_count only detects real concurrent users.
        let _upgrade = (op == "upgrade").then(|| self.catalog.maintenance.lock().unwrap());
        let mut catalog = self.catalog.datasets.lock().unwrap();
        if op == "create" {
            if bytes.len() > 128 * 1024 {
                return Err("413 profile".into());
            }
            let mut profile: Profile =
                serde_json::from_slice(bytes).map_err(|_| "400 dataset profile")?;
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
            let mut dataset = Dataset::open(dir.clone(), false)?;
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
        if op == "append" {
            // Avoid parsing and preparing a rejected batch. Always recheck
            // under the writer lock because other appends can race this one.
            drop(dataset.admit_append(dataset.state.lock().unwrap())?);
            #[derive(Deserialize)]
            struct Append {
                table: String,
                rows: Vec<Row>,
            }
            if bytes.len() > 8 << 20 {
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
            let batch: Append = serde_json::from_slice(bytes).map_err(|_| "400 invalid append")?;
            let answer = dataset.append(&batch.table, batch.rows, bytes.len())?;
            self.wake();
            return Ok(answer);
        }
        let body: Value = serde_json::from_slice(bytes).map_err(|_| "400 JSON")?;
        if !body.is_object() {
            return Err("400 expected object".into());
        }
        match op {
            "aggregate" => dataset.aggregate(&body, wire),
            "query" => dataset.query(body["table"].as_str().ok_or("400 table")?, &body),
            "flush" | "seal" => {
                dataset.persist(op == "seal")?;
                Ok(json!({"flushed":true}))
            }
            "status" => {
                let state = dataset.state.lock().unwrap();
                Ok(
                    json!({"profile":dataset.profile,"sealed":state.sealed,"generations":state.generations.len() as u64+state.index.as_ref().map_or(0,|i|i.commits),
                    "legacy_generations":state.generations.len(),
                    "container_files":state.index.as_ref().map_or(0,|i|i.files()),
                    "container_bytes":state.index.as_ref().map_or(0,|i|i.bytes()),
                    "pending_rows":state.active.count+state.frozen.as_ref().map_or(0,|f|f.count),"error":state.error}),
                )
            }
            _ => Err("404 dataset operation".into()),
        }
    }
}

impl Drop for Store {
    fn drop(&mut self) {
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
