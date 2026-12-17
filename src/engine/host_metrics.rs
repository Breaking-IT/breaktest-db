//! Installation-wide generator host samples, independent of any test run or customer.
//!
//! Each append seals one immutable segment under `ROOT/.host-metrics/STREAM/UTC_DAY/`.
//! A segment is visible once its `seal.json` exists. A merged segment lists the
//! segments it replaces, so readers never count a sample twice; replaced segments
//! and expired days are only unlinked while no query is reading.
//!
//! Every completed day also gets an hourly summary under
//! `ROOT/.host-metrics/hourly/STREAM/UTC_DAY/`: per hour and series, the sum
//! and count of each numeric column. A query whose interval is a whole number
//! of hours reads whole hours from it, so long ranges read one row per series
//! and hour instead of every sample. A summary is named after the day's row
//! count when it was built; one that no longer matches the day is not used.
mod custom;
use super::*;
use std::collections::BTreeSet;
use std::io::{BufReader, BufWriter, Cursor};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DIRECTORY: &str = ".host-metrics";
const HOURLY: &str = "hourly";
const DAY: i64 = 86_400_000_000;
const HOUR: i64 = 3_600_000_000;
/// Segments of one size tier are merged once this many have accumulated.
const FAN_IN: usize = 16;
/// An unsealed directory this old belongs to a writer that no longer exists.
const ABANDONED: Duration = Duration::from_secs(3600);
/// Most intervals one query may ask for.
const MAX_INTERVALS: i64 = 10_000;
/// New groups between two checks of the store's memory budget.
const PRESSURE_CHECK: usize = 4096;

const TIME: &str = "timestamp with time zone";
const TEXT: &str = "text";
const DOUBLE: &str = "double precision";
const INTEGER: &str = "integer";
const BIGINT: &str = "bigint";

pub(super) struct Stream<'a> {
    pub(super) name: &'a str,
    pub(super) columns: &'a [(&'a str, &'static str)],
    /// Text columns that identify one series.
    pub(super) keys: &'a [usize],
}

pub(super) const STREAMS: [Stream<'static>; 2] = [
    Stream {
        name: "system_metrics",
        columns: &[
            ("time", TIME),
            ("instance_id", TEXT),
            ("cpu_percent", DOUBLE),
            ("load_1m", DOUBLE),
            ("cpu_count", INTEGER),
            ("memory_free_mb", DOUBLE),
            ("memory_total_mb", DOUBLE),
            ("memory_free_percent", DOUBLE),
            ("bytes_in_per_sec", DOUBLE),
            ("bytes_out_per_sec", DOUBLE),
            ("interfaces_count", INTEGER),
            ("disk_free_bytes", BIGINT),
            ("disk_total_bytes", BIGINT),
            ("disk_used_bytes", BIGINT),
            ("disk_free_percent", DOUBLE),
        ],
        keys: &[1],
    },
    Stream {
        name: "containers",
        columns: &[
            ("time", TIME),
            ("instance_id", TEXT),
            ("container_id", TEXT),
            ("container_name", TEXT),
            ("image", TEXT),
            ("cpu_percent", DOUBLE),
            ("memory_usage_bytes", BIGINT),
            ("status", TEXT),
        ],
        keys: &[1, 3],
    },
];

/// Queries hold this shared; unlinking needs it exclusively and never waits for it.
static READERS: RwLock<()> = RwLock::new(());
static MAINTENANCE: Mutex<()> = Mutex::new(());
static SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn stream(name: &str) -> Result<&'static Stream<'static>, String> {
    STREAMS
        .iter()
        .find(|s| s.name == name)
        .ok_or_else(|| "400 host metrics stream".to_string())
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

fn segment_name() -> String {
    format!(
        "{:016x}{:08x}{:08x}",
        now_us(),
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed) as u32
    )
}

fn storage(e: impl std::fmt::Display) -> String {
    format!("503 host metrics storage: {e}")
}

fn sync(directory: &Path) -> Result<(), String> {
    File::open(directory)
        .and_then(|f| f.sync_all())
        .map_err(storage)
}

fn valid(value: &Value, kind: &str) -> bool {
    if value.is_null() {
        return true;
    }
    match kind {
        TEXT => value.is_string(),
        DOUBLE => value.as_f64().is_some_and(f64::is_finite),
        INTEGER => value.as_i64().is_some_and(|n| i32::try_from(n).is_ok()),
        _ => value.as_i64().is_some(),
    }
}

fn header(s: &Stream) -> Vec<u8> {
    let mut line = serde_json::to_vec(&json!({"columns":s.columns})).unwrap();
    line.push(b'\n');
    line
}

/// A merged segment is named `SEGMENT-m` and must carry the names it supersedes.
const MERGED: &str = "-m";

/// Names a merged segment supersedes; empty for a segment written by an append.
/// A merge whose record cannot be read would count its sources twice, so that is an error.
fn replaces(segment: &Path) -> Result<Vec<String>, String> {
    let merged = segment
        .file_name()
        .is_some_and(|n| n.to_string_lossy().ends_with(MERGED));
    if !merged {
        return Ok(vec![]);
    }
    let bytes = fs::read(segment.join("replaces.json")).map_err(storage)?;
    serde_json::from_slice(&bytes).map_err(|_| "503 host metrics merge record".to_string())
}

/// One enumeration of a day: the segments to read and the names that are superseded.
/// Segments are published by rename, so every listed directory is complete.
fn listing(day: &Path) -> Result<(Vec<PathBuf>, BTreeSet<String>), String> {
    let entries = match fs::read_dir(day) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
        Err(e) => return Err(storage(e)),
    };
    let mut published = vec![];
    let mut replaced = BTreeSet::new();
    for entry in entries {
        let path = entry.map_err(storage)?.path();
        if path
            .file_name()
            .is_none_or(|n| n.to_string_lossy().starts_with('.'))
        {
            continue;
        }
        replaced.extend(replaces(&path)?);
        published.push(path);
    }
    published.retain(|p| !replaced.contains(&*p.file_name().unwrap().to_string_lossy()));
    published.sort();
    Ok((published, replaced))
}

fn visible(day: &Path) -> Result<Vec<PathBuf>, String> {
    listing(day).map(|(segments, _)| segments)
}

fn days(root: &Path, s: &Stream) -> Result<Vec<(i64, PathBuf)>, String> {
    named_days(root, s.name)
}

fn named_days(root: &Path, name: &str) -> Result<Vec<(i64, PathBuf)>, String> {
    let entries = match fs::read_dir(root.join(DIRECTORY).join(name)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(storage(e)),
    };
    let mut days = vec![];
    for entry in entries {
        let path = entry.map_err(storage)?.path();
        if let Some(day) = path
            .file_name()
            .and_then(|n| n.to_string_lossy().parse().ok())
        {
            days.push((day, path));
        }
    }
    days.sort();
    Ok(days)
}

/// Day directories whose own directory entries are known to be on disk.
static DURABLE: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

/// Creates the day directory and makes the entries leading to it durable. Another
/// writer may have created them without having synced them yet, so every writer
/// syncs the whole chain until one of them has succeeded.
fn day_directory(root: &Path, s: &Stream, day: i64) -> Result<PathBuf, String> {
    durable_directory(root, root.join(DIRECTORY).join(s.name).join(day.to_string()))
}

fn durable_directory(root: &Path, path: PathBuf) -> Result<PathBuf, String> {
    if DURABLE.lock().unwrap_or_else(|e| e.into_inner()).contains(&path) && path.is_dir() {
        return Ok(path);
    }
    fs::create_dir_all(&path).map_err(storage)?;
    let mut ancestor = path.as_path();
    while ancestor != root {
        ancestor = ancestor.parent().ok_or("503 host metrics directory")?;
        sync(ancestor)?;
    }
    DURABLE.lock().unwrap_or_else(|e| e.into_inner()).insert(path.clone());
    Ok(path)
}

/// Packs rows under a hidden name and publishes the finished segment with one rename.
/// A reader or a crash therefore never sees a partly written segment.
fn publish(
    day: &Path,
    name: &str,
    rows: impl std::io::BufRead,
    superseded: Option<&BTreeSet<String>>,
) -> Result<(), String> {
    let staged = day.join(format!(".staged-{name}"));
    let written = (|| {
        monitor_segments::pack(&staged, rows).map_err(storage)?;
        if let Some(names) = superseded {
            let mut record = File::create_new(staged.join("replaces.json")).map_err(storage)?;
            serde_json::to_writer(&mut record, names).map_err(storage)?;
            record.sync_all().map_err(storage)?;
            sync(&staged)?;
        }
        fs::rename(&staged, day.join(name)).map_err(storage)?;
        sync(day)
    })();
    if written.is_err() {
        let _ = fs::remove_dir_all(&staged);
    }
    written
}

/// One maintenance pass at a time. A pass that panicked must not end maintenance for good.
fn maintenance() -> Option<std::sync::MutexGuard<'static, ()>> {
    match MAINTENANCE.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}

/// The segment name an import part is stored under. Named parts make an
/// import idempotent: a part that is already stored, or merged into another
/// segment, is not stored again.
fn import_name(body: &Value) -> Result<Option<String>, String> {
    let Some(key) = body.get("import").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let key = key.as_str().ok_or("400 host metrics import")?;
    let valid = !key.is_empty()
        && key.len() <= 96
        && key.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !valid {
        return Err("400 host metrics import".into());
    }
    // Distinct from appended (hex) and merged (`-m`) segment names.
    Ok(Some(format!("import-{key}-i")))
}

/// Whether a day already holds a segment of this name, itself or merged.
fn stored(day: &Path, name: &str) -> Result<bool, String> {
    if day.join(name).exists() {
        return Ok(true);
    }
    Ok(listing(day)?.1.contains(name))
}

fn append(root: &Path, body: &Value) -> Result<Value, String> {
    let inputs = STREAMS.iter().filter_map(|s| {
        body.get(s.name).filter(|v| !v.is_null()).map(|rows| (s, rows))
    });
    append_streams(root, body, inputs)
}

fn append_streams<'a>(
    root: &Path,
    body: &Value,
    inputs: impl IntoIterator<Item = (&'a Stream<'a>, &'a Value)>,
) -> Result<Value, String> {
    let import = import_name(body)?;
    let mut accepted = 0;
    let mut skipped = 0;
    // Every stream is checked before the first segment is written.
    let mut batches = vec![];
    for (s, rows) in inputs {
        let rows = rows.as_array().ok_or("400 host metrics rows")?;
        let mut by_day = BTreeMap::<i64, Vec<u8>>::new();
        for row in rows {
            let cells = row.as_array().ok_or("400 host metrics row")?;
            let time = cells.first().and_then(Value::as_i64).filter(|t| *t >= 0);
            if cells.len() != s.columns.len()
                || !cells[1].is_string()
                || !cells.iter().zip(s.columns).all(|(v, (_, k))| valid(v, k))
            {
                return Err("400 host metrics row shape".into());
            }
            let lines = by_day
                .entry(time.ok_or("400 host metrics time")? / DAY)
                .or_insert_with(|| header(s));
            serde_json::to_writer(&mut *lines, row).map_err(storage)?;
            lines.push(b'\n');
        }
        accepted += rows.len();
        batches.push((s, by_day));
    }
    for (s, by_day) in batches {
        for (day, lines) in by_day {
            let directory = day_directory(root, s, day)?;
            // Every row is one line after the header.
            let rows = lines.iter().filter(|b| **b == b'\n').count() - 1;
            let name = match &import {
                Some(name) if stored(&directory, name)? => {
                    skipped += rows;
                    continue;
                }
                Some(name) => name.clone(),
                None => segment_name(),
            };
            if let Err(e) = publish(&directory, &name, Cursor::new(lines), None) {
                // A concurrent import of the same part got there first.
                if import.is_some() && stored(&directory, &name)? {
                    skipped += rows;
                    continue;
                }
                // Whatever the failed write left behind is collected by a later sweep.
                mark_unswept(&directory, true);
                return Err(e);
            }
            UNCOMPACTED.mark(&directory, true);
            UNSUMMARISED.mark(&directory, true);
            WRITTEN.lock().unwrap_or_else(|e| e.into_inner()).insert(directory, std::time::Instant::now());
        }
    }
    let retention = body["retention_days"].as_i64().unwrap_or(0);
    // Merging rewrites whole tiers; it must not delay the next append.
    if maintenance().is_some() {
        let root = root.to_owned();
        std::thread::spawn(move || {
            let Some(_guard) = maintenance() else {
                return;
            };
            if let Err(e) = compact_pending(&root) {
                eprintln!("host metrics merge: {e}");
            }
            if let Err(e) = summarise_pending(&root, now_us(), QUIET) {
                eprintln!("host metrics hourly summary: {e}");
            }
            if let Err(e) = sweep(&root, retention, now_us()) {
                eprintln!("host metrics sweep: {e}");
            }
        });
    }
    Ok(json!({"accepted":accepted - skipped,"already_stored":skipped}))
}

fn row_count(segment: &Path) -> Result<u64, String> {
    let seal: Value = serde_json::from_slice(&fs::read(segment.join("seal.json")).map_err(storage)?)
        .map_err(storage)?;
    seal["fingerprint"]["rows"]
        .as_u64()
        .ok_or_else(|| "503 host metrics seal".to_string())
}

/// Days with maintenance work left, per data root. Every existing day is
/// included once after a restart.
struct PendingDays(Mutex<BTreeMap<PathBuf, BTreeSet<PathBuf>>>);

/// Days that may hold superseded segments or abandoned writes.
static UNSWEPT: PendingDays = PendingDays(Mutex::new(BTreeMap::new()));
/// Days that received segments no merge pass has looked at yet. A day that no
/// longer receives appends is still merged by the next pass, whichever day
/// triggers it.
static UNCOMPACTED: PendingDays = PendingDays(Mutex::new(BTreeMap::new()));
/// Days whose hourly summary may be missing or out of date. Only days that
/// have ended are summarised; today stays pending.
static UNSUMMARISED: PendingDays = PendingDays(Mutex::new(BTreeMap::new()));
/// When each day last received samples. A day that is still being filled, as
/// by the history copy, is summarised once it has been quiet for [`QUIET`]
/// rather than after every write.
static WRITTEN: Mutex<BTreeMap<PathBuf, std::time::Instant>> = Mutex::new(BTreeMap::new());
const QUIET: Duration = Duration::from_secs(60);
/// Summary directories that may hold replaced summaries or abandoned builds.
static SUMMARY_SWEEP: Mutex<BTreeMap<PathBuf, BTreeSet<PathBuf>>> = Mutex::new(BTreeMap::new());

impl PendingDays {
    fn days(&self, root: &Path) -> Result<BTreeSet<PathBuf>, String> {
        let mut pending = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !pending.contains_key(root) {
            let mut all = BTreeSet::new();
            for name in custom::all_names(root)? {
                all.extend(named_days(root, &name)?.into_iter().map(|(_, path)| path));
            }
            pending.insert(root.to_owned(), all);
        }
        Ok(pending[root].clone())
    }

    fn mark(&self, day: &Path, pending: bool) {
        let mut roots = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for (root, days) in roots.iter_mut() {
            if !day.starts_with(root) {
                continue;
            }
            if pending {
                days.insert(day.to_owned());
            } else {
                days.remove(day);
            }
        }
    }
}

fn unswept(root: &Path) -> Result<BTreeSet<PathBuf>, String> {
    UNSWEPT.days(root)
}

fn mark_unswept(day: &Path, pending: bool) {
    UNSWEPT.mark(day, pending)
}

/// Merges every day with unmerged segments. A day that fails stays pending.
fn compact_pending(root: &Path) -> Result<(), String> {
    for day in UNCOMPACTED.days(root)? {
        // Cleared first: an append that publishes during the merge marks it again.
        UNCOMPACTED.mark(&day, false);
        let name = day.parent().and_then(Path::file_name).unwrap_or_default();
        if !day.exists() {
            continue;
        }
        if let Err(e) = custom::with_stream(root, &name.to_string_lossy(), |s| compact(s, &day)) {
            UNCOMPACTED.mark(&day, true);
            eprintln!("host metrics merge {}: {e}", day.display());
        }
    }
    Ok(())
}

/// Size-tiered merges bound the number of segments a query opens for a busy day.
fn compact(s: &Stream, day: &Path) -> Result<(), String> {
    loop {
        let mut tiers = BTreeMap::<u32, Vec<PathBuf>>::new();
        for segment in visible(day)? {
            let tier = (u64::BITS - row_count(&segment)?.leading_zeros()) / 4;
            tiers.entry(tier).or_default().push(segment);
        }
        let Some(group) = tiers.into_values().find(|g| g.len() >= FAN_IN) else {
            return Ok(());
        };
        let name = segment_name();
        let spool = day.join(format!(".merge-{name}"));
        let merged = (|| {
            let mut out = BufWriter::new(File::create_new(&spool).map_err(storage)?);
            out.write_all(&header(s)).map_err(storage)?;
            let mut superseded = BTreeSet::new();
            for segment in &group {
                monitor_segments::scan(segment, None, None, &mut out, "scan", u128::MAX)
                    .map_err(storage)?;
                superseded.insert(segment.file_name().unwrap().to_string_lossy().into_owned());
                // A segment this one supersedes may not have been unlinked yet.
                superseded.extend(replaces(segment)?);
            }
            out.flush().map_err(storage)?;
            drop(out);
            mark_unswept(day, true);
            publish(
                day,
                &format!("{name}{MERGED}"),
                BufReader::new(File::open(&spool).map_err(storage)?),
                Some(&superseded),
            )
        })();
        let _ = fs::remove_file(&spool);
        merged?;
    }
}

/// Unlinks expired days, and in days with pending work the segments a merge
/// names as superseded and the files of writers that no longer exist. Nothing
/// is removed for being unlisted: a segment published during the pass stays.
/// Skipped while a query is reading; the work stays pending for a later pass.
fn sweep(root: &Path, retention_days: i64, now: i64) -> Result<bool, String> {
    let _exclusive = match READERS.try_write() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
        Err(std::sync::TryLockError::WouldBlock) => return Ok(false),
    };
    if retention_days > 0 {
        for s in &STREAMS {
            for (day, path) in days(root, s)? {
                if day < now / DAY - retention_days {
                    DURABLE.lock().unwrap_or_else(|e| e.into_inner()).remove(&path);
                    fs::remove_dir_all(&path).map_err(storage)?;
                    mark_unswept(&path, false);
                    UNCOMPACTED.mark(&path, false);
                    UNSUMMARISED.mark(&path, false);
                    let summary = summary_day(root, s, day);
                    if summary.exists() {
                        DURABLE.lock().unwrap_or_else(|e| e.into_inner()).remove(&summary);
                        fs::remove_dir_all(&summary).map_err(storage)?;
                    }
                }
            }
        }
    }
    for day in unswept(root)? {
        // A damaged day stays pending and must not keep the others from being swept.
        match sweep_day(&day) {
            Ok(true) => mark_unswept(&day, false),
            Ok(false) => {}
            Err(e) => eprintln!("host metrics sweep {}: {e}", day.display()),
        }
    }
    for day in summary_sweep(root)? {
        match sweep_summaries(&day) {
            Ok(true) => mark_summary_sweep(&day, false),
            Ok(false) => {}
            Err(e) => eprintln!("host metrics summary sweep {}: {e}", day.display()),
        }
    }
    Ok(true)
}

fn summary_day(root: &Path, s: &Stream, day: i64) -> PathBuf {
    root.join(DIRECTORY).join(HOURLY).join(s.name).join(day.to_string())
}

/// Summary days with work for the sweep. Every existing one is checked once
/// after a restart, for builds a crash left behind.
fn summary_sweep(root: &Path) -> Result<BTreeSet<PathBuf>, String> {
    let mut pending = SUMMARY_SWEEP.lock().unwrap_or_else(|e| e.into_inner());
    if !pending.contains_key(root) {
        let mut all = BTreeSet::new();
        for name in custom::all_names(root)? {
            let parent = root.join(DIRECTORY).join(HOURLY).join(name);
            match fs::read_dir(&parent) {
                Ok(entries) => {
                    for entry in entries {
                        all.insert(entry.map_err(storage)?.path());
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(storage(e)),
            }
        }
        pending.insert(root.to_owned(), all);
    }
    Ok(pending[root].clone())
}

fn mark_summary_sweep(day: &Path, pending: bool) {
    let mut roots = SUMMARY_SWEEP.lock().unwrap_or_else(|e| e.into_inner());
    for (root, days) in roots.iter_mut() {
        if day.starts_with(root) {
            if pending {
                days.insert(day.to_owned());
            } else {
                days.remove(day);
            }
        }
    }
}

/// The summaries of a day, oldest first. Names sort by the row count they cover.
fn summaries(day: &Path) -> Result<Vec<PathBuf>, String> {
    let mut out = vec![];
    match fs::read_dir(day) {
        Ok(entries) => {
            for entry in entries {
                let path = entry.map_err(storage)?.path();
                if path.file_name().is_some_and(|n| n.to_string_lossy().starts_with('r')) {
                    out.push(path);
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(storage(e)),
    }
    out.sort();
    Ok(out)
}

/// Keeps a day's newest summary and removes older ones and abandoned builds.
fn sweep_summaries(day: &Path) -> Result<bool, String> {
    let entries = match fs::read_dir(day) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(storage(e)),
    };
    let newest = summaries(day)?.pop();
    let mut done = true;
    for entry in entries {
        let entry = entry.map_err(storage)?;
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            let abandoned = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age >= ABANDONED);
            if !abandoned {
                done = false;
            } else if path.is_dir() {
                fs::remove_dir_all(&path).map_err(storage)?;
            } else {
                fs::remove_file(&path).map_err(storage)?;
            }
        } else if name.starts_with('r') && Some(&path) != newest.as_ref() {
            fs::remove_dir_all(&path).map_err(storage)?;
        }
    }
    sync(day)?;
    Ok(done)
}

/// Rows in one listing of a day's segments; merges keep it, appends raise it.
fn rows_of(segments: &[PathBuf]) -> Result<u64, String> {
    segments.iter().map(|segment| row_count(segment)).sum()
}

fn summary_name(rows: u64) -> String {
    format!("r{rows:020}")
}

/// The day's summary, when it covers exactly the rows of `segments`, the
/// day's listing that the caller reads its other samples from.
fn current_summary(root: &Path, s: &Stream, day: i64, segments: &[PathBuf]) -> Result<Option<PathBuf>, String> {
    let Some(newest) = summaries(&summary_day(root, s, day))?.pop() else {
        return Ok(None);
    };
    let rows = summary_name(rows_of(segments)?);
    let current = newest.file_name().is_some_and(|n| n.to_string_lossy() == rows);
    Ok(current.then_some(newest))
}

/// The value columns of a stream, as they are named in its summaries.
fn summary_columns(s: &Stream) -> Vec<(String, &'static str)> {
    let mut columns = vec![("time".to_owned(), TIME)];
    columns.extend(s.keys.iter().map(|k| (s.columns[*k].0.to_owned(), TEXT)));
    for (name, kind) in s.columns.iter().skip(1) {
        if *kind != TEXT {
            columns.push((format!("sum_{name}"), DOUBLE));
            columns.push((format!("n_{name}"), BIGINT));
        }
    }
    columns
}

/// Builds the hourly summary of one completed day from its samples.
fn summarise(root: &Path, s: &Stream, day: i64, path: &Path) -> Result<(), String> {
    let segments = visible(path)?;
    let rows = rows_of(&segments)?;
    let target = summary_day(root, s, day);
    let name = summary_name(rows);
    if target.join(&name).exists() || rows == 0 {
        return Ok(());
    }
    let values: Vec<usize> = (1..s.columns.len()).filter(|i| s.columns[*i].1 != TEXT).collect();
    let mut groups = BTreeMap::<(i64, Vec<Option<String>>), Vec<(f64, u64)>>::new();
    let custom = s.name.starts_with("custom.");
    let mut refused = None;
    for segment in &segments {
        monitor_segments::blocks(segment, None, None, |schema, source| {
            let position: Vec<Option<usize>> = s
                .columns
                .iter()
                .map(|(name, kind)| schema.iter().position(|(n, k)| n == name && k == kind))
                .collect();
            let time = position[0].ok_or("503 host metrics segment schema")?;
            codec::read_stream(source, |row| {
                if refused.is_some() {
                    return;
                }
                let Some(t) = row[time].as_ref().map(|v| i64v(v)) else {
                    return;
                };
                let key = s
                    .keys
                    .iter()
                    .map(|k| position[*k].and_then(|i| row[i].as_ref()).map(|v| String::from_utf8_lossy(v).into_owned()))
                    .collect();
                let group = (t - t.rem_euclid(HOUR), key);
                if custom && groups.len() % PRESSURE_CHECK == PRESSURE_CHECK - 1 && !groups.contains_key(&group) {
                    if let Err(e) = crate::engine::memory::admit("/host-metrics/query") {
                        refused = Some(e);
                        return;
                    }
                }
                let sums = groups.entry(group).or_insert_with(|| vec![(0., 0); values.len()]);
                for (sum, column) in sums.iter_mut().zip(&values) {
                    if let Some(v) = position[*column].and_then(|i| number(&row[i], s.columns[*column].1)) {
                        sum.0 += v;
                        sum.1 += 1;
                    }
                }
            });
            if let Some(e) = refused.take() {
                return Err(e);
            }
            Ok(())
        })
        .map_err(storage)?;
    }
    let mut lines = serde_json::to_vec(&json!({"columns":summary_columns(s)})).map_err(storage)?;
    lines.push(b'\n');
    for ((hour, key), sums) in groups {
        let mut row = vec![json!(hour)];
        row.extend(key.into_iter().map(|k| json!(k)));
        for (sum, n) in sums {
            row.push(json!(sum));
            row.push(json!(n));
        }
        serde_json::to_writer(&mut lines, &row).map_err(storage)?;
        lines.push(b'\n');
    }
    let target = durable_directory(root, target)?;
    publish(&target, &name, Cursor::new(lines), None)?;
    // The summary it replaces is removed once no query is reading.
    mark_summary_sweep(&target, true);
    Ok(())
}

/// Whether a completed day still waits for its summary. Queries start a
/// summary pass when one does, so days are summarised even while no
/// generator appends and starts the usual maintenance pass.
fn summaries_waiting(root: &Path, now: i64) -> bool {
    let today = now / DAY;
    UNSUMMARISED.days(root).is_ok_and(|days| {
        days.iter().any(|path| {
            path.file_name()
                .and_then(|n| n.to_string_lossy().parse::<i64>().ok())
                .is_none_or(|day| day < today)
        })
    })
}

/// Summarises every completed day that changed and has been quiet for `quiet`.
/// A day that fails stays pending.
fn summarise_pending(root: &Path, now: i64, quiet: Duration) -> Result<(), String> {
    let today = now / DAY;
    for path in UNSUMMARISED.days(root)? {
        let Some(day) = path.file_name().and_then(|n| n.to_string_lossy().parse::<i64>().ok()) else {
            UNSUMMARISED.mark(&path, false);
            continue;
        };
        let written = WRITTEN.lock().unwrap_or_else(|e| e.into_inner()).get(&path).copied();
        if day >= today || written.is_some_and(|at| at.elapsed() < quiet) {
            continue;
        }
        WRITTEN.lock().unwrap_or_else(|e| e.into_inner()).remove(&path);
        // Cleared first: an append to this day during the build marks it again.
        UNSUMMARISED.mark(&path, false);
        if !path.exists() {
            continue;
        }
        let name = path.parent().and_then(Path::file_name).unwrap_or_default();
        if let Err(e) = custom::with_stream(root, &name.to_string_lossy(), |s| summarise(root, s, day, &path)) {
            UNSUMMARISED.mark(&path, true);
            eprintln!("host metrics hourly summary {}: {e}", path.display());
        }
    }
    Ok(())
}

/// Whether the day needs no further sweeping.
fn sweep_day(day: &Path) -> Result<bool, String> {
    if !day.exists() {
        return Ok(true);
    }
    // A merge whose rename is not yet durable must not lose its sources.
    sync(day)?;
    let (_, replaced) = listing(day)?;
    let entries = match fs::read_dir(day) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(storage(e)),
    };
    let mut done = true;
    for entry in entries {
        let entry = entry.map_err(storage)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        if replaced.contains(&name) {
            fs::remove_dir_all(&path).map_err(storage)?;
        } else if name.starts_with('.') {
            let abandoned = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age >= ABANDONED);
            if !abandoned {
                // A writer may still own it.
                done = false;
            } else if path.is_dir() {
                fs::remove_dir_all(&path).map_err(storage)?;
            } else {
                fs::remove_file(&path).map_err(storage)?;
            }
        }
    }
    sync(day)?;
    Ok(done)
}

fn number(cell: &Option<Vec<u8>>, kind: &str) -> Option<f64> {
    let bytes = cell.as_ref()?;
    Some(match kind {
        DOUBLE => f64::from_be_bytes(bytes.as_slice().try_into().ok()?),
        INTEGER => f64::from(i32v(bytes)),
        _ => i64v(bytes) as f64,
    })
}

/// Ends a block's row stream once a query has been refused, so the rest of the
/// block is neither read nor decoded. The row reader stops at the next chunk.
struct Stoppable<'a, R>(R, &'a std::cell::RefCell<Option<String>>);

impl<R: Read> Read for Stoppable<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.1.borrow().is_some() {
            return Ok(0);
        }
        self.0.read(buffer)
    }
}

/// Averages of every numeric column per time bucket and series.
///
/// With `top: {"count": N, "by": [[column, "desc"|"asc"], ...]}` the answer no
/// longer grows with the number of series: `rows` holds only the series that
/// rank among the first N by the range average of one of the named columns,
/// `ranked` names those series per ranking (`column:direction`), `series` holds
/// the range average of every series, and `totals` holds per bucket the number
/// of series, the sum of their averages and, as `n_column`, how many series
/// reported each column.
fn query(root: &Path, body: &Value) -> Result<Value, String> {
    query_with(root, body, || crate::engine::memory::admit("/host-metrics/query"))
}

fn query_with(
    root: &Path,
    body: &Value,
    admit: impl FnMut() -> Result<(), String>,
) -> Result<Value, String> {
    let s = stream(body["stream"].as_str().unwrap_or_default())?;
    query_stream(root, body, s, admit)
}

fn query_stream(
    root: &Path,
    body: &Value,
    s: &Stream,
    mut admit: impl FnMut() -> Result<(), String>,
) -> Result<Value, String> {
    let start = body["start_us"].as_i64().ok_or("400 start_us")?;
    let end = body["end_us"].as_i64().ok_or("400 end_us")?;
    let bucket = body["bucket_us"].as_i64().ok_or("400 bucket_us")?;
    // A response row exists per interval and series, so the interval bounds the answer.
    if start < 0 || end <= start || bucket < 1_000_000 || (end - start) / bucket > MAX_INTERVALS {
        return Err("400 host metrics range".into());
    }
    // Series whose key contains one of these substrings are left out before aggregation.
    let mut exclude = vec![];
    for (column, parts) in body["exclude"].as_object().into_iter().flatten() {
        let key = s
            .keys
            .iter()
            .position(|k| s.columns[*k].0 == column)
            .ok_or("400 host metrics exclude")?;
        for part in parts.as_array().ok_or("400 host metrics exclude")? {
            let part = part.as_str().filter(|p| !p.is_empty());
            exclude.push((key, part.ok_or("400 host metrics exclude")?.to_owned()));
        }
    }
    let values: Vec<usize> = (1..s.columns.len())
        .filter(|i| s.columns[*i].1 != TEXT)
        .collect();
    let top = match body.get("top").filter(|v| !v.is_null()) {
        None => None,
        Some(top) => {
            let count = top["count"].as_u64().filter(|n| *n >= 1);
            let mut by = vec![];
            for rank in top["by"].as_array().ok_or("400 host metrics top")? {
                let column = values
                    .iter()
                    .position(|v| rank[0].as_str() == Some(s.columns[*v].0))
                    .ok_or("400 host metrics top")?;
                let descending = match rank[1].as_str() {
                    Some("desc") => true,
                    Some("asc") => false,
                    _ => return Err("400 host metrics top".into()),
                };
                by.push((column, descending));
            }
            Some((count.ok_or("400 host metrics top")? as usize, by))
        }
    };
    let mut groups = BTreeMap::<(i64, Vec<Option<String>>), Vec<(f64, u64)>>::new();
    // The answer holds one group per interval and series. It is bounded by the
    // store's memory budget, checked as the groups accumulate.
    // A refusal ends the scan: no further row, chunk, block or segment is read.
    let refused = std::cell::RefCell::new(None::<String>);
    let _shared = READERS.read().unwrap_or_else(|e| e.into_inner());
    // Adds one sample, or one summarised hour, to its interval and series.
    let mut add = |t: i64, key: Vec<Option<String>>, cells: &mut dyn Iterator<Item = Option<(f64, u64)>>| {
        if exclude.iter().any(|(k, part)| key[*k].as_ref().is_some_and(|v| v.contains(part))) {
            return;
        }
        let group = (t - t.rem_euclid(bucket), key);
        if !groups.contains_key(&group) && groups.len() % PRESSURE_CHECK == PRESSURE_CHECK - 1 {
            if let Err(e) = admit() {
                *refused.borrow_mut() = Some(e);
                return;
            }
        }
        let sums = groups.entry(group).or_insert_with(|| vec![(0., 0); values.len()]);
        for (sum, cell) in sums.iter_mut().zip(cells) {
            if let Some((v, n)) = cell {
                sum.0 += v;
                sum.1 += n;
            }
        }
    };
    // Reads `[lo, hi)` of one segment: samples, or a day's hourly summary.
    let mut read = |segment: &Path, lo: i64, hi: i64, summary: bool| -> Result<(), String> {
        if lo >= hi {
            return Ok(());
        }
        let scanned = monitor_segments::blocks(segment, Some(lo), Some(hi - 1), |schema, source| {
            let find = |name: &str, kind: &str| schema.iter().position(|(n, k)| n == name && k == kind);
            let time = find("time", TIME).ok_or("503 host metrics segment schema")?;
            let keys: Vec<Option<usize>> = s.keys.iter().map(|k| find(s.columns[*k].0, TEXT)).collect();
            // Per value column: where its value is, or where its sum and count are.
            let cells: Vec<(Option<usize>, Option<usize>, &str)> = values
                .iter()
                .map(|v| {
                    let (name, kind) = s.columns[*v];
                    if summary {
                        (find(&format!("sum_{name}"), DOUBLE), find(&format!("n_{name}"), BIGINT), DOUBLE)
                    } else {
                        (find(name, kind), None, kind)
                    }
                })
                .collect();
            codec::read_stream(Stoppable(source, &refused), |row| {
                // The rows left in the chunk that was being decoded.
                if refused.borrow().is_some() {
                    return;
                }
                let Some(t) = row[time].as_ref().map(|v| i64v(v)) else {
                    return;
                };
                if t < lo || t >= hi {
                    return;
                }
                let key = keys
                    .iter()
                    .map(|i| i.and_then(|i| row[i].as_ref()).map(|v| String::from_utf8_lossy(v).into_owned()))
                    .collect();
                let mut values = cells.iter().map(|(value, count, kind)| {
                    let v = value.and_then(|i| number(&row[i], kind))?;
                    match count {
                        None => Some((v, 1)),
                        Some(i) => number(&row[*i], BIGINT).map(|n| (v, n as u64)).filter(|(_, n)| *n > 0),
                    }
                });
                add(t, key, &mut values);
            });
            match &*refused.borrow() {
                Some(e) => Err(e.clone()),
                None => Ok(()),
            }
        });
        // The store's own refusal, not a storage failure.
        if let Some(e) = refused.borrow().clone() {
            return Err(e);
        }
        scanned.map(|_| ()).map_err(storage)
    };
    for (day, path) in days(root, s)? {
        let (lo, hi) = (start.max(day.saturating_mul(DAY)), end.min((day + 1).saturating_mul(DAY)));
        if lo >= hi {
            continue;
        }
        // Whole hours of a completed day come from its summary when it is current.
        let (first, last) = ((lo + HOUR - 1).div_euclid(HOUR) * HOUR, hi.div_euclid(HOUR) * HOUR);
        // One listing for both, so a segment published meanwhile is either in
        // both the row count and the raw reads, or in neither.
        let raw = visible(&path)?;
        let summary = if bucket % HOUR == 0 && first < last {
            current_summary(root, s, day, &raw)?
        } else {
            None
        };
        match summary {
            Some(summary) => {
                read(&summary, first, last, true)?;
                for segment in &raw {
                    read(segment, lo, first, false)?;
                    read(segment, last, hi, false)?;
                }
            }
            None => {
                for segment in &raw {
                    read(segment, lo, hi, false)?;
                }
            }
        }
    }
    let key_names = || s.keys.iter().map(|k| s.columns[*k].0);
    let value_names = || values.iter().map(|v| s.columns[*v].0);
    let average = |(sum, n): &(f64, u64)| if *n == 0 { Value::Null } else { json!(sum / *n as f64) };
    let columns: Vec<&str> = std::iter::once("time").chain(key_names()).chain(value_names()).collect();
    let mut answer = json!({"columns":columns});
    let mut shown = None;
    if let Some((count, by)) = top {
        let mut series = BTreeMap::<&Vec<Option<String>>, Vec<(f64, u64)>>::new();
        let mut totals = BTreeMap::<i64, (u64, Vec<(f64, u64)>)>::new();
        for ((time, key), sums) in &groups {
            let whole = series.entry(key).or_insert_with(|| vec![(0., 0); values.len()]);
            let total = totals.entry(*time).or_insert_with(|| (0, vec![(0., 0); values.len()]));
            total.0 += 1;
            for (i, (sum, n)) in sums.iter().enumerate() {
                whole[i].0 += sum;
                whole[i].1 += n;
                if *n > 0 {
                    total.1[i].0 += sum / *n as f64;
                    total.1[i].1 += 1;
                }
            }
        }
        let mut keep = BTreeSet::new();
        let mut ranked_out = serde_json::Map::new();
        for (column, descending) in by {
            let mut ranked: Vec<(f64, &Vec<Option<String>>)> = series
                .iter()
                .filter(|(_, sums)| sums[column].1 > 0)
                .map(|(key, sums)| (sums[column].0 / sums[column].1 as f64, *key))
                .collect();
            ranked.sort_by(|a, b| {
                let order = a.0.total_cmp(&b.0);
                if descending { order.reverse() } else { order }.then(a.1.cmp(b.1))
            });
            let chosen: Vec<&Vec<Option<String>>> = ranked.into_iter().take(count).map(|(_, key)| key).collect();
            ranked_out.insert(
                format!("{}:{}", s.columns[values[column]].0, if descending { "desc" } else { "asc" }),
                json!(chosen),
            );
            keep.extend(chosen.into_iter().cloned());
        }
        answer["ranked"] = Value::Object(ranked_out);
        let series_columns: Vec<&str> = key_names().chain(value_names()).collect();
        let series_rows: Vec<Vec<Value>> = series
            .iter()
            .map(|(key, sums)| key.iter().map(|k| json!(k)).chain(sums.iter().map(average)).collect())
            .collect();
        answer["series"] = json!({"columns":series_columns,"rows":series_rows});
        let counted: Vec<String> = value_names().map(|name| format!("n_{name}")).collect();
        let total_columns: Vec<&str> = ["time", "series"]
            .into_iter()
            .chain(value_names())
            .chain(counted.iter().map(String::as_str))
            .collect();
        let total_rows: Vec<Vec<Value>> = totals
            .iter()
            .map(|(time, (count, sums))| {
                // A sum over the series that reported the column; null when none did.
                [json!(time), json!(count)]
                    .into_iter()
                    .chain(sums.iter().map(|(sum, n)| if *n == 0 { Value::Null } else { json!(sum) }))
                    .chain(sums.iter().map(|(_, n)| json!(n)))
                    .collect()
            })
            .collect();
        answer["totals"] = json!({"columns":total_columns,"rows":total_rows});
        shown = Some(keep);
    }
    let rows: Vec<Value> = groups
        .iter()
        .filter(|((_, key), _)| shown.as_ref().is_none_or(|keep| keep.contains(key)))
        .map(|((time, key), sums)| {
            let mut row = vec![json!(time)];
            row.extend(key.iter().map(|k| json!(k)));
            row.extend(sums.iter().map(average));
            Value::Array(row)
        })
        .collect();
    answer["rows"] = Value::Array(rows);
    Ok(answer)
}

/// The time of the earliest stored sample of each stream, or null. Only the
/// first day that holds samples is read.
fn first(root: &Path) -> Result<Value, String> {
    let _shared = READERS.read().unwrap_or_else(|e| e.into_inner());
    let mut out = serde_json::Map::new();
    for s in &STREAMS {
        let mut earliest: Option<i64> = None;
        for (_, path) in days(root, s)? {
            for segment in visible(&path)? {
                monitor_segments::blocks(&segment, None, None, |schema, source| {
                    let time = schema
                        .iter()
                        .position(|(n, k)| n == "time" && k == TIME)
                        .ok_or("503 host metrics segment schema")?;
                    codec::read_stream(source, |row| {
                        if let Some(t) = row[time].as_ref().map(|v| i64v(v)) {
                            earliest = Some(earliest.map_or(t, |e| e.min(t)));
                        }
                    });
                    Ok(())
                })
                .map_err(storage)?;
            }
            if earliest.is_some() {
                break;
            }
        }
        out.insert(s.name.into(), json!(earliest));
    }
    Ok(Value::Object(out))
}

pub(crate) fn dispatch(root: &Path, path: &str, body: &[u8], readonly: bool) -> Result<Value, String> {
    if path == "/host-metrics/register" && body.len() > 32768 {
        return Err("413 monitoring definition".into());
    }
    let body: Value = serde_json::from_slice(body).map_err(|_| "400 JSON")?;
    match path {
        "/host-metrics/register" | "/host-metrics/custom/append" if readonly => Err("403 storage is read-only".into()),
        "/host-metrics/register" => custom::register(root, body),
        "/host-metrics/schemas" => custom::list(root),
        "/host-metrics/custom/append" => custom::append(root, &body),
        "/host-metrics/query" | "/host-metrics/custom/query" => {
            let answer = if path == "/host-metrics/query" { query(root, &body) } else { custom::query(root, &body) };
            // Tests start their maintenance passes themselves.
            if !readonly && !cfg!(test) && summaries_waiting(root, now_us()) && maintenance().is_some() {
                let root = root.to_owned();
                std::thread::spawn(move || {
                    let Some(_guard) = maintenance() else {
                        return;
                    };
                    if let Err(e) = summarise_pending(&root, now_us(), QUIET) {
                        eprintln!("host metrics hourly summary: {e}");
                    }
                });
            }
            answer
        }
        "/host-metrics/first" => first(root),
        "/host-metrics/append" if readonly => Err("403 storage is read-only".into()),
        "/host-metrics/append" => append(root, &body),
        _ => Err("404 host metrics operation".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: i64 = DAY / 24;

    fn temp(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("bt-host-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        root
    }

    fn host(time: i64, instance: &str, cpu: f64) -> Value {
        json!([time, instance, cpu, null, 4, null, 8192.0, null, null, null, null, 1000, null, null, null])
    }

    fn call(root: &Path, action: &str, body: Value) -> Result<Value, String> {
        dispatch(
            root,
            &format!("/host-metrics/{action}"),
            &serde_json::to_vec(&body).unwrap(),
            false,
        )
    }

    /// Appends without the background merge so tests control when it happens.
    fn write(root: &Path, body: Value) {
        let _maintenance = MAINTENANCE.lock().unwrap_or_else(|e| e.into_inner());
        call(root, "append", body).unwrap();
    }

    /// Other tests in this process may be reading; a sweep never waits for them.
    fn swept(root: &Path, retention_days: i64, now: i64) {
        while !sweep(root, retention_days, now).unwrap() {
            std::thread::yield_now();
        }
    }

    fn head(row: &Value) -> Value {
        json!(row.as_array().unwrap()[..3])
    }

    fn hosts(root: &Path, start: i64, end: i64, bucket: i64) -> Value {
        call(
            root,
            "query",
            json!({"stream":"system_metrics","start_us":start,"end_us":end,"bucket_us":bucket}),
        )
        .unwrap()
    }

    #[test]
    fn averages_each_series_per_bucket_and_ignores_missing_values() {
        let root = temp("average");
        let t = 20_000 * DAY;
        write(
            &root,
            json!({"system_metrics":[host(t, "a", 10.), host(t + 1_000_000, "a", 30.), host(t + 60_000_000, "a", 50.), host(t, "b", 5.)],
                   "containers":[[t, "a", "c1", "agent", "img", 2.5, 1024, "running"], [t + 1, "a", "c2", "agent", null, 7.5, null, "running"]]}),
        );
        let result = hosts(&root, t, t + HOUR, 60_000_000);
        assert_eq!(head(&result["columns"]), json!(["time", "instance_id", "cpu_percent"]));
        let rows = result["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(head(&rows[0]), json!([t, "a", 20.0]));
        assert_eq!(head(&rows[1]), json!([t, "b", 5.0]));
        assert_eq!(head(&rows[2]), json!([t + 60_000_000, "a", 50.0]));
        // load_1m was never reported; cpu_count is an integer column.
        assert_eq!(rows[0][3], Value::Null);
        assert_eq!(rows[0][4], 4.0);
        // The end is exclusive and the start inclusive.
        assert_eq!(hosts(&root, t + 1, t + 60_000_000, 60_000_000)["rows"].as_array().unwrap().len(), 1);
        let containers = call(
            &root,
            "query",
            json!({"stream":"containers","start_us":t,"end_us":t + HOUR,"bucket_us":HOUR}),
        )
        .unwrap();
        assert_eq!(
            containers,
            json!({"columns":["time","instance_id","container_name","cpu_percent","memory_usage_bytes"],
                   "rows":[[t,"a","agent",5.0,1024.0]]})
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn merged_segments_replace_their_sources_without_changing_results() {
        let root = temp("merge");
        let t = 20_000 * DAY;
        for i in 0..FAN_IN as i64 {
            write(&root, json!({"system_metrics":[host(t + i * 1_000_000, "a", i as f64)]}));
        }
        let day = root.join(DIRECTORY).join("system_metrics").join("20000");
        let before = hosts(&root, t, t + HOUR, 1_000_000);
        assert_eq!(before["rows"].as_array().unwrap().len(), FAN_IN);
        compact(&STREAMS[0], &day).unwrap();
        // Sources stay on disk until a sweep, yet are counted once.
        assert_eq!(fs::read_dir(&day).unwrap().count(), FAN_IN + 1);
        assert_eq!(visible(&day).unwrap().len(), 1);
        assert_eq!(hosts(&root, t, t + HOUR, 1_000_000), before);
        {
            // A running query keeps superseded segments in place.
            let _reader = READERS.read().unwrap();
            assert!(!sweep(&root, 0, t).unwrap());
            assert_eq!(fs::read_dir(&day).unwrap().count(), FAN_IN + 1);
        }
        swept(&root, 0, t);
        assert_eq!(fs::read_dir(&day).unwrap().count(), 1);
        assert_eq!(hosts(&root, t, t + HOUR, 1_000_000), before);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_sweep_removes_only_what_a_merge_names() {
        let root = temp("named");
        let t = 20_000 * DAY;
        for i in 0..FAN_IN as i64 {
            write(&root, json!({"system_metrics":[host(t + i * 1_000_000, "a", 1.)]}));
        }
        let day = root.join(DIRECTORY).join("system_metrics").join("20000");
        compact(&STREAMS[0], &day).unwrap();
        // Published after the merge and named by no record, like an append racing the sweep.
        write(&root, json!({"system_metrics":[host(t + HOUR, "late", 9.)]}));
        // A writer that is still packing owns its hidden directory.
        fs::create_dir(day.join(".staged-active")).unwrap();
        swept(&root, 0, t);
        let names: BTreeSet<String> = fs::read_dir(&day)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 3, "{names:?}");
        assert!(names.contains(".staged-active"));
        assert_eq!(names.iter().filter(|n| n.ends_with(MERGED)).count(), 1);
        let rows = hosts(&root, t, t + 2 * HOUR, HOUR)["rows"].clone();
        assert_eq!(head(&rows[1]), json!([t + HOUR, "late", 9.0]));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_damaged_merge_record_fails_the_query_instead_of_counting_twice() {
        let root = temp("record");
        let t = 20_000 * DAY;
        for i in 0..FAN_IN as i64 {
            write(&root, json!({"system_metrics":[host(t + i * 1_000_000, "a", 1.)]}));
        }
        let day = root.join(DIRECTORY).join("system_metrics").join("20000");
        compact(&STREAMS[0], &day).unwrap();
        let merged = visible(&day).unwrap().remove(0);
        fs::write(merged.join("replaces.json"), b"[").unwrap();
        let query = json!({"stream":"system_metrics","start_us":t,"end_us":t + HOUR,"bucket_us":HOUR});
        assert!(call(&root, "query", query.clone()).unwrap_err().starts_with("503"));
        fs::remove_file(merged.join("replaces.json")).unwrap();
        assert!(call(&root, "query", query).unwrap_err().starts_with("503"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unfinished_writes_are_invisible_and_series_can_be_excluded() {
        let root = temp("staged");
        let t = 20_000 * DAY;
        write(
            &root,
            json!({"containers":[[t, "a", "1", "traefik", null, 1.0, null, "running"], [t, "a", "2", "jmeter-run", null, 90.0, null, "running"]]}),
        );
        let day = root.join(DIRECTORY).join("containers").join("20000");
        // What a crash leaves behind: a staged segment without a seal.
        fs::create_dir(day.join(".staged-crashed")).unwrap();
        fs::write(day.join(".staged-crashed").join("seal.json"), b"").unwrap();
        let query = |exclude: Value| {
            call(
                &root,
                "query",
                json!({"stream":"containers","start_us":t,"end_us":t + HOUR,"bucket_us":HOUR,"exclude":exclude}),
            )
        };
        assert_eq!(query(json!({})).unwrap()["rows"].as_array().unwrap().len(), 2);
        let kept = query(json!({"container_name":["jmeter-", "k6-"]})).unwrap();
        assert_eq!(kept["rows"], json!([[t, "a", "traefik", 1.0, null]]));
        // Only series keys can be excluded, and an empty pattern would exclude everything.
        assert!(query(json!({"image":["x"]})).unwrap_err().starts_with("400"));
        assert!(query(json!({"container_name":[""]})).unwrap_err().starts_with("400"));
        // An interval far too small for its range is refused before any segment is read.
        let wide = json!({"stream":"containers","start_us":0,"end_us":30 * DAY,"bucket_us":1_000_000});
        assert!(call(&root, "query", wide).unwrap_err().starts_with("400"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_refused_query_stops_reading_and_keeps_the_refusal() {
        let root = temp("refused");
        let t = 20_000 * DAY;
        let rows = |from: i64| -> Vec<Value> {
            (from..from + PRESSURE_CHECK as i64)
                .map(|i| host(t + i * 1_000_000, "a", 1.))
                .collect()
        };
        write(&root, json!({"system_metrics":rows(0)}));
        write(&root, json!({"system_metrics":rows(PRESSURE_CHECK as i64)}));
        let day = root.join(DIRECTORY).join("system_metrics").join("20000");
        // Reading the second segment would fail: a refused query never opens it.
        let later = visible(&day).unwrap().remove(1);
        for entry in fs::read_dir(&later).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "breaktest-db") {
                fs::write(path, b"damaged").unwrap();
            }
        }
        let body = json!({"stream":"system_metrics","start_us":t,"end_us":t + 2 * PRESSURE_CHECK as i64 * 1_000_000,"bucket_us":1_000_000});
        let mut checks = 0;
        let error = query_with(&root, &body, || {
            checks += 1;
            Err("429 process memory pressure".into())
        })
        .unwrap_err();
        assert_eq!(error, "429 process memory pressure");
        assert_eq!(checks, 1);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_day_without_new_appends_is_still_merged() {
        let root = temp("quiet");
        let t = 20_000 * DAY;
        // No merge pass ran while the day was written.
        for i in 0..FAN_IN as i64 {
            write(&root, json!({"system_metrics":[host(t + i * 1_000_000, "a", 1.)]}));
        }
        let quiet = root.join(DIRECTORY).join("system_metrics").join("20000");
        assert_eq!(visible(&quiet).unwrap().len(), FAN_IN);
        // The next pass is triggered by another day.
        write(&root, json!({"system_metrics":[host(t + DAY, "a", 1.)]}));
        let _maintenance = MAINTENANCE.lock().unwrap_or_else(|e| e.into_inner());
        compact_pending(&root).unwrap();
        assert_eq!(visible(&quiet).unwrap().len(), 1);
        assert!(UNCOMPACTED.days(&root).unwrap().is_empty());
        // Nothing is pending, so a further pass leaves the day alone.
        let merged = visible(&quiet).unwrap();
        compact_pending(&root).unwrap();
        assert_eq!(visible(&quiet).unwrap(), merged);
        drop(_maintenance);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_fleet_query_returns_top_series_a_summary_and_totals() {
        let root = temp("fleet");
        let t = 20_000 * DAY;
        let minute = 60_000_000;
        // cpu: a = 10 then 30, b = 50, c = 5; c reports only in the first minute.
        write(
            &root,
            json!({"system_metrics":[host(t, "a", 10.), host(t + minute, "a", 30.), host(t, "b", 50.), host(t + minute, "b", 50.), host(t, "c", 5.)]}),
        );
        let query = |top: Value| {
            call(
                &root,
                "query",
                json!({"stream":"system_metrics","start_us":t,"end_us":t + HOUR,"bucket_us":minute,"top":top}),
            )
        };
        let result = query(json!({"count":1,"by":[["cpu_percent","desc"]]})).unwrap();
        // Only the busiest series is returned per bucket.
        let rows = result["rows"].as_array().unwrap();
        assert_eq!(rows.iter().map(head).collect::<Vec<_>>(), [json!([t, "b", 50.0]), json!([t + minute, "b", 50.0])]);
        // Every series keeps its average over the range.
        assert_eq!(head(&result["series"]["columns"]), json!(["instance_id", "cpu_percent", "load_1m"]));
        let series = result["series"]["rows"].as_array().unwrap();
        assert_eq!(
            series.iter().map(|r| json!(r.as_array().unwrap()[..2])).collect::<Vec<_>>(),
            [json!(["a", 20.0]), json!(["b", 50.0]), json!(["c", 5.0])]
        );
        // Totals count the series of each bucket and add their averages.
        assert_eq!(head(&result["totals"]["columns"]), json!(["time", "series", "cpu_percent"]));
        let totals = result["totals"]["rows"].as_array().unwrap();
        assert_eq!(head(&totals[0]), json!([t, 3, 65.0]));
        assert_eq!(head(&totals[1]), json!([t + minute, 2, 80.0]));
        // A column nobody reported has no total, and its count says so.
        assert_eq!(totals[0][3], Value::Null);
        let columns = result["totals"]["columns"].as_array().unwrap();
        let at = |name: &str| columns.iter().position(|c| c == name).unwrap();
        assert_eq!(totals[0][at("n_cpu_percent")], 3);
        assert_eq!(totals[0][at("n_load_1m")], 0);
        assert_eq!(totals[0][at("n_cpu_count")], 3);
        // The series the store chose, per ranking.
        assert_eq!(result["ranked"], json!({"cpu_percent:desc":[["b"]]}));
        // Several rankings keep the union; ascending picks the least.
        let both = query(json!({"count":1,"by":[["cpu_percent","desc"],["cpu_percent","asc"]]})).unwrap();
        let names: BTreeSet<&str> = both["rows"].as_array().unwrap().iter().map(|r| r[1].as_str().unwrap()).collect();
        assert_eq!(names, BTreeSet::from(["b", "c"]));
        assert_eq!(both["ranked"], json!({"cpu_percent:desc":[["b"]],"cpu_percent:asc":[["c"]]}));
        // A tie is broken by the series key, in byte order.
        write(&root, json!({"system_metrics":[host(t, "B", 50.), host(t + minute, "B", 50.)]}));
        let tied = query(json!({"count":1,"by":[["cpu_percent","desc"]]})).unwrap();
        assert_eq!(tied["ranked"], json!({"cpu_percent:desc":[["B"]]}));
        for bad in [
            json!({"count":0,"by":[]}),
            json!({"count":1}),
            json!({"count":1,"by":[["instance_id","desc"]]}),
            json!({"count":1,"by":[["cpu_percent","up"]]}),
        ] {
            assert!(query(bad).unwrap_err().starts_with("400"));
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn an_import_part_is_stored_once_even_after_a_merge() {
        let root = temp("import");
        let t = 20_000 * DAY;
        let part = json!({"import":"h1-0","system_metrics":[host(t, "a", 1.), host(t + DAY, "a", 2.)]});
        let result = call(&root, "append", part.clone()).unwrap();
        assert_eq!(result, json!({"accepted":2,"already_stored":0}));
        // Sent again, as after a crash before the sender recorded its progress.
        assert_eq!(call(&root, "append", part.clone()).unwrap(), json!({"accepted":0,"already_stored":2}));
        let day = root.join(DIRECTORY).join("system_metrics").join("20000");
        for i in 0..FAN_IN as i64 - 1 {
            write(&root, json!({"system_metrics":[host(t + (i + 1) * 1_000_000, "b", 1.)]}));
        }
        compact(&STREAMS[0], &day).unwrap();
        swept(&root, 0, t);
        assert!(!day.join("import-h1-0-i").exists());
        // Merged and its source removed: still recognised.
        assert_eq!(call(&root, "append", part).unwrap()["already_stored"], 2);
        let rows = hosts(&root, t, t + 2 * DAY, DAY)["rows"].clone();
        assert_eq!(rows.as_array().unwrap().len(), 3);
        assert_eq!(call(&root, "first", json!({})).unwrap(), json!({"system_metrics":t,"containers":null}));
        for key in [json!(""), json!("A"), json!("a/b"), json!(1)] {
            let bad = json!({"import":key,"system_metrics":[host(t, "a", 1.)]});
            assert!(call(&root, "append", bad).unwrap_err().starts_with("400"));
        }
        fs::remove_dir_all(root).unwrap();
    }

    /// Samples over three days, with gaps, missing values and two kinds of series.
    fn history(root: &Path, t: i64) {
        let mut hosts = vec![];
        let mut containers = vec![];
        for i in 0..(3 * 24 * 4) {
            let time = t + i * 15 * 60_000_000 + 7_000_000;
            for (n, name) in ["a", "b", "c"].iter().enumerate() {
                if (i + n as i64) % 7 == 0 {
                    continue;
                }
                // Halves add up exactly, so summarised and raw sums are equal to the bit.
                let cpu = ((i * 3 + n as i64 * 11) % 97) as f64 / 2.;
                let load = if i % 5 == 0 { Value::Null } else { json!((i % 9) as f64) };
                hosts.push(json!([time, name, cpu, load, 4, null, 8192.0, null, null, null, null, 1000 + i, null, null, null]));
                containers.push(json!([time, name, "id", "web", null, cpu, i * 10, "running"]));
                containers.push(json!([time, name, "id2", "k6-run", null, 1.5, 7, "running"]));
            }
        }
        write(root, json!({"system_metrics":hosts,"containers":containers}));
    }

    #[test]
    fn hourly_summaries_answer_exactly_as_the_samples_do() {
        let root = temp("summary");
        let t = 20_000 * DAY;
        history(&root, t);
        let queries = [
            // Whole days, hour and multi-hour intervals, ranges that start and end mid-hour.
            json!({"stream":"system_metrics","start_us":t,"end_us":t + 3 * DAY,"bucket_us":HOUR}),
            json!({"stream":"system_metrics","start_us":t + 17 * 60_000_000,"end_us":t + 2 * DAY + 5 * HOUR + 1,"bucket_us":6 * HOUR}),
            json!({"stream":"system_metrics","start_us":t + HOUR / 2,"end_us":t + 3 * DAY - HOUR / 3,"bucket_us":DAY,"top":{"count":2,"by":[["cpu_percent","desc"],["load_1m","asc"]]}}),
            json!({"stream":"containers","start_us":t + 5 * HOUR + 1,"end_us":t + 3 * DAY,"bucket_us":3 * HOUR,"exclude":{"container_name":["k6-"]}}),
            // Not a whole number of hours: always from the samples.
            json!({"stream":"system_metrics","start_us":t,"end_us":t + DAY,"bucket_us":300_000_000}),
        ];
        let before: Vec<Value> = queries.iter().map(|q| call(&root, "query", q.clone()).unwrap()).collect();
        {
            let _maintenance = MAINTENANCE.lock().unwrap_or_else(|e| e.into_inner());
            summarise_pending(&root, t + 3 * DAY + HOUR, Duration::ZERO).unwrap();
        }
        for (i, s) in STREAMS.iter().enumerate() {
            for day in 20_000..20_003 {
                let path = root.join(DIRECTORY).join(s.name).join(day.to_string());
                assert!(current_summary(&root, s, day, &visible(&path).unwrap()).unwrap().is_some(), "{} {day} {i}", s.name);
            }
        }
        let after: Vec<Value> = queries.iter().map(|q| call(&root, "query", q.clone()).unwrap()).collect();
        assert_eq!(before, after);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_summary_that_no_longer_matches_its_day_is_not_used_until_rebuilt() {
        let root = temp("stale");
        let t = 20_000 * DAY;
        write(&root, json!({"system_metrics":[host(t + HOUR, "a", 10.), host(t + DAY + HOUR, "a", 20.)]}));
        let day = root.join(DIRECTORY).join("system_metrics").join("20000");
        let summarised = |now: i64| {
            let _maintenance = MAINTENANCE.lock().unwrap_or_else(|e| e.into_inner());
            summarise_pending(&root, now, Duration::ZERO).unwrap();
        };
        // A day that was just written waits until it has been quiet.
        {
            let _maintenance = MAINTENANCE.lock().unwrap_or_else(|e| e.into_inner());
            summarise_pending(&root, t + DAY + 2 * HOUR, Duration::from_secs(3600)).unwrap();
        }
        assert!(current_summary(&root, &STREAMS[0], 20_000, &visible(&day).unwrap()).unwrap().is_none());
        // A query would start a pass for the completed day.
        assert!(summaries_waiting(&root, t + DAY + 2 * HOUR));
        // Today, 20001, is not summarised yet.
        summarised(t + DAY + 2 * HOUR);
        assert!(current_summary(&root, &STREAMS[0], 20_000, &visible(&day).unwrap()).unwrap().is_some());
        // Only today is left, which no query starts a pass for.
        assert!(!summaries_waiting(&root, t + DAY + 2 * HOUR));
        let today = root.join(DIRECTORY).join("system_metrics").join("20001");
        assert!(current_summary(&root, &STREAMS[0], 20_001, &visible(&today).unwrap()).unwrap().is_none());
        // A late sample for a completed day, as the history copy writes them.
        write(&root, json!({"system_metrics":[host(t + 2 * HOUR, "a", 30.)]}));
        assert!(current_summary(&root, &STREAMS[0], 20_000, &visible(&day).unwrap()).unwrap().is_none());
        let query = json!({"stream":"system_metrics","start_us":t,"end_us":t + DAY,"bucket_us":DAY});
        assert_eq!(head(&call(&root, "query", query.clone()).unwrap()["rows"][0]), json!([t, "a", 20.0]));
        summarised(t + DAY + 3 * HOUR);
        assert!(current_summary(&root, &STREAMS[0], 20_000, &visible(&day).unwrap()).unwrap().is_some());
        assert_eq!(head(&call(&root, "query", query).unwrap()["rows"][0]), json!([t, "a", 20.0]));
        // The replaced summary goes at the next sweep; a running query keeps it.
        let hourly = summary_day(&root, &STREAMS[0], 20_000);
        assert_eq!(summaries(&hourly).unwrap().len(), 2);
        swept(&root, 0, t + DAY);
        assert_eq!(summaries(&hourly).unwrap().len(), 1);
        // Retention removes a day's summary with its samples.
        swept(&root, 1, t + 3 * DAY);
        assert!(!hourly.exists() && !day.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retention_removes_only_whole_expired_days() {
        let root = temp("retention");
        let t = 20_000 * DAY;
        write(
            &root,
            json!({"system_metrics":[host(t, "a", 1.), host(t + DAY, "a", 2.), host(t + 3 * DAY, "a", 3.)]}),
        );
        let stream = root.join(DIRECTORY).join("system_metrics");
        assert_eq!(fs::read_dir(&stream).unwrap().count(), 3);
        // Zero keeps everything.
        swept(&root, 0, t + 30 * DAY);
        assert_eq!(fs::read_dir(&stream).unwrap().count(), 3);
        swept(&root, 2, t + 3 * DAY + HOUR);
        let rows = hosts(&root, t, t + 4 * DAY, DAY)["rows"].clone();
        assert_eq!(rows.as_array().unwrap().len(), 2);
        assert_eq!(rows[0][0], t + DAY);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn invalid_requests_are_refused_and_store_nothing() {
        let root = temp("invalid");
        let t = 20_000 * DAY;
        for rows in [
            json!([[t, "a"]]),
            json!([host(-1, "a", 1.)]),
            json!([[t, null, 1.0, null, 4, null, null, null, null, null, null, null, null, null, null]]),
            json!([[t, "a", "fast", null, 4, null, null, null, null, null, null, null, null, null, null]]),
            json!([[t, "a", 1.0, null, 4.5, null, null, null, null, null, null, null, null, null, null]]),
        ] {
            let error = call(&root, "append", json!({"system_metrics":rows})).unwrap_err();
            assert!(error.starts_with("400"), "{error}");
        }
        // A valid stream is not stored when another stream in the batch is refused.
        let mixed = json!({"system_metrics":[host(t, "a", 1.)],"containers":[[t, "a"]]});
        assert!(call(&root, "append", mixed).unwrap_err().starts_with("400"));
        assert!(!root.join(DIRECTORY).exists());
        assert!(call(&root, "query", json!({"stream":"other","start_us":0,"end_us":1,"bucket_us":1_000_000})).unwrap_err().starts_with("400"));
        assert!(call(&root, "query", json!({"stream":"containers","start_us":5,"end_us":5,"bucket_us":1_000_000})).unwrap_err().starts_with("400"));
        assert!(call(&root, "drop", json!({})).unwrap_err().starts_with("404"));
        assert_eq!(
            dispatch(&root, "/host-metrics/append", b"{}", true).unwrap_err(),
            "403 storage is read-only"
        );
        // A read-only store still answers queries, including for a dataset that does not exist.
        assert_eq!(
            dispatch(&root, "/host-metrics/query", br#"{"stream":"containers","start_us":0,"end_us":9,"bucket_us":1000000}"#, true).unwrap()["rows"],
            json!([])
        );
        fs::remove_dir_all(root).unwrap();
    }
}
