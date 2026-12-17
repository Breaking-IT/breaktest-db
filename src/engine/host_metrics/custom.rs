//! Installation-scoped, immutable continuous schemas. The containing directory
//! is the publication unit, including its definition even before the first row.
use super::*;
use serde::{Deserialize, Serialize};

const VERSION: u32 = 1;
const MAX_SCHEMAS: usize = 256;
const MARKER: &str = "schema.json";
static REGISTER: Mutex<()> = Mutex::new(());

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    role: String,
    nullable: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    name: String,
    columns: Vec<Column>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Schema {
    version: u32,
    digest: String,
    name: String,
    columns: Vec<Column>,
}

fn identifier(s: &str) -> bool {
    s.len() <= 63
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

fn valid_name(name: &str) -> bool {
    name.strip_prefix("custom.").is_some_and(identifier)
}

fn physical(kind: &str) -> Option<&'static str> {
    match kind {
        "timestamp_us" => Some(TIME),
        "text" => Some(TEXT),
        "int32" => Some(INTEGER),
        "int64" => Some(BIGINT),
        "float64" => Some(DOUBLE),
        _ => None,
    }
}

impl Definition {
    fn compile(self) -> Result<Schema, String> {
        if !valid_name(&self.name) || crate::schema::builtins().get(&self.name).is_some() {
            return Err("400 expected custom.<identifier>".into());
        }
        let mut names = BTreeSet::new();
        let mut summary_names = BTreeSet::new();
        let mut dimensions = 0;
        let mut gauges = 0;
        for (i, c) in self.columns.iter().enumerate() {
            if !identifier(&c.name) || !names.insert(&c.name) {
                return Err("400 invalid or duplicate column".into());
            }
            match (i, c.role.as_str(), physical(&c.kind)) {
                (0, "time", Some(TIME)) if c.name == "time" && !c.nullable => (),
                (1.., "dimension", Some(TEXT)) if gauges == 0 && !c.nullable => {
                    summary_names.insert(c.name.clone());
                    dimensions += 1;
                }
                (1.., "gauge", Some(INTEGER | BIGINT | DOUBLE)) => {
                    for prefix in ["n_", "sum_"] {
                        if !summary_names.insert(format!("{prefix}{}", c.name)) {
                            return Err("400 ambiguous summary column".into());
                        }
                    }
                    gauges += 1;
                }
                _ => return Err("400 expected time, text dimensions, numeric gauges".into()),
            }
        }
        // The hourly layout stores a sum and count for every gauge.
        if !(1..=8).contains(&dimensions) || gauges == 0 || 1 + dimensions + 2 * gauges > 64 {
            return Err("400 invalid dimension count or summary width".into());
        }
        let canonical = serde_json::to_vec(&(VERSION, &self)).map_err(storage)?;
        Ok(Schema {
            version: VERSION,
            digest: hex::encode(Sha256::digest(canonical)),
            name: self.name,
            columns: self.columns,
        })
    }
}

impl Schema {
    fn with_stream<T>(&self, f: impl FnOnce(&Stream) -> T) -> T {
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|c| (c.name.as_str(), physical(&c.kind).unwrap()))
            .collect();
        let keys: Vec<_> = self
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| (c.role == "dimension").then_some(i))
            .collect();
        f(&Stream {
            name: &self.name,
            columns: &columns,
            keys: &keys,
        })
    }
}

fn load(root: &Path, name: &str) -> Result<Schema, String> {
    if !valid_name(name) {
        return Err("400 custom stream name".into());
    }
    let path = root.join(DIRECTORY).join(name);
    if !path.try_exists().map_err(storage)? {
        return Err("404 unknown custom stream".into());
    }
    let bytes = fs::read(path.join(MARKER)).map_err(storage)?;
    let saved: Schema = serde_json::from_slice(&bytes).map_err(storage)?;
    let invalid = "503 invalid stored monitoring schema";
    if saved.name != name || saved.version != VERSION {
        return Err(invalid.into());
    }
    let schema = Definition {
        name: saved.name,
        columns: saved.columns,
    }
    .compile()
    .map_err(|_| invalid)?;
    if saved.digest != schema.digest {
        return Err(invalid.into());
    }
    Ok(schema)
}

fn names(root: &Path) -> Result<Vec<String>, String> {
    let entries = match fs::read_dir(root.join(DIRECTORY)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(storage(e)),
    };
    let mut names = vec![];
    for entry in entries {
        let entry = entry.map_err(storage)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if valid_name(&name) && entry.file_type().map_err(storage)?.is_dir() {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

pub(super) fn list(root: &Path) -> Result<Value, String> {
    let schemas = names(root)?
        .iter()
        .map(|name| load(root, name))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(json!({"schemas":schemas}))
}

pub(super) fn register(root: &Path, body: Value) -> Result<Value, String> {
    let definition: Definition =
        serde_json::from_value(body).map_err(|_| "400 custom definition")?;
    let schema = definition.compile()?;
    let _guard = REGISTER.lock().unwrap_or_else(|e| e.into_inner());
    let parent = durable_directory(root, root.join(DIRECTORY))?;
    let dir = parent.join(&schema.name);
    if dir.try_exists().map_err(storage)? {
        if load(root, &schema.name)?.digest != schema.digest {
            return Err("409 immutable monitoring schema".into());
        }
        sync(&parent)?;
        return Ok(json!(schema));
    }
    if names(root)?.len() >= MAX_SCHEMAS {
        return Err("409 monitoring schema limit".into());
    }
    let stage = parent.join(format!(".register-{}", segment_name()));
    fs::create_dir(&stage).map_err(storage)?;
    let publish = (|| {
        let mut file = File::create_new(stage.join(MARKER)).map_err(storage)?;
        serde_json::to_writer(&mut file, &schema).map_err(storage)?;
        file.sync_all().map_err(storage)?;
        sync(&stage)?;
        fs::rename(&stage, dir).map_err(storage)?;
        sync(&parent)
    })();
    if publish.is_err() {
        let _ = fs::remove_dir_all(stage);
    }
    publish?;
    Ok(json!(schema))
}

// Resolve a maintenance job from its stream directory, including after restart.
pub(super) fn with_stream<T>(
    root: &Path,
    name: &str,
    f: impl FnOnce(&Stream) -> Result<T, String>,
) -> Result<T, String> {
    if valid_name(name) {
        load(root, name)?.with_stream(f)
    } else {
        f(stream(name)?)
    }
}

pub(super) fn all_names(root: &Path) -> Result<Vec<String>, String> {
    let mut result = names(root)?;
    result.extend(STREAMS.iter().map(|s| s.name.to_owned()));
    Ok(result)
}

fn resolve(root: &Path, body: &Value) -> Result<Schema, String> {
    let schema = load(root, body["name"].as_str().ok_or("400 custom stream name")?)?;
    if body["version"] != VERSION || body["digest"] != schema.digest {
        return Err("409 monitoring schema mismatch".into());
    }
    Ok(schema)
}

pub(super) fn append(root: &Path, body: &Value) -> Result<Value, String> {
    let schema = resolve(root, body)?;
    let rows = body["rows"].as_array().ok_or("400 expected rows")?;
    if rows.is_empty() || rows.len() > 65536 {
        return Err("400 custom batch size".into());
    }
    let mut days = BTreeSet::new();
    for row in rows {
        let cells = row.as_array().ok_or("400 expected row")?;
        let t = cells
            .first()
            .and_then(Value::as_i64)
            .filter(|t| (0..=i64::MAX - DAY).contains(t))
            .ok_or("400 custom timestamp")?;
        days.insert(t / DAY);
        if days.len() > 32 {
            return Err("400 too many days in batch".into());
        }
        for (v, c) in cells.iter().zip(&schema.columns) {
            if (!c.nullable && v.is_null()) || v.as_str().is_some_and(|s| s.len() > 1024) {
                return Err("400 custom column value".into());
            }
        }
    }
    // Never pass a custom writer's retention setting into built-in host cleanup.
    if body.get("retention_days").is_some() {
        return Err("400 custom retention unsupported".into());
    }
    schema.with_stream(|s| append_streams(root, body, [(s, &body["rows"])]))
}

pub(super) fn query(root: &Path, body: &Value) -> Result<Value, String> {
    let schema = resolve(root, body)?;
    schema.with_stream(|s| {
        query_stream(root, body, s, || {
            crate::engine::memory::admit("/host-metrics/query")
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> PathBuf {
        let path = std::env::temp_dir().join(format!("monitor-custom-{}", segment_name()));
        fs::create_dir(&path).unwrap();
        path
    }

    fn definition() -> Value {
        json!({"name":"custom.queue","columns":[
            {"name":"time","type":"timestamp_us","role":"time","nullable":false},
            {"name":"queue","type":"text","role":"dimension","nullable":false},
            {"name":"depth","type":"int32","role":"gauge","nullable":true}
        ]})
    }

    #[test]
    fn registration_is_immutable_scoped_and_checked() {
        let root = root();
        for name in [
            "requests_raw",
            "containers",
            "custom../escape",
            "custom.",
            "custom.A",
        ] {
            let mut d = definition();
            d["name"] = json!(name);
            assert!(register(&root, d).is_err());
        }
        for (i, key, value) in [
            (0, "nullable", json!(true)),
            (1, "name", json!("time")),
            (1, "name", json!("sum_depth")),
            (2, "type", json!("text")),
            (2, "role", json!("counter")),
        ] {
            let mut d = definition();
            d["columns"][i][key] = value;
            assert!(register(&root, d).is_err());
        }
        assert_eq!(list(&root).unwrap(), json!({"schemas":[]}));
        let schema = register(&root, definition()).unwrap();
        assert_eq!(register(&root, definition()).unwrap(), schema);
        assert_eq!(list(&root).unwrap()["schemas"], json!([schema]));
        let mut changed = definition();
        changed["columns"][2]["nullable"] = json!(false);
        assert!(register(&root, changed).unwrap_err().starts_with("409"));
        for op in ["register", "custom/append"] {
            assert!(
                dispatch(&root, &format!("/host-metrics/{op}"), b"{}", true)
                    .unwrap_err()
                    .starts_with("403")
            );
        }
        let other = self::root();
        assert!(resolve(&other, &schema).is_err());
        fs::remove_dir_all(other).unwrap();
        let marker = root.join(DIRECTORY).join("custom.queue").join(MARKER);
        fs::write(marker, b"{}").unwrap();
        assert!(list(&root).unwrap_err().starts_with("503"));
        assert!(register(&root, definition()).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn validates_whole_batch_before_publishing_and_rejects_stale_handles() {
        let root = root();
        let mut body = register(&root, definition()).unwrap();
        for bad in [
            json!([1, "a"]),
            json!([1, null, 3]),
            json!([1, "a", 1.5]),
            json!([1, "b", 2147483648_i64]),
            json!([-1, "a", 3]),
        ] {
            body["rows"] = json!([[0, "a", 2], bad]);
            assert!(append(&root, &body).unwrap_err().starts_with("400"));
        }
        body["rows"] = json!([[0, "a", 2]]);
        for key in ["version", "digest"] {
            let mut bad = body.clone();
            bad[key] = json!(2);
            assert!(append(&root, &bad).unwrap_err().starts_with("409"));
            assert!(query(&root, &bad).unwrap_err().starts_with("409"));
        }
        assert!(named_days(&root, "custom.queue").unwrap().is_empty());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn custom_days_merge_summarise_and_survive_host_retention() {
        let root = root();
        let _guard = MAINTENANCE.lock().unwrap_or_else(|e| e.into_inner());
        let mut body = register(&root, definition()).unwrap();
        let t = 20000 * DAY;
        body["start_us"] = json!(t);
        body["end_us"] = json!(t + HOUR);
        body["bucket_us"] = json!(HOUR);
        for i in 0..FAN_IN {
            body["rows"] = json!([[t + i as i64, "a", i], [t, "a", null]]);
            append(&root, &body).unwrap();
        }
        let expected = json!([[t, "a", 7.5]]);
        assert_eq!(query(&root, &body).unwrap()["rows"], expected);
        compact_pending(&root).unwrap();
        let path = root.join(DIRECTORY).join("custom.queue").join("20000");
        assert_eq!(visible(&path).unwrap().len(), 1);
        summarise_pending(&root, t + DAY, Duration::ZERO).unwrap();
        with_stream(&root, "custom.queue", |s| {
            assert!(current_summary(&root, s, 20000, &visible(&path)?)?.is_some());
            Ok(())
        })
        .unwrap();
        assert_eq!(query(&root, &body).unwrap()["rows"], expected);
        body["rows"] = json!([[t, "a", 16]]);
        append(&root, &body).unwrap();
        summarise_pending(&root, t + DAY, Duration::ZERO).unwrap();
        while !sweep(&root, 1, t + 3 * DAY).unwrap() {
            std::thread::yield_now();
        }
        assert_eq!(query(&root, &body).unwrap()["rows"], json!([[t, "a", 8.0]]));
        fs::remove_dir_all(root).unwrap();
    }
}
