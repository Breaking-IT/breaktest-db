//! Stream monitoring partitions through the same BTC3 codec and block index as test results.
//! A segment is immutable once sealed. The tenant catalog owns atomic visibility and retention.
use super::*;
use super::datasets::types::{uuid,format_uuid};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::io::{BufRead, BufReader, BufWriter, Seek, SeekFrom};
pub(crate) type Schema = Vec<(String, String)>;

pub(super) fn cell(value: &Value, kind: &str) -> Result<Option<Vec<u8>>, String> {
    if value.is_null() {
        return Ok(None);
    }
    let bytes = match kind {
        "bigint" | "timestamp with time zone" => value
            .as_i64()
            .ok_or("expected integer")?
            .to_be_bytes()
            .to_vec(),
        "integer" => i32::try_from(value.as_i64().ok_or("expected integer")?)
            .map_err(|_| "integer overflow")?
            .to_be_bytes()
            .to_vec(),
        "double precision" => value
            .as_f64()
            .ok_or("expected float")?
            .to_be_bytes()
            .to_vec(),
        "boolean" => vec![u8::from(value.as_bool().ok_or("expected bool")?)],
        "smallint" => i16::try_from(value.as_i64().ok_or("expected integer")?).map_err(|_|"int16 overflow")?.to_be_bytes().to_vec(),
        "uint32" => u32::try_from(value.as_u64().ok_or("expected unsigned")?).map_err(|_|"uint32 overflow")?.to_be_bytes().to_vec(),
        "uint64" => value.as_u64().ok_or("expected unsigned")?.to_be_bytes().to_vec(),
        "real" => (value.as_f64().ok_or("expected float")? as f32).to_be_bytes().to_vec(),
        "uuid" | "uuid_v7" => uuid(value.as_str().ok_or("expected UUID")?,kind=="uuid_v7").ok_or("invalid UUID")?.to_vec(),
        "json" => serde_json::to_vec(value).map_err(|e|e.to_string())?,
        "binary" | "bytea" => STANDARD
            .decode(value.as_str().ok_or("expected base64")?)
            .map_err(|_| "invalid base64")?,
        "text" | "numeric" | "decimal" => value.as_str().ok_or("expected string")?.as_bytes().to_vec(),
        _ => return Err("unknown column type".into()),
    };
    Ok(Some(bytes))
}
pub(super) fn value(cell: Option<Vec<u8>>, kind: &str) -> Value {
    let Some(v) = cell else { return Value::Null };
    match kind {
        "bigint" | "timestamp with time zone" => json!(i64v(&v)),
        "integer" => json!(i32v(&v)),
        "double precision" => json!(f64::from_be_bytes(v.try_into().unwrap())),
        "boolean" => json!(v[0] != 0),
        "smallint" => json!(i16::from_be_bytes(v.try_into().unwrap())),
        "uint32" => json!(u32::from_be_bytes(v.try_into().unwrap())),
        "uint64" => json!(u64::from_be_bytes(v.try_into().unwrap())),
        "real" => json!(f32::from_be_bytes(v.try_into().unwrap()) as f64),
        "uuid" | "uuid_v7" => Value::String(format_uuid(&v)),
        "json" => serde_json::from_slice(&v).unwrap(),
        "binary" | "bytea" => json!(STANDARD.encode(v)),
        _ => Value::String(String::from_utf8(v).unwrap()),
    }
}
/// One row as the JSON values of its columns: timestamps as microseconds,
/// binary as base64, numerics as text.
pub(crate) type Rec = Vec<Value>;
/// Writes one immutable segment directory and seals it.
pub(crate) struct Writer {
    root: PathBuf,
    files: Files,
    schema: Schema,
    fingerprint: Finger,
    rows: Vec<Row>,
    bytes: usize,
    adaptive: bool,
}
impl Writer {
    pub(crate) fn create(root: &Path, schema: Schema) -> Result<Self, String> {
        if schema.is_empty() || schema.len() > 64 {
            return Err("invalid schema width".into());
        }
        fs::create_dir(root).map_err(|e| e.to_string())?;
        Ok(Self {
            root: root.into(),
            files: Files {
                shared_segments: true,
                segment: None,
                out: root.into(),
                mode: "breaktest-db".into(),
                level: 3,
                open: BTreeMap::new(),
                entries: vec![],
                schemas: BTreeMap::new(),
                blocks: vec![],
            },
            schema,
            fingerprint: Finger::default(),
            rows: Vec::new(),
            bytes: 0,
            adaptive: false,
        })
    }
    pub(crate) fn dataset(root: &Path, schema: Schema) -> Result<Self, String> {
        let mut writer = Self::create(root, schema)?;
        writer.adaptive = true;
        Ok(writer)
    }
    fn write_block(&mut self) {
        if self.adaptive {
            self.files.write_segment::<true>("rows", &self.rows, self.schema.clone());
        } else {
            self.files.write_block("rows", &self.rows, self.schema.clone());
        }
    }
    /// `weight` is the row's approximate size; a block closes at 8192 rows or 4 MiB.
    pub(crate) fn push(&mut self, vals: &[Value], weight: usize) -> Result<(), String> {
        if vals.len() != self.schema.len() {
            return Err("wrong row width".into());
        }
        let row: Row = vals
            .iter()
            .zip(&self.schema)
            .map(|(v, (_, k))| cell(v, k))
            .collect::<Result<_, _>>()?;
        self.bytes += weight;
        self.fingerprint.add(&row);
        self.rows.push(row);
        if self.rows.len() >= 8192 || self.bytes >= 4 << 20 {
            self.write_block();
            self.rows.clear();
            self.bytes = 0;
        }
        Ok(())
    }
    /// Returns the sealed fingerprint: the row count and the rows' multiset checksum.
    pub(crate) fn finish(mut self) -> Result<Value, String> {
        if !self.rows.is_empty() {
            self.write_block();
        }
        if !self.files.open.is_empty() {
            self.files.close("segment");
        }
        let index = self.files.persist_index();
        let fingerprint = self.fingerprint.value();
        let format = if self.adaptive {"breaktest-dataset-segment-v2"} else {"breaktest-monitor-segment-v1"};
        let manifest = json!({"format":format,"columns":self.schema,"fingerprint":fingerprint,"index":index});
        let mut marker =
            File::create_new(self.root.join("seal.json")).map_err(|e| e.to_string())?;
        serde_json::to_writer(&mut marker, &manifest).map_err(|e| e.to_string())?;
        marker
            .sync_all()
            .and_then(|_| crate::platform::sync_directory(&self.root))
            .map_err(|e| e.to_string())?;
        Ok(fingerprint)
    }
}
pub(super) fn pack(root: &Path, input: impl BufRead) -> Result<(), String> {
    let mut lines = input.lines();
    let header: Value = serde_json::from_str(
        &lines
            .next()
            .ok_or("missing schema")?
            .map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let schema: Schema =
        serde_json::from_value(header["columns"].clone()).map_err(|e| e.to_string())?;
    let mut writer = Writer::create(root, schema)?;
    for line in lines {
        let line = line.map_err(|e| e.to_string())?;
        let vals: Vec<Value> = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        writer.push(&vals, line.len())?;
    }
    writer.finish().map(|_| ())
}
/// The number of rows a sealed segment holds.
pub(crate) fn row_count(root: &Path) -> Result<u64, String> {
    let marker: Value =
        serde_json::from_reader(File::open(root.join("seal.json")).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    marker["fingerprint"]["rows"]
        .as_u64()
        .ok_or_else(|| "invalid segment seal".into())
}
/// Every row of a sealed segment, in stored order.
pub(crate) fn rows(
    root: &Path,
    visit: impl FnMut(Rec) -> Result<(), String>,
) -> Result<(), String> {
    range_rows(root, None, None, visit)
}

pub(crate) fn range_rows(
    root: &Path,
    lower: Option<i64>,
    upper: Option<i64>,
    mut visit: impl FnMut(Rec) -> Result<(), String>,
) -> Result<(), String> {
    let mut failed = None;
    blocks(root, lower, upper, |schema, source| {
        codec::read_stream(source, |row| {
            if failed.is_none() {
                let values = row.into_iter().zip(schema).map(|(v, (_, k))| value(v, k));
                failed = visit(values.collect()).err();
            }
        });
        failed.take().map_or(Ok(()), Err)
    })
    .map(|_| ())
}
/// Read selected columns from the blocks overlapping a half-open time window.
pub(crate) fn projected_rows(
    root: &Path,
    names: &[&str],
    start: i64,
    end: Option<i64>,
    mut visit: impl FnMut(&[Value]),
) -> Result<(), String> {
    let (_, schema, blocks) = index(root)?;
    let positions = names.iter().map(|name| schema.iter().position(|(n, _)| n == name))
        .collect::<Vec<_>>();
    let mut selected: Vec<_> = positions.iter().flatten().copied().collect();
    selected.sort_unstable();
    selected.dedup();
    let mapping: Vec<_> = positions.iter().map(|pos| pos.map(|p| selected.binary_search(&p).unwrap())).collect();
    for block in blocks {
        if block["max_time"].as_i64().is_some_and(|max| max < start)
            || end.zip(block["min_time"].as_i64()).is_some_and(|(end, min)| min >= end) {
            continue;
        }
        if !super::memory::sustain("/query") {
            return Err("process memory pressure".into());
        }
        let offset = block["offset"].as_u64().unwrap();
        let limit = offset.checked_add(block["length"].as_u64().unwrap()).ok_or("invalid block extent")?;
        codec::read_projected_range(&root.join(block["file"].as_str().unwrap()), offset, limit, &selected, |row| {
            let values: Vec<_> = row.into_iter().zip(&selected)
                .map(|(cell, &column)| value(cell, &schema[column].1)).collect();
            let projected: Vec<_> = mapping.iter().map(|position| position.map_or(Value::Null, |p| values[p].clone())).collect();
            visit(&projected);
        });
    }
    Ok(())
}

/// The seal, column schema and checked block index of a sealed segment.
fn index(root: &Path) -> Result<(Value, Schema, Vec<Value>), String> {
    let marker: Value =
        serde_json::from_reader(File::open(root.join("seal.json")).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    if marker["format"] != "breaktest-monitor-segment-v1" && marker["format"] != "breaktest-dataset-segment-v2" {
        return Err("invalid segment seal".into());
    }
    let schema: Schema =
        serde_json::from_value(marker["columns"].clone()).map_err(|e| e.to_string())?;
    // A segment without rows has no row index.
    if marker["fingerprint"]["rows"] == 0 {
        return Ok((marker, schema, Vec::new()));
    }
    let index = &marker["index"]["streams"]["rows"];
    if index["file"] != "index-rows.json.zstd" {
        return Err("invalid segment index name".into());
    }
    let data = fs::read(root.join("index-rows.json.zstd")).map_err(|e| e.to_string())?;
    if index["bytes"].as_u64() != Some(data.len() as u64) || index["sha256"] != hex::encode(Sha256::digest(&data)) {
        return Err("invalid segment index checksum".into());
    }
    let blocks: Vec<Value> =
        serde_json::from_reader(zstd::Decoder::new(&data[..]).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    for b in &blocks {
        let name = b["file"].as_str().ok_or("invalid file name")?;
        if !name.starts_with("segment-") || !name.ends_with(".breaktest-db") || name.contains('/') {
            return Err("invalid segment file name".into());
        }
        if b["offset"].as_u64().is_none() || b["length"].as_u64().is_none() {
            return Err("invalid segment extent".into());
        }
    }
    Ok((marker, schema, blocks))
}
/// Checks that a sealed segment can be read without decoding its rows: its
/// seal, its index checksum and every block extent the index refers to.
/// A restore copies regular files only, so links are refused here too.
pub(crate) fn readable(root: &Path) -> Result<(), String> {
    let size = |name: &str| -> Result<u64, String> {
        let meta = fs::symlink_metadata(root.join(name)).map_err(|e| format!("{name}: {e}"))?;
        if meta.is_file() { Ok(meta.len()) } else { Err(format!("{name} is not a regular file")) }
    };
    size("seal.json")?;
    let (marker, _, blocks) = index(root)?;
    if marker["fingerprint"]["rows"] != 0 {
        size("index-rows.json.zstd")?;
    }
    let mut sizes = std::collections::HashMap::new();
    for b in blocks {
        let name = b["file"].as_str().unwrap_or_default();
        let size = match sizes.get(name) {
            Some(size) => *size,
            None => *sizes.entry(name.to_owned()).or_insert(size(name)?),
        };
        let end = b["offset"].as_u64().unwrap_or(u64::MAX).checked_add(b["length"].as_u64().unwrap_or(u64::MAX));
        if end.is_none_or(|end| end > size) {
            return Err(format!("{name} is shorter than its index"));
        }
    }
    Ok(())
}
pub(super) fn blocks(
    root: &Path,
    lower: Option<i64>,
    upper: Option<i64>,
    visit: impl FnMut(&Schema, std::io::Take<File>) -> Result<(), String>,
) -> Result<Value, String> {
    ordered_blocks(root, lower, upper, false, |_, _| true, visit)
}

pub(super) fn ordered_blocks(
    root: &Path,
    lower: Option<i64>,
    upper: Option<i64>,
    reverse: bool,
    select: impl Fn(i64, i64) -> bool,
    mut visit: impl FnMut(&Schema, std::io::Take<File>) -> Result<(), String>,
) -> Result<Value, String> {
    let (marker, schema, mut blocks) = index(root)?;
    if reverse { blocks.reverse(); }
    for b in blocks {
        if lower.zip(b["max_time"].as_i64()).is_some_and(|(l, max)| max < l)
            || upper.zip(b["min_time"].as_i64()).is_some_and(|(u, min)| min > u)
            || !select(b["min_time"].as_i64().unwrap_or(i64::MIN), b["max_time"].as_i64().unwrap_or(i64::MAX))
        {
            continue;
        }
        let name = b["file"].as_str().unwrap_or_default();
        let mut f = File::open(root.join(name)).map_err(|e| e.to_string())?;
        f.seek(SeekFrom::Start(b["offset"].as_u64().unwrap_or_default())).map_err(|e| e.to_string())?;
        let source = f.take(b["length"].as_u64().unwrap_or_default());
        visit(&schema, source)?;
    }
    Ok(marker["fingerprint"].clone())
}
pub(super) fn scan(
    root: &Path,
    lower: Option<i64>,
    upper: Option<i64>,
    mut output: impl Write,
    mode: &str,
    projection: u128,
) -> Result<(), String> {
    let mut fingerprint = Finger::default();
    let expected = blocks(root, lower, upper, |schema, source| {
        if mode == "arrow" {
            codec::arrow_buffers(source, schema, projection, &mut output)
                .map_err(|e| e.to_string())?;
        } else {
            codec::read_stream(source, |row| {
                if mode == "verify" {
                    fingerprint.add(&row);
                } else {
                    let values: Vec<_> = row
                        .into_iter()
                        .zip(schema)
                        .map(|(v, (_, k))| value(v, k))
                        .collect();
                    serde_json::to_writer(&mut output, &values).unwrap();
                    writeln!(output).unwrap();
                }
            });
        }
        Ok(())
    })?;
    if mode == "verify" && fingerprint.value() != expected {
        return Err("segment row fingerprint mismatch".into());
    }
    Ok(())
}
pub(crate) fn run(args: &[String]) -> Result<(), String> {
    let root = Path::new(args.get(1).ok_or("missing segment directory")?);
    match args.first().map(String::as_str) {
        Some("pack") => pack(root, BufReader::new(std::io::stdin().lock())),
        Some("scan") | Some("arrow") | Some("verify") => scan(
            root,
            args.get(2).and_then(|v| v.parse().ok()),
            args.get(3).and_then(|v| v.parse().ok()),
            BufWriter::new(std::io::stdout().lock()),
            &args[0],
            u128::MAX,
        ),
        _ => Err("expected monitor-segment pack|scan|verify DIRECTORY".into()),
    }
}
