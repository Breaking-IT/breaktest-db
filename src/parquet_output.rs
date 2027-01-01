//! Snapshot writer shared by the embedded API and the remote export CLI.
//! Keep the Parquet dependency independent from the historical experiments.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use parquet::{
    basic::{Compression, ZstdLevel},
    data_type::{BoolType, ByteArray, ByteArrayType, DoubleType, FloatType, Int32Type, Int64Type},
    file::{metadata::KeyValue, properties::WriterProperties, writer::SerializedFileWriter},
    schema::parser::parse_message_type,
};
use serde_json::Value;
use std::{io::Write, sync::Arc};
type Result<T> = std::result::Result<T, String>;
pub(crate) type Field = (String, String, bool);
fn error(e: impl std::fmt::Display) -> String {
    format!("Parquet export: {e}")
}
fn physical(kind: &str) -> Result<(&'static str, &'static str)> {
    Ok(match kind {
        "timestamp_ms" | "timestamp_s" => ("INT64", "(TIMESTAMP(MILLIS,true))"),
        "timestamp_us" => ("INT64", "(TIMESTAMP(MICROS,true))"),
        "timestamp_ns" => ("INT64", "(TIMESTAMP(NANOS,true))"),
        "int16" => ("INT32", "(INT_16)"),
        "int32" => ("INT32", ""),
        "int64" => ("INT64", ""),
        "uint32" => ("INT32", "(UINT_32)"),
        "uint64" => ("INT64", "(UINT_64)"),
        "boolean" => ("BOOLEAN", ""),
        "float32" => ("FLOAT", ""),
        "float64" => ("DOUBLE", ""),
        "binary" => ("BYTE_ARRAY", ""),
        "text" | "uuid" | "uuid_v7" | "decimal" | "json" => ("BYTE_ARRAY", "(UTF8)"),
        _ => return Err(format!("unknown Parquet source type {kind}")),
    })
}

pub(crate) struct Output<'a, W: Write + Send> {
    writer: SerializedFileWriter<W>,
    fields: &'a [Field],
    rows: Vec<Vec<Value>>,
    bytes: usize,
}
impl<'a, W: Write + Send> Output<'a, W> {
    pub fn new(out: W, fields: &'a [Field]) -> Result<Self> {
        let mut schema = String::from("message breaktest { ");
        for (name, kind, optional) in fields {
            if !(1..=64).contains(&name.len())
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            {
                return Err("invalid export column".into());
            }
            let (ty, annotation) = physical(kind)?;
            let mode = if *optional { "OPTIONAL" } else { "REQUIRED" };
            schema.push_str(&format!("{mode} {ty} {name} {annotation}; "));
        }
        schema.push('}');
        let metadata = KeyValue::new(
            "breaktest.schema".into(),
            serde_json::to_string(fields).map_err(error)?,
        );
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![metadata]))
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1).map_err(error)?))
            .build();
        let writer = SerializedFileWriter::new(
            out,
            Arc::new(parse_message_type(&schema).map_err(error)?),
            Arc::new(props),
        )
        .map_err(error)?;
        Ok(Self {
            writer,
            fields,
            rows: Vec::new(),
            bytes: 0,
        })
    }
    pub fn row(&mut self, row: Vec<Value>) -> Result<()> {
        if row.len() != self.fields.len() {
            return Err("schema changed during export".into());
        }
        let mut bytes = std::mem::size_of_val(row.as_slice());
        for v in &row {
            bytes += match v {
                Value::String(s) => s.len(),
                Value::Object(_) | Value::Array(_) => serde_json::to_vec(v).map_err(error)?.len(),
                _ => 0,
            };
        }
        if self.rows.len() >= 8192 || self.bytes + bytes > 4 << 20 {
            self.flush()?;
        }
        self.bytes += bytes;
        self.rows.push(row);
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let mut group = self.writer.next_row_group().map_err(error)?;
        let mut levels = Vec::new();
        for (i, (name, kind, nullable)) in self.fields.iter().enumerate() {
            let mut column = group
                .next_column()
                .map_err(error)?
                .ok_or("missing Parquet column")?;
            levels.clear();
            if *nullable {
                levels.extend(self.rows.iter().map(|r| i16::from(!r[i].is_null())))
            }
            let values = self.rows.iter().map(|r| &r[i]).filter(|v| !v.is_null());
            macro_rules! batch {
                ($ty:ty,$convert:expr) => {{
                    let data = values
                        .map($convert)
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| format!("invalid {kind} value in {name}"))?;
                    if !nullable && data.len() != self.rows.len() {
                        return Err(format!("null in required column {name}"));
                    }
                    column
                        .typed::<$ty>()
                        .write_batch(&data, nullable.then_some(levels.as_slice()), None)
                        .map_err(error)?;
                }};
            }
            match kind.as_str() {
                "timestamp_s" => batch!(Int64Type, |v| v.as_i64()?.checked_mul(1000)),
                "timestamp_ms" | "timestamp_us" | "timestamp_ns" | "int64" => {
                    batch!(Int64Type, Value::as_i64)
                }
                "int16" | "int32" => batch!(Int32Type, |v| i32::try_from(v.as_i64()?).ok()),
                "uint32" => batch!(Int32Type, |v| Some(u32::try_from(v.as_u64()?).ok()? as i32)),
                "uint64" => batch!(Int64Type, |v| Some(v.as_u64()? as i64)),
                "float32" => batch!(FloatType, |v| Some(v.as_f64()? as f32)),
                "float64" => batch!(DoubleType, Value::as_f64),
                "boolean" => batch!(BoolType, Value::as_bool),
                "binary" => batch!(ByteArrayType, |v| Some(ByteArray::from(
                    STANDARD.decode(v.as_str()?).ok()?
                ))),
                "json" => batch!(ByteArrayType, |v| Some(ByteArray::from(
                    serde_json::to_vec(v).ok()?
                ))),
                _ => batch!(ByteArrayType, |v| Some(ByteArray::from(v.as_str()?))),
            }
            column.close().map_err(error)?;
        }
        group.close().map_err(error)?;
        self.rows.clear();
        self.bytes = 0;
        Ok(())
    }
    pub fn finish(mut self) -> Result<()> {
        self.flush()?;
        self.writer.close().map_err(error)?;
        Ok(())
    }
}
