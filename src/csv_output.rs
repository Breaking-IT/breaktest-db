//! CSV dialect shared by raw snapshots and tabular SQL results.
use serde_json::Value;
use std::io::Write;

pub(crate) struct Output<'a> {
    writer: csv::Writer<&'a mut dyn Write>,
    json: Vec<bool>,
    buffer: Vec<u8>,
}

fn error(e: impl std::fmt::Display) -> String {
    format!("503 CSV output: {e}")
}

impl<'a> Output<'a> {
    pub fn new(
        out: &'a mut dyn Write,
        names: impl Iterator<Item = impl AsRef<[u8]>>,
        json: Vec<bool>,
    ) -> Result<Self, String> {
        let mut writer = csv::WriterBuilder::new()
            .buffer_capacity(65536)
            .from_writer(out);
        writer.write_record(names).map_err(error)?;
        Ok(Self {
            writer,
            json,
            buffer: Vec::new(),
        })
    }
    pub fn row(&mut self, row: &[Value]) -> Result<(), String> {
        for (i, v) in row.iter().enumerate() {
            let bytes = match v {
                Value::Null => br"\N".as_slice(),
                Value::String(s) if self.json.get(i) != Some(&true) => {
                    // A leading backslash is escaped to distinguish literal \N from NULL.
                    if s.starts_with('\\') {
                        self.buffer.clear();
                        self.buffer.push(b'\\');
                        self.buffer.extend_from_slice(s.as_bytes());
                        &self.buffer
                    } else {
                        s.as_bytes()
                    }
                }
                _ => {
                    self.buffer.clear();
                    serde_json::to_writer(&mut self.buffer, v).map_err(error)?;
                    &self.buffer
                }
            };
            self.writer.write_field(bytes).map_err(error)?;
        }
        self.writer.write_record(None::<&[u8]>).map_err(error)
    }
    pub fn finish(mut self) -> Result<(), String> {
        self.writer.flush().map_err(error)
    }
}
