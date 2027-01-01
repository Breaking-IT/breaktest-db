//! Text value discovery for the SQL catalog and Studio. A page keeps the
//! smallest matching keys, so a unique value per row cannot exhaust memory.
use super::*;
use crate::engine::codec::adaptive::project;

const PAGE: usize = 256;
const PAGE_BYTES: usize = 64 << 10;

#[derive(Default)]
pub(super) struct Page {
    search: String,
    after: Option<String>,
    values: BTreeSet<String>,
    bytes: usize,
    more: bool,
}

impl Page {
    pub(super) fn add(&mut self, value: &str) {
        if self.after.as_deref().is_some_and(|last| value <= last)
            || (self.more && self.values.last().is_some_and(|max| value >= max.as_str()))
            || self.values.contains(value)
            || (!self.search.is_empty() && !value.to_lowercase().contains(&self.search))
        {
            return;
        }
        self.bytes += value.len();
        self.values.insert(value.to_owned());
        while self.values.len() > PAGE || (self.bytes > PAGE_BYTES && self.values.len() > 1) {
            self.bytes -= self.values.pop_last().unwrap().len();
            self.more = true;
        }
    }

    fn bytes(&mut self, value: &[u8]) -> Result<()> {
        self.add(std::str::from_utf8(value).map_err(storage)?);
        Ok(())
    }

    fn collect(&mut self, dataset: &Dataset, table: &str, column: &str) -> Result<()> {
        let plan = dataset.plans.get(table).ok_or("400 unknown table")?;
        let col = plan
            .columns
            .iter()
            .position(|(name, _)| name == column)
            .ok_or("400 unknown column")?;
        if plan.columns[col].1 != "text" {
            return Err("400 SHOW VALUES requires a text column".into());
        }
        let snapshot = dataset.snapshot(table);
        let width = plan.columns.len();
        let mut decoder = project::Decoder::streaming().map_err(storage)?;
        if let Some(index) = &snapshot.index {
            text_skip::visit_values(index, &dataset.root, table, width, col, &mut decoder, |v| {
                self.add(v)
            })?;
        }
        for path in &snapshot.paths {
            let Some(raw) = raw_segment(path, table)? else {
                continue;
            };
            segments::blocks(&raw, None, None, |schema, source| {
                memory::admit("/query")?;
                if schema != &plan.columns {
                    return Err(storage("unexpected dataset schema"));
                }
                decoder.scan(
                    project::Block::Segment(&projected::read_segment(source)?),
                    width,
                    1 << col,
                    |_, n, data| project::visit_text_values(data, n, |v| self.bytes(v)),
                )
            })?;
        }
        // Use the same committed + pending snapshot as SELECT. Read sealed
        // in-memory chunks by column without reconstructing the other fields.
        let frozen = snapshot.frozen.as_ref();
        for chunk in frozen
            .into_iter()
            .filter_map(|b| b.chunks.get(table))
            .flatten()
            .chain(&snapshot.chunks)
        {
            memory::admit("/query")?;
            for i in 0..chunk.len() {
                if let Some(v) = chunk.cell(col, i) {
                    self.bytes(v)?;
                }
            }
        }
        for row in frozen
            .into_iter()
            .filter_map(|b| b.rows.get(table))
            .flatten()
            .chain(&snapshot.active)
        {
            if let Some(value) = row[col].as_str() {
                self.add(value);
            }
        }
        Ok(())
    }
}

impl Parser {
    pub(super) fn show_values(
        self,
        dataset: impl FnOnce(&str) -> Result<Arc<Dataset>>,
    ) -> Result<Value> {
        self.value_page(|table, column, page| page.collect(dataset(table)?.as_ref(), table, column))
    }

    pub(super) fn value_page(
        mut self,
        collect: impl FnOnce(&str, &str, &mut Page) -> Result<()>,
    ) -> Result<Value> {
        let column = self.name()?;
        self.expect("from")?;
        let table = self.name()?;
        let mut page = Page::default();
        let string = |p: &mut Self| match p.literal()? {
            Value::String(s) => Ok(s),
            _ => Err(String::from("400 expected quoted text")),
        };
        if self.eat("containing") {
            page.search = string(&mut self)?.to_lowercase();
        }
        if self.eat("after") {
            page.after = Some(string(&mut self)?);
        }
        self.end()?;
        collect(&table, &column, &mut page)?;
        let rows = page
            .values
            .into_iter()
            .map(|s| vec![Value::String(s)])
            .collect();
        let mut result = query_result(json!([column]), rows, false);
        result["more"] = Value::Bool(page.more);
        Ok(result)
    }
}
