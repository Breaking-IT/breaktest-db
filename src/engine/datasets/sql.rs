//! SQL is a frontend to generic datasets. A namespace contains independent
//! native datasets, so adding a table never invalidates a profile fingerprint.
use super::*;
use crate::engine::memory;
use sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer},
};
mod expr;
mod math;
mod indicator;
mod filters;
#[cfg(feature = "influx-native")]
mod influx;
#[cfg(feature = "run-sql")]
pub(crate) use select::{run_sql, RunInput};
#[cfg(feature = "pgwire")]
pub(crate) mod postgres;
pub(super) use filters::Filter;
mod relation;
mod schema;
mod select;
mod values;

// Studio receives untyped SQL results, including from remote servers. Resolve
// the projection before aliases hide time columns, without another query.
#[cfg(feature = "studio")]
pub(crate) fn studio_projection(sql: &str) -> Result<(String, Vec<usize>, Vec<Option<String>>)> {
    use expr::Expr;
    let mut p = Parser::new(sql)?;
    p.expect("select")?;
    p.eat("distinct");
    let items = p.list(Parser::item)?;
    p.expect("from")?;
    let mut times = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let is_time = |name: &str| name.rsplit('.').next() == Some("time");
        // Every table starts with time, and joined tables share its unit.
        let timestamp = match &item.expr {
            Expr::Star | Expr::Bucket(..) => true,
            Expr::Column(c) => is_time(c),
            Expr::Window(op, c, ..) => matches!(op.as_str(), "lag" | "lead") && is_time(c),
            Expr::Measure(op, c) => {
                matches!(op.as_str(), "min_time" | "max_time")
                    || matches!(op.as_str(), "min" | "max" | "first" | "last") && is_time(c)
            }
            _ => false,
        };
        if timestamp {
            times.push(i);
        }
    }
    // Resolve direct columns before aliases hide their names. A star
    // expands to the result schema. Expressions have no filter target.
    let sources = items
        .iter()
        .filter_map(|item| match &item.expr {
            Expr::Star => None,
            Expr::Column(c) => Some(c.rsplit('.').next().map(str::to_owned)),
            _ => Some(None),
        })
        .collect();
    Ok((p.name()?, times, sources))
}

fn directory(root: &Path, id: &str) -> PathBuf {
    root.join(".datasets").join(format!("dataset-{id}"))
}

pub(super) fn namespace(root: &Path, id: &str) -> Result<PathBuf> {
    let dir = directory(root, id);
    if dir.join("namespace-v1").try_exists().map_err(storage)? {
        Ok(dir)
    } else if dir.join("profile.json").is_file() {
        Err("409 existing dataset has an immutable profile".into())
    } else {
        Err("404 database".into())
    }
}

// Read names without opening writers, replaying WALs or loading block indexes.
fn list(root: &Path, label: &str) -> Result<Value> {
    let mut names = BTreeSet::new();
    let entries = match fs::read_dir(root.join(".datasets")) {
        Ok(it) => Some(it),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(storage(e)),
    };
    for entry in entries.into_iter().flatten() {
        let entry = entry.map_err(storage)?;
        if let Some(name) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.strip_prefix("dataset-"))
            && valid(name)
            && entry.file_type().map_err(storage)?.is_dir()
            && (entry.path().join("profile.json").is_file()
                || entry.path().join("namespace-v1").is_file())
        {
            if names.len() >= 100_000 {
                return Err("400 catalog result too large".into());
            }
            names.insert(name.to_owned());
        }
    }
    Ok(query_result(
        json!([label]),
        names.into_iter().map(|n| vec![Value::String(n)]).collect(),
        false,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    database: Option<&'a str>,
    sql: String,
}

impl Store {
    fn create_database(&self, root: &Path, id: &str) -> Result<Value> {
        let _guard = self.catalog.datasets.lock().unwrap();
        let dir = directory(root, id);
        if dir.try_exists().map_err(storage)? {
            return Err("409 database exists".into());
        }
        let parent = root.join(".datasets");
        fs::create_dir_all(&parent).map_err(storage)?;
        sync_directory(root).map_err(storage)?;
        let stage = parent.join(format!(".namespace-{id}"));
        fs::create_dir_all(&stage).map_err(storage)?;
        let marker = stage.join("namespace-v1");
        if !marker.exists() {
            write_json(&marker, &1)?;
        }
        sync_directory(&stage).map_err(storage)?;
        publish(stage, dir).map_err(storage)?;
        sync_directory(&parent).map_err(storage)?;
        Ok(json!({"created":id}))
    }

    fn sql_dataset(
        &self,
        root: &Path,
        id: &str,
        table: &str,
        readonly: bool,
    ) -> Result<Arc<Dataset>> {
        let catalog = self.catalog.datasets.lock().unwrap();
        let key = format!("{id}/{table}");
        if !readonly && let Some(d) = catalog.get(id).or_else(|| catalog.get(&key)) {
            return Ok(d.clone());
        }
        let base = directory(root, id);
        if base.join("namespace-v1").try_exists().map_err(storage)? {
            self.acquire(catalog, directory(&base, table), &key, readonly)
        } else {
            self.acquire(catalog, base, id, readonly)
        }
    }

    fn insert_rows(&self, d: &Dataset, table: &str, rows: Vec<Row>, bytes: usize) -> Result<Value> {
        drop(d.admit_append(d.state.lock().unwrap())?);
        let answer = d.append(table, rows, bytes)?;
        self.wake();
        Ok(answer)
    }

    pub(super) fn import_rows(
        &self,
        root: &Path,
        id: &str,
        bytes: &[u8],
        readonly: bool,
    ) -> Result<Value> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Batch {
            table: String,
            rows: Vec<Row>,
        }
        if readonly {
            return Err("403 read-only".into());
        }
        if bytes.len() > 8 << 20 {
            return Err("413 batch exceeds 8 MiB".into());
        }
        memory::admit("/ingest/batch")?;
        let batch: Batch = serde_json::from_slice(bytes).map_err(|_| "400 invalid import batch")?;
        if !valid(&batch.table) {
            return Err("400 invalid table".into());
        }
        let d = self.sql_dataset(root, id, &batch.table, false)?;
        self.insert_rows(&d, &batch.table, batch.rows, bytes.len())
    }

    #[cfg(feature = "csv")]
    pub(crate) fn export_csv(
        &self,
        root: &Path,
        id: &str,
        table: &str,
        readonly: bool,
        out: &mut dyn std::io::Write,
    ) -> Result<()> {
        if !valid(id) || !valid(table) {
            return Err("400 invalid database or table".into());
        }
        memory::admit("/query")?;
        let d = self.sql_dataset(root, id, table, readonly)?;
        let plan = d.plans.get(table).ok_or("400 unknown table")?;
        let fields = &d.profile.tables[table];
        let mut csv = crate::csv_output::Output::new(
            out,
            fields.iter().map(|f| f.0.as_str()),
            fields.iter().map(|f| f.1 == "json").collect(),
        )?;
        let mut count = 0usize;
        d.scan_snapshot(table, plan, 0, None, None, |row, _| {
            if count % 4096 == 0 {
                memory::admit("/query")?;
            }
            count += 1;
            csv.row(row)
        })?;
        csv.finish()
    }

    #[cfg(feature = "parquet-export")]
    pub(crate) fn export_parquet(
        &self,
        root: &Path,
        id: &str,
        table: &str,
        readonly: bool,
        out: &mut (dyn std::io::Write + Send),
    ) -> Result<()> {
        if !valid(id) || !valid(table) {
            return Err("400 invalid database or table".into());
        }
        memory::admit("/query")?;
        let d = self.sql_dataset(root, id, table, readonly)?;
        let plan = d.plans.get(table).ok_or("400 unknown table")?;
        let mut writer = crate::parquet_output::Output::new(out, &d.profile.tables[table])?;
        let mut n = 0usize;
        d.scan_snapshot(table, plan, 0, None, None, |row, _| {
            if n.is_multiple_of(4096) {
                memory::admit("/query")?;
            }
            n += 1;
            writer.row(row.clone())
        })?;
        writer.finish()
    }

    pub(crate) fn sql(
        &self,
        root: &Path,
        scope: Option<&str>,
        body: &[u8],
        readonly: bool,
        admin: bool,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        if body.len() > 65536 {
            return Err("413 SQL request exceeds 64 KiB".into());
        }
        memory::admit("/query")?;
        let req: Request =
            serde_json::from_slice(body).map_err(|_| "400 expected {sql, database?}")?;
        if scope.is_some() && req.database.is_some() {
            return Err("400 database already specified by route".into());
        }
        self.execute_sql(root, scope, req, body.len(), readonly, admin, wire)
    }

    #[cfg(feature = "influx-native")]
    fn snapshot_sql(&self, root: &Path, db: &str, sql: &str) -> Result<Value> {
        if sql.len() > 65536 {
            return Err("413 SQL request exceeds 64 KiB".into());
        }
        memory::admit("/query")?;
        self.execute_sql(
            root,
            Some(db),
            Request {
                database: None,
                sql: sql.into(),
            },
            sql.len(),
            true,
            false,
            None,
        )
    }

    fn execute_sql(
        &self,
        root: &Path,
        scope: Option<&str>,
        req: Request,
        bytes: usize,
        readonly: bool,
        admin: bool,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let id = scope.or(req.database);
        if id.is_some_and(|s| !valid(s)) {
            return Err("400 invalid database".into());
        }
        let mut p = Parser::new(&req.sql)?;
        if p.eat("show") {
            if p.eat("values") {
                let id = id.ok_or("400 select a database")?;
                return p.show_values(|table| self.sql_dataset(root, id, table, readonly));
            }
            if p.eat("databases") {
                p.end()?;
                if !admin || scope.is_some() {
                    return Err("403 database scope".into());
                }
                return list(root, "database");
            }
            p.expect("tables")?;
            p.end()?;
            let base = directory(root, id.ok_or("400 select a database")?);
            if base.join("namespace-v1").is_file() {
                return list(&base, "table");
            }
            if !base.is_dir() {
                return Err("404 database".into());
            }
            let profile: Profile =
                serde_json::from_slice(&fs::read(base.join("profile.json")).map_err(storage)?)
                    .map_err(storage)?;
            return Ok(query_result(
                json!(["table"]),
                profile
                    .tables
                    .into_keys()
                    .map(|n| vec![Value::String(n)])
                    .collect(),
                false,
            ));
        }
        if p.eat("create") {
            if readonly || !admin || scope.is_some() {
                return Err("403 read-only".into());
            }
            if p.eat("database") {
                let name = p.name()?;
                p.end()?;
                return self.create_database(root, &name);
            }
            p.expect("table")?;
            let id = id.ok_or("400 select a database")?;
            let db = namespace(root, id)?;
            let table = p.name()?;
            let columns = p.columns()?;
            p.end()?;
            let profile = json!({"version":1,"lifecycle":"continuous","tables":{(&table):columns},
                "settings":{"flush_ms":10000,"flush_rows":8192,"flush_bytes":1048576,"durable_writes":true}});
            return self.operation(
                &db,
                &table,
                &format!("{id}/{table}"),
                "create",
                &serde_json::to_vec(&profile).map_err(storage)?,
                false,
                None,
            );
        }
        let id = id.ok_or("400 select a database")?;
        if p.eat("describe") {
            let table = p.name()?;
            p.end()?;
            let d = self.sql_dataset(root, id, &table, readonly)?;
            let fields = d.profile.tables.get(&table).ok_or("400 unknown table")?;
            return Ok(json!({"columns":["column","type","nullable"],"rows":fields}));
        }
        if p.eat("alter") {
            if readonly || !admin || scope.is_some() {
                return Err("403 read-only".into());
            }
            p.expect("table")?;
            let table = p.name()?;
            p.expect("add")?;
            p.eat("column");
            let field = p.column()?;
            p.end()?;
            return self.add_column(root, id, &table, field);
        }
        if p.eat("insert") {
            if readonly || !admin || scope.is_some() {
                return Err("403 read-only".into());
            }
            p.expect("into")?;
            let table = p.name()?;
            let names = if p.eat("(") {
                let names = p.list(Parser::name)?;
                p.expect(")")?;
                Some(names)
            } else {
                None
            };
            p.expect("values")?;
            let d = self.sql_dataset(root, id, &table, false)?;
            let plan = d.plans.get(&table).ok_or("400 unknown table")?;
            let ticks = plan.time.0;
            let order = if let Some(names) = names {
                let mut indices = vec![];
                for name in names {
                    let i = plan
                        .columns
                        .iter()
                        .position(|(n, _)| n == &name)
                        .ok_or("400 unknown INSERT column")?;
                    if indices.contains(&i) {
                        return Err("400 duplicate INSERT column".into());
                    }
                    indices.push(i)
                }
                if !indices.contains(&0) {
                    return Err("400 INSERT requires time".into());
                }
                Some(indices)
            } else {
                None
            };
            let now = select::now(ticks)?;
            let rows = p.list(|p| {
                p.expect("(")?;
                if let Some(order) = &order {
                    let mut row = vec![Value::Null; plan.columns.len()];
                    for (pos, &i) in order.iter().enumerate() {
                        if pos > 0 {
                            p.expect(",")?;
                        }
                        row[i] = if i == 0 {
                            Value::from(p.instant(ticks, now)?)
                        } else {
                            p.literal()?
                        };
                    }
                    p.expect(")")?;
                    return Ok(row);
                }
                let mut row = vec![Value::from(p.instant(ticks, now)?)];
                while p.eat(",") {
                    row.push(p.literal()?);
                }
                p.expect(")")?;
                Ok(row)
            })?;
            p.end()?;
            return self.insert_rows(&d, &table, rows, bytes);
        }
        let explain = p.eat("explain");
        p.expect("select")?;
        let distinct = p.eat("distinct");
        let items = p.list(Parser::item)?;
        p.expect("from")?;
        let table = p.name()?;
        let dataset = self.sql_dataset(root, id, &table, readonly)?;
        let relation = p.relation(&table, &dataset, |other| {
            self.sql_dataset(root, id, other, readonly)
        })?;
        p.select(relation, items, distinct, explain, wire)
    }
}

// An allow-listed grammar with bounded expression depth. No arbitrary
// expressions handed to the storage engine. Consume the entire statement
// before executing any write.
struct Parser(std::iter::Peekable<std::vec::IntoIter<Token>>);
impl Parser {
    fn new(sql: &str) -> Result<Self> {
        if sql.len() > 16384 {
            return Err("413 SQL statement exceeds 16 KiB".into());
        }
        let mut tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
            .tokenize()
            .map_err(|e| format!("400 {e}"))?;
        tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
        if tokens.last() == Some(&Token::SemiColon) {
            tokens.pop();
        }
        if tokens.len() > 4096 || tokens.contains(&Token::SemiColon) {
            return Err("400 expected one statement of at most 4096 tokens".into());
        }
        Ok(Self(tokens.into_iter().peekable()))
    }
    fn eat(&mut self, word: &str) -> bool {
        self.0
            .next_if(|t| match t {
                Token::Word(w) => w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word),
                Token::LParen => word == "(",
                Token::RParen => word == ")",
                Token::Comma => word == ",",
                Token::Mul => word == "*",
                Token::Minus => word == "-",
                _ => false,
            })
            .is_some()
    }
    fn expect(&mut self, word: &str) -> Result<()> {
        if self.eat(word) {
            Ok(())
        } else {
            Err(format!("400 expected {word}"))
        }
    }
    fn name(&mut self) -> Result<String> {
        if let Some(Token::Word(w)) = self.0.next() {
            let name = if w.quote_style.is_none() {
                w.value.to_ascii_lowercase()
            } else {
                w.value
            };
            if valid(&name) {
                return Ok(name);
            }
        }
        Err("400 expected identifier (1-64 lowercase letters, digits or underscores)".into())
    }
    fn end(&mut self) -> Result<()> {
        if self.0.next().is_some() {
            Err("400 unexpected trailing SQL".into())
        } else {
            Ok(())
        }
    }
    fn list<T>(&mut self, mut parse: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut out = vec![parse(self)?];
        while self.eat(",") {
            out.push(parse(self)?);
        }
        Ok(out)
    }
    fn literal(&mut self) -> Result<Value> {
        if self.eat("null") {
            return Ok(Value::Null);
        }
        if self.eat("true") {
            return Ok(json!(true));
        }
        if self.eat("false") {
            return Ok(json!(false));
        }
        let negative = self.eat("-");
        match self.0.next() {
            Some(Token::SingleQuotedString(s)) if !negative => Ok(Value::String(s)),
            Some(Token::Word(w)) if w.quote_style == Some('"') => Err(
                "400 Double quotes identify columns. Use single quotes for text values, such as 'example'.".into(),
            ),
            Some(Token::Number(mut s, false)) => {
                if negative {
                    s.insert(0, '-');
                }
                serde_json::from_str::<serde_json::Number>(&s)
                    .map(Value::Number)
                    .map_err(|_| "400 invalid number".into())
            }
            _ => Err("400 expected literal".into()),
        }
    }
    fn columns(&mut self) -> Result<Vec<(String, String, bool)>> {
        self.expect("(")?;
        let fields = self.list(Parser::column)?;
        self.expect(")")?;
        Ok(fields)
    }
    fn column(&mut self) -> Result<(String, String, bool)> {
        let p = self;
        let name = p.name()?;
        let kind = p.name()?;
        let kind = match kind.as_str() {
            "timestamp" => "timestamp_us",
            "int" | "integer" => "int32",
            "bigint" => "int64",
            "smallint" => "int16",
            "double" => {
                p.eat("precision");
                "float64"
            }
            "float" => "float64",
            "real" => "float32",
            "bool" => "boolean",
            s => s,
        };
        let nullable = if p.eat("not") {
            p.expect("null")?;
            false
        } else {
            p.eat("null") || name != "time"
        };
        Ok((name, kind.to_owned(), nullable))
    }
}
