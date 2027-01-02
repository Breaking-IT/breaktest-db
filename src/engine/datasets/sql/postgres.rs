//! Describe a PostgreSQL statement using the SQL grammar and DESCRIBE,
//! without executing it or inferring types from the first row.
use super::*;
use expr::Expr;

pub(crate) const BOOL: u32 = 16;
pub(crate) const INT8: u32 = 20;
pub(crate) const INT2: u32 = 21;
pub(crate) const INT4: u32 = 23;
pub(crate) const TEXT: u32 = 25;
pub(crate) const FLOAT4: u32 = 700;
pub(crate) const FLOAT8: u32 = 701;
pub(crate) type Columns = Vec<(String, u32)>;

fn oid(kind: &str) -> u32 {
    match kind {
        "int16" => INT2,
        "int32" => INT4,
        "int64" | "uint32" | "timestamp_s" | "timestamp_ms" | "timestamp_us" | "timestamp_ns" => {
            INT8
        }
        "boolean" => BOOL,
        "float32" => FLOAT4,
        "float64" => FLOAT8,
        _ => TEXT,
    }
}
fn column(columns: &Columns, name: &str) -> Result<u32> {
    columns
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, ty)| *ty)
        .ok_or_else(|| format!("unknown column {name}"))
}

pub(crate) enum Action {
    Query,
    Insert,
    Explain,
    Static(Vec<Row>),
    Tables,
    Columns(String),
    Empty,
}
pub(crate) struct Statement {
    pub columns: Columns,
    pub params: Vec<u32>,
    pub action: Action,
    tokens: Vec<Token>,
}
fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
fn number(s: &str) -> Result<usize> {
    s.strip_prefix('$')
        .and_then(|n| n.parse::<usize>().ok())
        .filter(|n| (1..=128).contains(n))
        .map(|n| n - 1)
        .ok_or_else(|| "expected $1 to $128".into())
}
fn render(tokens: &[Token], params: &[String]) -> Result<String> {
    // Only the tokenizer's placeholder tokens can become bound literals.
    // Re-escape string contents (Token::Display alone is not SQL quoting).
    let mut sql = String::new();
    for token in tokens {
        if !sql.is_empty() {
            sql.push(' ')
        }
        match token {
            Token::Placeholder(s) => {
                sql.push_str(params.get(number(s)?).ok_or("missing parameter")?)
            }
            Token::SingleQuotedString(s) => sql.push_str(&literal(s)),
            Token::Word(w) if w.quote_style == Some('"') => {
                if !valid(&w.value) {
                    return Err("invalid identifier".into());
                }
                sql.push('"');
                sql.push_str(&w.value);
                sql.push('"');
            }
            Token::Word(w) if w.quote_style.is_none() => sql.push_str(&w.value),
            Token::Number(_, false)
            | Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Eq
            | Token::Neq
            | Token::Lt
            | Token::LtEq
            | Token::Gt
            | Token::GtEq
            | Token::Period
            | Token::LParen
            | Token::RParen
            | Token::Comma => sql.push_str(&token.to_string()),
            _ => return Err("unsupported SQL token".into()),
        }
        if sql.len() > 16384 {
            return Err("bound SQL exceeds 16 KiB".into());
        }
    }
    Ok(sql)
}
impl Statement {
    pub fn bind(&self, values: &[Value]) -> Result<String> {
        if self.params.len() != values.len() {
            return Err("incorrect parameter count".into());
        }
        let params = values
            .iter()
            .map(|v| match v {
                Value::String(s) => literal(s),
                _ => v.to_string(),
            })
            .collect::<Vec<_>>();
        render(&self.tokens, &params)
    }
}

fn word(t: &Token) -> Option<String> {
    if let Token::Word(w) = t {
        Some(w.value.to_ascii_lowercase())
    } else {
        None
    }
}

fn fixed(name: &str, ty: u32, v: Value) -> (Columns, Action) {
    (vec![(name.to_owned(), ty)], Action::Static(vec![vec![v]]))
}

fn names(items: &[(&str, u32)]) -> Columns {
    items.iter().map(|(n, t)| (n.to_string(), *t)).collect()
}

pub(crate) fn prepare(
    sql: &str,
    db: &str,
    user: &str,
    declared: &[u32],
    write: bool,
    describe: impl Fn(&str) -> Result<Vec<(String, String, bool)>>,
) -> Result<Statement> {
    let mut tokens = Parser::new(sql)?.0.collect::<Vec<_>>();
    // Clients commonly qualify table names with the single exposed schema.
    for i in (0..tokens.len().saturating_sub(2)).rev() {
        if tokens.get(i + 2) == Some(&Token::Period)
            && word(&tokens[i + 1]).as_deref() == Some("public")
            && matches!(&tokens[i],Token::Word(w) if w.quote_style.is_none() && matches!(w.value.to_ascii_lowercase().as_str(), "from" | "join" | "into"))
        {
            tokens.drain(i + 1..i + 3);
        }
    }
    if matches!(
        tokens.first().and_then(word).as_deref(),
        Some("begin" | "start" | "commit" | "rollback")
    ) {
        return Err("unsupported transaction control, enable autocommit".into());
    }
    if declared.iter().any(|oid| {
        !matches!(
            *oid,
            0 | BOOL | INT2 | INT4 | INT8 | FLOAT4 | FLOAT8 | TEXT | 1043 | 705
        )
    }) {
        return Err("unsupported PostgreSQL parameter type".into());
    }
    let mut params = declared.to_vec();
    let mut slots = vec![];
    for (pos, t) in tokens.iter().enumerate() {
        if let Token::Placeholder(s) = t {
            let i = number(s)?;
            if i >= params.len() {
                params.resize(i + 1, 0)
            }
            slots.push((pos, i))
        }
    }
    if declared.len() > slots.iter().map(|(_, i)| i + 1).max().unwrap_or(0) {
        return Err("too many parameter types".into());
    }
    let mut stmt = Statement {
        columns: vec![],
        params,
        action: Action::Query,
        tokens,
    };
    let mut p = Parser(stmt.tokens.clone().into_iter().peekable());
    let schema = |table: &str| -> Result<Columns> {
        Ok(describe(table)?
            .into_iter()
            .map(|(name, kind, _)| (name, oid(&kind)))
            .collect())
    };
    (stmt.columns, stmt.action) = if stmt.tokens.is_empty() {
        (vec![], Action::Empty)
    } else if p.eat("show") {
        let name = p.name()?;
        p.end()?;
        match name.as_str() {
            "tables" => (names(&[("table", TEXT)]), Action::Query),
            "server_version" => fixed(&name, TEXT, json!("16.0")),
            "transaction_read_only" => fixed(&name, TEXT, json!(if write { "off" } else { "on" })),
            "client_encoding" => fixed(&name, TEXT, json!("UTF8")),
            _ => return Err("unsupported SHOW, use SHOW TABLES".into()),
        }
    } else if p.eat("describe") {
        p.name()?;
        p.end()?;
        (
            names(&[("column", TEXT), ("type", TEXT), ("nullable", BOOL)]),
            Action::Query,
        )
    } else if p.eat("insert") {
        if !write {
            return Err("403 read-only PostgreSQL gateway".into());
        }
        p.expect("into")?;
        let fields = schema(&p.name()?)?;
        let types = if p.eat("(") {
            let t = p.list(|p| column(&fields, &p.name()?))?;
            p.expect(")")?;
            t
        } else {
            fields.iter().map(|f| f.1).collect()
        };
        p.expect("values")?;
        if types.is_empty() {
            return Err("missing INSERT columns".into());
        }
        // Count only the top-level commas in each tuple, including NOW().
        let (mut depth, mut field) = (0usize, 0usize);
        for t in p.0 {
            match t {
                Token::LParen => {
                    if depth == 0 {
                        field = 0
                    }
                    depth += 1
                }
                Token::RParen => depth = depth.saturating_sub(1),
                Token::Comma if depth == 1 => field += 1,
                Token::Placeholder(s) => {
                    let i = number(&s)?;
                    if stmt.params[i] == 0 {
                        stmt.params[i] = *types.get(field).ok_or("invalid INSERT parameter")?;
                    }
                }
                _ => {}
            }
        }
        (vec![], Action::Insert)
    } else {
        let explain = p.eat("explain");
        p.expect("select")?;
        let has_from = stmt.tokens.iter().any(|t| {
            matches!(t, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("from"))
        });
        if !has_from && !explain {
            probe(p, db, user)?
        } else {
            p.eat("distinct");
            let items = p.list(Parser::item)?;
            p.expect("from")?;
            let table = p.name()?;
            if !explain
                && table == "information_schema"
                && p.0.next_if(|t| *t == Token::Period).is_some()
            {
                catalog(p, items)?
            } else {
                let tables = Tables::load(p, &table, schema)?;
                let resolve = |field: &str| tables.resolve(field);
                for &(pos, i) in &slots {
                    if stmt.params[i] != 0 {
                        continue;
                    }
                    let prev = pos.checked_sub(1).and_then(|k| stmt.tokens.get(k));
                    let field = pos
                        .checked_sub(2)
                        .and_then(|k| stmt.tokens.get(k))
                        .and_then(word);
                    stmt.params[i] = match prev {
                        Some(
                            Token::Eq
                            | Token::Neq
                            | Token::Gt
                            | Token::GtEq
                            | Token::Lt
                            | Token::LtEq,
                        ) => field.as_deref().map(&resolve).transpose()?.unwrap_or(TEXT),
                        Some(t) if word(t).as_deref() == Some("limit") => INT8,
                        _ => TEXT,
                    }
                }
                if explain {
                    (names(&[("QUERY PLAN", TEXT)]), Action::Explain)
                } else if items.len() == 1 && matches!(items[0].expr, Expr::Star) {
                    (tables.left, Action::Query)
                } else {
                    (projection(items, resolve)?, Action::Query)
                }
            }
        }
    };
    if stmt.params.contains(&0) {
        return Err("unknown parameter type or missing placeholder".into());
    }
    Ok(stmt)
}

fn probe(mut p: Parser, db: &str, user: &str) -> Result<(Columns, Action)> {
    let (mut cols, action) = if p.eat("current_user") {
        fixed("current_user", TEXT, json!(user))
    } else if matches!(p.0.peek(), Some(Token::Number(..))) {
        let n = p.literal()?.as_i64().ok_or("expected integer")?;
        fixed(
            "?column?",
            if i32::try_from(n).is_ok() { INT4 } else { INT8 },
            json!(n),
        )
    } else {
        let name = p.name()?;
        p.expect("(")?;
        p.expect(")")?;
        let value = match name.as_str() {
            "current_database" => db,
            "current_schema" => "public",
            "version" => "PostgreSQL 16.0 (BreakTest DB compatibility gateway)",
            _ => return Err("unsupported function without FROM".into()),
        };
        fixed(&name, TEXT, json!(value))
    };
    if p.eat("as") {
        cols[0].0 = p.name()?
    }
    p.end()?;
    Ok((cols, action))
}

fn catalog(mut p: Parser, items: Vec<expr::Item>) -> Result<(Columns, Action)> {
    let view = p.name()?;
    let mut filter = None;
    if p.eat("where") {
        loop {
            let key = p.name()?;
            if !matches!(p.0.next(), Some(Token::Eq)) {
                return Err("expected catalog equality".into());
            }
            let value = p.string()?;
            match key.as_str() {
                "table_schema" if value == "public" => {}
                "table_name" if valid(&value) => filter = Some(value),
                _ => return Err("unsupported catalog filter".into()),
            }
            if !p.eat("and") {
                break;
            }
        }
    }
    let (available, action): (Columns, Action) = match view.as_str() {
        "tables" if filter.is_none() => (
            names(&[
                ("table_catalog", TEXT),
                ("table_schema", TEXT),
                ("table_name", TEXT),
                ("table_type", TEXT),
            ]),
            Action::Tables,
        ),
        "columns" => (
            names(&[
                ("table_catalog", TEXT),
                ("table_schema", TEXT),
                ("table_name", TEXT),
                ("column_name", TEXT),
                ("ordinal_position", INT4),
                ("data_type", TEXT),
                ("is_nullable", TEXT),
            ]),
            Action::Columns(filter.ok_or("filter columns by table_name")?),
        ),
        _ => return Err("unsupported catalog view".into()),
    };
    if p.eat("order") {
        p.expect("by")?;
        p.expect(if view == "tables" {
            "table_name"
        } else {
            "ordinal_position"
        })?;
        p.eat("asc");
    }
    p.end()?;
    if items.len() > available.len() {
        return Err("too many catalog columns".into());
    }
    let cols = items
        .into_iter()
        .map(|item| {
            let Expr::Column(c) = item.expr else {
                return Err("list catalog columns explicitly".to_string());
            };
            if c != item.label {
                return Err("catalog aliases unsupported".into());
            }
            Ok((c.clone(), column(&available, &c)?))
        })
        .collect::<Result<_>>()?;
    Ok((cols, action))
}

struct Tables {
    left: Columns,
    alias: String,
    right: Option<(String, Columns)>,
}
impl Tables {
    fn load(mut p: Parser, table: &str, schema: impl Fn(&str) -> Result<Columns>) -> Result<Self> {
        let left = schema(table)?;
        let alias = p.alias(table)?;
        if p.eat("left") {
            p.eat("outer");
        } else {
            p.eat("inner");
        }
        let right = if p.eat("join") {
            let t = p.name()?;
            Some((p.alias(&t)?, schema(&t)?))
        } else {
            None
        };

        Ok(Self { left, alias, right })
    }
    fn resolve(&self, field: &str) -> Result<u32> {
        let Self { left, alias, right } = self;
        let (prefix, n) = field
            .split_once('.')
            .map_or((None, field), |(a, b)| (Some(a), b));
        if prefix.is_none_or(|k| k == alias)
            && let Ok(ty) = column(left, n)
        {
            return Ok(ty);
        }
        if let Some((a, cols)) = right
            && prefix.is_none_or(|k| k == a)
        {
            return column(cols, n);
        }
        Err(format!("unknown column {field}"))
    }
}
fn projection(items: Vec<expr::Item>, resolve: impl Fn(&str) -> Result<u32>) -> Result<Columns> {
    let mut columns = vec![];
    for item in items {
        let ty = match item.expr {
            Expr::Column(c) => resolve(&c)?,
            Expr::Bucket(..) => INT8,
            Expr::Selector(_, c, _) => resolve(&c)?,
            Expr::Forecast(..) => FLOAT8,
            Expr::Measure(op, c) => match op.as_str() {
                "count" | "count_distinct" | "min_time" | "max_time" | "first_time" | "last_time" => INT8,
                "integral" | "avg" | "rate" | "median" | "variance" | "var_samp" | "var_pop"
                | "stddev" | "stddev_samp" | "stddev_pop" => FLOAT8,
                "sum" | "delta" => match resolve(&c)? {
                    FLOAT8 | FLOAT4 => FLOAT8,
                    TEXT => TEXT,
                    _ => INT8,
                },
                "mode" | "first" | "last" | "min" | "max" => resolve(&c)?,
                _ => return Err("unsupported measure".into()),
            },
            Expr::Window(op, c, ..) => match op.as_str() {
                "row_number" => INT8,
                "lag" | "lead" => resolve(&c)?,
                _ => FLOAT8,
            },
            Expr::Call(..) | Expr::Math(..) | Expr::Number(_) | Expr::ScaledSum(..) | Expr::Percentile(..) => FLOAT8,
            _ => return Err("invalid projection".into()),
        };
        columns.push((item.label, ty));
    }
    Ok(columns)
}
