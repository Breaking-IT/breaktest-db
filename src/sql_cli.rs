//! The shell and one-shot commands use exactly the same endpoint locally and remotely.
mod completion;
#[cfg(feature = "pgwire")]
pub(crate) mod pgwire;
#[cfg(feature = "studio")]
pub(crate) mod studio;
mod transfer;
use crate::Embedded;
use serde_json::{Value, json};
use std::{
    env,
    io::{self, BufRead, IsTerminal, Write},
    path::Path,
    time::Duration,
};

const LOCAL_TOKEN: &str = "local-local-local-local-local-local-local";

pub const HELP: &str = r#"SQL commands (options follow command):
  btdb-cli shell [--local ROOT | --url URL] [-d DATABASE] [--json]
  btdb-cli sql [options] [--csv] 'SELECT ...'   (alias: query)
  btdb-cli import TABLE -d DATABASE [--file FILE] [--create [--time-unit us]] [--batch-size 4096]
  btdb-cli export TABLE -d DATABASE [--file FILE]
  btdb-cli create database NAME [options]
  btdb-cli databases | tables | describe TABLE
CSV defaults to stdin/stdout. --create infers a new table. Use s, ms, us or ns.
Press Tab for completion and Up for session history.
Default: BT_DB_URL or http://127.0.0.1:8099 and BREAKTEST_DB_ADMIN_TOKEN.
Use --local ROOT for an offline store. Use --run ID for performance run SQL. End shell statements with ; and exit with \q."#;
type Result<T> = std::result::Result<T, String>;

enum Client {
    Local(Embedded),
    Remote(ureq::Agent, String, String, bool),
}
impl Client {
    fn remote(url: Option<&str>) -> Result<Self> {
        let url = url
            .map(str::to_owned)
            .or_else(|| env::var("BT_DB_URL").ok())
            .unwrap_or_else(|| "http://127.0.0.1:8099".into());
        let url = url.trim_end_matches('/');
        if !url.starts_with("http://") {
            return Err("expected http://HOST:PORT (use a private connection)".into());
        }
        let (token, scoped) = match env::var("BREAKTEST_DB_ADMIN_TOKEN") {
            Ok(t) => (t, false),
            Err(_) => (
                env::var("BREAKTEST_DB_DATASET_READ_TOKEN")
                    .map_err(|_| "set BREAKTEST_DB_ADMIN_TOKEN or use --local ROOT")?,
                true,
            ),
        };
        Ok(Self::with_token(url, token, scoped))
    }

    fn with_token(url: &str, token: String, scoped: bool) -> Self {
        let agent = ureq::Agent::config_builder()
            .max_redirects(0)
            .proxy(None)
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .build()
            .into();
        Client::Remote(agent, url.into(), token, scoped)
    }

    fn run(&self, database: Option<&str>, sql: &str) -> Result<Value> {
        if let Some(id) = database.and_then(|db| db.strip_prefix("run:")) {
            if matches!(self, Self::Remote(_, _, _, true))
                || id.is_empty()
                || id.len() > 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(
                    "Run access requires a valid run ID and local or administrator access.".into(),
                );
            }
            return self.send(&format!("/runs/{id}/sql"), json!({"sql":sql}));
        }
        let mut body = json!({"sql":sql});
        if let Self::Remote(_, _, _, true) = self {
            let db = database.ok_or("read token requires -d DATABASE")?;
            if !identifier(db) {
                return Err("invalid database".into());
            }
            return self.send(&format!("/datasets/{db}/sql"), body);
        }
        if let Some(db) = database {
            body["database"] = json!(db);
        }
        self.send("/sql", body)
    }
    fn request(&self, path: &str, bytes: &[u8]) -> Result<ureq::Body> {
        let Self::Remote(agent, url, token, _) = self else {
            unreachable!()
        };
        let export = path.ends_with("/export");
        let request = agent.post(format!("{url}{path}"));
        let request = if export {
            request
                .config()
                .timeout_global(Some(Duration::from_secs(3600)))
                .timeout_recv_response(Some(Duration::from_secs(60)))
                .build()
        } else {
            request
        };
        let response = request
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .send(bytes)
            .map_err(|e| format!("HTTP request failed: {e}"))?;
        let status = response.status();
        if export
            && status.is_success()
            && !response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| s.split(';').next() == Some("text/csv"))
        {
            return Err("expected CSV response".into());
        }
        let mut body = response.into_body();
        if !status.is_success() {
            let result: Value = serde_json::from_reader(body.with_config().limit(65536).reader())
                .map_err(|e| format!("{status}: {e}"))?;
            return Err(format!(
                "{status}: {}",
                result["error"].as_str().unwrap_or("request failed")
            ));
        }
        Ok(body)
    }
    fn send(&self, path: &str, body: Value) -> Result<Value> {
        self.send_bytes(path, &serde_json::to_vec(&body).map_err(|e| e.to_string())?)
    }
    fn send_bytes(&self, path: &str, bytes: &[u8]) -> Result<Value> {
        match self {
            Self::Local(store) => store.dispatch(
                path,
                &std::collections::HashMap::from([(
                    "authorization".to_string(),
                    format!("Bearer {LOCAL_TOKEN}"),
                )]),
                bytes,
            ),
            Self::Remote(..) => serde_json::from_reader(
                self.request(path, bytes)?
                    .with_config()
                    .limit(64 << 20)
                    .reader(),
            )
            .map_err(|e| e.to_string()),
        }
    }
}

fn identifier(s: &str) -> bool {
    (1..=64).contains(&s.len()) && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

fn display(value: Value, as_json: bool) -> Result<()> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    let mut print = || -> io::Result<()> {
        if !as_json
            && let (Some(columns), Some(rows)) =
                (value["columns"].as_array(), value["rows"].as_array())
        {
            for row in std::iter::once(columns).chain(rows.iter().filter_map(Value::as_array)) {
                for (i, cell) in row.iter().enumerate() {
                    if i > 0 {
                        write!(out, "\t")?;
                    }
                    match cell.as_str() {
                        Some(s) if !s.chars().any(char::is_control) => write!(out, "{s}")?,
                        _ => write!(out, "{cell}")?,
                    }
                }
                writeln!(out)?;
            }
        } else {
            writeln!(out, "{value}")?;
        }
        out.flush()
    };
    print().map_err(|e| e.to_string())
}

fn shell(client: Client, mut db: Option<String>, json: bool) -> Result<()> {
    let interactive = io::stdin().is_terminal();
    let mut editor = if interactive {
        Some(completion::editor(&client)?)
    } else {
        None
    };
    let mut sql = String::new();
    loop {
        let eof = if let Some(ed) = editor.as_mut() {
            let prompt = if sql.is_empty() {
                db.as_deref().unwrap_or("breaktest")
            } else {
                "..."
            };
            let helper = ed.helper_mut().unwrap();
            helper.database = db.clone();
            helper.prefix.clone_from(&sql);
            match ed.readline(&format!("{prompt}> ")) {
                Ok(line) => {
                    sql.push_str(&line);
                    sql.push('\n');
                    false
                }
                Err(rustyline::error::ReadlineError::Interrupted) => {
                    sql.clear();
                    continue;
                }
                Err(rustyline::error::ReadlineError::Eof) => return Ok(()),
                Err(e) => return Err(e.to_string()),
            }
        } else {
            io::stdin()
                .lock()
                .read_line(&mut sql)
                .map_err(|e| e.to_string())?
                == 0
        };
        if sql.len() > 16384 {
            return Err("SQL statement exceeds 16 KiB".into());
        }
        let text = sql.trim();
        if matches!(text, "\\q" | "exit" | "quit") || (eof && text.is_empty()) {
            return Ok(());
        }
        if text.is_empty() {
            sql.clear();
            continue;
        }
        if !eof && !text.ends_with(';') {
            continue;
        }
        if let Some(ed) = editor.as_mut() {
            ed.add_history_entry(text).map_err(|e| e.to_string())?;
        }
        let words = text
            .strip_suffix(';')
            .unwrap_or(text)
            .split_whitespace()
            .collect::<Vec<_>>();
        let result = if let [cmd, name] = words.as_slice()
            && cmd.eq_ignore_ascii_case("use")
            && identifier(name)
        {
            let name = name.to_ascii_lowercase();
            client.run(Some(&name), "SHOW TABLES").map(|_| {
                db = Some(name);
                json!({"database":db})
            })
        } else {
            client.run(db.as_deref(), text)
        };
        match result {
            Ok(v) => display(v, json)?,
            Err(e) if interactive => eprintln!("{e}"),
            Err(e) => return Err(e),
        }
        sql.clear();
        if eof {
            return Ok(());
        }
    }
}

pub fn run(args: &[String]) -> Result<()> {
    let mut db = None;
    let mut local = None;
    let mut url = None;
    let mut json = false;
    let mut csv = false;
    let mut file = None;
    let mut format = "csv";
    let mut create = false;
    let mut unit = None;
    let mut batch = 4096usize;
    let mut args = args.iter().map(String::as_str);
    let command = args.next().unwrap();
    let mut rest = vec![];
    while let Some(arg) = args.next() {
        match arg {
            "--help" | "-h" => {
                println!("{HELP}");
                #[cfg(feature = "parquet-export")]
                if command == "export" {
                    println!("Choose --format csv (default) or --format parquet.");
                }
                return Ok(());
            }
            "--local" => local = Some(args.next().ok_or("--local requires a directory")?),
            "--url" => url = Some(args.next().ok_or("--url requires an address")?),
            "--run" => {
                if db.is_some() {
                    return Err("choose --run or -d".into());
                }
                db = Some(format!(
                    "run:{}",
                    args.next().ok_or("--run requires an ID")?
                ));
            }
            "-d" | "--database" => {
                if db.is_some() {
                    return Err("choose --run or -d".into());
                }
                db = Some(args.next().ok_or("-d requires a database")?.to_owned())
            }
            "--json" => json = true,
            "--csv" if matches!(command, "sql" | "query") => csv = true,
            "--format" if command == "export" => {
                format = args.next().ok_or("--format requires csv or parquet")?
            }
            "--file" if matches!(command, "import" | "export") => {
                file = Some(args.next().ok_or("--file requires a path")?)
            }
            "--create" if command == "import" => create = true,
            "--time-unit" if command == "import" => {
                unit = Some(args.next().ok_or("--time-unit requires s, ms, us or ns")?)
            }
            "--batch-size" if command == "import" => {
                batch = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .filter(|n| (1..=65536).contains(n))
                    .ok_or("--batch-size must be 1..65536")?
            }
            _ => rest.push(arg),
        }
    }
    let sql = match (command, rest.as_slice()) {
        ("shell", []) => None,
        ("import" | "export", [name]) if identifier(name) => None,
        ("sql" | "query", [s]) => Some(s.to_string()),
        ("create", ["database", name]) if identifier(name) => {
            Some(format!("CREATE DATABASE {name}"))
        }
        ("databases", []) => Some("SHOW DATABASES".into()),
        ("tables", []) => Some("SHOW TABLES".into()),
        ("describe", [name]) if identifier(name) => Some(format!("DESCRIBE {name}")),
        _ => return Err(HELP.into()),
    };
    let client = if let Some(root) = local {
        if url.is_some() {
            return Err("choose --url or --local".into());
        }
        Client::Local(Embedded::open(
            Path::new(root),
            LOCAL_TOKEN.to_string(),
            db.as_deref().is_some_and(|d| d.starts_with("run:")),
        )?)
    } else {
        Client::remote(url)?
    };
    if matches!(command, "import" | "export") {
        let db = db
            .as_deref()
            .filter(|s| identifier(s))
            .ok_or("expected -d DATABASE")?;
        let table = rest[0].to_ascii_lowercase();
        let file = file.unwrap_or("-");
        if command == "export" {
            return match format {
                "csv" => transfer::export(&client, db, &table, file),
                #[cfg(feature = "parquet-export")]
                "parquet" => transfer::parquet(&client, db, &table, file),
                #[cfg(not(feature = "parquet-export"))]
                "parquet" => Err("rebuild with --features parquet-export".into()),
                _ => Err("expected --format csv or parquet".into()),
            };
        }
        if unit.is_some() && !create {
            return Err("--time-unit needs --create".into());
        }
        let n = transfer::import(
            &client,
            db,
            &table,
            file,
            batch,
            create.then_some(unit.unwrap_or("us")),
        )?;
        return display(json!({"imported":n,"table":table}), json);
    }
    match sql {
        Some(s) if csv => {
            if json
                || !matches!(
                    s.split_whitespace()
                        .next()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                        .as_str(),
                    "select" | "describe" | "show"
                )
            {
                return Err(
                    "--csv requires a SELECT, DESCRIBE or SHOW query without --json".into(),
                );
            }
            transfer::tabular(client.run(db.as_deref(), &s)?)
        }
        Some(s) => display(client.run(db.as_deref(), &s)?, json),
        None => shell(client, db, json),
    }
}
