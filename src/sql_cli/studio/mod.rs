//! Optional loopback process. This module has no entry point in serve.
use super::{Client, Embedded, LOCAL_TOKEN, Result};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Instant;

mod connection;
mod demo;
mod http;

const HELP: &str =
    "Usage: btdb-studio [--demo | --local ROOT | --project DIR | --url URL] [-d DATABASE] [--port PORT] [--write]
Start a browser workspace on 127.0.0.1. Open the printed session link.
Read-only by default. --write enables creation and CSV imports in Explorer.
With no connection or credentials, start with the Open database dialog.";

pub fn run(args: &[String]) -> Result<()> {
    let mut writable = false;
    let mut project = None;
    let (mut local, mut url, mut db, mut demo, mut port) = (None, None, None, false, 0u16);
    let mut args = args.iter().map(String::as_str);
    while let Some(flag) = args.next() {
        match flag {
            "-V" | "--version" => {
                println!("BreakTest DB Studio {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "-h" | "--help" => {
                println!("{HELP}");
                return Ok(());
            }
            "--demo" => demo = true,
            "--write" => writable = true,
            "--project" => {
                project = Some(args.next().ok_or("--project needs a BreakTest directory")?)
            }
            "--local" => local = Some(args.next().ok_or("--local needs a store directory")?),
            "--url" => url = Some(args.next().ok_or("--url needs a server address")?),
            "--database" | "-d" => db = Some(args.next().ok_or("-d needs a database")?.to_owned()),
            "--port" => {
                port = args
                    .next()
                    .and_then(|n| n.parse().ok())
                    .ok_or("expected port 0..65535")?
            }
            _ => return Err(HELP.into()),
        }
    }
    if project.is_some() as usize
        + demo as usize
        + local.is_some() as usize
        + url.is_some() as usize
        > 1
    {
        return Err("select only one of --project, --demo, --local and --url".into());
    }
    if let Some(id) = db.as_deref() {
        name(id)?;
    }
    if let Some(dir) = project {
        if writable || db.is_some() {
            return Err("--project opens performance runs read-only. Omit --write and -d.".into());
        }
        return http::serve(connection::local(dir, true)?, port);
    }
    let mut root = None;
    let temp;
    let (client, source) = if demo {
        if writable {
            return Err("demo stores are read-only".into());
        }
        temp = demo::seed()?;
        (
            Client::Local(Embedded::open(temp.path(), LOCAL_TOKEN.into(), true)?),
            "Demo",
        )
    } else if let Some(path) = local {
        let path = std::path::Path::new(path);
        root = Some(path.to_owned());
        if !path.is_dir() {
            return Err("store directory does not exist".into());
        }
        (
            Client::Local(Embedded::open(path, LOCAL_TOKEN.into(), !writable)?),
            "Local",
        )
    } else if url.is_none()
        && db.is_none()
        && !writable
        && [
            "BT_DB_URL",
            "BREAKTEST_DB_ADMIN_TOKEN",
            "BREAKTEST_DB_DATASET_READ_TOKEN",
        ]
        .iter()
        .all(|k| std::env::var_os(k).is_none())
    {
        temp = tempfile::tempdir().map_err(|e| e.to_string())?;
        (
            Client::Local(Embedded::open(temp.path(), LOCAL_TOKEN.into(), true)?),
            "Welcome",
        )
    } else {
        (Client::remote(url)?, "Server")
    };
    let scoped = matches!(client, Client::Remote(_, _, _, true));
    if writable && scoped {
        return Err("--write requires a local store or an administrator connection".into());
    }
    if scoped && db.is_none() {
        return Err("a scoped read token requires -d DATABASE".into());
    }
    http::serve(
        Studio {
            client,
            root,
            source,
            db,
            scoped,
            writable,
        },
        port,
    )
}

struct Studio {
    root: Option<std::path::PathBuf>,
    client: Client,
    source: &'static str,
    db: Option<String>,
    scoped: bool,
    writable: bool,
}

fn name(s: &str) -> Result<&str> {
    if super::identifier(s) && !s.bytes().any(|c| c.is_ascii_uppercase()) {
        Ok(s)
    } else {
        Err("invalid database or table name".into())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    action: String,
    connection: Option<connection::Connection>,
    #[serde(default)]
    database: String,
    #[serde(default)]
    table: String,
    #[serde(default)]
    sql: String,
    #[serde(default)]
    columns: Vec<(String, String, bool)>,
}

impl Studio {
    fn allow_write(&self) -> Result<()> {
        if !self.writable || self.scoped {
            return Err("Read-only session. Start Studio with --write to create or import.".into());
        }
        Ok(())
    }

    fn database(&self, db: &str) -> Result<()> {
        name(db)?;
        if self.scoped && self.db.as_deref() != Some(db) {
            return Err("outside configured database".into());
        }
        Ok(())
    }

    // Use fixed routes and the engine's read-only SQL scope even for an
    // administrator connection. SQL cannot choose a transport or route.
    fn read(&self, db: &str, sql: &str) -> Result<Value> {
        if let Some(id) = db.strip_prefix("run:") {
            return self
                .client
                .send(&format!("/runs/{id}/sql"), json!({"sql":sql}))
                .map_err(|e| {
                    if e.starts_with("404") {
                        "Run unavailable. Check that the server was built with run-sql.".into()
                    } else {
                        e
                    }
                });
        }
        self.client
            .send(&format!("/datasets/{db}/sql"), json!({"sql":sql}))
    }
    fn native(&self, db: &str, table: &str, op: &str, body: Value) -> Result<Value> {
        // The scoped token cannot address /tables/{table}/... and the
        // dataset-level route only works for immutable JSON profiles.
        if self.scoped {
            return Err("native details require a local or administrator connection".into());
        }
        let path = format!("/datasets/{db}/tables/{table}/{op}");
        match self.client.send(&path, body.clone()) {
            Err(e) if e.starts_with("409") && e.contains("immutable profile") => {
                self.client.send(&format!("/datasets/{db}/{op}"), body)
            }
            res => res,
        }
    }
    fn handle(&self, req: Request) -> Result<Value> {
        if matches!(req.action.as_str(), "catalog" | "catalogWithRuns") {
            let rows = if self.scoped {
                json!([[self.db]])
            } else {
                self.client.run(None, "SHOW DATABASES")?["rows"].take()
            };
            let runs = if self.scoped
                || self.source == "Demo"
                || (self.source != "Project"
                    && req.action == "catalog"
                    && rows.as_array().is_some_and(|r| !r.is_empty()))
            {
                json!([])
            } else {
                let mut runs = self.client.send("/runs/list", json!({}))?["runs"].take();
                // Older servers only expose the published catalog.
                if let Ok(active) = self.client.send("/runs/active", json!({}))
                    && let (Some(all), Some(live)) =
                        (runs.as_array_mut(), active["runs"].as_array())
                {
                    all.extend(live.iter().cloned());
                }
                runs
            };
            let project = self
                .root
                .as_deref()
                .filter(|_| self.source == "Project")
                .and_then(|r| r.parent()?.file_name()?.to_str());
            let details = connection::details(self.root.as_deref(), &runs);
            return Ok(
                json!({"project":project,"runDetails":details,"runs":runs,"source":self.source,"preferred":self.db,"databases":rows,"scoped":self.scoped,"writable":self.writable}),
            );
        }
        let db = req.database.as_str();
        if let Some(id) = db.strip_prefix("run:") {
            if self.scoped
                || !matches!(
                    req.action.as_str(),
                    "tables" | "schema" | "run" | "profile" | "runInfo"
                )
                || id.is_empty()
                || id.len() > 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(
                    "Read-only run access requires a valid run and an administrator connection."
                        .into(),
                );
            }
            if req.action == "runInfo" {
                let v = self.client.send(
                    &format!("/runs/{id}/query"),
                    json!({"table":"summary_bounds"}),
                )?;
                let start = v["min_us"].as_i64();
                let span = start
                    .zip(v["max_us"].as_i64())
                    .and_then(|(a, b)| b.checked_sub(a))
                    .filter(|n| *n >= 0)
                    .map(|us| us as f64 / 1e6);
                // Run summaries use microseconds relative to 2000-01-01.
                return Ok(
                    json!({"startedMs":start.map(|n|n.div_euclid(1000)+946_684_800_000),"seconds":span,"span":true,"requests":v["total_requests"].as_u64()}),
                );
            }
        } else {
            self.database(db)?;
        }
        match req.action.as_str() {
            "createDatabase" => {
                self.allow_write()?;
                self.client.run(None, &format!("CREATE DATABASE \"{db}\""))
            }
            "createTable" => {
                self.allow_write()?;
                let table = name(&req.table)?;
                if !(2..=64).contains(&req.columns.len()) {
                    return Err("Choose a time column and 1 to 63 data columns.".into());
                }
                let mut fields = Vec::new();
                for (i, (field, kind, nullable)) in req.columns.iter().enumerate() {
                    name(field)?;
                    // The engine validates the type, time unit and duplicate names.
                    name(kind)?;
                    if i == 0 && (field != "time" || *nullable) {
                        return Err(
                            "The first column must be a required timestamp named time.".into()
                        );
                    }
                    let required = if *nullable { "" } else { " NOT NULL" };
                    fields.push(format!("\"{field}\" \"{kind}\"{required}"));
                }
                self.client.run(
                    Some(db),
                    &format!("CREATE TABLE \"{table}\" ({})", fields.join(",")),
                )
            }
            "tables" => self.read(db, "SHOW TABLES"),
            "schema" => {
                let t = name(&req.table)?;
                self.read(db, &format!("DESCRIBE \"{t}\""))
            }
            "storage" => {
                let t = name(&req.table)?;
                let mut status = self.native(db, t, "status", json!({}))?;
                let profile = status["profile"].take();
                Ok(
                    json!({"bytes":status["container_bytes"],"files":status["container_files"],
                    "pending":status["pending_rows"],"generations":status["generations"],
                    "scope":if profile["tables"].as_object().is_some_and(|o|o.len()>1){"Dataset"}else{"Table"},
                    "lifecycle":profile["lifecycle"],"sealed":status["sealed"]}),
                )
            }
            "run" => {
                let start = Instant::now();
                let mut result = self.read(db, &req.sql)?;
                let elapsed = start.elapsed().as_micros();
                let rows = result["rows"].as_array_mut();
                let count = rows.as_ref().map_or(0, |r| r.len());
                let mut body = json!({"elapsed_us":elapsed,"count":count});
                if let Some(rows) = rows {
                    rows.truncate(10000);
                    if let Ok((table, times, sources)) = crate::engine::studio_projection(&req.sql)
                    {
                        // Older browsers round large JSON integers before the
                        // reviver can recover the original nanosecond ticks.
                        for &i in &times {
                            for row in &mut *rows {
                                if let Some(tick) = row[i].as_i64()
                                    && tick.unsigned_abs() > (1 << 53) - 1
                                {
                                    row[i] = Value::String(tick.to_string());
                                }
                            }
                        }
                        body["table"] = Value::String(table);
                        body["timestamps"] = json!(times);
                        body["sources"] = if sources.is_empty() {
                            result["columns"].clone()
                        } else {
                            json!(sources)
                        };
                    }
                }
                body["result"] = result;
                Ok(body)
            }
            "profile" => {
                let plan = self.read(db, &format!("EXPLAIN {}", req.sql))?;
                let mut query = plan["request"].clone();
                let t = name(query["table"].as_str().ok_or("expected SELECT")?)?.to_owned();
                let start = Instant::now();
                let result = if !self.scoped && plan["operation"] == "aggregate" {
                    query["profile"] = json!(true);
                    query["explain"] = json!(true);
                    self.native(db, &t, "aggregate", query)?
                } else {
                    self.read(db, &req.sql)?
                };
                Ok(
                    json!({"elapsed_us":start.elapsed().as_micros(),"native":plan,
                    "timings":result["profile"],"scan":result["plan"]}),
                )
            }
            _ => Err("unknown Studio action".into()),
        }
    }
}
