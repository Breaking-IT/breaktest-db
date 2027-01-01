//! Opt-in loopback adapter. A fixed database and independent password keep
//! the HTTP admin token out of driver connections.
use super::*;
use crate::engine::postgres::*;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::{BufReader, BufWriter, Read, Write},
    net::{TcpListener, TcpStream},
    sync::Arc,
};
use subtle::ConstantTimeEq;
mod codec;
mod session;
use codec::{Packet, body, error, send};

pub(crate) const HELP: &str =
    "  breaktest-db pgwire -d DATABASE [--local ROOT | --url URL] [--port 5433] [--write]
Serve PostgreSQL protocol 3.0 on 127.0.0.1. User breaktest, password BREAKTEST_DB_PG_PASSWORD.
Read-only by default. --write also allows INSERT.";
fn ioerr(e: impl std::fmt::Display) -> String {
    e.to_string()
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    let (mut db, mut local, mut url, mut port, mut write) = (None, None, None, 5433u16, false);
    let mut args = args.iter().map(String::as_str);
    while let Some(s) = args.next() {
        match s {
            "-h" | "--help" => {
                println!("{HELP}");
                return Ok(());
            }
            "--local" => local = Some(args.next().ok_or("missing store path")?),
            "--url" => url = Some(args.next().ok_or("missing URL")?),
            "-d" | "--database" => db = Some(args.next().ok_or("missing database")?),
            "--port" => {
                port = args
                    .next()
                    .and_then(|n| n.parse().ok())
                    .ok_or("expected port 0..65535")?
            }
            "--write" => write = true,
            _ => return Err(HELP.into()),
        }
    }
    let db = db
        .filter(|s| identifier(s) && s.bytes().all(|c| !c.is_ascii_uppercase()))
        .ok_or("pgwire requires -d DATABASE")?;
    let password = env::var("BREAKTEST_DB_PG_PASSWORD")
        .ok()
        .filter(|s| (16..=1024).contains(&s.len()))
        .ok_or("set BREAKTEST_DB_PG_PASSWORD (16..1024 bytes)")?;
    let client = if let Some(path) = local {
        if url.is_some() {
            return Err("select either --url or --local".into());
        }
        if !Path::new(path).is_dir() {
            return Err("store directory does not exist".into());
        }
        Client::Local(Embedded::open(Path::new(path), LOCAL_TOKEN.into(), !write)?)
    } else {
        Client::remote(url)?
    };
    if write && matches!(client, Client::Remote(_, _, _, true)) {
        return Err("--write requires admin or writable local access".into());
    }
    let app = Arc::new(Gateway {
        db: db.into(),
        client,
        password: Sha256::digest(password.as_bytes()).into(),
        write,
    });
    app.read("SHOW TABLES")?;
    let listener = TcpListener::bind(("127.0.0.1", port)).map_err(ioerr)?;
    println!(
        "PostgreSQL gateway on {} · database {db} · user breaktest · {}",
        listener.local_addr().map_err(ioerr)?,
        if write { "INSERT enabled" } else { "read only" }
    );
    for conn in listener.incoming() {
        let mut socket = conn.map_err(ioerr)?;
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .map_err(ioerr)?;
        socket
            .set_write_timeout(Some(Duration::from_secs(30)))
            .map_err(ioerr)?;
        socket.set_nodelay(true).map_err(ioerr)?;
        if Arc::strong_count(&app) > 8 {
            let _ = error(&mut socket, "53300", "connection limit reached", true);
            continue;
        }
        let app = Arc::clone(&app);
        std::thread::Builder::new()
            .name("bt-pg".into())
            .spawn(move || {
                let _ = app.connect(socket);
            })
            .map_err(ioerr)?;
    }
    Ok(())
}
struct Gateway {
    client: Client,
    db: String,
    password: [u8; 32],
    write: bool,
}
impl Gateway {
    fn read(&self, sql: &str) -> Result<Value> {
        self.client
            .send(&format!("/datasets/{}/sql", self.db), json!({"sql":sql}))
    }
    fn prepare(&self, sql: &str, oids: &[u32]) -> Result<Statement> {
        prepare(sql, &self.db, "breaktest", oids, self.write, |name| {
            let mut r = self.read(&format!("DESCRIBE \"{name}\""))?;
            serde_json::from_value(r["rows"].take()).map_err(ioerr)
        })
    }

    fn connect(&self, socket: TcpStream) -> Result<()> {
        let mut input = BufReader::new(socket.try_clone().map_err(ioerr)?);
        let mut out = BufWriter::with_capacity(32768, socket);
        let mut retries = 0;
        loop {
            let bytes = body(&mut input, 10000)?;
            let mut packet = Packet(&bytes);
            let version = packet.u32()?;
            if matches!(version, 80877103 | 80877104) && retries < 2 {
                packet.end()?;
                out.write_all(b"N")
                    .and_then(|_| out.flush())
                    .map_err(ioerr)?;
                retries += 1;
                continue;
            }
            if version == 80877102 {
                return Ok(());
            }
            if version >> 16 != 3 {
                return error(&mut out, "0A000", "protocol v3 required", true);
            }
            let (mut user, mut db) = ("", "");
            loop {
                let key = packet.text()?;
                if key.is_empty() {
                    break;
                }
                let value = packet.text()?;
                match key {
                    "user" => user = value,
                    "database" => db = value,
                    _ => {}
                }
            }
            packet.end()?;
            if version != 196608 {
                send(&mut out, b'v', &[0; 8])?;
            }
            send(&mut out, b'R', &3u32.to_be_bytes())?;
            out.flush().map_err(ioerr)?;
            let mut tag = [0];
            input.read_exact(&mut tag).map_err(ioerr)?;
            if tag[0] != b'p' {
                return error(&mut out, "08P01", "password expected", true);
            }
            let secret = body(&mut input, 1030)?;
            let mut password = Packet(&secret);
            let digest = Sha256::digest(password.text()?.as_bytes());
            password.end()?;
            if !bool::from(self.password.ct_eq(digest.as_slice())) || user != "breaktest" {
                return error(&mut out, "28P01", "authentication failed", true);
            }
            if db != self.db {
                return error(&mut out, "3D000", "database unavailable", true);
            }
            break;
        }
        send(&mut out, b'R', &[0; 4])?;
        for (k, v) in [
            ("server_version", "16.0"),
            ("client_encoding", "UTF8"),
            ("server_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("TimeZone", "UTC"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
            ("session_authorization", "breaktest"),
        ] {
            send(&mut out, b'S', format!("{k}\0{v}\0").as_bytes())?;
        }
        send(&mut out, b'Z', b"I")?;
        out.flush().map_err(ioerr)?;
        input
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(300)))
            .map_err(ioerr)?;
        session::serve(self, &mut input, &mut out)
    }

    fn execute(&self, stmt: &Statement, query: &str) -> Result<(Vec<Value>, String)> {
        let mut result = match &stmt.action {
            Action::Empty => return Ok((vec![], String::new())),
            Action::Static(rows) => json!({"rows":rows}),
            Action::Query => self.read(query)?,
            Action::Insert => {
                let v = self.client.run(Some(&self.db), query)?;
                return Ok((
                    vec![],
                    format!(
                        "INSERT 0 {}",
                        v["accepted"]
                            .as_u64()
                            .ok_or("expected INSERT acknowledgement")?
                    ),
                ));
            }
            Action::Explain => json!({"rows":[[self.read(query)?.to_string()]]}),
            Action::Tables | Action::Columns(_) => {
                let (table, source) = if let Action::Columns(t) = &stmt.action {
                    (t.as_str(), self.read(&format!("DESCRIBE \"{t}\""))?)
                } else {
                    ("", self.read("SHOW TABLES")?)
                };
                let mut rows = vec![];
                for (i, row) in source["rows"]
                    .as_array()
                    .ok_or("missing catalog")?
                    .iter()
                    .enumerate()
                {
                    let mut out = vec![];
                    for (n, _) in &stmt.columns {
                        out.push(match n.as_str() {
                            "table_catalog" => json!(self.db),
                            "table_schema" => json!("public"),
                            "table_type" => json!("BASE TABLE"),
                            "table_name" if !table.is_empty() => json!(table),
                            "table_name" | "column_name" => row[0].clone(),
                            "ordinal_position" => json!(i + 1),
                            "is_nullable" => json!(if row[2] == true { "YES" } else { "NO" }),
                            _ => json!(match row[1].as_str().unwrap_or("") {
                                "int16" => "smallint",
                                "int32" => "integer",
                                "int64" | "uint32" | "timestamp_s" | "timestamp_ms"
                                | "timestamp_us" | "timestamp_ns" => "bigint",
                                "float32" => "real",
                                "float64" => "double precision",
                                "boolean" => "boolean",
                                _ => "text",
                            }),
                        })
                    }
                    rows.push(Value::Array(out));
                }
                let tag = format!("SELECT {}", rows.len());
                return Ok((rows, tag));
            }
        };
        if let Some(labels) = result["columns"].as_array()
            && !labels.iter().eq(stmt.columns.iter().map(|(name, _)| name))
        {
            return Err("result schema changed, re-prepare statement".into());
        }
        let rows = std::mem::take(result["rows"].as_array_mut().ok_or("missing SQL result")?);
        let tag = format!("SELECT {}", rows.len());
        Ok((rows, tag))
    }
}
