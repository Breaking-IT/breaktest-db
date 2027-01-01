//! Per-connection state. Prepared statements outlive Sync. Portals do not.
use super::*;

struct Portal {
    stmt: Arc<Statement>,
    sql: String,
    formats: Vec<bool>,
    rows: Option<(std::vec::IntoIter<Value>, String)>,
}

impl Portal {
    fn execute(&mut self, app: &Gateway, out: &mut impl Write, max: usize) -> Result<()> {
        if self.rows.is_none() {
            let (rows, tag) = app.execute(&self.stmt, &self.sql)?;
            self.rows = Some((rows.into_iter(), tag));
        }
        let (rows, tag) = self.rows.as_mut().unwrap();
        let mut buf = Vec::new();
        for row in rows.by_ref().take(if max == 0 { usize::MAX } else { max }) {
            codec::row(
                out,
                &self.stmt.columns,
                &self.formats,
                row.as_array().ok_or("invalid SQL row")?,
                &mut buf,
            )?;
        }
        if rows.len() != 0 {
            return send(out, b's', &[]);
        }
        // Free the backing allocation even if the client keeps the portal open.
        *rows = Vec::new().into_iter();
        if tag.is_empty() {
            send(out, b'I', &[])
        } else {
            send(out, b'C', format!("{tag}\0").as_bytes())
        }
    }
}
#[derive(Default)]
struct Session {
    statements: HashMap<String, Arc<Statement>>,
    portals: HashMap<String, Portal>,
}
impl Session {
    fn handle(
        &mut self,
        app: &Gateway,
        out: &mut impl Write,
        tag: u8,
        mut p: Packet,
    ) -> Result<()> {
        match tag {
            b'Q' => {
                self.statements.remove("");
                self.portals.clear();
                let sql = p.text()?;
                p.end()?;
                let stmt = app.prepare(sql, &[])?;
                let sql = stmt.bind(&[])?;
                if !stmt.columns.is_empty() {
                    codec::describe(out, &stmt.columns, &[])?
                }
                Portal {
                    stmt: Arc::new(stmt),
                    sql,
                    formats: vec![],
                    rows: None,
                }
                .execute(app, out, 0)
            }
            b'P' => {
                let name = p.text()?;
                if name.is_empty() {
                    self.statements.remove("");
                }
                if name.len() > 256
                    || self.statements.len() >= 32
                    || self.statements.contains_key(name)
                {
                    return Err("duplicate or excessive prepared statements".into());
                }
                let sql = p.text()?;
                let n = p.u16()?;
                if n > 128 {
                    return Err("too many parameters".into());
                }
                let types = (0..n).map(|_| p.u32()).collect::<Result<Vec<_>>>()?;
                p.end()?;
                self.statements
                    .insert(name.into(), Arc::new(app.prepare(sql, &types)?));
                send(out, b'1', &[])
            }
            b'B' => {
                let name = p.text()?;
                if name.is_empty() {
                    self.portals.remove("");
                }
                if name.len() > 256 || self.portals.len() >= 16 || self.portals.contains_key(name) {
                    return Err("duplicate or excessive portals".into());
                }
                let stmt = self
                    .statements
                    .get(p.text()?)
                    .ok_or("unknown prepared statement")?;
                let formats = p.formats(stmt.params.len())?;
                if p.u16()? != stmt.params.len() {
                    return Err("parameter count mismatch".into());
                }
                let params = stmt
                    .params
                    .iter()
                    .zip(formats)
                    .map(|(&ty, b)| p.param(ty, b))
                    .collect::<Result<Vec<_>>>()?;
                let formats = p.formats(stmt.columns.len())?;
                p.end()?;
                self.portals.insert(
                    name.into(),
                    Portal {
                        stmt: stmt.clone(),
                        sql: stmt.bind(&params)?,
                        formats,
                        rows: None,
                    },
                );
                send(out, b'2', &[])
            }
            b'D' => {
                let kind = p.u8()?;
                let name = p.text()?;
                p.end()?;
                match kind {
                    b'S' => {
                        let stmt = self
                            .statements
                            .get(name)
                            .ok_or("unknown prepared statement")?;
                        let mut buf = (stmt.params.len() as u16).to_be_bytes().to_vec();
                        for ty in &stmt.params {
                            buf.extend_from_slice(&ty.to_be_bytes())
                        }
                        send(out, b't', &buf)?;
                        codec::describe(out, &stmt.columns, &[])
                    }
                    b'P' => {
                        let portal = self.portals.get(name).ok_or("unknown portal")?;
                        codec::describe(out, &portal.stmt.columns, &portal.formats)
                    }
                    _ => Err("expected statement or portal".into()),
                }
            }
            b'E' => {
                let name = p.text()?;
                let max = p.u32()? as usize;
                p.end()?;
                if self.portals.iter().any(|(k, v)| {
                    k != name && v.rows.as_ref().is_some_and(|(rows, _)| rows.len() != 0)
                }) {
                    return Err("finish the active portal first".into());
                }
                self.portals
                    .get_mut(name)
                    .ok_or("unknown portal")?
                    .execute(app, out, max)
            }
            b'C' => {
                let kind = p.u8()?;
                let name = p.text()?;
                p.end()?;
                match kind {
                    b'S' => {
                        self.statements.remove(name);
                    }
                    b'P' => {
                        self.portals.remove(name);
                    }
                    _ => return Err("expected statement or portal".into()),
                }
                send(out, b'3', &[])
            }
            _ => Err("unsupported PostgreSQL message".into()),
        }
    }
}

pub(super) fn serve(app: &Gateway, input: &mut impl Read, out: &mut impl Write) -> Result<()> {
    let mut session = Session::default();
    let mut failed = false;
    loop {
        let mut tag = [0];
        input.read_exact(&mut tag).map_err(ioerr)?;
        let tag = tag[0];
        let bytes = body(input, 65536)?;
        match tag {
            b'X' => return Ok(()),
            b'H' => {
                out.flush().map_err(ioerr)?;
                continue;
            }
            b'S' => {
                failed = false;
                session.portals.clear();
            }
            _ if failed => continue,
            _ => {
                if let Err(e) = session.handle(app, out, tag, Packet(&bytes)) {
                    let code = if e.starts_with("403") {
                        "42501"
                    } else if e.contains("unsupported") {
                        "0A000"
                    } else {
                        "42601"
                    };
                    error(out, code, &e, false)?;
                    failed = tag != b'Q';
                }
                if tag != b'Q' {
                    continue;
                }
            }
        }
        send(out, b'Z', b"I")?;
        out.flush().map_err(ioerr)?;
    }
}
