//! PostgreSQL v3 framing and the subset of scalar types exposed to drivers.
use super::*;
use std::io::{Read, Write};

pub fn send(out: &mut impl Write, tag: u8, body: &[u8]) -> Result<()> {
    out.write_all(&[tag])
        .and_then(|_| out.write_all(&((4 + body.len()) as u32).to_be_bytes()))
        .and_then(|_| out.write_all(body))
        .map_err(ioerr)
}
pub fn error(out: &mut impl Write, code: &str, message: &str, fatal: bool) -> Result<()> {
    let severity = if fatal { "FATAL" } else { "ERROR" };
    let message = message.replace('\0', "?");
    send(
        out,
        b'E',
        format!("S{severity}\0V{severity}\0C{code}\0M{message}\0\0").as_bytes(),
    )?;
    out.flush().map_err(ioerr)
}

pub fn body(input: &mut impl Read, max: usize) -> Result<Vec<u8>> {
    let mut len = [0; 4];
    input.read_exact(&mut len).map_err(ioerr)?;
    let n = u32::from_be_bytes(len) as usize;
    if !(4..=max).contains(&n) {
        return Err("invalid message size".into());
    }
    let mut data = vec![0; n - 4];
    input.read_exact(&mut data).map_err(ioerr)?;
    Ok(data)
}
pub struct Packet<'a>(pub &'a [u8]);
impl<'a> Packet<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).ok_or("short message")?;
        self.0 = b;
        Ok(a)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<usize> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()) as usize)
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn text(&mut self) -> Result<&'a str> {
        let n = self
            .0
            .iter()
            .position(|&b| b == 0)
            .ok_or("expected terminated string")?;
        std::str::from_utf8(&self.take(n + 1)?[..n]).map_err(|_| "expected UTF-8".into())
    }
    pub fn end(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err("unexpected message bytes".into())
        }
    }
    pub fn formats(&mut self, n: usize) -> Result<Vec<bool>> {
        let count = self.u16()?;
        if count != 0 && count != 1 && count != n {
            return Err("format count mismatch".into());
        }
        let mut formats = vec![];
        for _ in 0..count {
            formats.push(match self.u16()? {
                0 => false,
                1 => true,
                _ => return Err("unsupported format".into()),
            });
        }
        formats.resize(n, formats.first().copied().unwrap_or(false));
        Ok(formats)
    }
    pub fn param(&mut self, ty: u32, binary: bool) -> Result<Value> {
        let n = self.u32()?;
        if n == u32::MAX {
            return Ok(Value::Null);
        }
        let data = self.take(n as usize)?;
        let text = || std::str::from_utf8(data).map_err(|_| "expected UTF-8");
        macro_rules! read {
            ($t:ty) => {
                if binary {
                    <$t>::from_be_bytes(
                        data.try_into()
                            .map_err(|_| "invalid binary parameter width")?,
                    )
                } else {
                    text()?
                        .parse::<$t>()
                        .map_err(|_| "invalid numeric parameter")?
                }
            };
        }
        let v = match ty {
            BOOL => json!(match data {
                b"t" | b"true" | b"1" | [1] => true,
                b"f" | b"false" | b"0" | [0] => false,
                _ => return Err("invalid boolean".into()),
            }),
            INT2 => json!(read!(i16)),
            INT4 => json!(read!(i32)),
            INT8 => json!(read!(i64)),
            FLOAT4 => json!(read!(f32)),
            FLOAT8 => json!(read!(f64)),
            TEXT | 1043 | 705 => json!(text()?),
            _ => return Err(format!("unsupported parameter OID {ty}")),
        };
        if v.is_null() {
            return Err("non-finite parameter".into());
        }
        Ok(v)
    }
}
fn width(ty: u32) -> i16 {
    match ty {
        BOOL => 1,
        INT2 => 2,
        INT4 | FLOAT4 => 4,
        INT8 | FLOAT8 => 8,
        _ => -1,
    }
}
pub fn describe(out: &mut impl Write, cols: &Columns, binary: &[bool]) -> Result<()> {
    if cols.is_empty() {
        return send(out, b'n', &[]);
    }
    let mut buf = Vec::new();
    buf.extend_from_slice(&(cols.len() as u16).to_be_bytes());
    for (i, (name, ty)) in cols.iter().enumerate() {
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(&[0; 7]);
        buf.extend_from_slice(&ty.to_be_bytes());
        buf.extend_from_slice(&width(*ty).to_be_bytes());
        buf.extend_from_slice(&(-1i32).to_be_bytes());
        buf.extend_from_slice(&(binary.get(i).copied().unwrap_or(false) as i16).to_be_bytes());
    }
    send(out, b'T', &buf)
}
pub fn row(
    out: &mut impl Write,
    cols: &Columns,
    formats: &[bool],
    cells: &[Value],
    buf: &mut Vec<u8>,
) -> Result<()> {
    if cells.len() != cols.len() {
        return Err("schema changed, re-prepare statement".into());
    }
    buf.clear();
    buf.extend_from_slice(&(cells.len() as u16).to_be_bytes());
    for (i, (v, (_, ty))) in cells.iter().zip(cols).enumerate() {
        if v.is_null() {
            buf.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let pos = buf.len();
        buf.extend_from_slice(&[0; 4]);
        let binary = formats.get(i).copied().unwrap_or(false);
        let invalid = "value outside PostgreSQL result type";
        macro_rules! put {
            ($v:expr) => {{
                let number = $v;
                if binary {
                    buf.extend_from_slice(&number.to_be_bytes())
                } else {
                    write!(buf, "{number}").map_err(ioerr)?
                }
            }};
        }
        match *ty {
            BOOL => {
                let b = v.as_bool().ok_or(invalid)?;
                buf.push(if binary {
                    b as u8
                } else if b {
                    b't'
                } else {
                    b'f'
                })
            }
            INT2 => put!(i16::try_from(v.as_i64().ok_or(invalid)?).map_err(|_| invalid)?),
            INT4 => put!(i32::try_from(v.as_i64().ok_or(invalid)?).map_err(|_| invalid)?),
            INT8 => put!(v.as_i64().ok_or(invalid)?),
            FLOAT4 => put!(v.as_f64().ok_or(invalid)? as f32),
            FLOAT8 => put!(v.as_f64().ok_or(invalid)?),
            _ => {
                if let Some(s) = v.as_str() {
                    if s.contains('\0') {
                        return Err("PostgreSQL text cannot contain NUL".into());
                    }
                    buf.extend_from_slice(s.as_bytes())
                } else {
                    serde_json::to_writer(&mut *buf, v).map_err(ioerr)?
                }
            }
        }
        let size = (buf.len() - pos - 4) as u32;
        buf[pos..pos + 4].copy_from_slice(&size.to_be_bytes());
    }
    send(out, b'D', buf)
}
