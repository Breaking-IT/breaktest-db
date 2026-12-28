//! Read HTTP/1.1 chunked requests, including streamed gzip bodies.
//! No trailers, chunk extensions or mixed framing on this write-only path.
use std::io::{BufRead, Read};

pub(super) fn chunks(input: &mut impl BufRead, limit: usize) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    let mut line = Vec::new();
    let mut ending = [0; 2];
    for _ in 0..65536 {
        line.clear();
        input
            .by_ref()
            .take(20)
            .read_until(b'\n', &mut line)
            .map_err(|_| "400 chunk header")?;
        let digits = line.strip_suffix(b"\r\n").ok_or("400 chunk syntax")?;
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_hexdigit) {
            return Err("400 chunk size".into());
        }
        let n = usize::from_str_radix(std::str::from_utf8(digits).unwrap(), 16)
            .map_err(|_| "400 chunk size")?;
        let start = body.len();
        if n > limit - start {
            return Err("413 write budget".into());
        }
        body.resize(start + n, 0);
        input
            .read_exact(&mut body[start..])
            .and_then(|_| input.read_exact(&mut ending))
            .map_err(|_| "400 incomplete chunk")?;
        if ending != *b"\r\n" {
            return Err("400 chunk terminator".into());
        }
        if n == 0 {
            return Ok(body);
        }
    }
    Err("413 chunk count".into())
}

#[test]
fn chunk_boundaries_and_budget() {
    let mut input = b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\nnext".as_slice();
    assert_eq!(chunks(&mut input, 8 << 20).unwrap(), b"abcde");
    assert_eq!(input, b"next");
    for mut bad in [
        b"800001\r\n".as_slice(),
        b"1\r\nA",
        b"1\nA\r\n",
        b"+1\r\n",
        b"0\r\na:1\r\n\r\n",
    ] {
        assert!(chunks(&mut bad, 8 << 20).is_err());
    }
}

/// Only Influx endpoints accept a v1 Basic password. Native routes remain Bearer-only.
pub(super) fn token(auth: &str, v1: bool) -> Result<std::borrow::Cow<'_, str>, String> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    if let Some(t) = auth
        .strip_prefix("Token ")
        .or_else(|| auth.strip_prefix("Bearer "))
    {
        return Ok(t.into());
    }
    if v1
        && let Some(encoded) = auth.strip_prefix("Basic ")
        && let Ok(pair) = STANDARD.decode(encoded)
        && let Ok(pair) = String::from_utf8(pair)
        && let Some((user, password)) = pair.split_once(':')
        && !user.is_empty()
        && !password.is_empty()
    {
        return Ok(password.to_owned().into());
    }
    Err("401 token required".into())
}

pub(super) fn ping(path: &str) -> bool {
    path == "/ping"
        || path
            .strip_prefix("/ping?wait_for_leader=")
            .and_then(|v| v.strip_suffix('s'))
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
}

// Strip credentials before routing. Never echo a URL or decoded secret in an error.
pub(super) fn write_credentials<'a>(
    path: &'a str,
    auth: Option<&'a str>,
    allow: bool,
) -> Result<(std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>), String> {
    let v1 = path.starts_with("/write?");
    if v1 && allow {
        let mut pairs = Vec::new();
        let mut password = None;
        let mut user = false;
        for pair in path[7..].split('&') {
            match pair.split_once('=') {
                Some(("u", _)) if !user => user = true,
                Some(("p", value)) if password.is_none() && !value.is_empty() => {
                    password = Some(value)
                }
                Some(("u" | "p", _)) => return Err("400 ambiguous write credentials".into()),
                _ => pairs.push(pair),
            }
        }
        if user || password.is_some() {
            if auth.is_some() {
                return Err("400 ambiguous write credentials".into());
            }
            let mut input = password.ok_or("401 token required")?.bytes();
            let mut bytes = Vec::new();
            while let Some(c) = input.next() {
                bytes.push(match c {
                    b'+' => b' ',
                    b'%' => {
                        let mut hex = || {
                            input
                                .next()
                                .and_then(|b| (b as char).to_digit(16))
                                .ok_or("400 malformed write credentials")
                        };
                        (16 * hex()? + hex()?) as u8
                    }
                    _ => c,
                });
            }
            return Ok((
                format!("/write?{}", pairs.join("&")).into(),
                String::from_utf8(bytes)
                    .map_err(|_| "400 malformed write credentials")?
                    .into(),
            ));
        }
    }
    Ok((path.into(), token(auth.ok_or("401 token required")?, v1)?))
}
