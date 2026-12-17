//! Normalize once on admission so live and persisted rows have identical JSON values.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

pub(in crate::engine) fn uuid(s: &str, v7: bool) -> Option<[u8; 16]> {
    if s.len() != 36 || !s.is_ascii() || ![8, 13, 18, 23].iter().all(|&i| s.as_bytes()[i] == b'-') {
        return None;
    }
    let mut bytes = [0; 16];
    hex::decode_to_slice(s.replace('-', ""), &mut bytes).ok()?;
    // RFC 9562 section 5.7, version 0111 and variant 10.
    if v7 && (bytes[6] >> 4 != 7 || bytes[8] >> 6 != 2) {
        return None;
    }
    Some(bytes)
}

pub(in crate::engine) fn format_uuid(bytes: &[u8]) -> String {
    let h = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

fn decimal(s: &str) -> bool {
    fn digits(s: &str) -> bool {
        !s.is_empty() && s.bytes().all(|x| x.is_ascii_digit())
    }
    let body = s.strip_prefix('-').unwrap_or(s);
    s.len() <= 65536
        && body
            .split_once('.')
            .map_or_else(|| digits(body), |(a, b)| digits(a) && digits(b))
}

pub(super) fn normalize(v: &mut Value, kind: &str) -> bool {
    match kind {
        "timestamp with time zone" => v.as_i64().is_some_and(|t| t >= 0),
        "smallint" => v.as_i64().is_some_and(|x| i16::try_from(x).is_ok()),
        "integer" => v.as_i64().is_some_and(|x| i32::try_from(x).is_ok()),
        "bigint" => v.as_i64().is_some(),
        "uint32" => v.as_u64().is_some_and(|x| u32::try_from(x).is_ok()),
        "uint64" => v.as_u64().is_some(),
        "real" | "double precision" => {
            let Some(x) = v.as_f64() else { return false };
            let y = if kind == "real" { x as f32 as f64 } else { x };
            if !y.is_finite() {
                return false;
            }
            *v = json!(y);
            true
        }
        "boolean" => v.is_boolean(),
        "text" => v.as_str().is_some_and(|s| s.len() <= 65536),
        "decimal" => v.as_str().is_some_and(decimal),
        "uuid" | "uuid_v7" => {
            let Some(bytes) = v.as_str().and_then(|s| uuid(s, kind == "uuid_v7")) else {
                return false;
            };
            *v = Value::String(format_uuid(&bytes));
            true
        }
        "binary" => v.as_str().is_some_and(|s| {
            s.len() <= 87384 && STANDARD.decode(s).is_ok_and(|b| b.len() <= 65536)
        }),
        "json" => serde_json::to_vec(v).is_ok_and(|b| b.len() <= 65536),
        _ => false,
    }
}
