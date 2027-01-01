//! Schema-directed WAL. Reuse prepared column bytes so encoding does not
//! allocate a second set of cells or convert numbers to decimal strings.
use super::*;

pub(super) const MAGIC: &[u8; 4] = b"BTW\x02";

/// Count the exact legacy compact JSON size for byte limits and flush triggers.
/// The retry path still needs the actual JSON for its stable SHA-256 identity.
pub(super) fn json_size(rows: &Batch) -> Result<usize> {
    let mut bytes = 1;
    let mut scratch = Vec::new();
    for (table, batch) in rows {
        // Names are validated ASCII identifiers. Include brackets, separators
        // and quotes, counting a trailing comma in place of each closing token.
        bytes += table.len() + 5;
        for row in batch {
            bytes += 2 + row.len();
            for cell in row {
                bytes += match cell {
                    Value::Null | Value::Bool(true) => 4,
                    Value::Bool(false) => 5,
                    Value::Number(x) if x.is_u64() => {
                        x.as_u64().unwrap().max(1).ilog10() as usize + 1
                    }
                    Value::Number(x) if x.is_i64() => {
                        x.as_i64().unwrap().unsigned_abs().ilog10() as usize + 2
                    }
                    Value::String(s) if !s.bytes().any(|b| b < 32 || b == b'"' || b == b'\\') => {
                        s.len() + 2
                    }
                    _ => {
                        scratch.clear();
                        serde_json::to_writer(&mut scratch, cell).map_err(storage)?;
                        scratch.len()
                    }
                };
            }
            if bytes > MAX_ROWS_BYTES {
                return Err("413 expanded batch too large".into());
            }
        }
    }
    Ok(bytes)
}

fn width(kind: &str) -> Option<usize> {
    match kind {
        "boolean" => Some(1),
        "smallint" => Some(2),
        "integer" | "uint32" | "real" => Some(4),
        "bigint" | "uint64" | "double precision" => Some(8),
        "uuid" | "uuid_v7" => Some(16),
        _ => None,
    }
}

pub(super) fn encode(
    plans: &BTreeMap<String, Plan>,
    prepared: &[(String, buffer::Prepared)],
    logical: usize,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(logical);
    for (name, batch) in prepared {
        let plan = &plans[name];
        out.push(name.len() as u8);
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&(batch.ticks().len() as u32).to_le_bytes());
        let mut prev = 0;
        for t in batch.ticks() {
            out.extend_from_slice(&(t - prev).to_le_bytes());
            prev = t;
        }
        for (i, (_, kind)) in plan.columns.iter().enumerate().skip(1) {
            if width(kind).is_none() || !plan.required[i] {
                for len in batch.lengths(i) {
                    out.extend_from_slice(&len.unwrap_or(u32::MAX).to_le_bytes());
                }
            }
            out.extend_from_slice(batch.column_bytes(i));
        }
    }
    if out.len() > MAX_ROWS_BYTES {
        return Err(storage("invalid expanded WAL size"));
    }
    zstd::bulk::compress(&out, 1).map_err(storage)
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    src.split_off(..n)
        .ok_or_else(|| storage("truncated binary WAL"))
}

pub(super) fn decode(plans: &BTreeMap<String, Plan>, mut src: &[u8]) -> Result<Batch> {
    let mut batch = Batch::new();
    let mut left = 65536;
    while !src.is_empty() {
        let len = take(&mut src, 1)?[0] as usize;
        let name = std::str::from_utf8(take(&mut src, len)?).map_err(storage)?;
        let plan = plans
            .get(name)
            .ok_or_else(|| storage("unknown WAL table"))?;
        let n = u32::from_le_bytes(take(&mut src, 4)?.try_into().unwrap()) as usize;
        if n == 0 || n > left || batch.contains_key(name) {
            return Err(storage("invalid WAL rows"));
        }
        left -= n;
        let mut rows = Vec::with_capacity(n);
        let mut tick = 0i64;
        for delta in take(&mut src, 8 * n)?.as_chunks::<8>().0 {
            tick = tick
                .checked_add(i64::from_le_bytes(*delta))
                .ok_or_else(|| storage("invalid WAL timestamp"))?;
            let mut row = Row::with_capacity(plan.columns.len());
            row.push(Value::from(tick));
            rows.push(row);
        }
        for (i, (_, kind)) in plan.columns.iter().enumerate().skip(1) {
            let fixed = width(kind);
            let lens = if fixed.is_none() || !plan.required[i] {
                take(&mut src, 4 * n)?.as_chunks::<4>().0
            } else {
                &[]
            };
            for (j, row) in rows.iter_mut().enumerate() {
                let size = if lens.is_empty() {
                    fixed.unwrap()
                } else {
                    let len = u32::from_le_bytes(lens[j]);
                    if len == u32::MAX {
                        row.push(Value::Null);
                        continue;
                    }
                    len as usize
                };
                if size > 65536 || fixed.is_some_and(|x| x != size) {
                    return Err(storage("invalid WAL cell width"));
                }
                let bytes = take(&mut src, size)?;
                let v = match kind.as_str() {
                    "json" => serde_json::from_slice(bytes).map_err(storage)?,
                    "text" | "decimal" => Value::from(std::str::from_utf8(bytes).map_err(storage)?),
                    "boolean" if bytes[0] > 1 => return Err(storage("invalid WAL boolean")),
                    _ => segments::value(Some(bytes.to_vec()), kind),
                };
                if v.is_null() {
                    return Err(storage("invalid WAL cell"));
                }
                row.push(v);
            }
        }
        batch.insert(name.to_owned(), rows);
    }
    Ok(batch)
}

#[test]
fn logical_bytes_match_compact_json() {
    let rows: Batch = serde_json::from_value(json!({
        "a": [[0,i64::MIN,u64::MAX,0,-1,-0.0,1e-120,1.0],[10,10,99,100,1000,10000]],
        "second": [[2,"",true,false,null,"\u{0001}\n\"\\ø",["foo", 0],{"foo":0,"a":null}]]
    }))
    .unwrap();
    assert_eq!(
        json_size(&rows).unwrap(),
        serde_json::to_vec(&rows).unwrap().len()
    );
    let mut rows = Batch::from([(
        "a".to_owned(),
        vec![vec![json!(1), json!("a".repeat(65536))]; 256],
    )]);
    assert!(json_size(&rows).unwrap_err().starts_with("413"));
    rows.get_mut("a").unwrap().pop();
    assert_eq!(
        json_size(&rows).unwrap(),
        serde_json::to_vec(&rows).unwrap().len()
    );
}
