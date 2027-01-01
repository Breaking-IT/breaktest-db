//! Optional in-process bridge for tools/influxql. No listener or writer.
use super::Store;
use serde_json::Value;
use std::{
    collections::HashMap,
    ffi::{CStr, c_char},
    path::PathBuf,
    slice,
    sync::OnceLock,
};

static READER: OnceLock<(PathBuf, Store)> = OnceLock::new();

// SAFETY: the gateway supplies a NUL-terminated root for this call only.
#[unsafe(no_mangle)]
unsafe extern "C" fn bt_open_snapshot(root: *const c_char) -> bool {
    std::panic::catch_unwind(|| {
        let Ok(path) = unsafe { CStr::from_ptr(root) }.to_str() else {
            return false;
        };
        let path = PathBuf::from(path);
        if !path.join(".datasets").is_dir() {
            return false;
        }
        let mut store = Store::default();
        store.immutable = true;
        READER.set((path, store)).is_ok()
    })
    .unwrap_or(false)
}

fn string(out: &mut Vec<u8>, s: &str) {
    out.extend((s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

// A row belongs to one series. Retain indices, never copy the rows or tag
// strings. Preserve SQL time order within each series, including ties.
fn partition(rows: &[Value], dims: &[u32]) -> Result<Vec<Vec<usize>>, String> {
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut ids = HashMap::new();
    let mut key = Vec::with_capacity(dims.len());
    for (i, row) in rows.iter().enumerate() {
        key.clear();
        for &d in dims {
            key.push(row[d as usize].as_str().unwrap_or(""));
        }
        let id = match ids.get(&key) {
            Some(&id) => id,
            None => {
                let id = groups.len();
                if id >= 10000 {
                    return Err("too many series".into());
                }
                ids.insert(key.clone(), id);
                groups.push(Vec::new());
                id
            }
        };
        groups[id].push(i);
    }
    Ok(groups)
}

fn encode(data: &Value, dims: &[u32], budget: usize) -> Result<Vec<u8>, String> {
    let cols = data["columns"].as_array().ok_or("missing columns")?;
    let rows = data["rows"].as_array().ok_or("missing rows")?;
    if data["truncated"] == true
        || rows.len() > 50001
        || dims.iter().any(|&i| i as usize >= cols.len())
    {
        return Err("invalid or truncated snapshot result".into());
    }
    // With no partition keys, SQL order is already the wire order.
    // Avoid hashing an empty tuple and allocating a row index per bucket.
    let groups = if dims.is_empty() {
        Vec::new()
    } else {
        partition(rows, dims)?
    };
    let mut out = vec![u8::from(data["more"] == true)];
    out.extend((cols.len() as u32).to_le_bytes());
    for col in cols {
        string(&mut out, col.as_str().ok_or("invalid column")?)
    }
    let mut batch = |size: usize, indices: &mut dyn Iterator<Item = usize>| -> Result<(), String> {
        out.extend((size as u32).to_le_bytes());
        for i in indices {
            let row = rows[i].as_array().ok_or("invalid row")?;
            if row.len() != cols.len() {
                return Err("invalid row width".into());
            }
            for v in row {
                match v {
                    Value::Null => out.push(0),
                    Value::Bool(b) => out.push(1 + u8::from(*b)),
                    Value::String(s) => {
                        out.push(3);
                        string(&mut out, s)
                    }
                    Value::Number(n) => {
                        if let Some(i) = n.as_i64() {
                            out.push(4);
                            out.extend(i.to_le_bytes())
                        } else if let Some(u) = n.as_u64() {
                            out.push(5);
                            out.extend(u.to_le_bytes())
                        } else {
                            out.push(6);
                            out.extend(n.as_f64().ok_or("invalid number")?.to_le_bytes())
                        }
                    }
                    _ => return Err("unsupported snapshot cell".into()),
                }
            }
            if out.len() > budget {
                return Err("response limit reached, narrow the time range".into());
            }
        }
        Ok(())
    };
    if dims.is_empty() && !rows.is_empty() {
        batch(rows.len(), &mut (0..rows.len()))?;
    }
    for group in groups {
        batch(group.len(), &mut group.into_iter())?;
    }
    Ok(out)
}

// SAFETY: strings and dimension indices are borrowed only during this call.
// The caller returns the exact pointer and length once via bt_free_snapshot.
#[unsafe(no_mangle)]
unsafe extern "C" fn bt_snapshot_sql(
    db: *const c_char,
    stmt: *const c_char,
    dims: *const u32,
    n: usize,
    budget: usize,
    len: *mut usize,
) -> *mut u8 {
    let result = std::panic::catch_unwind(|| -> Result<Vec<u8>, String> {
        let reader = READER.get().ok_or("snapshot not open")?;
        let db = unsafe { CStr::from_ptr(db) }
            .to_str()
            .map_err(|_| "invalid database")?;
        let sql = unsafe { CStr::from_ptr(stmt) }
            .to_str()
            .map_err(|_| "invalid SQL")?;
        let dims = if n == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(dims, n) }
        };
        let data = reader.1.snapshot_sql(&reader.0, db, sql)?;
        encode(&data, dims, budget.min(32 << 20))
    })
    .unwrap_or_else(|_| Err("snapshot query failed".into()));
    let mut bytes = result
        .unwrap_or_else(|e| {
            let mut b = vec![255];
            b.extend(e.as_bytes());
            b
        })
        .into_boxed_slice();
    unsafe { *len = bytes.len() };
    let ptr = bytes.as_mut_ptr();
    std::mem::forget(bytes);
    ptr
}

#[unsafe(no_mangle)]
unsafe extern "C" fn bt_free_snapshot(ptr: *mut u8, len: usize) {
    drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unpartitioned_batch_preserves_order_and_budget() {
        let data = json!({"columns":["time","tag","n"],
            "rows":[[5,"a",null],[5,"a",0],[8,"a",42]]});
        let expected = encode(&data, &[1], 1024).unwrap();
        assert_eq!(encode(&data, &[], expected.len()).unwrap(), expected);
        assert!(encode(&data, &[], expected.len() - 1).is_err());
        let empty = json!({"columns":["time"],"rows":[]});
        assert_eq!(
            encode(&empty, &[], 1024).unwrap(),
            encode(&empty, &[0], 1024).unwrap()
        );
    }

    #[test]
    fn series_keys_are_tuples_and_missing_tags_match_empty_strings() {
        let data = json!({
            "columns":["time","a","b"],
            "rows":[[1,"a,b","c"],[2,"a","b,c"],[3,"a,b","c"],[4,null,"c"],[5,"","c"]]
        });
        let rows = data["rows"].as_array().unwrap();
        assert_eq!(
            partition(rows, &[1, 2]).unwrap(),
            vec![vec![0, 2], vec![1], vec![3, 4]]
        );
        assert!(encode(&data, &[3], 1024).is_err());
        assert!(encode(&data, &[1], 10).is_err());
    }
}
