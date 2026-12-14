//! Independent per-block dictionaries and delta/zigzag variable integers; compressed before disk.
use super::*;
fn put(mut x: u64, b: &mut Vec<u8>) {
    while x >= 128 {
        b.push((x as u8) | 128);
        x >>= 7;
    }
    b.push(x as u8);
}
fn get(b: &mut &[u8]) -> u64 {
    let mut x = 0;
    for shift in (0..=63).step_by(7) {
        let v = take(b, 1)[0];
        assert!(shift < 63 || v <= 1);
        x |= ((v & 127) as u64) << shift;
        if v < 128 {
            return x;
        }
    }
    panic!("varint overflow")
}
fn zig(x: i64) -> u64 {
    ((x << 1) ^ (x >> 63)) as u64
}
fn unzig(x: u64) -> i64 {
    ((x >> 1) as i64) ^ (-((x & 1) as i64))
}
fn encode(rows: &[Row], col: usize, kind: &str) -> Vec<u8> {
    let numeric = matches!(kind, "integer" | "bigint" | "timestamp with time zone");
    let mut b = vec![if numeric {
        if kind == "integer" { 4 } else { 8 }
    } else {
        0
    }];
    if numeric {
        let mut previous = 0i64;
        for r in rows {
            match &r[col] {
                None => b.push(0),
                Some(v) => {
                    b.push(1);
                    let x = if kind == "integer" {
                        i32v(v) as i64
                    } else {
                        i64v(v)
                    };
                    put(zig(x.wrapping_sub(previous)), &mut b);
                    previous = x;
                }
            }
        }
    } else {
        let mut ids = HashMap::<Vec<u8>, u64>::new();
        let mut dict = Vec::new();
        for r in rows {
            if let Some(v) = &r[col] {
                if !ids.contains_key(v) {
                    ids.insert(v.clone(), dict.len() as u64 + 1);
                    dict.push(v);
                }
            }
        }
        put(dict.len() as u64, &mut b);
        for v in dict {
            put(v.len() as u64, &mut b);
            b.extend(v);
        }
        for r in rows {
            put(r[col].as_ref().map_or(0, |v| ids[v]), &mut b);
        }
    }
    b
}
fn decode(mut b: &[u8], rows: &mut [Row]) {
    let tag = take(&mut b, 1)[0];
    if tag == 4 || tag == 8 {
        let mut previous = 0i64;
        for row in rows {
            let present = take(&mut b, 1)[0];
            assert!(present <= 1);
            row.push(if present == 0 {
                None
            } else {
                let x = previous.wrapping_add(unzig(get(&mut b)));
                previous = x;
                Some(if tag == 4 {
                    i32::try_from(x).unwrap().to_be_bytes().to_vec()
                } else {
                    x.to_be_bytes().to_vec()
                })
            });
        }
    } else {
        assert_eq!(tag, 0);
        let n = get(&mut b) as usize;
        assert!(n <= rows.len());
        let mut dict = vec![None];
        for _ in 0..n {
            let len = get(&mut b) as usize;
            dict.push(Some(take(&mut b, len).to_vec()));
        }
        for row in rows {
            row.push(dict[get(&mut b) as usize].clone());
        }
    }
    assert!(b.is_empty());
}
pub fn write(f: &mut File, rows: &[Row], columns: &[(String, String)]) {
    if rows.is_empty() {
        return;
    }
    f.write_all(b"BTC2").unwrap();
    f.write_all(&u32b(rows.len())).unwrap();
    f.write_all(&u32b(columns.len())).unwrap();
    for (i, (_, kind)) in columns.iter().enumerate() {
        let b = encode(rows, i, kind);
        assert!(b.len() <= CAP);
        let z = zstd::encode_all(b.as_slice(), 1).unwrap();
        f.write_all(&u32b(b.len())).unwrap();
        f.write_all(&u32b(z.len())).unwrap();
        f.write_all(&Sha256::digest(&b)).unwrap();
        f.write_all(&z).unwrap();
    }
}
pub fn read(path: &Path, mut consume: impl FnMut(Row)) {
    let mut f = File::open(path).unwrap();
    loop {
        let mut h = [0; 4];
        match f.read(&mut h).unwrap() {
            0 => break,
            4 => {}
            _ => panic!("short header"),
        };
        assert_eq!(&h, b"BTC2");
        f.read_exact(&mut h).unwrap();
        let n = u32::from_be_bytes(h) as usize;
        assert!(n <= 1_000_000);
        f.read_exact(&mut h).unwrap();
        let width = u32::from_be_bytes(h) as usize;
        assert!(width < 128);
        let mut rows = vec![Vec::with_capacity(width); n];
        for _ in 0..width {
            f.read_exact(&mut h).unwrap();
            let raw = u32::from_be_bytes(h) as usize;
            f.read_exact(&mut h).unwrap();
            let len = u32::from_be_bytes(h) as usize;
            assert!(raw <= CAP && len <= CAP + 1024 * 1024);
            let mut hash = [0; 32];
            f.read_exact(&mut hash).unwrap();
            let mut z = vec![0; len];
            f.read_exact(&mut z).unwrap();
            let mut b = Vec::new();
            zstd::stream::read::Decoder::new(z.as_slice())
                .unwrap()
                .take((CAP + 1) as u64)
                .read_to_end(&mut b)
                .unwrap();
            assert_eq!(raw, b.len());
            assert_eq!(Sha256::digest(&b).as_slice(), hash);
            decode(&b, &mut rows);
        }
        for row in rows {
            consume(row)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn null_dictionary_delta_extremes() {
        let cols: Vec<(String, String)> =
            vec![("i".into(), "bigint".into()), ("s".into(), "text".into())];
        let rows = vec![
            vec![Some(i64::MAX.to_be_bytes().to_vec()), Some(vec![])],
            vec![None, None],
            vec![
                Some(i64::MIN.to_be_bytes().to_vec()),
                Some(b"repeated".to_vec()),
            ],
            vec![
                Some(0i64.to_be_bytes().to_vec()),
                Some(b"repeated".to_vec()),
            ],
        ];
        let mut actual = vec![vec![]; rows.len()];
        for i in 0..2 {
            decode(&encode(&rows, i, &cols[i].1), &mut actual)
        }
        assert_eq!(rows, actual);
    }
}
