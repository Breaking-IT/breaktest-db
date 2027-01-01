//! Binary ingestion decoding shared by the service and experiments.
use super::*;
#[cfg(feature = "experiments")]
pub(crate) fn decode(encoded: &[u8], man: &Value) -> BTreeMap<String, Vec<Row>> {
    decode_limit(encoded, man, CAP)
}
#[cfg(feature = "experiments")]
pub(crate) fn decode_limit(
    encoded: &[u8],
    man: &Value,
    limit: usize,
) -> BTreeMap<String, Vec<Row>> {
    decode_window(encoded, man, limit, 27)
}
#[cfg(feature = "experiments")]
pub(crate) fn decode_window(
    encoded: &[u8],
    man: &Value,
    limit: usize,
    window_log: u32,
) -> BTreeMap<String, Vec<Row>> {
    assert!(encoded.len() <= CAP);
    let mut decoded = vec![];
    let mut decoder = zstd::stream::read::Decoder::new(encoded).unwrap();
    decoder.window_log_max(window_log).unwrap();
    decoder
        .take((limit + 1) as u64)
        .read_to_end(&mut decoded)
        .unwrap();
    assert!(decoded.len() <= limit);
    let mut groups = BTreeMap::new();
    decode_multipart(&decoded, man["boundary"].as_str().unwrap(), &mut groups);
    // Resolve column rules once per table; per-cell JSON lookups dominated decode.
    let run = man["fixture_manifest"]["run_id"].as_str().map(str::as_bytes);
    for (t, rows) in &groups {
        assert!(man["fingerprints"].get(t).is_some());
        let rules: Vec<_> = cols(man, t)
            .into_iter()
            .enumerate()
            .map(|(i, (name, kind))| {
                let required =
                    man["fixture_manifest"]["tables"][t]["columns"][i]["is_nullable"] == "NO";
                let width = match kind.as_str() {
                    "integer" => Some(4),
                    "bigint" | "timestamp with time zone" | "double precision" => Some(8),
                    "boolean" => Some(1),
                    "uuid" => Some(16),
                    _ => None,
                };
                (required, name == "run_id", kind == "text", kind == "boolean", width)
            })
            .collect();
        for r in rows {
            assert_eq!(r.len(), rules.len());
            for (v, &(required, is_run, text, boolean, width)) in r.iter().zip(&rules) {
                if required {
                    assert!(v.is_some());
                }
                if is_run {
                    assert_eq!(v.as_deref(), Some(run.unwrap()));
                }
                if let Some(v) = v {
                    if text {
                        std::str::from_utf8(v).unwrap();
                    }
                    if boolean {
                        assert!(v == &[0] || v == &[1]);
                    }
                    if let Some(n) = width {
                        assert_eq!(v.len(), n)
                    }
                }
            }
        }
    }
    groups
}

// A known frame length avoids repeated growth for ordinary batches. Leave
// room for the EOF probe. Streaming and concatenated frames still use the
// bounded decoder below, so this untrusted hint never determines acceptance.
fn initial_capacity(encoded: &[u8], limit: usize) -> usize {
    zstd::zstd_safe::get_frame_content_size(encoded)
        .ok()
        .flatten()
        .and_then(|n| usize::try_from(n).ok())
        .map_or_else(|| encoded.len().min(64 * 1024), |n| n.saturating_add(1))
        .min(256 * 1024)
        .min(limit)
}

use crate::schema::WireRule;

// Specialize the common COPY layout only when every catalog rule matches.
// Both paths use the same validation, including nullable cells and run identity.
const TEXT: WireRule = WireRule {
    required: false, run_id: false, text: true, boolean: false, width: None,
};
const INT: WireRule = WireRule { text: false, width: Some(4), ..TEXT };
const REQUEST_RULES: [WireRule; 12] = [
    WireRule { required: true, width: Some(8), ..INT },
    WireRule { required: true, run_id: true, ..TEXT },
    TEXT, TEXT, WireRule { required: true, ..TEXT },
    WireRule { required: true, boolean: true, width: Some(1), ..INT },
    INT, INT, TEXT, INT, INT, INT,
];

#[inline(always)]
fn cell<'a>(input: &mut &'a [u8], run: &str, rule: WireRule) -> Option<&'a [u8]> {
    let len = i32v(take(input, 4));
    if len == -1 {
        assert!(!rule.required && !rule.run_id);
        return None;
    }
    assert!(len >= 0);
    if let Some(width) = rule.width {
        assert_eq!(len as usize, width);
    }
    let bytes = take(input, len as usize);
    if rule.run_id {
        assert_eq!(bytes, run.as_bytes());
    } else if rule.text && (bytes.len() > 32 || !bytes.is_ascii()) {
        std::str::from_utf8(bytes).unwrap();
    }
    if rule.boolean {
        assert!(bytes == [0] || bytes == [1]);
    }
    Some(bytes)
}

/// Validate COPY cells while borrowed from the bounded decompression buffer.
/// The hot sampler path can retain numeric fields and dictionary IDs directly.
/// `limit` and `window_log` bound what a small compressed body can expand to.
pub(crate) fn visit(encoded:&[u8],boundary:&str,run:&str,limit:usize,window_log:u32,mut visit:impl FnMut(&str,&[Option<&[u8]>])) {
    // The request body is already buffered. Decode directly from the slice
    // and cap the initial reservation independently of untrusted frame sizes.
    let mut decoded = Vec::with_capacity(initial_capacity(encoded, limit));
    let mut decoder = zstd::stream::read::Decoder::with_buffer(encoded).unwrap();
    decoder.window_log_max(window_log).unwrap();
    decoder.take((limit+1) as u64).read_to_end(&mut decoded).unwrap();assert!(decoded.len()<=limit);
    let marker=format!("--{boundary}");let mut b=decoded.as_slice();
    loop {
        assert_eq!(take(&mut b,marker.len()),marker.as_bytes());
        if b.starts_with(b"--\r\n") {take(&mut b,4);assert!(b.is_empty());break;}
        assert_eq!(take(&mut b,2),b"\r\n");let end=b.windows(4).position(|w|w==b"\r\n\r\n").unwrap();
        let h=std::str::from_utf8(take(&mut b,end)).unwrap();take(&mut b,4);
        let table=h.lines().find_map(|l|l.strip_prefix("X-Table: public.")).unwrap().trim();
        assert!(table.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'_'));assert!(h.contains("X-Format: binary"));
        let dataset = crate::schema::builtins().get(table).expect("unknown COPY table");
        assert_eq!(dataset.kind, crate::schema::Kind::RunInput);
        let rules = &dataset.rules;
        assert_eq!(take(&mut b,19),b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0");
        let mut row=vec![None;rules.len()];
        let requests = rules.as_slice() == REQUEST_RULES;
        loop {
            crate::engine::memory::row();let n=i16::from_be_bytes(take(&mut b,2).try_into().unwrap());if n== -1 {break;}
            assert!((1..128).contains(&n));assert_eq!(n as usize,rules.len());
            if requests {
                // Keep each rule constant even on targets that leave array
                // initialization as a loop.
                let mut read = |i: usize| cell(&mut b, run, REQUEST_RULES[i]);
                let cells = [
                    read(0), read(1), read(2), read(3), read(4), read(5),
                    read(6), read(7), read(8), read(9), read(10), read(11),
                ];
                visit(table, &cells);
            } else {
                for (slot, &rule) in row.iter_mut().zip(rules) {
                    *slot = cell(&mut b, run, rule);
                }
                visit(table, &row);
            }
        }
        assert_eq!(take(&mut b,2),b"\r\n");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn compress(bytes:&[u8],window_log:u32)->Vec<u8> {
        let mut encoder=zstd::stream::write::Encoder::new(vec![],1).unwrap();encoder.window_log(window_log).unwrap();
        std::io::Write::write_all(&mut encoder,bytes).unwrap();encoder.finish().unwrap()
    }
    fn panic_message(encoded:&[u8],limit:usize)->String {
        let panic=std::panic::catch_unwind(|| visit(encoded,"b","demo",limit,18,|_,_|{})).unwrap_err();
        panic.downcast_ref::<String>().cloned().or_else(||panic.downcast_ref::<&str>().map(|m|m.to_string())).unwrap()
    }
    #[test]
    fn request_layout_checks_nulls_widths_text_and_identity() {
        let dataset = crate::schema::builtins().get("requests_raw").unwrap();
        assert_eq!(dataset.rules, REQUEST_RULES);
        let valid: [Option<&[u8]>; 12] = [
            Some(&[0; 8]), Some(b"demo"), None, None, Some("café".as_bytes()),
            Some(&[1]), None, Some(&[0; 4]), None, None, None, None,
        ];
        let encode = |cells: [Option<&[u8]>; 12]| {
            let mut body = b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
            body.extend(12i16.to_be_bytes());
            for value in cells {
                body.extend(value.map_or(-1, |v| v.len() as i32).to_be_bytes());
                body.extend(value.unwrap_or_default());
            }
            body.extend(b"\xff\xff\r\n--b--\r\n");
            compress(&body, 17)
        };
        let mut seen = 0;
        visit(&encode(valid), "b", "demo", 1024, 18, |_, row| {
            assert_eq!(row, valid);
            seen += 1;
        });
        assert_eq!(seen, 1);
        for (i, value) in [
            (0, None), (1, Some(&b"other"[..])), (2, Some(&[255][..])),
            (4, None), (5, Some(&[2][..])), (7, Some(&[0; 3][..])),
        ] {
            let mut invalid = valid;
            invalid[i] = value;
            panic_message(&encode(invalid), 1024);
        }
    }

    #[test]
    fn frame_length_is_only_a_bounded_reservation_hint() {
        let block = zstd::bulk::compress(&vec![0; 160_000], 1).unwrap();
        assert_eq!(initial_capacity(&block, 1 << 20), 160_001);
        assert_eq!(initial_capacity(&block, 1024), 1024);
        let big = zstd::bulk::compress(&vec![0; 512_000], 1).unwrap();
        assert_eq!(initial_capacity(&big, 1 << 20), 256 * 1024);
        let streaming = compress(&[0; 1024], 17);
        assert_eq!(initial_capacity(&streaming, 1 << 20), streaming.len());
        assert_eq!(initial_capacity(b"bad", 10), 3);
    }

    #[test]
    fn decompression_is_bounded_by_output_and_window() {
        let zeros=vec![0u8;64*1024];
        assert!(panic_message(&compress(&zeros,17),1024).contains("decoded.len() <= limit"));
        assert!(panic_message(&compress(&zeros,24),1<<20).contains("too much memory"));
    }
}
