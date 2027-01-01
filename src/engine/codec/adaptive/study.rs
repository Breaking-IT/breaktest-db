//! Offline experiments. These intentionally do not register a new run format.
use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::time::Instant;

fn frame(rows: &[Row], col: usize, mode: usize) -> (Vec<u8>, Vec<u8>) {
    let cells: Vec<_> = rows.iter().map(|r| r[col].as_deref()).collect();
    let data = match mode {
        0 => encode(rows, col, "text"),
        1 => plain(&cells, false),
        _ => return choose(&cells, col, "text", 3, false),
    };
    let compressed = zstd::encode_all(data.as_slice(), 3).unwrap();
    (data, compressed)
}
fn median(mut f: impl FnMut() -> usize) -> (usize, u128) {
    let mut samples = vec![];
    let size = f();
    for _ in 0..7 {
        let start = Instant::now();
        let n = std::hint::black_box(f());
        samples.push(start.elapsed().as_micros());
        assert_eq!(size, n);
    }
    samples.sort();
    (size, samples[3])
}

fn compare(label: &str, rows: &[Row], cols: std::ops::Range<usize>) {
    for mode in 0..3 {
        let (bytes, us) = median(|| {
            cols.clone()
                .map(|col| {
                    let (b, z) = frame(rows, col, mode);
                    std::hint::black_box(Sha256::digest(&b));
                    z.len() + 40
                })
                .sum()
        });
        let mut frames = vec![];
        for col in cols.clone() {
            let (b, z) = frame(rows, col, mode);
            let mut cursor = Cursor::new(b, rows.len());
            for row in rows {
                assert_eq!(cursor.next(), row[col]);
            }
            cursor.finished();
            frames.push(z);
        }
        let (_, read) = median(|| {
            frames
                .iter()
                .map(|z| {
                    let b = zstd::decode_all(z.as_slice()).unwrap();
                    std::hint::black_box(Sha256::digest(&b));
                    let mut c = Cursor::new(b, rows.len());
                    let mut size = 0;
                    for _ in rows {
                        size += std::hint::black_box(c.next()).map_or(0, |v| v.len());
                    }
                    c.finished();
                    size
                })
                .sum()
        });
        println!("{label} mode={mode} bytes={bytes} encode_us={us} scan_us={read}");
    }
}

fn bytes(s: &str) -> Option<Vec<u8>> {
    Some(s.as_bytes().to_vec())
}

#[test]
#[ignore = "local error storage measurements"]
#[cfg(any(feature = "breaktest", not(feature = "generic")))]
fn error_storage_study() {
    for (count, unique, padding) in [
        (64, 64, 0),
        (4096, 1, 0),
        (4096, 32, 0),
        (4096, 3200, 0),
        (4096, 4096, 0),
        (4096, 4096, 2048),
    ] {
        let detail = "a".repeat(padding);
        let schema = crate::schema::builtins()
            .get("requests_error")
            .unwrap()
            .layout();
        let rows: Vec<Row> = (0i64..count).map(|i| {
            let hash = Sha256::digest((i % unique).to_be_bytes());
            let id = hex::encode(&hash[..16]);
            let mut uuid = Sha256::digest(i.to_be_bytes())[..16].to_vec();
            uuid[..6].copy_from_slice(&(1_750_000_000_000i64 + i * 2).to_be_bytes()[2..]);
            uuid[6] = 0x70 | (uuid[6] & 15);
            uuid[8] = 0x80 | (uuid[8] & 63);
            let request = format!(concat!(
                "Host: example.test\r\nAccept: application/json\r\n",
                "User-Agent: PerformanceTest/1.0\r\nContent-Type: application/json\r\n",
                "X-Request-ID: {0}\n\n{{\"order\":\"{0}\",\"currency\":\"EUR\"}}"
            ), id);
            let response = format!("Content-Type: application/json\r\nCache-Control: no-store\r\nRetry-After: 30\r\nX-Trace-ID: {id}");
            let body = format!(r#"{{"status":503,"error":"Service unavailable{detail}","traceId":"{id}","retryAfter":30}}"#);
            vec![
                Some((i * 2000).to_be_bytes().to_vec()), bytes("demo"), bytes("west"), bytes("node-1"), bytes("checkout"), bytes("POST order"), bytes("503"),
                Some(42i32.to_be_bytes().to_vec()), Some(3i32.to_be_bytes().to_vec()),
                bytes("https://example.test/api/orders"), bytes("expected 201"), bytes("Service unavailable"),
                bytes(&request), bytes(&response), bytes(&body), Some(uuid),
            ]
        }).collect();
        let mut full = vec![];
        super::super::write(&mut full, &rows, &schema, 3);
        let mut pos = 0;
        super::super::read_stream(full.as_slice(), |r| {
            assert_eq!(r, rows[pos]);
            pos += 1;
        });
        assert_eq!(pos, rows.len());
        println!(
            "n={count} unique={unique} pad={padding} current full block={}",
            full.len()
        );
        compare(&format!("http-{unique}"), &rows, 12..15);
    }
}

#[test]
#[ignore = "generate local WebP fixtures with tools/error_screenshots.cjs first"]
fn screenshot_storage_study() {
    for (name, distinct) in [
        ("reference", 1),
        ("reference", 4),
        ("reference", 32),
        ("orders", 32),
    ] {
        let label = format!("{name}-{distinct}");
        let images: Vec<_> = (0..32)
            .map(|i| {
                std::fs::read(format!(
                    "target/error-screenshots/{name}-{}.webp",
                    i % distinct
                ))
                .unwrap()
            })
            .collect();
        assert_eq!(
            images
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            distinct
        );
        let rows: Vec<Row> = images
            .iter()
            .map(|b| vec![bytes(&STANDARD.encode(b))])
            .collect();
        let binary: Vec<Row> = images.iter().map(|b| vec![Some(b.clone())]).collect();
        for (row, b) in rows.iter().zip(&images) {
            assert_eq!(STANDARD.decode(row[0].as_ref().unwrap()).unwrap(), *b);
        }
        let mut sizes = vec![];
        for chunk in [1, 4, 32] {
            sizes.push(
                rows.chunks(chunk)
                    .map(|group| 40 + frame(group, 0, 0).1.len())
                    .sum::<usize>(),
            );
        }
        let bin = frame(&binary, 0, 0).1.len() + 40;
        // A single independent base image per block. Preserve compressed image
        // bytes exactly and verify reconstruction, including the base64 text.
        let mut encoder = zstd::bulk::Compressor::with_dictionary(3, &images[0]).unwrap();
        let mut decoder = zstd::bulk::Decompressor::with_dictionary(&images[0]).unwrap();
        let mut total = images[0].len() + 4;
        for (i, image) in images.iter().enumerate().take(distinct).skip(1) {
            let patch = encoder.compress(image).unwrap();
            let recovered = decoder.decompress(&patch, image.len()).unwrap();
            assert_eq!(recovered, *image);
            assert_eq!(bytes(&STANDARD.encode(recovered)), rows[i][0]);
            total += patch.len().min(image.len()) + 4;
        }
        println!(
            "{label} current_1_4_32={sizes:?} binary={bin} reference_estimate={}",
            total + rows.len() + 40
        );
        compare(&label, &rows, 0..1);
    }
}
