//! Repeated canonical batch encoding only. No generator, network or disk time.
use bt_ingest::{Batch, Encoder, Request, Series};
use std::time::Instant;

fn fixture(sets: usize) -> Batch {
    let mut batch = Batch::default();
    let series = sets.max(100);
    for id in 0..sets {
        batch.tag_sets.push(vec![
            ("cohort".into(), format!("group-{}", id / 100)),
            (
                "device".into(),
                if id % 2 == 0 { "mobile" } else { "desktop" }.into(),
            ),
            ("env".into(), "staging".into()),
            ("service".into(), format!("service-{}", id % 10)),
            ("step".into(), format!("step-{}", id % 100)),
        ]);
    }
    for id in 0..series {
        batch.series.push(Series {
            run_id: "benchmark".into(),
            location: "eu-west".into(),
            transaction: Some(format!("api-{}", id % 10)),
            sampler: format!("step-{}", id % 100),
            success: true,
            code: "200".into(),
            tag_set: if sets == 0 { 0 } else { (1 + id % sets) as u32 },
        });
    }
    let mut state = 17u32;
    for i in 0..50_000 {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        batch.requests.push(Request {
            series: (state >> 6) % series as u32,
            time: 825_000_000_000_000 + i * 10 + i64::from(state % 9),
            sent: 128 + (state % 512) as i32,
            received: 2048 + (state % 8192) as i32,
            connect: (state % 7 == 0).then_some(6),
            latency: (state % 80) as i32,
            elapsed: 80 + (state % 500) as i32,
        });
    }
    batch
}

fn main() {
    let loops: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().unwrap())
        .unwrap_or(2000);
    println!(
        "sets,series,requests,plain_bytes_per_batch,wire_bytes_per_batch,seconds,requests_per_s"
    );
    for sets in [0, 1, 100, 1000, 10_000] {
        let b = fixture(sets);
        let mut e = Encoder::default();
        let plain = e.encode_plain(&b).unwrap().len();
        let frame = e.encode(&b).unwrap();
        assert_eq!(bt_ingest::decode(frame).unwrap(), b);
        let len = frame.len();
        let timer = Instant::now();
        for _ in 0..loops {
            std::hint::black_box(e.encode(&b).unwrap());
        }
        let seconds = timer.elapsed().as_secs_f64();
        let requests = loops * b.requests.len();
        println!(
            "{sets},{},{requests},{plain},{len},{seconds:.4},{:.0}",
            b.series.len(),
            requests as f64 / seconds
        );
    }
}
