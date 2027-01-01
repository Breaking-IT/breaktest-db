//! Exact response-time histograms for an arbitrary [start_us, end_us) window,
//! reduced from raw rows inside storage. The backend applies the same
//! percentile_cont as before, without transferring every raw request.
use super::*;
pub(super) mod hierarchy;
pub(super) mod rollup;

type Groups = BTreeMap<(Option<String>, Option<String>), Group>;

#[derive(Default)]
struct Group {
    count: i64,
    failed: i64,
    hist: BTreeMap<i32, u64>,
}

impl Group {
    fn add(&mut self, success: Option<bool>, response_time: Option<i64>) {
        self.count += 1;
        self.failed += i64::from(success == Some(false));
        if let Some(x) = response_time {
            let slot = self.hist.entry(x as i32).or_default();
            *slot += 1;
        }
    }
    fn merge(&mut self, b: Group) {
        self.count += b.count;
        self.failed += b.failed;
        for (x, n) in b.hist {
            let slot = self.hist.entry(x).or_default();
            *slot += n;
        }
    }
}

// Accumulate common integer latencies directly for busy series. Limit
// dense scratch to 4 MiB across all tiles, keeping rare values sparse.
const DENSE_BINS: usize = 1024;
#[derive(Default)]
struct SeriesHistogram {
    group: Group,
    dense: Vec<u64>,
}

impl SeriesHistogram {
    fn record(&mut self, value: Option<i64>, remaining: &mut usize) {
        self.group.count += 1;
        let Some(ms) = value else { return };
        if self.group.count >= 64
            && self.dense.is_empty()
            && *remaining > 0
            && (ms as usize) < DENSE_BINS
        {
            self.dense.resize(DENSE_BINS, 0);
            *remaining -= 1;
        }
        if let Some(bin) = self.dense.get_mut(ms as usize) {
            *bin += 1;
        } else {
            *self.group.hist.entry(ms as i32).or_default() += 1;
        }
    }

    fn merge_into(mut self, dst: &mut Group, failed: bool) {
        if failed {
            self.group.failed = self.group.count;
        }
        dst.merge(self.group);
        for (ms, n) in self.dense.into_iter().enumerate() {
            if n > 0 {
                *dst.hist.entry(ms as i32).or_default() += n;
            }
        }
    }
}

pub(super) fn query(s: &State, q: &Value) -> Result<Value> {
    let engine = s.engine.as_ref().ok_or("409 shared engine required")?;
    let start = q["start_us"].as_i64().ok_or("400 start_us")?;
    let end = q["end_us"].as_i64().ok_or("400 end_us")?;
    let mut groups = BTreeMap::<(Option<String>, Option<String>), Group>::new();
    match q["source"].as_str() {
        Some("requests") => {
            groups = hierarchy::query(s, start, end, |start, end, width, count| {
                let mut tiles: Vec<_> = (0..count)
                    .map(|_| HashMap::<usize, SeriesHistogram>::new())
                    .collect();
                let mut remaining = (4 << 20) / (DENSE_BINS * std::mem::size_of::<u64>());
                engine.scan_numeric("requests_raw", start, end, &[0, 1, 6], |r| {
                    let series = r[1].unwrap() as usize;
                    let tile = if count == 1 {
                        0
                    } else {
                        ((r[0].unwrap() - start) / width) as usize
                    };
                    tiles[tile]
                        .entry(series)
                        .or_default()
                        .record(r[2], &mut remaining);
                });
                tiles
                    .into_iter()
                    .map(|by_series| {
                        let mut groups = Groups::new();
                        for (series, hist) in by_series {
                            let row = &engine.series.rows[series];
                            let failed = row[2].as_ref().is_some_and(|b| b[0] == 0);
                            hist.merge_into(
                                groups.entry((text(&row[1]), text(&row[0]))).or_default(),
                                failed,
                            );
                        }
                        groups
                    })
                    .collect()
            });
        }
        Some("transactions") => {
            engine.scan_projected("transactions", start, end, &[0, 3, 4, 7], |r| {
                groups.entry((text(&r[3]), None)).or_default().add(
                    r[4].as_ref().map(|v| v[0] != 0),
                    r[7].as_ref().map(|v| i32v(v) as i64),
                );
            });
        }
        _ => return Err("400 source".into()),
    }
    let rows: Vec<Value> = groups
        .into_iter()
        .map(|((transaction, sampler), g)| {
            let hist: Vec<Value> = g.hist.into_iter().map(|(x, n)| json!([x, n])).collect();
            json!([transaction, sampler, g.count, g.failed, hist])
        })
        .collect();
    Ok(json!({
        "columns": ["transaction_name", "sampler_name", "count", "failed_count", "histogram"],
        "rows": rows,
        "coverage": {"frontier_us": s.frontier * 1_000_000, "sealed": s.sealed, "gaps": s.gaps, "unknown": s.unknown},
    }))
}

#[test]
fn dense_and_sparse_series_merge_with_exact_failures_and_nulls() {
    let mut remaining = 1;
    let mut result = Group::default();
    let mut expected = Group::default();
    for success in [true, false] {
        let mut hist = SeriesHistogram::default();
        for value in [Some(1), None, Some(1023), Some(1024), Some(-1)]
            .into_iter()
            .cycle()
            .take(500)
        {
            hist.record(value, &mut remaining);
            expected.add(Some(success), value);
        }
        assert_eq!(!hist.dense.is_empty(), success);
        hist.merge_into(&mut result, !success);
    }
    assert_eq!(result.hist, expected.hist);
    assert_eq!((result.count, result.failed), (1000, 500));
}
