//! Run-wide success distributions shared by HTTP and in-process callers.
use super::*;

fn summary(hist: &Hist) -> Value {
    let (sum, count) = hist.iter().fold((0i128, 0u64), |(sum, count), (ms, n)| {
        (sum + i128::from(ms) * i128::from(n), count + n)
    });
    json!({"avg": (count > 0).then(|| sum as f64 / count as f64),
                       "percentiles": stats::percentiles(hist)})
}

pub(super) fn timings(state: &State) -> Result<(Value, Value)> {
    if state.root.join(retained::NAME).exists() {
        return Ok((Value::Null, Value::Null));
    }
    let engine = state.engine.as_ref().ok_or("409 shared engine required")?;
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut requests = Hist::default();
        // Read the same success histograms as the per-sampler final statistics.
        // They remain available when the raw requests are cleared.
        for stream in ["histograms_1s", storage::live::SUCCESS_HISTOGRAMS] {
            if state.sealed && let Some(hist) = sealed_histogram(
                engine.plan_projected(stream, 0, i64::MAX, &[0, 3]), false,
            ) {
                requests.merge(&hist);
                continue;
            }
            engine.scan_projected(stream, 0, i64::MAX, &[0, 3], |row| {
                for (ms, count) in stats::hist_decode(row[3].as_ref().unwrap()) {
                    requests.add(ms, count);
                }
            });
        }
        for groups in state.open_groups.values() {
            for group in groups.values() {
                requests.merge(&group.success);
            }
        }
        if state.sealed && let Some(transactions) = sealed_histogram(
            engine.plan_projected("transactions", 0, i64::MAX, &[0, 2, 3, 4, 7]), true,
        ) {
            return (summary(&requests), summary(&transactions));
        }
        let mut transactions = Hist::default();
        engine.scan_projected("transactions", 0, i64::MAX, &[0, 3, 4, 7], |row| {
            if row[3].is_some()
                && row[4].as_deref() == Some(&[1])
                && let Some(ms) = &row[7]
            {
                transactions.add(i32v(ms), 1);
            }
        });
        (summary(&requests), summary(&transactions))
    }))
    .map_err(|_| "503 invalid latency distribution".into())
}

// Return None for a buffered tail so callers use the serial path. Use the same timestamp and NULL
// filters as the serial reader and merge counts before computing ranks.
fn sealed_histogram(plan: storage::live::ScanPlan, transactions: bool) -> Option<Hist> {
    let ranges: Vec<_> = plan.sealed_ranges()?.collect();
    if ranges.is_empty() {
        return Some(Hist::default());
    }
    let grant = crate::engine::memory::query::workers(ranges.len() / 8, 64);
    Some(reduce(&ranges, grant.width, |h, (path, start, end)| {
        if transactions {
            codec::read_transaction_summary(path, *start, *end, |_, _, name, success, ms| {
                if name.is_some()
                    && success == Some(true)
                    && let Some(ms) = ms
                {
                    h.add(ms, 1)
                }
            });
        } else {
            codec::read_projected_range(path, *start, *end, &[0, 3], |r| {
                if (0..i64::MAX).contains(&int64(&r[0])) {
                    stats::visit_hist(r[1].as_deref().unwrap(), |ms, count| h.add(ms, count));
                }
            });
        }
    }))
}

fn reduce<T: Sync>(ranges: &[T], width: usize, consume: impl Fn(&mut Hist, &T) + Sync) -> Hist {
    let scan = |part: &[T]| {
        let mut h = Hist::default();
        for r in part {
            consume(&mut h, r);
        }
        h
    };
    if width <= 1 || ranges.is_empty() {
        return scan(ranges);
    }
    std::thread::scope(|scope| {
        let mut chunks = ranges.chunks(ranges.len().div_ceil(width));
        let first = chunks.next().unwrap();
        let jobs: Vec<_> = chunks.map(|part| scope.spawn(move || scan(part))).collect();
        let mut result = scan(first);
        for job in jobs {
            result.merge(&job.join().unwrap());
        }
        result
    })
}

#[test]
fn parallel_pool_matches_serial_for_sparse_dense_and_uneven_parts() {
    let rows: Vec<_> = (0..10001)
        .map(|i| if i % 17 == 0 { i32::MAX } else { i % 887 - 7 })
        .collect();
    let scan = |width| reduce(&rows, width, |h, ms| h.add(*ms, 3));
    let expected = scan(1);
    for width in [2, 3, 8] {
        let result = scan(width);
        assert!(expected.iter().eq(result.iter()));
        assert_eq!(summary(&expected), summary(&result));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_is_pooled_across_series() {
        let mut fast = Hist::default();
        assert_eq!(summary(&fast), json!({"avg":null, "percentiles":null}));
        fast.add(10, 90);
        let mut slow = Hist::default();
        slow.add(1000, 10);
        fast.merge(&slow);
        let result = summary(&fast);
        assert_eq!(result["avg"], 109.0);
        assert_eq!(result["percentiles"][3], 1000.0);
    }
}
