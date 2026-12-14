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
