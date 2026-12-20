//! Align two native request windows by elapsed time. Each read releases its
//! run lock before opening the other run. Preserve both coverage reports.
use super::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Comparison {
    baseline_run_id: String,
    start_us: i64,
    end_us: i64,
    baseline_start_us: i64,
    baseline_end_us: i64,
    bucket_us: i64,
}

#[derive(Default)]
struct Stats {
    requests: u64,
    errors: u64,
    sum: i128,
    count: u64,
}
impl Stats {
    fn mean(&self) -> Option<f64> {
        (self.count > 0).then(|| self.sum as f64 / self.count as f64)
    }
}

impl Service {
    pub(super) fn compare_runs(
        &self,
        id: &str,
        headers: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<Value> {
        const SECOND: i64 = 1_000_000;
        let q: Comparison = serde_json::from_slice(body).map_err(|_| "400 invalid comparison")?;
        if !valid_id(&q.baseline_run_id) || q.bucket_us < SECOND || q.bucket_us % SECOND != 0 {
            return Err("400 invalid baseline or bucket_us".into());
        }
        let windows = [
            (id, q.start_us, q.end_us),
            (
                q.baseline_run_id.as_str(),
                q.baseline_start_us,
                q.baseline_end_us,
            ),
        ];
        for (_, start, end) in windows {
            if start < 0
                || end <= start
                || start % SECOND != 0
                || end % SECOND != 0
                || end - start > 100_000 * SECOND
            {
                return Err("400 expected whole-second windows up to 100000 seconds".into());
            }
        }
        let mut buckets =
            BTreeMap::<(i64, Option<String>, Option<String>), [Option<Stats>; 2]>::new();
        let mut coverage = vec![];
        for (side, (run, start, end)) in windows.into_iter().enumerate() {
            crate::engine::memory::admit("/query")?;
            let query = json!({"table":"requests_aggregated_1s","start_us":start,"end_us":end,"sampler_bucket_us":SECOND});
            let mut answer = self.dispatch(
                &format!("/runs/{run}/query"),
                headers,
                &serde_json::to_vec(&query).unwrap(),
            )?;
            if answer["columns"][5] != "response_ratios" {
                return Err("409 comparison requires native request summaries".into());
            }
            coverage.push(answer["coverage"].take());
            for row in answer["rows"]
                .as_array()
                .ok_or("503 missing request summaries")?
            {
                let t = row[0]
                    .as_i64()
                    .filter(|t| (start..end).contains(t))
                    .ok_or("503 unexpected request time")?;
                let key = (
                    (t - start) / q.bucket_us * q.bucket_us,
                    row[1].as_str().map(str::to_owned),
                    row[2].as_str().map(str::to_owned),
                );
                let stats =
                    buckets.entry(key).or_default()[side].get_or_insert_with(Stats::default);
                stats.requests += row[3].as_u64().ok_or("503 invalid request count")?;
                stats.errors += row[4].as_u64().ok_or("503 invalid error count")?;
                for pair in row[5].as_array().ok_or("503 missing response ratios")? {
                    stats.sum += pair[0].as_i64().ok_or("503 invalid response sum")? as i128;
                    stats.count += pair[1].as_u64().ok_or("503 invalid response count")?;
                }
                if buckets.len() > 100_000 {
                    return Err("400 narrow comparison".into());
                }
            }
        }
        let mut result = json!({"columns":["elapsed_us","sampler_name","transaction_name","count","baseline_count","errors","baseline_errors","avg_ms","baseline_avg_ms","difference_ms","percent_change"],"coverage":coverage[0],"baseline_coverage":coverage[1]});
        result["rows"] = Value::Array(
            buckets
                .into_iter()
                .map(|((elapsed, sampler, tx), [current, baseline])| {
                    let (a, b) = (current.as_ref(), baseline.as_ref());
                    let (x, y) = (a.and_then(Stats::mean), b.and_then(Stats::mean));
                    let diff = x.zip(y).map(|(x, y)| x - y);
                    let pct = diff
                        .zip(y)
                        .filter(|(_, y)| *y != 0.)
                        .map(|(d, y)| d / y * 100.);
                    json!([
                        elapsed,
                        sampler,
                        tx,
                        a.map(|s| s.requests),
                        b.map(|s| s.requests),
                        a.map(|s| s.errors),
                        b.map(|s| s.errors),
                        x,
                        y,
                        diff,
                        pct
                    ])
                })
                .collect(),
        );
        Ok(result)
    }
}
