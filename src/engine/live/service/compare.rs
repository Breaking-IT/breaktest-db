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
    requests: i64,
    errors: i64,
    sum: i128,
    count: i64,
}
impl Stats {
    fn mean(&self) -> Option<f64> {
        (self.count > 0).then(|| self.sum as f64 / self.count as f64)
    }
}

const SECOND: i64 = 1_000_000;
const LIMIT: usize = 100_000;
type Window = BTreeMap<(i64, u32), Stats>;

fn accumulate(rows: &mut Window, elapsed: i64, width: i64, id: u32, part: Stats) -> bool {
    let dst = rows.entry((elapsed / width * width, id)).or_default();
    dst.requests += part.requests;
    dst.errors += part.errors;
    dst.sum += part.sum;
    dst.count += part.count;
    rows.len() <= LIMIT
}

impl Service {
    pub(super) fn compare_runs(&self, id: &str, body: &[u8]) -> Result<Value> {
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
                || end > MAX_SECONDS * SECOND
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
            let run = self.load(run)?;
            run.readers_waiting.fetch_add(1, Ordering::SeqCst);
            let waiting = WaitingReader(&run.readers_waiting);
            let state = run.state.read().map_err(|_| "503 run lock poisoned")?;
            drop(waiting);
            if state.halted {
                return Err("503 run halted; restart required".into());
            }
            if retained::header(&state)?.is_some() {
                return Err("409 comparison requires native request summaries".into());
            }
            let engine = state.engine.as_ref().ok_or("409 shared engine required")?;
            coverage.push(state.stream_coverage());

            // Snapshot pending rows and the append-only disk ranges under the same
            // lock as the open seconds. Decode closed seconds outside the lock.
            // aggregate_state: time, label, requests, errors, response sum and count.
            let plan = metric_charts::guarded(|| {
                Ok(engine.plan_projected("aggregate_state", start, end, &[0, 1, 2, 3, 5, 6]))
            })?;
            let labels = engine.labels.clone();
            let mut rows = Window::new();
            for (&sec, states) in state.open_groups.range(start / SECOND..end / SECOND) {
                for (&id, s) in states {
                    let part = Stats {
                        requests: s.count,
                        errors: s.errors,
                        sum: s.sum[0] as i128,
                        count: s.n[0],
                    };
                    if !accumulate(&mut rows, sec * SECOND - start, q.bucket_us, id, part) {
                        return Err("400 narrow comparison".into());
                    }
                }
            }
            drop(state);
            metric_charts::guarded(|| {
                plan.scan_numeric_while(true, |r| {
                    let part = Stats {
                        requests: r[2].unwrap(),
                        errors: r[3].unwrap(),
                        sum: r[4].unwrap() as i128,
                        count: r[5].unwrap(),
                    };
                    accumulate(
                        &mut rows,
                        r[0].unwrap() - start,
                        q.bucket_us,
                        r[1].unwrap() as u32,
                        part,
                    )
                });
                Ok(())
            })?;
            if directory_identity(&run.directory) != Some(run.directory_identity) {
                return Err("409 run changed during read; retry".into());
            }
            if rows.len() > LIMIT {
                return Err("400 narrow comparison".into());
            }
            // Label IDs are local to a run. Match by name only after reduction.
            for ((elapsed, id), stats) in rows {
                let label = labels.get(&id).ok_or("503 missing request label")?;
                let key = (elapsed, text(&label[0]), text(&label[1]));
                buckets.entry(key).or_default()[side] = Some(stats);
                if buckets.len() > LIMIT {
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
