//! A reader overlapping a commit can take the preceding committed view.
//! Remove the view before unlocking, even on errors or unwinding. Readers
//! already holding an Arc still have a consistent point-in-time answer.
use super::*;
use std::ops::Range;

const MAX_SECONDS_PER_VIEW: i64 = 16;

#[derive(Default)]
struct ChartInterest {
    tail: Option<(Instant, Range<i64>)>,
    fixed: Option<(Instant, Range<i64>)>,
}

fn recent(t: Instant) -> bool {
    t.elapsed() < Duration::from_secs(5)
}

impl ChartInterest {
    // All ranges here are half-open, in whole seconds. Prefer the moving
    // window when both readers together would exceed the snapshot budget.
    fn ranges(&self, frontier: i64, cache_start: i64) -> [Range<i64>; 2] {
        let mut tail = 0..0;
        if let Some((at, request)) = &self.tail
            && recent(*at)
        {
            let width = request.end - request.start;
            tail = (frontier - width).max(cache_start)..frontier;
        }
        let mut fixed = 0..0;
        if let Some((at, request)) = &self.fixed
            && recent(*at)
            && request.start >= cache_start
            && request.end <= frontier
        {
            if tail.is_empty() || request.end < tail.start {
                if request.end - request.start + (tail.end - tail.start) <= MAX_SECONDS_PER_VIEW {
                    fixed = request.clone();
                }
            } else if frontier - request.start <= MAX_SECONDS_PER_VIEW {
                tail.start = tail.start.min(request.start);
            }
        }
        [fixed, tail]
    }
}

fn chart_range(q: &Value) -> Option<Range<i64>> {
    if q["table"] != "requests_aggregated_1s"
        || !q
            .as_object()?
            .keys()
            .all(|k| matches!(k.as_str(), "table" | "start_us" | "end_us"))
    {
        return None;
    }
    let a = q["start_us"].as_i64()?;
    let b = q["end_us"].as_i64()?;
    (a >= 0 && b > a && b <= MAX_SECONDS * 1_000_000).then_some(a..b)
}

#[derive(Default)]
pub(super) struct Dashboard {
    last_window: Mutex<Option<Instant>>,
    charts: Mutex<ChartInterest>,
    current: Mutex<Option<Arc<View>>>,
}

pub(super) struct Publication<'a>(&'a Dashboard);
impl Drop for Publication<'_> {
    fn drop(&mut self) {
        self.0.current.lock().unwrap().take();
    }
}

struct View {
    frontier: i64,
    sources: Vec<(i64, bool)>,
    ranges: [Range<i64>; 2],
    rows: Vec<(i64, u32, ChartStats)>,
    labels: BTreeMap<u32, Row>,
    unknown: bool,
    window: (i64, i64, String, chart_changes::Changes),
}

impl Dashboard {
    // Classify against the frontier the reader actually saw. A later
    // publication may already be several seconds ahead.
    pub(super) fn observe(&self, q: &Value, frontier: i64) {
        if let Some(request) = chart_range(q) {
            self.observe_chart(request, frontier);
        }
    }

    fn observe_chart(&self, request: Range<i64>, frontier: i64) {
        let seconds = request.start / 1_000_000..(request.end + 999_999) / 1_000_000;
        if seconds.end - seconds.start > MAX_SECONDS_PER_VIEW {
            return;
        }
        let mut charts = self.charts.lock().unwrap();
        if request.end >= frontier * 1_000_000 {
            charts.tail = Some((Instant::now(), seconds));
        } else {
            // A fixed query can initially coincide with the live edge.
            if charts.tail.as_ref().is_some_and(|(_, old)| *old == seconds) {
                charts.tail = None;
            }
            charts.fixed = Some((Instant::now(), seconds));
        }
    }

    pub(super) fn publish(&self, s: &State) -> Option<Publication<'_>> {
        if s.sealed || s.halted || s.sources.len() > 128 || !s.gaps.is_empty() {
            return None;
        }
        let engine = s.engine.as_ref()?;
        let cache_start = s
            .chart_cache
            .first_key_value()
            .map_or(s.frontier, |(&t, _)| t);
        let mut ranges = self.charts.lock().unwrap().ranges(s.frontier, cache_start);
        let mut rows = Vec::new();
        let mut labels = BTreeMap::new();
        if ranges.iter().any(|r| !r.is_empty()) && engine.labels.len() <= 256 {
            let bytes = engine
                .labels
                .values()
                .flat_map(|r| r.iter().flatten())
                .map(Vec::len)
                .sum::<usize>();
            if bytes <= 65536 {
                // Admit complete intervals only. Never serve a partial snapshot
                // as if the omitted seconds had no samples.
                for range in ranges.iter_mut().rev() {
                    if range.is_empty() {
                        continue;
                    }
                    let span = s.chart_cache.range(range.clone());
                    let count: usize = span.clone().map(|(_, m)| m.len()).sum();
                    if count + rows.len() > 512 {
                        *range = 0..0;
                        continue;
                    }
                    rows.reserve(count);
                    for (&sec, states) in span {
                        rows.extend(states.iter().map(|(&id, &v)| (sec * 1_000_000, id, v)));
                    }
                }
                if ranges.iter().any(|r| !r.is_empty()) {
                    labels = engine.labels.clone();
                }
            } else {
                ranges = [0..0, 0..0];
            }
        } else {
            ranges = [0..0, 0..0];
        }
        if ranges.iter().all(Range::is_empty)
            && !self.last_window.lock().unwrap().is_some_and(recent)
        {
            return None;
        }
        let (latest, stable) = s.window_bounds();
        let view = View {
            frontier: s.frontier * 1_000_000,
            ranges,
            rows,
            labels,
            sources: s
                .sources
                .iter()
                .map(|x| (x.watermark, x.finished))
                .collect(),
            unknown: s.unknown,
            window: (latest, stable, s.inc.clone(), s.chart_changes.clone()),
        };
        *self.current.lock().unwrap() = Some(Arc::new(view));
        Some(Publication(self))
    }

    pub(super) fn read(&self, q: &Value, wire: Option<&mut Vec<u8>>) -> Option<Value> {
        if q["table"] == "live_window" {
            *self.last_window.lock().unwrap() = Some(Instant::now());
            let v = self.current.lock().unwrap().clone()?;
            let (latest, stable, inc, changes) = &v.window;
            return Some(
                json!({"latest_us":latest,"stable_before_us":stable,"sealed":false,"incarnation":inc,"changes":changes.snapshot()}),
            );
        }
        let request = chart_range(q)?;
        let v = self.current.lock().unwrap().clone()?;
        let (a, b) = (request.start, request.end);
        if !v
            .ranges
            .iter()
            .any(|r| a >= r.start * 1_000_000 && b <= r.end * 1_000_000)
        {
            return None;
        }
        self.observe_chart(request, v.frontier / 1_000_000);
        let coverage = json!({"frontier_us":v.frontier,"sealed":false,"gaps":[],"unknown":v.unknown,
            "sources":v.sources.iter().map(|(watermark,finished)|json!({"watermark_us":watermark,"finished":finished})).collect::<Vec<_>>()});
        State::render_chart(
            &v.labels,
            coverage,
            v.rows.iter().copied().filter(|(t, _, _)| *t >= a && *t < b),
            wire,
        )
        .ok()
    }
}

#[test]
fn dashboard_isolation_during_late_correction() {
    use crate::engine::live::tests::full_batch;
    let dir = std::env::temp_dir().join(format!("bt-dashboard-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(
        &dir,
        json!({"epochs":[1,1],"run_id":"chart","block_seconds":10,"grace_ms":0}),
    )
    .unwrap();
    s.checkpoint().unwrap();
    for second in 0..2 {
        s.accept_full(
            0,
            1,
            second as u64 + 1,
            "test-boundary",
            &full_batch("chart", second * 1_000_000 + 5),
        )
        .unwrap();
        s.commit_watermark(0, 1, second as u64 + 1, (second as u64 + 1) * 1_000_000)
            .unwrap();
    }
    let d = Dashboard::default();
    let q = json!({"table":"requests_aggregated_1s","start_us":0,"end_us":2_000_000});
    let w = json!({"table":"live_window"});
    let before = s.read(&q).unwrap();
    let window = s.read(&w).unwrap();
    assert!(d.publish(&s).is_none());
    assert!(d.read(&q, None).is_none());
    d.observe(&q, s.frontier);
    let partial = json!({"start_us":1,"end_us":1_000_001,"table":"requests_aggregated_1s"});
    let partial_expected = s.read(&partial).unwrap();
    let lock = RwLock::new(s);
    let mut s = lock.write().unwrap();
    let published = d.publish(&s).unwrap();
    s.accept_full(1, 1, 1, "test-boundary", &full_batch("chart", 12))
        .unwrap();
    s.commit_watermark(1, 1, 1, 2_000_000).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            assert_eq!(d.read(&q, None).unwrap(), before);
            assert_eq!(d.read(&w, None).unwrap(), window);
            let mut wire = vec![];
            assert_eq!(d.read(&partial, Some(&mut wire)), Some(Value::Null));
            assert_eq!(
                serde_json::from_slice::<Value>(&wire).unwrap(),
                partial_expected
            );
        });
    });
    let mut invalid = q.clone();
    invalid["end_us"] = json!(2_000_001);
    assert!(d.read(&invalid, None).is_none());
    invalid = q.clone();
    invalid["histograms"] = json!(true);
    assert!(d.read(&invalid, None).is_none());
    drop(published);
    assert!(d.read(&q, None).is_none());
    let after = s.read(&q).unwrap();
    assert_eq!(after["rows"][0][3], 2);
    let corrected = d.publish(&s).unwrap();
    assert_eq!(d.read(&q, None).unwrap(), after);
    drop(corrected);
    s.chart_cache.clear();
    let _guard = d.publish(&s).unwrap();
    assert!(d.read(&q, None).is_none());
    drop(s);
    drop(lock);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn historical_snapshot_only_serves_the_requested_cached_interval() {
    use crate::engine::live::tests::full_batch;
    let dir = std::env::temp_dir().join(format!("bt-dashboard-range-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(
        &dir,
        json!({"epochs":[1],"run_id":"chart","block_seconds":10}),
    )
    .unwrap();
    s.checkpoint().unwrap();
    s.accept_full(0, 1, 1, "test-boundary", &full_batch("chart", 5))
        .unwrap();
    s.commit_watermark(0, 1, 1, 20_000_000).unwrap();
    let d = Dashboard::default();
    let query = |a, b| json!({"table":"requests_aggregated_1s","start_us":a,"end_us":b});
    let q = query(0, 1_000_001);
    let expected = s.read(&q).unwrap();
    assert!(!expected["rows"].as_array().unwrap().is_empty());
    assert!(d.read(&q, None).is_none());
    d.observe(&q, s.frontier);
    {
        let _guard = d.publish(&s).unwrap();
        assert_eq!(d.read(&q, None), Some(expected));
        // A wider request cannot infer that unselected seconds are empty.
        assert!(d.read(&query(0, 2_000_001), None).is_none());
        assert!(d.read(&query(0, 20_000_000), None).is_none());
    }
    assert!(d.read(&q, None).is_none());
    d.observe(&q, s.frontier);
    s.commit_watermark(0, 1, 1, 70_000_000).unwrap();
    assert!(d.publish(&s).is_none());
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn first_read_after_a_shift_uses_the_new_snapshot_alongside_history() {
    use crate::engine::live::tests::full_batch;
    let dir = std::env::temp_dir().join(format!("bt-dashboard-slide-{}", now_inc()));
    fs::create_dir(&dir).unwrap();
    let mut s = State::empty(
        &dir,
        json!({"epochs":[1],"run_id":"chart","block_seconds":10}),
    )
    .unwrap();
    s.checkpoint().unwrap();
    let d = Dashboard::default();
    let query = |first: i64, end: i64| {
        json!({"table":"requests_aggregated_1s",
        "start_us":first*1_000_000,"end_us":end*1_000_000})
    };
    let history = query(0, 1);
    for seq in 1..=6_u64 {
        let t = (seq as i64 - 1) * 1_000_000 + 5;
        s.accept_full(0, 1, seq, "test-boundary", &full_batch("chart", t))
            .unwrap();
        s.commit_watermark(0, 1, seq, seq * 1_000_000).unwrap();
        if seq == 2 {
            d.observe(&query(0, 2), s.frontier);
            d.observe(&history, s.frontier);
        }
        if seq < 3 {
            continue;
        }
        let current = query(seq as i64 - 2, seq as i64);
        let _guard = d.publish(&s).unwrap();
        // No read of the new interval has happened since the watermark moved.
        assert_eq!(d.read(&current, None), Some(s.read(&current).unwrap()));
        assert_eq!(d.read(&history, None), Some(s.read(&history).unwrap()));
        if seq > 3 {
            assert!(d.read(&query(0, seq as i64), None).is_none());
        }
    }
    drop(s);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn tail_and_history_share_a_bounded_cache() {
    let now = Instant::now();
    let mut interest = ChartInterest {
        tail: Some((now, 98..100)),
        fixed: Some((now, 80..95)),
    };
    assert_eq!(interest.ranges(105, 80), [0..0, 103..105]);
    interest.fixed = Some((now, 80..94));
    assert_eq!(interest.ranges(105, 80), [80..94, 103..105]);
    assert_eq!(interest.ranges(105, 81), [0..0, 103..105]);
    interest.fixed = Some((now, 101..104));
    assert_eq!(interest.ranges(105, 80), [0..0, 101..105]);
    interest.tail = Some((now - Duration::from_secs(6), 98..100));
    assert_eq!(interest.ranges(105, 80), [101..104, 0..0]);
}
