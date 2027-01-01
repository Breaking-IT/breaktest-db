//! A reader overlapping a commit can take the preceding committed view.
//! Remove the view before unlocking, even on errors or unwinding. Readers
//! already holding an Arc still have a consistent point-in-time answer.
use super::*;

#[derive(Default)]
pub(super) struct Dashboard {
    last_window: Mutex<Option<Instant>>,
    last_chart: Mutex<Option<Instant>>,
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
    first: i64,
    rows: Vec<(i64, u32, ChartStats)>,
    labels: BTreeMap<u32, Row>,
    unknown: bool,
    window: (i64, i64, String, chart_changes::Changes),
}

impl Dashboard {
    pub(super) fn publish(&self, s: &State) -> Option<Publication<'_>> {
        if s.sealed || s.halted || s.sources.len() > 128 || !s.gaps.is_empty() {
            return None;
        }
        let engine = s.engine.as_ref()?;
        // A disconnected dashboard must not keep imposing work on later commits.
        let recent = |at: &Mutex<Option<Instant>>| {
            at.lock()
                .unwrap()
                .is_some_and(|t| t.elapsed() < Duration::from_secs(5))
        };
        let chart = recent(&self.last_chart);
        if !chart && !recent(&self.last_window) {
            return None;
        }
        let first = s
            .chart_cache
            .first_key_value()
            .map_or(s.frontier, |(&k, _)| k.max(s.frontier - 16).min(s.frontier));
        let span = s.chart_cache.range(first..s.frontier);
        let count: usize = if chart {
            span.clone().map(|(_, m)| m.len()).sum()
        } else {
            0
        };
        let mut rows = Vec::new();
        let mut labels = BTreeMap::new();
        let mut floor = s.frontier;
        if chart && count <= 512 && engine.labels.len() <= 256 {
            let bytes = engine
                .labels
                .values()
                .flat_map(|r| r.iter().flatten())
                .map(Vec::len)
                .sum::<usize>();
            if bytes <= 65536 {
                labels = engine.labels.clone();
                rows.reserve(count);
                for (&sec, states) in span {
                    rows.extend(states.iter().map(|(&id, &v)| (sec * 1_000_000, id, v)));
                }
                floor = first;
            }
        }
        let (latest, stable) = s.window_bounds();
        let view = View {
            frontier: s.frontier * 1_000_000,
            first: floor * 1_000_000,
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
        let window = match q["table"].as_str()? {
            "live_window" => true,
            "requests_aggregated_1s"
                if q.as_object()?
                    .keys()
                    .all(|k| matches!(k.as_str(), "table" | "start_us" | "end_us")) =>
            {
                false
            }
            _ => return None,
        };
        let interest = if window {
            &self.last_window
        } else {
            &self.last_chart
        };
        *interest.lock().unwrap() = Some(Instant::now());
        let v = self.current.lock().unwrap().clone()?;
        if window {
            let (latest, stable, inc, changes) = &v.window;
            return Some(
                json!({"latest_us":latest,"stable_before_us":stable,"sealed":false,"incarnation":inc,"changes":changes.snapshot()}),
            );
        }
        let a = q["start_us"].as_i64()?;
        let b = q["end_us"].as_i64()?;
        if a < 0 || a < v.first || b <= a || b > v.frontier || b > MAX_SECONDS * 1_000_000 {
            return None;
        }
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
