//! Whole minutes of closed, complete request metrics. A missing minute is a
//! cache miss, never an empty minute. Corrections can only target incomplete
//! seconds, so published minutes cannot be invalidated by a later producer.
use super::*;

const MINUTE: i64 = 60_000_000;
const LEVELS: [i64; 3] = [MINUTE, 10 * MINUTE, 60 * MINUTE];
const SLOTS: usize = 4096;

#[derive(Default)]
struct Metric {
    count: i64,
    response: indexed::DecimalMean,
    connect: indexed::DecimalMean,
}

impl Metric {
    fn merge(&mut self, n: i64, rt: &Row, tcp: &Row) {
        self.count += n;
        self.response.merge_state(rt);
        self.connect.merge_state(tcp);
    }

    fn append(&mut self, other: &Self) {
        self.merge(other.count, &other.response.state(), &other.connect.state());
    }
}

#[derive(Default)]
pub(super) struct Overview {
    current: Metric,
    complete: usize,
    levels: [BTreeMap<i64, Metric>; 3],
    pending: Vec<Value>,
}

impl Overview {
    pub(super) fn close(&mut self, second: i64, b: &Bucket) {
        if b.missing.is_empty() {
            self.complete += 1;
            for s in b.groups.values() {
                self.current.count += s.count;
                self.current.response.add(s.sum[0], s.n[0]);
                self.current.connect.add(s.sum[2], s.n[2]);
            }
        }
        if (second + 1) % 60 != 0 {
            return;
        }
        let m = std::mem::take(&mut self.current);
        // Initial partial minutes and interrupted minutes after recovery
        // are served from the canonical seconds, just like missing sources.
        if std::mem::take(&mut self.complete) != 60 {
            return;
        }
        let time = (second - 59) * 1_000_000;
        self.pending.push(json!([
            time,
            m.count,
            m.response.state(),
            m.connect.state()
        ]));
        self.insert(time, m);
    }

    fn insert(&mut self, time: i64, mut value: Metric) {
        let end = time + MINUTE;
        for (i, &width) in LEVELS.iter().enumerate() {
            if end % width != 0 {
                break;
            }
            let start = end - width;
            if i != 0 {
                let parts = self.levels[i - 1].range(start..end);
                if parts.clone().count() != (width / LEVELS[i - 1]) as usize {
                    break;
                }
                value = Metric::default();
                for (_, m) in parts {
                    value.append(m);
                }
            }
            let level = &mut self.levels[i];
            level.insert(start, std::mem::take(&mut value));
            if level.len() > SLOTS {
                level.pop_first();
            }
        }
    }

    pub(super) fn cut(&mut self, state: &mut Value) {
        if !self.pending.is_empty() {
            state["overview_v1"] = Value::Array(std::mem::take(&mut self.pending));
        }
    }

    pub(super) fn restore(&mut self, records: &Value) {
        if let Some(rows) = records.as_array() {
            for row in rows {
                let time = row[0].as_i64().unwrap();
                let count = row[1].as_i64().unwrap();
                assert!(
                    (0..=i64::MAX - MINUTE).contains(&time) && time % MINUTE == 0 && count >= 0
                );
                let mut m = Metric::default();
                m.merge(
                    count,
                    &serde_json::from_value(row[2].clone()).unwrap(),
                    &serde_json::from_value(row[3].clone()).unwrap(),
                );
                self.insert(time, m);
            }
        }
    }
}

pub(super) fn query(s: &State, q: &Value, mut start: i64, end: i64) -> Result<Option<Value>> {
    let Some(width) = q["metrics_bucket_us"].as_i64() else {
        return Ok(None);
    };
    if width < MINUTE
        || q["metric_states"] == true
        || q["collapse_time"] == true
        || q["filters"].as_object().is_some_and(|f| !f.is_empty())
        || s.config["connect_null_aggregates"] != true
    {
        return Ok(None);
    }
    let mut result = BTreeMap::<i64, Metric>::new();
    let mut spans = Vec::new();
    // Cover the range with the largest exact intervals that fit within an
    // output bucket. Coalesce holes and partial edges into ordinary reads.
    // Whole hours remain useful after individual minutes age out.
    let mut times = std::collections::BTreeSet::new();
    for level in &s.overview.levels {
        times.extend(level.range(start..end).map(|(&t, _)| t));
    }
    for t in times {
        if t < start {
            continue;
        }
        let key = t / width * width;
        let limit = end.min(key.saturating_add(width));
        for (level, &step) in LEVELS.iter().enumerate().rev() {
            if limit - t < step {
                continue;
            }
            if let Some(m) = s.overview.levels[level].get(&t) {
                if start < t {
                    spans.push((start, t));
                }
                result.entry(key).or_default().append(m);
                start = t + step;
                break;
            }
        }
    }
    if result.is_empty() {
        return Ok(None);
    }
    if start < end {
        spans.push((start, end));
    }
    for (a, b) in spans {
        let mut inner = q.clone();
        inner["start_us"] = json!(a);
        inner["end_us"] = json!(b);
        inner["metric_states"] = json!(true);
        let response = s.read(&inner)?;
        for row in response["rows"].as_array().ok_or("503 metric rows")? {
            result.entry(row[0].as_i64().unwrap()).or_default().merge(
                row[1].as_i64().unwrap(),
                &serde_json::from_value(row[4].clone()).unwrap(),
                &serde_json::from_value(row[5].clone()).unwrap(),
            );
        }
    }
    let rows: Vec<_> = result
        .into_iter()
        .filter(|(_, m)| m.count > 0)
        .map(|(t, m)| json!([t, m.count, m.response.decimal(), m.connect.decimal()]))
        .collect();
    Ok(Some(
        json!({"columns":["time","count","response_mean","connect_mean"],"rows":rows,"coverage":s.stream_coverage()}),
    ))
}

#[test]
fn endurance_hierarchy_preserves_decimal_weighting_and_holes() {
    let mut overview = Overview::default();
    let mut direct = Metric::default();
    for second in 0..7200 {
        let mut stats = Stats::default();
        for n in 0..=second % 7 {
            let time = (second % 137 + n) as i32;
            stats.add_values(
                [Some(time), None, (n % 2 == 0).then_some(3), None, None],
                Some(true),
            );
        }
        if second < 3600 {
            direct.count += stats.count;
            direct.response.add(stats.sum[0], stats.n[0]);
            direct.connect.add(stats.sum[2], stats.n[2]);
        }
        overview.close(
            second,
            &Bucket {
                groups: BTreeMap::from([(0, stats)]),
                missing: if second == 3660 { vec![0] } else { vec![] },
                file: None,
                revision: 0,
            },
        );
    }
    let mut cut = json!({});
    overview.cut(&mut cut);
    let mut recovered = Overview::default();
    recovered.restore(&cut["overview_v1"]);
    for cache in [overview, recovered] {
        assert_eq!(cache.levels[0].len(), 119);
        assert_eq!(cache.levels[1].len(), 11);
        assert_eq!(cache.levels[2].len(), 1);
        let hour = &cache.levels[2][&0];
        assert_eq!(hour.count, direct.count);
        assert_eq!(hour.response.decimal(), direct.response.decimal());
        assert_eq!(hour.connect.decimal(), direct.connect.decimal());
    }
}

#[test]
fn evicted_minutes_remain_available_at_both_coarser_levels() {
    let mut cache = Overview::default();
    for minute in 0..SLOTS as i64 + 60 {
        cache.insert(
            minute * MINUTE,
            Metric {
                count: 1,
                ..Metric::default()
            },
        );
    }
    assert_eq!(cache.levels[0].len(), SLOTS);
    assert!(!cache.levels[0].contains_key(&0));
    let mut state = State::empty(
        Path::new("."),
        json!({"epochs":[1],"storage_engine":"legacy","connect_null_aggregates":true}),
    )
    .unwrap();
    state.overview = cache;
    for n in [10, 60] {
        let q = json!({"metrics_bucket_us": n * MINUTE});
        let answer = query(&state, &q, 0, n * MINUTE).unwrap().unwrap();
        assert_eq!(answer["rows"][0][1], n);
    }
}
