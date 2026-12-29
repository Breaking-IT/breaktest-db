//! Ad hoc, fixed-width buckets over generic datasets. Query state is bounded
//! by occupied buckets and the selected fields, independent of the time range.
mod calendar;
mod distribution;
mod panels;
mod samples;
pub(super) mod select;
mod series;
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use std::io::Read;

#[derive(Default, Serialize)]
struct Timings {
    prepare_us: u128,
    read_us: u128,
    summary_scan_us: u128,
    summary_decode_us: u128,
    summary_merge_us: u128,
    result_us: u128,
}

// A grouped HTTP response serializes rows as they are built. Its result
// construction is included in serialization_us, without timing every cell.
fn finish_response(
    mut result: Value,
    profile: Option<Timings>,
    finishing: Option<Instant>,
    wire: Option<&mut Vec<u8>>,
) -> Result<Value> {
    let Some(out) = wire else {
        if let (Some(mut p), Some(t)) = (profile, finishing) {
            p.result_us = t.elapsed().as_micros();
            result["profile"] = json!(p);
        }
        return Ok(result);
    };
    let mut profile = profile;
    let mut encoding = finishing;
    if out.is_empty() {
        if let (Some(p), Some(t)) = (&mut profile, finishing) {
            p.result_us = t.elapsed().as_micros();
            encoding = Some(Instant::now());
        }
        serde_json::to_writer(&mut *out, &result).map_err(storage)?;
    }
    if let (Some(p), Some(t)) = (profile, encoding) {
        let elapsed = t.elapsed().as_micros();
        let mut stats = json!(p);
        stats["serialization_us"] = json!(elapsed);
        stats["response_bytes"] = json!(out.len());
        out.pop();
        out.extend_from_slice(br#","profile":"#);
        serde_json::to_writer(&mut *out, &stats).map_err(storage)?;
        out.push(b'}');
    }
    Ok(Value::Null)
}

const MAX_CELLS: usize = 500_000;
const MAX_PAYLOAD: usize = 32 << 20;
const LIMIT: &str = "400 narrow dataset aggregation";

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    Sample,
}
use Op::*;

struct Metric {
    samples: Option<Box<samples::Samples>>,
    op: Op,
    float: bool,
    states: Vec<State>,
    spread: Option<bool>,
}

#[derive(Default)]
struct State {
    count: u64,
    integer: i128,
    float: f64,
    prefix: f64,
    time: i64,
    selected: Value,
    bytes: usize,
}

impl State {
    fn number<T: Copy + PartialOrd + std::ops::AddAssign>(op: Op, count: u64, acc: &mut T, x: T) {
        match op {
            Sum | Avg => *acc += x,
            Min if count == 0 || x < *acc => *acc = x,
            Max if count == 0 || x > *acc => *acc = x,
            _ => {}
        }
    }

    fn add(&mut self, op: Op, float: bool, time: i64, v: &Value, bytes: &mut usize) -> Result<()> {
        if v.is_null() {
            return Ok(());
        }
        match op {
            Count => {}
            First | Last => {
                if self.count == 0
                    || (op == First && time < self.time)
                    || (op == Last && time >= self.time)
                {
                    let len = match v {
                        Value::String(_) | Value::Object(_) | Value::Array(_) => {
                            serde_json::to_vec(v).map_err(storage)?.len()
                        }
                        _ => 0,
                    };
                    *bytes = *bytes - self.bytes + len;
                    if *bytes > MAX_PAYLOAD {
                        return Err(LIMIT.into());
                    }
                    self.bytes = len;
                    self.time = time;
                    self.selected = v.clone();
                }
            }
            _ if float => Self::number(
                op,
                self.count,
                &mut self.float,
                v.as_f64()
                    .or_else(|| v.as_str()?.parse::<f64>().ok())
                    .filter(|n| n.is_finite())
                    .ok_or("503 invalid float")?,
            ),
            _ => {
                let x = v
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| v.as_u64().map(i128::from))
                    .ok_or("503 invalid integer")?;
                Self::number(op, self.count, &mut self.integer, x);
            }
        }
        self.count += 1;
        Ok(())
    }

    fn result(&mut self, op: Op, float: bool) -> Result<Value> {
        if op == Count {
            return Ok(json!(self.count));
        }
        if self.count == 0 {
            return Ok(Value::Null);
        }
        if matches!(op, First | Last | Sample) {
            return Ok(self.selected.take());
        }
        if float || op == Avg {
            let mut x = if float {
                self.float
            } else {
                self.integer as f64
            };
            if op == Avg {
                x /= self.count as f64;
            }
            if x.is_finite() {
                return Ok(json!(x));
            }
        } else if let Ok(v) = i64::try_from(self.integer) {
            return Ok(json!(v));
        } else if let Ok(v) = u64::try_from(self.integer) {
            return Ok(json!(v));
        }
        Err("400 aggregate result overflow".into())
    }
}

// Rows may arrive out of order. Keep contiguous runs of equal bucket IDs,
// doing one tree lookup per run irrespective of the number of measures.
struct Span {
    lo: usize,
    hi: usize,
    slot: usize,
}

// Independent widening lanes keep the dependency chain short and allow
// SIMD addition without overflowing on i32::MIN or large positive latencies.
#[inline]
fn widened_sum(values: &[i32]) -> i64 {
    let (blocks, tail) = values.as_chunks::<8>();
    let mut lanes = [0i64; 8];
    for block in blocks {
        for lane in 0..8 {
            lanes[lane] += i64::from(block[lane]);
        }
    }
    lanes.into_iter().sum::<i64>() + tail.iter().map(|&x| i64::from(x)).sum::<i64>()
}

// Count occupied *potential* buckets, including both partial edges. A
// range/limit quotient alone can overrun the budget for an offset origin.
fn chart_interval(start: i64, end: i64, origin: i64, limit: i64, ticks: i64) -> Result<i64> {
    let fits = |width: i64| {
        let bucket = |t: i64| (i128::from(t) - i128::from(origin)).div_euclid(i128::from(width));
        bucket(end - 1) - bucket(start) < i128::from(limit)
    };
    let mut unit = 1;
    while unit < ticks {
        for step in [1, 2, 5] {
            if fits(step * unit) {
                return Ok(step * unit);
            }
        }
        unit *= 10;
    }
    for seconds in [
        1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200,
    ] {
        if fits(seconds * ticks) {
            return Ok(seconds * ticks);
        }
    }
    let mut day = 86400 * ticks;
    loop {
        for step in [1, 2, 5] {
            if let Some(w) = day.checked_mul(step)
                && fits(w)
            {
                return Ok(w);
            }
        }
        let Some(next) = day.checked_mul(10) else {
            break;
        };
        day = next;
    }
    if fits(i64::MAX) {
        Ok(i64::MAX)
    } else {
        Err("400 max_points incompatible with origin".into())
    }
}

struct Query<'a> {
    days: Option<Arc<Vec<i64>>>,
    zone: Option<String>,
    deadline: Option<Instant>,
    budget: Option<Arc<select::parallel::Budget>>,
    retained: Vec<(i64, i64)>,
    plan: &'a Plan,
    start: i64,
    end: i64,
    interval: i64,
    origin: i64,
    mask: u64,
    use_block_stats: bool,
    columns: Vec<String>,
    columnar: bool,
    fields: Vec<Vec<usize>>,
    metrics: Vec<Metric>,
    conditions: Vec<(usize, filters::Test)>,
    matched: u64,
    buckets: BTreeMap<i64, usize>,
    spans: Vec<Span>,
    floats: Vec<f64>,
    integers: Vec<i32>,
    bytes: usize,
}

fn admit_block(deadline: Option<Instant>) -> Result<()> {
    if deadline.is_some_and(|t| Instant::now() >= t) {
        return Err("503 dashboard deadline exceeded".into());
    }
    memory::admit("/query")
}

impl<'a> Query<'a> {
    fn admit(&self) -> Result<()> {
        admit_block(self.deadline)
    }
    fn compile(plan: &'a Plan, q: &Value) -> Result<Self> {
        for key in q.as_object().ok_or("400 aggregate request")?.keys() {
            if !matches!(
                key.as_str(),
                "table"
                    | "aggregates"
                    | "group_by"
                    | "filters"
                    | "format"
                    | "use_rollups"
                    | "use_block_stats"
                    | "explain"
                    | "profile"
                    | "start"
                    | "end"
                    | "prefer_rollups"
                    | "max_points"
                    | "calendar"
                    | "timezone"
                    | "interval"
                    | "origin"
                    | "start_us"
                    | "end_us"
                    | "interval_us"
                    | "origin_us"
            ) {
                return Err(format!("400 unknown aggregate option {key}"));
            }
        }
        let (start, end, interval) = plan.time.bounds(q)?;
        let origin = match (q.get("origin"), q.get("origin_us")) {
            (None, None) => 0,
            (Some(x), None) => x.as_i64().ok_or("400 origin")?,
            (None, Some(x)) => plan.time.micros(x.as_i64().ok_or("400 origin_us")?)?,
            _ => return Err("400 ambiguous origin".into()),
        };
        if let Some(prefer) = q.get("prefer_rollups")
            && (q.get("max_points").is_none() || !prefer.is_boolean())
        {
            return Err("400 prefer_rollups requires boolean and max_points".into());
        }
        let zone = match (q.get("calendar"), q.get("timezone")) {
            (None, None) => None,
            (Some(unit), Some(Value::String(zone)))
                if unit == "day"
                    && interval.is_none()
                    && ["origin", "origin_us", "max_points"]
                        .iter()
                        .all(|key| q.get(*key).is_none()) =>
            {
                Some(zone.clone())
            }
            _ => {
                return Err(
                    "400 calendar day requires timezone and conflicts with fixed buckets".into(),
                );
            }
        };
        let days = zone
            .as_deref()
            .map(|z| calendar::boundaries(z, start, end, plan.time.0))
            .transpose()?;
        let interval = if days.is_some() {
            86400 * plan.time.0
        } else if let Some(budget) = q.get("max_points") {
            if interval.is_some() {
                return Err("400 max_points conflicts with interval".into());
            }
            let limit = budget
                .as_i64()
                .filter(|n| (1..=100_000).contains(n))
                .ok_or("400 max_points must be 1..100000")?;
            chart_interval(start, end, origin, limit, plan.time.0)?
        } else {
            interval
                .filter(|&x| x > 0)
                .ok_or("400 positive interval required")?
        };
        let specs = q["aggregates"]
            .as_array()
            .filter(|v| (1..=64).contains(&v.len()))
            .ok_or("400 expected 1 to 64 aggregates")?;
        let mut columns = vec!["time".to_string()];
        let mut fields = vec![vec![]; plan.columns.len()];
        let mut metrics = vec![];
        let mut conditions = vec![];
        let mut mask = 1;
        for spec in specs {
            let pair = spec
                .as_array()
                .filter(|v| (2..=5).contains(&v.len()))
                .ok_or("400 expected [operation, field]")?;
            let name = pair[0].as_str().ok_or("400 operation")?;
            let field = pair[1].as_str().ok_or("400 field")?;
            let condition = name.strip_suffix("_if");
            let operation = condition.unwrap_or(name);
            let args = if matches!(operation, "percentile" | "integral" | "time_weighted_avg") {
                3
            } else {
                2
            };
            let arity = args + usize::from(condition.is_some());
            let alias = if condition.is_some() && pair.len() == arity + 1 {
                Some(
                    pair[arity]
                        .as_str()
                        .filter(|s| valid(s))
                        .ok_or("400 invalid conditional label")?,
                )
            } else if pair.len() == arity {
                None
            } else {
                return Err("400 invalid aggregate arguments".into());
            };
            let samples = if condition.is_some() {
                Some(samples::Samples::conditional(
                    plan,
                    operation,
                    &mut conditions,
                    &pair[args],
                    pair.get(2),
                )?)
            } else {
                samples::Samples::parse(name, pair.get(2), metrics.len())?
            };
            let op = match name {
                _ if samples.is_some() => Sample,
                "count" => Count,
                "sum" => Sum,
                "avg" => Avg,
                "min" | "delta" | "rate" => Min,
                "max" => Max,
                "first" | "counter_delta" => First,
                "last" => Last,
                _ => return Err("400 unsupported operation".into()),
            };
            let (col, label) =
                if field == "*" && matches!(name, "count" | "count_if" | "fraction_if") {
                    (0, format!("{name}_all"))
                } else {
                    let col = plan
                        .columns
                        .iter()
                        .position(|(key, _)| key == field)
                        .ok_or("400 unknown field")?;
                    (
                        col,
                        if operation == "percentile" {
                            let suffix = if condition.is_some() { "_if" } else { "" };
                            format!("p{}{suffix}_{field}", pair[2])
                        } else {
                            format!("{name}_{field}")
                        },
                    )
                };
            let label = alias.map(str::to_owned).unwrap_or(label);
            if columns.contains(&label) {
                return Err("400 duplicate aggregate label".into());
            }
            let kind = plan.columns[col].1.as_str();
            if op == Sample && kind == "decimal" && !matches!(name, "count_if" | "fraction_if") {
                return Err("400 decimal sample measures unsupported".into());
            }
            // Decimal-to-float conversion is lossy and only suitable for
            // deployments that explicitly opt into chart approximations.
            let float = matches!(kind, "real" | "double precision")
                || (kind == "decimal"
                    && std::env::var("BREAKTEST_DB_APPROXIMATE_DECIMAL").as_deref() == Ok("1"));
            if !matches!(name, "count_if" | "fraction_if")
                && (!matches!(op, Count | First | Last) || name == "counter_delta")
                && !float
                && !matches!(
                    kind,
                    "bigint" | "integer" | "smallint" | "uint32" | "uint64"
                )
            {
                return Err("400 expected numeric field".into());
            }
            columns.push(label);
            mask |= 1 << col;
            let samples = samples.and_then(|s| s.register(kind, &fields[col], &mut metrics));
            if op != Sample || samples.is_some() {
                fields[col].push(metrics.len());
            }
            let spread =
                matches!(name, "delta" | "rate" | "counter_delta").then_some(name == "rate");
            metrics.push(Metric {
                samples,
                op,
                float,
                states: vec![],
                spread,
            });
            if spread.is_some() {
                fields[col].push(metrics.len());
                metrics.push(Metric {
                    samples: None,
                    op: if op == First { Last } else { Max },
                    float,
                    states: vec![],
                    spread: None,
                });
            }
        }
        Ok(Self {
            days,
            zone,
            retained: vec![],
            deadline: None,
            budget: None,
            plan,
            start,
            end,
            interval,
            origin,
            mask,
            use_block_stats: q.get("use_block_stats").map_or(Ok(true), |v| {
                v.as_bool().ok_or("400 invalid use_block_stats")
            })?,
            columns,
            columnar: columnar(q)?,
            fields,
            metrics,
            conditions,
            matched: 0,
            buckets: BTreeMap::new(),
            spans: vec![],
            floats: vec![],
            integers: vec![],
            bytes: 0,
        })
    }

    fn group(&mut self, times: &[i64]) -> Result<()> {
        self.spans.clear();
        let (mut lower, mut upper) = (0, 0);
        for (i, &t) in times.iter().enumerate() {
            if t < self.start || t >= self.end {
                continue;
            }
            if t >= lower
                && t < upper
                && let Some(s) = self.spans.last_mut()
                && s.hi == i
            {
                s.hi += 1;
                continue;
            }
            lower = self.span(t, i, i + 1)?;
            upper = self.upper(lower);
        }
        self.time_metrics(times)
    }

    fn span(&mut self, t: i64, lo: usize, hi: usize) -> Result<i64> {
        let (lower, slot) = self.slot(t)?;
        self.spans.push(Span { lo, hi, slot });
        Ok(lower)
    }

    fn lower(&self, t: i64) -> Result<i64> {
        if let Some(edges) = &self.days {
            if !(self.start..self.end).contains(&t) {
                return Err("400 outside calendar range".into());
            }
            return Ok(edges[edges.partition_point(|&edge| edge <= t) - 1]);
        }
        // Compute a nonnegative remainder even for origins after the sample.
        let delta = (t as i128 - self.origin as i128).rem_euclid(self.interval as i128);
        Ok(t - delta as i64)
    }

    fn slot(&mut self, t: i64) -> Result<(i64, usize)> {
        let lower = self.lower(t)?;
        let next = self.buckets.len();
        let slot = *self.buckets.entry(lower).or_insert(next);
        if slot == next {
            if let Some(budget) = &self.budget {
                budget.reserve(0, self.metrics.len())?;
            }
            if next >= 100_000 || (next + 1) * self.metrics.len() > MAX_CELLS {
                return Err(LIMIT.into());
            }
            for m in &mut self.metrics {
                m.states.push(State::default());
            }
        }
        Ok((lower, slot))
    }

    fn regular(&mut self, first: i64, step: i64, n: usize) -> Result<()> {
        self.spans.clear();
        // Nonnegative timestamps and positive stride. Clamp before converting
        // to an index for platforms with a narrower usize.
        let index = |t: i64| {
            ((t - first).max(0) as u64)
                .div_ceil(step as u64)
                .min(n as u64) as usize
        };
        let mut lo = index(self.start);
        let end = index(self.end);
        while lo < end {
            let time = first + lo as i64 * step;
            let lower = self.span(time, lo, end)?;
            lo = index(self.upper(lower)).min(end);
            self.spans.last_mut().unwrap().hi = lo;
        }
        self.time_metrics(&[])
    }

    fn time_metrics(&mut self, times: &[i64]) -> Result<()> {
        for &idx in &self.fields[0] {
            let m = &mut self.metrics[idx];
            for s in &self.spans {
                let state = &mut m.states[s.slot];
                if m.op == Count {
                    state.count += (s.hi - s.lo) as u64;
                } else {
                    for &t in &times[s.lo..s.hi] {
                        state.add(m.op, false, t, &json!(t), &mut self.bytes)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn value(&mut self, col: usize, slot: usize, t: i64, v: &Value) -> Result<()> {
        for &id in &self.fields[col] {
            let m = &mut self.metrics[id];
            if let Some(samples) = &mut m.samples {
                samples.push(
                    slot,
                    t,
                    v,
                    &mut self.bytes,
                    &mut m.states[slot],
                    m.float,
                    self.matched,
                )?;
            } else {
                m.states[slot].add(m.op, m.float, t, v, &mut self.bytes)?;
            }
        }
        Ok(())
    }

    fn numbers(&mut self, col: usize, times: &[i64]) -> Result<()> {
        for &idx in &self.fields[col] {
            let m = &mut self.metrics[idx];
            for s in &self.spans {
                let state = &mut m.states[s.slot];
                let data = &self.floats[s.lo..s.hi];
                if matches!(m.op, Sum | Avg) && self.plan.required[col] {
                    for &x in data {
                        state.float += x;
                    }
                    state.count += data.len() as u64;
                } else {
                    for (i, &x) in data.iter().enumerate() {
                        if x.is_nan() {
                            continue;
                        }
                        if matches!(m.op, First | Last) {
                            state.add(m.op, true, times[s.lo + i], &json!(x), &mut self.bytes)?;
                        } else {
                            State::number(m.op, state.count, &mut state.float, x);
                            state.count += 1;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    // Decode once per block. Every 8192-row block of i32 values fits in
    // an i64 partial sum. Widen it before merging across blocks.
    fn batch_sum(&mut self, col: usize, n: usize, data: &[u8], slots: Option<&[usize]>) -> bool {
        if !self.plan.required[col]
            || !self.fields[col]
                .iter()
                .all(|&id| matches!(self.metrics[id].op, Count | Sum | Avg))
        {
            return false;
        }
        let kind = &self.plan.columns[col].1;
        if slots.is_none()
            && let [span] = self.spans.as_slice()
            && span.lo == 0
            && span.hi == n
            && let Some(sum) = project::packed_sum(data, n, kind)
        {
            for &idx in &self.fields[col] {
                let m = &mut self.metrics[idx];
                let state = &mut m.states[span.slot];
                if m.op != Count {
                    state.integer += i128::from(sum);
                }
                state.count += n as u64;
            }
            return true;
        }
        if !project::dense_i32(data, n, kind, &mut self.integers) {
            return false;
        }
        for &idx in &self.fields[col] {
            // Dense decoding verified every row is present. Count uses
            // exactly the same selection as sum, including clipped spans.
            let count_only = self.metrics[idx].op == Count;
            let states = &mut self.metrics[idx].states;
            if let Some(slots) = slots {
                for (&slot, &x) in slots.iter().zip(&self.integers) {
                    if slot != usize::MAX {
                        let state = &mut states[slot];
                        if !count_only {
                            state.integer += i128::from(x);
                        }
                        state.count += 1;
                    }
                }
            } else {
                for span in &self.spans {
                    let xs = &self.integers[span.lo..span.hi];
                    let state = &mut states[span.slot];
                    if !count_only {
                        state.integer += i128::from(widened_sum(xs));
                    }
                    state.count += xs.len() as u64;
                }
            }
        }
        true
    }

    fn integer_measures(&self, col: usize) -> bool {
        matches!(
            self.plan.columns[col].1.as_str(),
            "bigint" | "integer" | "smallint" | "uint32" | "uint64"
        ) && self.fields[col]
            .iter()
            .all(|&id| !matches!(self.metrics[id].op, First | Last | Sample))
    }

    fn integer(&mut self, col: usize, slot: usize, value: i128) {
        for &idx in &self.fields[col] {
            let m = &mut self.metrics[idx];
            let state = &mut m.states[slot];
            State::number(m.op, state.count, &mut state.integer, value);
            state.count += 1;
        }
    }

    fn block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        deleted: container::Deleted,
        bounds: Option<(i64, i64)>,
    ) -> Result<()> {
        self.admit()?;
        let mut mask = self.mask;
        // Only a verified leaf can prove that every row belongs to one
        // bucket. Its high timestamp is inclusive, the query end exclusive.
        if let Some((lo, hi)) = bounds
            && lo >= self.start
            && hi < self.end
            && deleted.is_empty()
            && self.fields[0]
                .iter()
                .all(|&id| self.metrics[id].op == Count)
            && !self.metrics.iter().any(|m| matches!(m.op, First | Last))
            && self.lower(lo)? == self.lower(hi)?
            && let project::Block::VerifiedContainer(data) | project::Block::VerifiedHeaders(data) =
                &block
        {
            let n = project::verified_rows(data)?;
            self.spans.clear();
            self.span(lo, 0, n)?;
            self.time_metrics(&[])?;
            mask &= !1;
        }
        let mut times = Vec::new();
        decoder.scan(block, self.fields.len(), mask, |col, n, data| {
            if col == 0 {
                // Only first/last use individual timestamps after grouping.
                if deleted.is_empty()
                    && !self.metrics.iter().any(|m| matches!(m.op, First | Last))
                    && let Some((first, step)) = project::regular(data, n)
                {
                    return self.regular(first, step, n);
                }
                times = project::times(data, n);
                deleted.hide(&mut times);
                return self.group(&times);
            }
            let kind = &self.plan.columns[col].1;
            if kind == "double precision" {
                project::floats(data, n, &mut self.floats);
                return self.numbers(col, &times);
            }
            let mut run = 0;
            if self.integer_measures(col) {
                if self.batch_sum(col, n, data, None) {
                    return Ok(());
                }
                // A single fully selected span needs no per-row bucket lookup.
                // Count non-null integers once and widen before adding, even
                // for adjacent uint64 values at the top of the range.
                if let [span] = self.spans.as_slice()
                    && span.lo == 0
                    && span.hi == n
                    && self.fields[col]
                        .iter()
                        .all(|&id| matches!(self.metrics[id].op, Count | Sum | Avg))
                {
                    let mut sum = 0i128;
                    let mut count = 0u64;
                    project::visit_integers(data, n, kind, |_, x| {
                        if let Some(x) = x {
                            sum += x;
                            count += 1;
                        }
                    })?;
                    for &id in &self.fields[col] {
                        let m = &mut self.metrics[id];
                        let state = &mut m.states[span.slot];
                        if m.op != Count {
                            state.integer += sum;
                        }
                        state.count += count;
                    }
                    return Ok(());
                }
                return project::visit_integers(data, n, kind, |i, x| {
                    let Some(s) = self.spans.get(run).filter(|s| i >= s.lo) else {
                        return;
                    };
                    if i + 1 == s.hi {
                        run += 1;
                    }
                    if let Some(x) = x {
                        self.integer(col, s.slot, x);
                    }
                });
            }
            project::cells(data, n, |i, cell| {
                if let Some(s) = self.spans.get(run)
                    && i >= s.lo
                {
                    let slot = s.slot;
                    if i + 1 == s.hi {
                        run += 1;
                    }
                    if cell.is_some() {
                        self.value(
                            col,
                            slot,
                            times.get(i).copied().unwrap_or_default(),
                            &segments::value(cell, kind),
                        )?;
                    }
                }
                Ok(())
            })
        })
    }

    fn pending(
        &mut self,
        times: &[i64],
        mut read: impl FnMut(usize, usize) -> Value,
    ) -> Result<()> {
        self.admit()?;
        self.group(times)?;
        for col in 1..self.fields.len() {
            if self.fields[col].is_empty() {
                continue;
            }
            for k in 0..self.spans.len() {
                let s = &self.spans[k];
                let (lo, hi, slot) = (s.lo, s.hi, s.slot);
                for (offset, &t) in times[lo..hi].iter().enumerate() {
                    self.value(col, slot, t, &read(col, lo + offset))?;
                }
            }
        }
        Ok(())
    }

    // A counter range is two ordinary extrema, so the raw and summary
    // planners share exactly the same null handling and selection rules.
    fn results(&mut self, time: i64, slot: usize, row: &mut Row) -> Result<()> {
        let width = if self.days.is_some() {
            self.upper(time).abs_diff(time)
        } else {
            self.interval as u64
        };
        let seconds = width as f64 / self.plan.time.0 as f64;
        let mut metrics = self.metrics.iter_mut();
        while let Some(m) = metrics.next() {
            let low = &mut m.states[slot];
            let Some(rate) = m.spread else {
                row.push(low.result(m.op, m.float)?);
                continue;
            };
            let high = &metrics.next().unwrap().states[slot];
            if low.count == 0 {
                row.push(Value::Null);
                continue;
            }
            if m.op == First {
                let delta = if m.float {
                    let x = high
                        .selected
                        .as_f64()
                        .ok_or("400 numeric endpoint required")?
                        - low
                            .selected
                            .as_f64()
                            .ok_or("400 numeric endpoint required")?;
                    if !x.is_finite() {
                        return Err("400 counter delta overflow".into());
                    }
                    json!(x)
                } else {
                    let x = samples::integer(&high.selected)
                        .ok_or("400 integer endpoint required")?
                        - samples::integer(&low.selected).ok_or("400 integer endpoint required")?;
                    serde_json::to_value(x).map_err(|_| "400 counter delta overflow")?
                };
                row.push(delta);
                continue;
            }
            // Subtract before float conversion to preserve small changes in
            // large uint64 counters. An integer range always fits uint64.
            let mut value = if m.float {
                high.float - low.float
            } else {
                let delta = u64::try_from(high.integer - low.integer)
                    .map_err(|_| "400 invalid counter range")?;
                if !rate {
                    row.push(json!(delta));
                    continue;
                }
                delta as f64
            };
            if rate {
                value /= seconds;
            }
            if !value.is_finite() {
                return Err("400 aggregate result overflow".into());
            }
            row.push(json!(value));
        }
        Ok(())
    }

    // Sparse output: each time and each dimension tuple appears once.
    // Offsets index occupied cells, so missing groups cost no null padding.
    fn columnar_result<'k>(
        &mut self,
        result: &mut Value,
        dims: &[usize],
        slots: impl Iterator<Item = (i64, &'k [Option<Vec<u8>>], usize)>,
    ) -> Result<()> {
        let mut ids = std::collections::HashMap::new();
        let mut groups = vec![];
        let mut times = vec![];
        let mut offsets = vec![Value::from(0)];
        let n = slots.size_hint().0;
        let mut group_ids = Vec::with_capacity(n);
        let mut dictionary = Vec::new();
        let mut predicted = 0;
        let mut values: Vec<Vec<Value>> = (0..self.columns.len() - 1 - dims.len())
            .map(|_| Vec::with_capacity(n))
            .collect();
        let mut row = Vec::with_capacity(values.len());
        let mut last = None;
        for (time, key, slot) in slots {
            if last != Some(time) {
                if last.is_some() {
                    offsets.push(Value::from(group_ids.len()));
                }
                times.push(Value::from(time));
                last = Some(time);
                predicted = 0;
            }
            // Sorted dimension tuples usually repeat in the next bucket.
            // Compare the full key and fall back to the dictionary for gaps.
            let id = if dictionary.get(predicted) == Some(&key) {
                predicted
            } else if let Some(&id) = ids.get(key) {
                id
            } else {
                let id = groups.len();
                groups.push(Value::Array(
                    key.iter()
                        .zip(dims)
                        .map(|(v, &col)| segments::value(v.clone(), &self.plan.columns[col].1))
                        .collect(),
                ));
                dictionary.push(key);
                ids.insert(key, id);
                id
            };
            predicted = id + 1;
            group_ids.push(Value::from(id));
            self.results(time, slot, &mut row)?;
            for (column, v) in values.iter_mut().zip(row.drain(..)) {
                column.push(v);
            }
        }
        if last.is_some() {
            offsets.push(Value::from(group_ids.len()));
        }
        result["times"] = Value::Array(times);
        result["offsets"] = Value::Array(offsets);
        result["groups"] = Value::Array(groups);
        result["group_ids"] = Value::Array(group_ids);
        result["values"] = Value::Array(values.into_iter().map(Value::Array).collect());
        Ok(())
    }

    fn finish(mut self) -> Result<Value> {
        if self.columnar {
            let mut result = json!({"columns":self.columns});
            let buckets = std::mem::take(&mut self.buckets);
            self.columnar_result(
                &mut result,
                &[],
                buckets.into_iter().map(|(t, s)| (t, &[][..], s)),
            )?;
            return Ok(result);
        }
        let mut rows = Vec::with_capacity(self.buckets.len());
        for (time, slot) in std::mem::take(&mut self.buckets) {
            let mut row = Vec::with_capacity(self.columns.len());
            row.push(json!(time));
            self.results(time, slot, &mut row)?;
            rows.push(Value::Array(row));
        }
        let mut result = json!({"columns":self.columns});
        result["rows"] = Value::Array(rows);
        Ok(result)
    }
}

impl Dataset {
    pub(super) fn aggregate(&self, q: &Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
        if (q.get("calendar").is_some() || q.get("timezone").is_some())
            && ["fill", "compare", "calculate", "distribution"]
                .iter()
                .any(|k| q.get(*k).is_some())
        {
            return Err("400 calendar day requires base aggregates".into());
        }
        if q.get("panels").is_some() {
            return self.panels(q, wire);
        }
        if q.get("distribution").is_some() {
            return self.distribution(q, wire);
        }
        if ["fill", "calculate", "compare"]
            .iter()
            .any(|k| q.get(*k).is_some())
        {
            if q["explain"] == "plan" {
                return Err("400 plan only supports base aggregates".into());
            }
            return self.series(q, wire);
        }
        self.aggregate_core(q, wire, None)
    }

    pub(super) fn aggregate_core(
        &self,
        q: &Value,
        wire: Option<&mut Vec<u8>>,
        shared: Option<&Snapshot>,
    ) -> Result<Value> {
        self.execute(q, wire, shared, None)
    }
    fn execute(
        &self,
        q: &Value,
        wire: Option<&mut Vec<u8>>,
        shared: Option<&Snapshot>,
        deadline: Option<Instant>,
    ) -> Result<Value> {
        let started = match q.get("profile") {
            Some(Value::Bool(true)) => Some(Instant::now()),
            None | Some(Value::Bool(false)) => None,
            _ => return Err("400 invalid profile".into()),
        };
        let table = q["table"].as_str().ok_or("400 table")?;
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        let mut query = Query::compile(plan, q)?;
        query.deadline = deadline;
        let flag = |name: &str, default| {
            q.get(name).map_or(Ok(default), |v| {
                v.as_bool().ok_or_else(|| format!("400 invalid {name}"))
            })
        };
        let use_rollups = flag("use_rollups", true)?;
        let plan_only = q["explain"] == "plan";
        let explain = plan_only || flag("explain", false)? || q.get("max_points").is_some();
        if plan_only && started.is_some() {
            return Err("400 plan cannot be profiled".into());
        }
        let owned;
        let snapshot = if let Some(s) = shared {
            s
        } else {
            owned = if plan_only {
                Snapshot {
                    index: self.state.lock().unwrap().index.clone(),
                    paths: vec![],
                    frozen: None,
                    active: vec![],
                    chunks: vec![],
                }
            } else {
                self.snapshot(table)
            };
            &owned
        };
        if use_rollups && let Some(index) = &snapshot.index {
            query.retained = index
                .retained_ranges(table)
                .iter()
                .copied()
                .filter(|&(a, b)| a < query.end && b >= query.start)
                .collect();
        }
        let use_rollups = use_rollups
            && snapshot
                .index
                .as_ref()
                .is_none_or(|i| i.clean(table, query.start, query.end));
        let resolution = query.resolve(q, table, snapshot)?;
        let mut profile = started.map(|s| Timings {
            prepare_us: s.elapsed().as_micros(),
            ..Default::default()
        });
        let reading = started.map(|_| Instant::now());
        let sampled = query.metrics.iter().any(|m| m.op == Sample);
        if sampled || q.get("group_by").is_some() || q.get("filters").is_some() {
            let names: Vec<String> = match q.get("group_by") {
                None => vec![],
                Some(keys) => serde_json::from_value::<Vec<String>>(keys.clone())
                    .ok()
                    .filter(|v| !v.is_empty())
                    .ok_or("400 expected nonempty group_by array")?,
            };
            return query.grouped(
                self,
                table,
                snapshot,
                names,
                q.get("filters"),
                use_rollups && !sampled,
                plan_only,
                resolution,
                explain,
                profile,
                wire,
            );
        }
        if plan_only {
            return finish_response(
                json!({"columns":query.columns,"plan":query.preview(None, use_rollups,resolution)}),
                None,
                None,
                wire,
            );
        }
        let report = query.persisted(self, table, snapshot, use_rollups)?;
        let Snapshot {
            frozen,
            active,
            chunks,
            ..
        } = snapshot;
        let (start, end) = (query.start, query.end);
        for chunk in frozen
            .iter()
            .filter_map(|b| b.chunks.get(table))
            .flatten()
            .chain(chunks)
        {
            if chunk.min < end && chunk.max >= start {
                query.pending(chunk.times(), |col, i| {
                    segments::value(chunk.cell(col, i).map(<[u8]>::to_vec), &plan.columns[col].1)
                })?;
            }
        }
        for rows in frozen
            .iter()
            .filter_map(|b| b.rows.get(table))
            .chain([active])
        {
            for part in rows.chunks(8192) {
                let times: Vec<_> = part.iter().map(|r| r[0].as_i64().unwrap()).collect();
                query.pending(&times, |col, i| part[i][col].clone())?;
            }
        }
        let finishing = reading.map(|t| {
            profile.as_mut().unwrap().read_us = t.elapsed().as_micros();
            Instant::now()
        });
        let mut report = if explain { json!(report) } else { Value::Null };
        if explain {
            report["bucket_interval"] = json!(query.interval);
            query.describe(&mut report);
        }
        let mut result = query.finish()?;

        if explain {
            result["plan"] = report;
            if let Some(r) = resolution {
                result["plan"]["resolution"] = r;
            }
        }
        finish_response(result, profile, finishing, wire)
    }
}
