//! Ad hoc, fixed-width buckets over generic datasets. Query state is bounded
//! by occupied buckets and the selected fields, independent of the time range.
mod select;
mod statistics;
use super::projected::read_segment;
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use statistics::Payload;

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
    MinTime,
    MaxTime,
    Median,
    Percentile { fraction: f64, sorted: bool },
    Moments { sample: bool, root: bool },
}
use Op::*;

#[derive(Default)]
struct Budget {
    bytes: usize,
    samples: usize,
}

struct Metric {
    selector_time: bool,
    op: Op,
    float: bool,
    states: Vec<State>,
    // All dispersion outputs for a column use the same Welford accumulator.
    shared: Option<usize>,
    spread: Option<bool>,
    scale: Option<f64>,
}

#[derive(Default)]
struct State {
    count: u64,
    integer: i128,
    float: f64,
    time: i64,
    payload: Payload,
    bytes: usize,
}

impl State {
    fn selects(&self, op: Op, time: i64) -> bool {
        self.count == 0
            || (op == First && time < self.time)
            || (op == Last && time >= self.time)
    }

    fn number<T: Copy + PartialOrd + std::ops::AddAssign>(op: Op, count: u64, acc: &mut T, x: T) {
        match op {
            Sum | Avg => *acc += x,
            Min if count == 0 || x < *acc => *acc = x,
            Max if count == 0 || x > *acc => *acc = x,
            _ => {}
        }
    }

    fn add(
        &mut self,
        op: Op,
        float: bool,
        time: i64,
        v: &Value,
        budget: &mut Budget,
    ) -> Result<()> {
        if v.is_null() {
            return Ok(());
        }
        match op {
            Count => {}
            First | Last => {
                if self.selects(op, time) {
                    let len = match v {
                        Value::String(_) | Value::Object(_) | Value::Array(_) => {
                            serde_json::to_vec(v).map_err(storage)?.len()
                        }
                        _ => 0,
                    };
                    budget.bytes = budget.bytes - self.bytes + len;
                    if budget.bytes > MAX_PAYLOAD {
                        return Err(LIMIT.into());
                    }
                    self.bytes = len;
                    self.time = time;
                    self.payload = Payload::Selected(v.clone());
                }
            }
            _ if op.raw() => {
                if float {
                    return self.observe_float(
                        op,
                        time,
                        v.as_f64().ok_or("503 invalid float")?,
                        budget,
                    );
                }
                let x = v
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| v.as_u64().map(i128::from))
                    .ok_or("503 invalid integer")?;
                return self.observe_int(op, time, x, budget);
            }
            _ if float => Self::number(
                op,
                self.count,
                &mut self.float,
                v.as_f64().ok_or("503 invalid float")?,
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
        if op.raw() {
            return self.raw_result(op);
        }
        if float || op == Avg {
            let mut x = if float {
                self.float
            } else {
                self.integer as f64
            };
            if op == Avg {
                x = crate::engine::aggregate::average(x, self.count).unwrap();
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

struct Query<'a> {
    plan: &'a Plan,
    start: i64,
    end: i64,
    interval: i64,
    origin: i64,
    projection: crate::engine::scan::Projection,
    use_block_stats: bool,
    columns: Vec<String>,
    columnar: bool,
    fields: Vec<Vec<usize>>,
    metrics: Vec<Metric>,
    buckets: BTreeMap<i64, usize>,
    spans: Vec<Span>,
    floats: Vec<f64>,
    integers: Vec<i32>,
    budget: Budget,
}

#[cfg(feature = "sql")]
pub(super) fn validate_sql(plan: &Plan, q: &Value, names: &[String]) -> Result<()> {
    let query = Query::compile(plan, q)?;
    select::validate_groups(&query, names, q.get("filters"))
}

impl<'a> Query<'a> {
    fn compile(plan: &'a Plan, q: &Value) -> Result<Self> {
        for key in q.as_object().ok_or("400 aggregate request")?.keys() {
            if !matches!(
                key.as_str(),
                "table"
                    | "aggregates"
                    | "order"
                    | "limit"
                    | "group_by"
                    | "filters"
                    | "format"
                    | "use_rollups"
                    | "use_block_stats"
                    | "explain"
                    | "profile"
                    | "start"
                    | "end"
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
        let interval = interval
            .filter(|&x| x > 0)
            .ok_or("400 positive interval required")?;
        let origin = match (q.get("origin"), q.get("origin_us")) {
            (None, None) => 0,
            (Some(x), None) => x.as_i64().ok_or("400 origin")?,
            (None, Some(x)) => plan.time.micros(x.as_i64().ok_or("400 origin_us")?)?,
            _ => return Err("400 ambiguous origin".into()),
        };
        let specs = q["aggregates"]
            .as_array()
            .filter(|v| (1..=64).contains(&v.len()))
            .ok_or("400 expected 1 to 64 aggregates")?;
        let mut columns = vec!["time".to_string()];
        let mut fields: Vec<Vec<usize>> = vec![vec![]; plan.columns.len()];
        let mut metrics: Vec<Metric> = vec![];
        for spec in specs {
            let pair = spec
                .as_array()
                .filter(|v| {
                    if v.first().is_some_and(|op| op == "percentile") {
                        v.len() == 3
                    } else {
                        v.len() == 2
                    }
                })
                .ok_or("400 expected [operation, field] or [percentile, field, fraction]")?;
            let name = pair[0].as_str().ok_or("400 operation")?;
            let field = pair[1].as_str().ok_or("400 field")?;
            let op = match name {
                "count" => Count,
                "sum" => Sum,
                "avg" => Avg,
                "min" | "delta" | "rate" => Min,
                "max" => Max,
                "first" | "first_time" => First,
                "last" | "last_time" => Last,
                "min_time" => MinTime,
                "max_time" => MaxTime,
                "median" => Median,
                "percentile" => Percentile {
                    fraction: pair[2]
                        .as_f64()
                        .filter(|v| (0.0..=1.0).contains(v))
                        .ok_or("400 percentile fraction must be 0..1")?,
                    sorted: false,
                },
                "variance" | "var_samp" | "var_pop" | "stddev" | "stddev_samp" | "stddev_pop" => {
                    Moments {
                        sample: !name.ends_with("_pop"),
                        root: name.starts_with("stddev"),
                    }
                }
                _ => return Err("400 unsupported operation".into()),
            };
            let (col, label) = if field == "*" && op == Count {
                (0, "count_all".to_owned())
            } else {
                let col = plan
                    .columns
                    .iter()
                    .position(|(key, _)| key == field)
                    .ok_or("400 unknown field")?;
                let label = if let Percentile { fraction, .. } = op {
                    format!(
                        "p{}_{}",
                        (fraction * 100.).to_string().replace('.', "_"),
                        field
                    )
                } else {
                    format!("{name}_{field}")
                };
                (col, label)
            };
            if columns.contains(&label) {
                return Err("400 duplicate aggregate label".into());
            }
            let kind = plan.columns[col].1.as_str();
            let float = matches!(kind, "real" | "double precision");
            if !matches!(op, Count | First | Last)
                && !(col == 0 && matches!(op, Percentile { .. }))
                && !float
                && !matches!(
                    kind,
                    "bigint" | "integer" | "smallint" | "uint32" | "uint64"
                )
            {
                return Err("400 expected numeric field".into());
            }
            columns.push(label);
            // COUNT(required) is the row count. Project only time unless
            // another measure or a grouping key needs the original column.
            let col = if op == Count && plan.required[col] {
                0
            } else {
                col
            };
            let mut op = op;
            let shared = if matches!(op, Median | Percentile { .. }) {
                let source = fields[col]
                    .iter()
                    .copied()
                    .find(|&id| matches!(metrics[id].op, Median | Percentile { .. }));
                if let Some(id) = source {
                    // The owner sorts once at finalization. Other ranks read the same vector.
                    let rank = |op| {
                        if let Percentile { fraction, .. } = op {
                            fraction
                        } else {
                            0.5
                        }
                    };
                    metrics[id].op = Percentile {
                        fraction: rank(metrics[id].op),
                        sorted: true,
                    };
                    op = Percentile {
                        fraction: rank(op),
                        sorted: true,
                    };
                }
                source
            } else if matches!(op, First | Last) {
                // Both selector outputs refer to the same winning observation.
                fields[col].iter().copied().find(|&id| metrics[id].op == op)
            } else if matches!(op, Moments { .. }) {
                fields[col]
                    .iter()
                    .copied()
                    .find(|&id| matches!(metrics[id].op, Moments { .. }))
            } else {
                None
            };
            if shared.is_none() {
                fields[col].push(metrics.len());
            }
            let spread = matches!(name, "delta" | "rate").then_some(name == "rate");
            metrics.push(Metric {
                selector_time: matches!(name, "first_time" | "last_time"),
                op,
                float,
                states: vec![],
                shared,
                spread,
                scale: None,
            });
            if spread.is_some() {
                fields[col].push(metrics.len());
                metrics.push(Metric {
                    selector_time: false,
                    op: Max,
                    float,
                    states: vec![],
                    shared: None,
                    spread: None,
                    scale: None,
                });
            }
        }
        use crate::engine::scan::{Input, Projection};
        let physical = Projection::compile(fields.iter().enumerate().filter_map(|(col, ids)| {
            if ids.is_empty() {
                None
            } else if ids.iter().any(|&id| metrics[id].op.raw()) {
                Some(Input::Observation(col))
            } else {
                Some(Input::Output(col))
            }
        }));
        Ok(Self {
            plan,
            start,
            end,
            interval,
            origin,
            projection: physical,
            use_block_stats: q.get("use_block_stats").map_or(Ok(true), |v| {
                v.as_bool().ok_or("400 invalid use_block_stats")
            })?,
            columns,
            columnar: columnar(q)?,
            fields,
            metrics,
            buckets: BTreeMap::new(),
            spans: vec![],
            floats: vec![],
            integers: vec![],
            budget: Budget::default(),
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
            upper = lower.saturating_add(self.interval);
        }
        self.time_metrics(times)
    }

    fn span(&mut self, t: i64, lo: usize, hi: usize) -> Result<i64> {
        let (lower, slot) = self.slot(t)?;
        self.spans.push(Span { lo, hi, slot });
        Ok(lower)
    }

    // Both the ungrouped planner and the filtered reducer must accept the
    // same aggregate shapes. In particular a percentile of time needs the
    // ordinary timestamp reader, even if an integer field is also selected.
    fn scalar_reduction(&self, distribution: bool) -> bool {
        self.fields[0].iter().all(|&id| self.metrics[id].op == Count)
            && self.metrics.iter().all(|m| {
                m.scale.is_none()
                    && m.spread.is_none()
                    && (matches!(m.op, Count | Sum | Avg)
                        || distribution && matches!(m.op, Min | Max | Median | Percentile { .. }))
            })
    }

    fn single_integer_rank(&self) -> bool {
        if !self.metrics.iter().any(|m| matches!(m.op, Median | Percentile { .. }))
            || !self.scalar_reduction(true)
        {
            return false;
        }
        let mut measures = self.fields.iter().enumerate().skip(1).filter(|(_, f)| !f.is_empty());
        measures.next().is_some_and(|(i, _)| {
            matches!(self.plan.columns[i].1.as_str(), "integer" | "bigint")
        }) && measures.next().is_none()
    }

    fn lower(&self, t: i64) -> Result<i64> {
        // Compute a nonnegative remainder even for origins after the sample.
        let delta = (t as i128 - self.origin as i128).rem_euclid(self.interval as i128);
        Ok(t - delta as i64)
    }

    fn slot(&mut self, t: i64) -> Result<(i64, usize)> {
        let lower = self.lower(t)?;
        let next = self.buckets.len();
        let slot = *self.buckets.entry(lower).or_insert(next);
        if slot == next {
            if next >= 100_000 || (next + 1) * self.metrics.len() > MAX_CELLS {
                return Err(LIMIT.into());
            }
            for m in &mut self.metrics {
                if m.shared.is_none() {
                    m.states.push(State::default());
                }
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
            lo = index(lower.saturating_add(self.interval)).min(end);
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
                        state.add(m.op, false, t, &json!(t), &mut self.budget)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn value(&mut self, col: usize, slot: usize, t: i64, v: &Value) -> Result<()> {
        for &id in &self.fields[col] {
            let m = &mut self.metrics[id];
            if let Some(scale) = m.scale {
                if let Some(x) = v.as_f64() {
                    m.states[slot].float += x * scale;
                    m.states[slot].count += 1;
                }
            } else {
                m.states[slot].add(m.op, m.float, t, v, &mut self.budget)?;
            }
        }
        Ok(())
    }

    // Only fuse mixed reductions. Keep the existing dense sum kernel and
    // order-sensitive first/last and scaled projections on their own paths.
    fn summary_fields(&self, col: usize) -> Option<usize> {
        let ids = &self.fields[col];
        if ids.len() < 3 {
            return None;
        }
        let mut sum = None;
        let mut extrema = false;
        for &idx in ids {
            let m = &self.metrics[idx];
            if m.scale.is_some() {
                return None;
            }
            match m.op {
                Sum | Avg => sum = Some(idx),
                Min | Max => extrema = true,
                Count => {}
                _ => return None,
            }
        }
        sum.filter(|_| extrema)
    }

    fn merge_float(
        metrics: &mut [Metric],
        fields: &[usize],
        slot: usize,
        part: crate::engine::aggregate::Summary<f64>,
    ) {
        for &idx in fields {
            let metric = &mut metrics[idx];
            let state = &mut metric.states[slot];
            match metric.op {
                Sum | Avg => state.float = part.sum,
                Min => State::number(Min, state.count, &mut state.float, part.min),
                Max => State::number(Max, state.count, &mut state.float, part.max),
                Count => {}
                _ => unreachable!(),
            }
            state.count += part.count;
        }
    }

    fn numbers(&mut self, col: usize, times: &[i64]) -> Result<()> {
        if let Some(sum) = self.summary_fields(col) {
            for span in &self.spans {
                // Continue the running sum, preserving the addition order
                // across blocks. SUM and AVG consume the same non-null inputs.
                let mut part = crate::engine::aggregate::Summary {
                    sum: self.metrics[sum].states[span.slot].float,
                    ..Default::default()
                };
                for &x in &self.floats[span.lo..span.hi] {
                    if !x.is_nan() {
                        part.push(x);
                    }
                }
                if part.count == 0 {
                    continue;
                }
                Self::merge_float(&mut self.metrics, &self.fields[col], span.slot, part);
            }
            return Ok(());
        }
        for &idx in &self.fields[col] {
            let m = &mut self.metrics[idx];
            for s in &self.spans {
                let state = &mut m.states[s.slot];
                let data = &self.floats[s.lo..s.hi];
                if matches!(m.op, First | Last) {
                    // Only materialize the winner. Physical order still
                    // breaks equal-time ties, even for unordered frames.
                    let mut winner = None;
                    for (&t, &x) in times[s.lo..s.hi].iter().zip(data) {
                        if x.is_nan() {
                            continue;
                        }
                        if state.count == 0
                            || (m.op == First && t < state.time)
                            || (m.op == Last && t >= state.time)
                        {
                            winner = Some(x);
                            state.time = t;
                        }
                        state.count += 1;
                    }
                    if let Some(x) = winner {
                        state.payload = Payload::Selected(Value::from(x));
                    }
                } else if matches!(m.op, Moments { .. }) {
                    state.moments(data);
                } else if matches!(m.op, Median | Percentile { .. }) {
                    for &x in data {
                        if !x.is_nan() {
                            state.observe_float(m.op, 0, x, &mut self.budget)?;
                        }
                    }
                } else if m.op.raw() {
                    for (&t, &x) in times[s.lo..s.hi].iter().zip(data) {
                        if !x.is_nan() {
                            state.observe_float(m.op, t, x, &mut self.budget)?;
                        }
                    }
                } else if matches!(m.op, Sum | Avg) && self.plan.required[col] {
                    for &x in data {
                        state.float += x;
                    }
                    state.count += data.len() as u64;
                } else {
                    for &x in data {
                        if !x.is_nan() {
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
            || !self.fields[col].iter().all(|&id| {
                self.metrics[id].scale.is_none() && matches!(self.metrics[id].op, Sum | Avg | Count)
            })
        {
            return false;
        }
        if slots.is_none()
            && let [span] = self.spans.as_slice()
            && span.lo == 0
            && span.hi == n
            && let Some(sum) = project::packed_sum(data, n, &self.plan.columns[col].1)
        {
            for &idx in &self.fields[col] {
                let state = &mut self.metrics[idx].states[span.slot];
                state.count += n as u64;
                state.integer += i128::from(sum);
            }
            return true;
        }
        if !project::dense_i32(data, n, &self.plan.columns[col].1, &mut self.integers) {
            return false;
        }
        for &idx in &self.fields[col] {
            let states = &mut self.metrics[idx].states;
            if let Some(slots) = slots {
                for (&slot, &x) in slots.iter().zip(&self.integers) {
                    if slot != usize::MAX {
                        let state = &mut states[slot];
                        state.integer += i128::from(x);
                        state.count += 1;
                    }
                }
            } else {
                for span in &self.spans {
                    let xs = &self.integers[span.lo..span.hi];
                    let partial = widened_sum(xs);
                    let state = &mut states[span.slot];
                    state.integer += i128::from(partial);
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
            .all(|&id| !self.metrics[id].op.raw())
    }

    fn integer(&mut self, col: usize, slot: usize, value: i128) {
        for &idx in &self.fields[col] {
            let m = &mut self.metrics[idx];
            let state = &mut m.states[slot];
            State::number(m.op, state.count, &mut state.integer, value);
            state.count += 1;
        }
    }

    fn block(&mut self, decoder: &mut project::Decoder, block: project::Block<'_>) -> Result<()> {
        memory::admit("/query")?;
        self.scan_block(decoder, block, self.projection.all().mask())
    }

    fn scan_block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        mask: u64,
    ) -> Result<()> {
        self.scan_columns(decoder, block, mask, true)
    }

    // With precomputed spans, FIRST/LAST still need the exact timestamps,
    // but must not replace the dimension slots with ungrouped buckets.
    fn scan_columns(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        mask: u64,
        group_by_time: bool,
    ) -> Result<()> {
        let mut times = Vec::new();
        decoder.scan(block, self.fields.len(), mask, |col, n, data| {
            if col == 0 {
                if !group_by_time {
                    times = project::times(data, n);
                    return Ok(());
                }
                // Only first/last use individual timestamps after grouping.
                if !self.projection.raw
                    && let Some((first, step)) = project::regular(data, n)
                {
                    return self.regular(first, step, n);
                }
                times = project::times(data, n);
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
                if self.summary_fields(col).is_some()
                    && project::dense_i32(data, n, kind, &mut self.integers)
                {
                    for span in &self.spans {
                        let part = crate::engine::aggregate::Summary::dense_i32(
                            &self.integers[span.lo..span.hi],
                        );
                        if part.count == 0 {
                            continue;
                        }
                        for &idx in &self.fields[col] {
                            let metric = &mut self.metrics[idx];
                            let state = &mut metric.states[span.slot];
                            select::merge(metric.op, &mut state.count, &mut state.integer, &super::rollup::Stats {count:part.count, min:part.min, max:part.max, sum:part.sum,..Default::default()});
                        }
                    }
                    return Ok(());
                }
                return project::visit_integers(data, n, kind, |i, x| {
                    if let Some(s) = self.spans.get(run)
                        && i >= s.lo
                    {
                        if i + 1 == s.hi {
                            run += 1;
                        }
                        if let Some(x) = x {
                            self.integer(col, s.slot, x);
                        }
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
        memory::admit("/query")?;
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
    fn results(&mut self, slot: usize, row: &mut Row) -> Result<()> {
        let mut index = 0;
        while index < self.metrics.len() {
            let m = &self.metrics[index];
            let source = m.shared.unwrap_or(index);
            index += 1;
            if m.selector_time {
                let state = &self.metrics[source].states[slot];
                row.push(json!((state.count != 0).then_some(state.time)));
                continue;
            }
            let Some(rate) = m.spread else {
                let (op, float) = (m.op, m.float);
                row.push(self.metrics[source].states[slot].result(op, float)?);
                continue;
            };
            let low = &m.states[slot];
            let high = &self.metrics[index].states[slot];
            index += 1;
            if low.count == 0 {
                row.push(Value::Null);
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
                value /= self.interval as f64 / self.plan.time.0 as f64;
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
            self.results(slot, &mut row)?;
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

    fn finish(mut self, descending: bool, limit: usize) -> Result<Value> {
        let capacity = limit.min(self.buckets.len());
        let mut buckets = std::mem::take(&mut self.buckets).into_iter();
        let selected = std::iter::from_fn(|| {
            if descending {
                buckets.next_back()
            } else {
                buckets.next()
            }
        })
        .take(limit);
        if self.columnar {
            let mut result = json!({"columns":self.columns});
            self.columnar_result(&mut result, &[], selected.map(|(t, s)| (t, &[][..], s)))?;
            return Ok(result);
        }
        let mut rows = Vec::with_capacity(capacity);
        for (time, slot) in selected {
            let mut row = Vec::with_capacity(self.columns.len());
            row.push(json!(time));
            self.results(slot, &mut row)?;
            rows.push(Value::Array(row));
        }
        let mut result = json!({"columns":self.columns});
        result["rows"] = Value::Array(rows);
        Ok(result)
    }
}

impl Dataset {
    pub(super) fn analytics(&self, q: &Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
        if let Some(fill) = q.get("fill") {
            if q.get("order").is_some() || q.get("limit").is_some() || columnar(q)? {
                return Err("400 fill requires row output without order or limit".into());
            }
            let mode = match fill {
                Value::String(s) if s == "previous" => gaps::Fill::Previous,
                Value::String(s) if s == "linear" => gaps::Fill::Linear,
                Value::Number(_) | Value::Null => gaps::Fill::Constant(fill.clone()),
                _ => return Err("400 invalid fill".into()),
            };
            let mut request = q.clone();
            request.as_object_mut().unwrap().remove("fill");
            let plan = self
                .plans
                .get(q["table"].as_str().ok_or("400 table")?)
                .ok_or("400 unknown table")?;
            let query = Query::compile(plan, &request)?;
            let dims = q["group_by"].as_array().map_or(0, Vec::len);
            let mut bounds = request.clone();
            bounds["start"] = json!(query.start);
            bounds["end"] = json!(query.end);
            bounds["interval"] = json!(query.interval);
            bounds["origin"] = json!(query.origin);
            let gaps = gaps::Gaps::new(&bounds, dims, Some(mode))?;
            let mut result = self.analytics(&request, None)?;
            gaps.apply(
                result["rows"]
                    .as_array_mut()
                    .ok_or("503 missing aggregate rows")?,
            )?;
            return finish_response(result, None, None, wire);
        }
        let started = match q.get("profile") {
            Some(Value::Bool(true)) => Some(Instant::now()),
            None | Some(Value::Bool(false)) => None,
            _ => return Err("400 invalid profile".into()),
        };
        let table = q["table"].as_str().ok_or("400 table")?;
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        let mut query = Query::compile(plan, q)?;
        if (q.get("order").is_some() || q.get("limit").is_some())
            && (q.get("filters").is_some() || q.get("group_by").is_some())
        {
            return Err("400 order and limit require unfiltered time buckets".into());
        }
        let descending = match q.get("order") {
            None => false,
            Some(v) if v == "desc" => true,
            Some(v) if v == "asc" => false,
            _ => return Err("400 invalid aggregate order".into()),
        };
        let limit = match q.get("limit") {
            None => usize::MAX,
            Some(v) => v
                .as_u64()
                .filter(|n| (1..=100_000).contains(n))
                .ok_or("400 invalid aggregate limit")? as usize,
        };
        let flag = |name: &str, default| {
            q.get(name).map_or(Ok(default), |v| {
                v.as_bool().ok_or_else(|| format!("400 invalid {name}"))
            })
        };
        let requested_rollups = flag("use_rollups", true)?;
        let explain = flag("explain", false)?;
        let snapshot = self.snapshot(table);
        let use_rollups = requested_rollups && snapshot.index.as_ref().is_none_or(|i|
            i.clean(table,query.start,query.end) && !i.retained(table,query.start,query.end));
        let mut profile = started.map(|s| Timings {
            prepare_us: s.elapsed().as_micros(),
            ..Default::default()
        });
        let reading = started.map(|_| Instant::now());
        // Single-window LAST without dimensions can use the same descending
        // cursor as grouped LAST, with an exact cutoff for the sole group.
        let scalar_last = snapshot.index.is_some()
            && query.latest_window()
            && q.get("limit").is_none()
            && q.get("order").is_none();
        let scalar_rank = query.use_block_stats
            && snapshot.index.is_some()
            && snapshot.paths.is_empty()
            && query.single_integer_rank()
            && query.lower(query.start)? == query.lower(query.end - 1)?
            && q.get("limit").is_none()
            && q.get("order").is_none();
        if scalar_last || scalar_rank || q.get("group_by").is_some() || q.get("filters").is_some() {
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
                &snapshot,
                names,
                q.get("filters"),
                use_rollups,
                explain,
                profile,
                wire,
            );
        }
        let report = query.persisted(self, table, &snapshot, use_rollups)?;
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
            .chain(&chunks)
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
            .chain([&active])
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
        let mut result = query.finish(descending, limit)?;

        if explain {
            result["plan"] = json!(report);
        }
        finish_response(result, profile, finishing, wire)
    }
}
