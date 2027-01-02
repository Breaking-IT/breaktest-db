//! Bounded fallback for operations that need a series rather than a scalar.
//! Both sources supply only the requested fields plus time. Ordinary aggregates
//! and dataset windows stay on their streaming/native paths.
use super::*;
use filters::PredicateSchema;
use std::cmp::Ordering;

pub(super) fn needed(items: &[Item], run: bool) -> bool {
    fn special(e: &Expr, run: bool) -> bool {
        match e {
            Expr::Math(_, a, b) => special(a, run) || special(b, run),
            Expr::Call(_, a, b) => special(a, run) || b.as_deref().is_some_and(|x| special(x, run)),
            Expr::Selector(..) | Expr::Forecast(..) => true,
            Expr::Window(..) => run,
            Expr::Measure(op, _) => {
                matches!(op.as_str(), "integral" | "mode")
                    || run
                        && matches!(
                            op.as_str(),
                            "first"
                                | "last"
                                | "stddev"
                                | "variance"
                                | "stddev_pop"
                                | "stddev_samp"
                                | "var_pop"
                                | "var_samp"
                                | "count_distinct"
                        )
            }
            _ => false,
        }
    }
    items.iter().any(|i| special(&i.expr, run))
}

enum Leaf {
    Column(usize),
    Bucket,
    Measure(String, usize),
    Percentile(usize, f64),
    Window(usize),
}
pub(super) struct Plan {
    pub columns: Vec<usize>,
    items: Vec<Item>,
    leaves: Vec<Leaf>,
    windows: Vec<expr::Window>,
    labels: Vec<String>,
    dimension: Option<usize>,
    bucket: Option<i64>,
    aggregate: bool,
    selector: Option<(String, usize, usize)>,
    forecast: Option<(usize, usize, usize)>,
    distinct: bool,
    sort: Option<usize>,
    cap: usize,
}
fn slot(cols: &mut Vec<usize>, i: usize) -> usize {
    if let Some(k) = cols.iter().position(|&n| n == i) {
        return k;
    }
    cols.push(i);
    cols.len() - 1
}
impl Plan {
    pub fn new(
        mut items: Vec<Item>,
        s: &impl PredicateSchema,
        c: &Clauses,
        distinct: bool,
        cap: usize,
    ) -> Result<Self> {
        if items.len() > 32
            || c.fill.is_some()
            || c.having.is_some()
            || c.slimit.is_some()
            || c.soffset != 0
            || c.limit.unwrap_or(0) + c.offset > cap
        {
            return Err("400 unsupported series clauses or projection size".into());
        }
        let mut columns = vec![0];
        let mut leaves = vec![];
        let mut windows = vec![];
        let mut groups = c.groups.clone();
        let mut bucket = None;
        let mut labels = vec![];
        for item in &items {
            if labels.contains(&item.label) {
                return Err("400 use unique column aliases".into());
            }
            labels.push(item.label.clone());
            if let Expr::Bucket(width, false, None) = &item.expr {
                if bucket.is_some() {
                    return Err("400 expected one bucket".into());
                }
                let pos = groups
                    .iter()
                    .position(|g| g == &item.label)
                    .ok_or("400 group by bucket alias")?;
                groups.remove(pos);
                bucket = Some(duration(width, s.ticks())?);
            }
        }
        if groups.len() > 1 {
            return Err("400 expected one series dimension".into());
        }
        let mut dimension = groups
            .first()
            .map(|g| s.index(g).map(|i| slot(&mut columns, i)))
            .transpose()?;
        if let Some(i) = dimension {
            let idx = columns[i];
            if idx >= 64 || matches!(s.kind(idx), "json" | "jsonb" | "bytea") {
                return Err("400 unsupported grouping key".into());
            }
        }
        let aggregate = items.iter().any(|i| i.expr.aggregate());
        let mut selector = None;
        let mut forecast = None;
        for item in &mut items {
            bind(&mut item.expr, false, &mut |e, math| {
                let mut field = |name: &str, numeric: bool| -> Result<usize> {
                    let i = s.index(name)?;
                    if i >= 64
                        || numeric && !expr::numeric(s.kind(i))
                        || matches!(s.kind(i), "json" | "jsonb" | "bytea")
                    {
                        return Err("400 unsupported series column type".into());
                    }
                    Ok(slot(&mut columns, i))
                };
                let leaf = match e {
                    Expr::Column(name) => {
                        let i = field(&name, math)?;
                        if aggregate && dimension != Some(i) {
                            return Err("400 group by selected dimension".into());
                        }
                        Leaf::Column(i)
                    }
                    Expr::Bucket(_, false, None) if bucket.is_some() => Leaf::Bucket,
                    Expr::Measure(op, name) => {
                        if !matches!(
                            op.as_str(),
                            "count"
                                | "count_distinct"
                                | "min"
                                | "max"
                                | "sum"
                                | "avg"
                                | "delta"
                                | "first"
                                | "last"
                                | "mode"
                                | "integral"
                                | "variance"
                                | "var_pop"
                                | "var_samp"
                                | "stddev"
                                | "stddev_samp"
                                | "stddev_pop"
                        ) {
                            return Err(format!("400 unsupported series measure {op}"));
                        }
                        let i = if name == "*" && op == "count" {
                            0
                        } else {
                            field(
                                &name,
                                !matches!(
                                    op.as_str(),
                                    "count" | "first" | "last" | "count_distinct" | "mode"
                                ) || math && !op.starts_with("count"),
                            )?
                        };
                        Leaf::Measure(op, i)
                    }
                    Expr::Percentile(name, p) => Leaf::Percentile(field(&name, true)?, p),
                    Expr::Selector(op, name, n) if selector.is_none() => {
                        let i = field(&name, math || op != "sample")?;
                        selector = Some((op, i, n));
                        Leaf::Column(i)
                    }
                    Expr::Forecast(name, n, period) if forecast.is_none() => {
                        let i = field(&name, true)?;
                        forecast = Some((i, n, period));
                        Leaf::Column(i)
                    }
                    Expr::Window(op, name, partition, n, unit) if !aggregate => {
                        let col = if op == "row_number" {
                            0
                        } else {
                            field(&name, false)?
                        };
                        let key = partition.map(|k| field(&k, false)).transpose()?;
                        windows.push(expr::Window::new(
                            &op,
                            col,
                            key,
                            n,
                            unit.as_deref(),
                            s.ticks(),
                            math,
                            s.kind(columns[col]),
                        )?);
                        Leaf::Window(windows.len() - 1)
                    }
                    _ => return Err("400 incompatible series functions".into()),
                };
                if leaves.len() >= 64 {
                    return Err("400 too many series expressions".into());
                }
                leaves.push(leaf);
                Ok(leaves.len() - 1)
            })?;
        }
        if distinct
            && (aggregate
                || selector.is_some()
                || forecast.is_some()
                || !windows.is_empty()
                || leaves.is_empty()
                || items.iter().any(|i| !matches!(i.expr, Expr::Slot(_))))
            || !aggregate && selector.is_none() && !c.groups.is_empty()
            || selector.is_some() && (aggregate || !windows.is_empty() || forecast.is_some())
            || forecast.is_some_and(|(col, _, _)| {
                aggregate
                    || !windows.is_empty()
                    || leaves
                        .iter()
                        .any(|l| !matches!(l,Leaf::Column(i) if *i==0 || *i==col))
            })
        {
            return Err("400 incompatible series grouping or projection".into());
        }
        // The block decoder gathers fields in physical order. Remap the
        // small plan once so filtered blocks and pending rows use identical slots.
        let old = columns.clone();
        columns.sort_unstable();
        let remap = |i: usize| columns.binary_search(&old[i]).unwrap();
        dimension = dimension.map(remap);
        for leaf in &mut leaves {
            match leaf {
                Leaf::Column(i) | Leaf::Measure(_, i) | Leaf::Percentile(i, _) => *i = remap(*i),
                _ => (),
            }
        }
        if let Some((_, i, _)) = &mut selector {
            *i = remap(*i)
        }
        if let Some((i, _, _)) = &mut forecast {
            *i = remap(*i)
        }
        for w in &mut windows {
            w.remap(remap);
        }
        let sort = c
            .order
            .as_ref()
            .filter(|k| {
                aggregate || selector.is_some() || distinct || *k != "time" || labels.contains(k)
            })
            .map(|k| {
                labels
                    .iter()
                    .position(|v| v == k)
                    .ok_or("400 order by a selected series alias")
            })
            .transpose()?;
        Ok(Self {
            columns,
            leaves,
            windows,
            items,
            labels,
            dimension,
            bucket,
            aggregate,
            selector,
            forecast,
            distinct,
            sort,
            cap,
        })
    }
    // A single ungrouped rank can discard non-winners while scanning.
    pub fn rank(&self) -> Option<(usize, usize, bool)> {
        let (op, i, n) = self.selector.as_ref()?;
        (self.bucket.is_none() && self.dimension.is_none() && op != "sample" && *i != 0)
            .then_some((*i, *n, op == "top"))
    }

    pub fn finish(
        self,
        mut rows: Vec<Value>,
        s: &impl PredicateSchema,
        c: &Clauses,
    ) -> Result<Value> {
        if rows.len() * (self.windows.len() + self.items.len()) > 1_000_000 {
            return Err("413 narrow series projection".into());
        }
        let time = |r: &Value| r[0].as_i64().unwrap();
        rows.sort_by_key(time);
        let mut retained = 0;
        for win in &self.windows {
            win.apply(&mut rows, s, &self.columns, &mut retained)?
        }
        if let Some((i, n, period)) = self.forecast {
            rows = forecast(&rows, i, n, period)?;
        }
        let tick = |r: &Value| {
            self.bucket
                .map_or(0, |width| time(r).div_euclid(width) * width)
        };
        let key_order = |a: &Value, b: &Value| {
            tick(a).cmp(&tick(b)).then_with(|| {
                self.dimension
                    .map_or(Ordering::Equal, |i| compare(&a[i], &b[i]))
            })
        };
        if self.dimension.is_some() {
            rows.sort_by(key_order);
        }
        // Windows are evaluated chronologically before applying display order.
        if self.sort.is_none() && c.desc && c.order.as_deref() == Some("time") {
            rows.reverse()
        }
        let mut result = Vec::new();
        let mut slots = Vec::with_capacity(self.leaves.len());
        let mut seen = std::collections::HashSet::new();
        let mut bytes = 0;
        let mut emit = |group: &[Value], row: Option<&Value>| -> Result<()> {
            slots.clear();
            for out in &self.leaves {
                slots.push(match out {
                    Leaf::Column(i) => row.map_or(Value::Null, |r| r[*i].clone()),
                    Leaf::Bucket => json!(tick(row.unwrap())),
                    Leaf::Window(i) => row.unwrap()[self.columns.len() + i].clone(),
                    Leaf::Measure(op, i) => reduce(group, *i, op, s.ticks())?,
                    Leaf::Percentile(i, p) => {
                        let mut values: Vec<_> =
                            group.iter().filter_map(|r| r[*i].as_f64()).collect();
                        if values.is_empty() {
                            Value::Null
                        } else {
                            values.sort_unstable_by(f64::total_cmp);
                            let x = (values.len() - 1) as f64 * p;
                            let lo = values[x.floor() as usize];
                            let hi = values[x.ceil() as usize];
                            finite(lo * (1. - x.fract()) + hi * x.fract())?
                        }
                    }
                })
            }
            let cells = self
                .items
                .iter()
                .map(|item| item.expr.evaluate(&slots))
                .collect::<Result<Row>>()?;
            if self.distinct && !seen.insert(cells.clone()) {
                return Ok(());
            }
            bytes += cells
                .iter()
                .map(|v| size_of::<Value>() + relation::payload(v))
                .sum::<usize>();
            if bytes > 16 << 20 || result.len() >= 100_000 {
                return Err("413 narrow series results".into());
            }
            result.push(cells);
            Ok(())
        };
        if rows.is_empty() && self.aggregate && c.groups.is_empty() {
            emit(&[], None)?
        }
        let seed = std::collections::hash_map::RandomState::new();
        for group in rows.chunk_by(|a, b| key_order(a, b).is_eq()) {
            if self.aggregate {
                emit(group, group.first())?
            } else if let Some((op, i, n)) = &self.selector {
                use std::hash::BuildHasher;
                let mut ids: Vec<_> = (0..group.len())
                    .filter(|&j| !group[j][*i].is_null())
                    .collect();
                if op == "sample" {
                    ids.sort_unstable_by_key(|j| {
                        seed.hash_one((tick(&group[*j]), *j, time(&group[*j])))
                    });
                    ids.truncate(*n);
                    ids.sort_unstable();
                } else {
                    ids.sort_by(|&a, &b| {
                        let cmp = compare(&group[a][*i], &group[b][*i]);
                        if op == "top" { cmp.reverse() } else { cmp }
                    });
                }
                for j in ids.into_iter().take(*n) {
                    emit(group, Some(&group[j]))?
                }
            } else {
                let keep = if !self.distinct && self.sort.is_none() {
                    c.limit.map(|n| n + c.offset)
                } else {
                    None
                };
                for row in group.iter().take(keep.unwrap_or(group.len())) {
                    emit(group, Some(row))?
                }
            }
        }
        if let Some(i) = self.sort {
            result.sort_by(|a, b| {
                let ord = compare(&a[i], &b[i]);
                if c.desc && !a[i].is_null() && !b[i].is_null() {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
        if let Some(n) = c.limit {
            result.truncate(c.offset + n)
        }
        result.drain(..c.offset.min(result.len()));
        if result.len() > self.cap {
            return Err("413 add a smaller LIMIT".into());
        }
        Ok(query_result(json!(self.labels), result, false))
    }
}
fn compare(a: &Value, b: &Value) -> Ordering {
    a.is_null()
        .cmp(&b.is_null())
        .then_with(|| filters::compare(a, b).unwrap_or(Ordering::Equal))
}
fn finite(x: f64) -> Result<Value> {
    if x.is_finite() {
        Ok(json!(x))
    } else {
        Err("400 series overflow".into())
    }
}
fn reduce(rows: &[Value], i: usize, op: &str, ticks: i64) -> Result<Value> {
    let mut valid = rows.iter().filter(|r| !r[i].is_null());
    match op {
        "count" => return Ok(json!(valid.count())),
        "first" => return Ok(valid.next().map_or(Value::Null, |r| r[i].clone())),
        "last" => return Ok(valid.next_back().map_or(Value::Null, |r| r[i].clone())),
        "count_distinct" | "mode" => {
            let mut counts = std::collections::HashMap::new();
            for (j, r) in valid.enumerate() {
                let entry = counts.entry(&r[i]).or_insert((0usize, j));
                entry.0 += 1;
            }
            if op == "count_distinct" {
                return Ok(json!(counts.len()));
            }
            return Ok(counts
                .into_iter()
                .max_by_key(|(_, (n, j))| (*n, std::cmp::Reverse(*j)))
                .map_or(Value::Null, |(v, _)| v.clone()));
        }
        "min" | "max" => {
            let mut best = &Value::Null;
            for r in valid {
                if best.is_null()
                    || (if op == "min" {
                        compare(&r[i], best).is_lt()
                    } else {
                        compare(&r[i], best).is_gt()
                    })
                {
                    best = &r[i]
                }
            }
            return Ok(best.clone());
        }
        _ => (),
    }
    let (mut n, mut mean, mut m2, mut area, mut sum) = (0usize, 0., 0., 0., 0.);
    let (mut lo, mut hi) = (f64::INFINITY, f64::NEG_INFINITY);
    let mut prev = None;
    for r in valid {
        let v = r[i].as_f64().ok_or("400 numeric measure required")?;
        let t = r[0].as_i64().unwrap();
        if let Some((last, y)) = prev {
            area += (v + y) * 0.5 * ((t - last) as f64 / ticks as f64);
        }
        prev = Some((t, v));
        n += 1;
        let d = v - mean;
        mean += d / n as f64;
        m2 += d * (v - mean);
        sum += v;
        lo = lo.min(v);
        hi = hi.max(v);
    }
    if n == 0 {
        return Ok(Value::Null);
    }
    finite(match op {
        "sum" => sum,
        "avg" => mean,
        "delta" => hi - lo,
        "integral" => area,
        _ => {
            let denom = n - usize::from(!op.ends_with("_pop"));
            if denom == 0 {
                return Ok(Value::Null);
            }
            let variance = m2.max(0.) / denom as f64;
            if op.starts_with("stddev") {
                variance.sqrt()
            } else {
                variance
            }
        }
    })
}

// Additive Holt-Winters for uniformly spaced observations. Fixed smoothing
// coefficients keep work linear and reproducible, even with long seasons.
fn forecast(rows: &[Value], col: usize, horizon: usize, period: usize) -> Result<Vec<Value>> {
    if col == 0 || rows.len() < 2.max(period * 2) {
        return Err("400 forecast requires a numeric series and two complete seasons".into());
    }
    let t = |r: &Value| r[0].as_i64().unwrap();
    let x = |r: &Value| r[col].as_f64().ok_or("400 forecast needs non-null samples");
    let step = t(&rows[1]) - t(&rows[0]);
    if step <= 0 || rows.windows(2).any(|p| t(&p[1]) - t(&p[0]) != step) {
        return Err("400 forecast needs evenly spaced samples".into());
    }
    let m = period.max(1);
    let mut level = 0.;
    let mut trend = 0.;
    for i in 0..m {
        level += x(&rows[i])? / m as f64;
        trend += (x(&rows[m + i])? - x(&rows[i])?) / (m * m) as f64;
    }
    let mut seasonal = vec![0.; m];
    if period > 1 {
        for j in 0..m {
            seasonal[j] = x(&rows[j])? - level;
        }
    }
    for (j, r) in rows.iter().enumerate().skip(m) {
        let v = x(r)?;
        let old = level;
        let season = &mut seasonal[j % m];
        level = 0.3 * (v - *season) + 0.7 * (old + trend);
        trend = 0.1 * (level - old) + 0.9 * trend;
        if period > 1 {
            *season = 0.1 * (v - level) + 0.9 * *season
        }
    }
    let mut time = t(rows.last().unwrap());
    (0..horizon)
        .map(|k| {
            time = time.checked_add(step).ok_or("400 forecast time overflow")?;
            let mut row = vec![Value::Null; col + 1];
            row[0] = json!(time);
            row[col] = finite(level + trend * (k + 1) as f64 + seasonal[(rows.len() + k) % m])?;
            Ok(Value::Array(row))
        })
        .collect()
}
