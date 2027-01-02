//! SQL over live and published performance runs. The native reader owns physical
//! layout and block selection. SQL owns predicates, ranking and reductions.
use super::*;
use crate::engine::aggregate::{Summary, average};
use crate::engine::{hist::Hist, stats};
use filters::PredicateSchema;
use std::borrow::Cow;

const EPOCH: i64 = 946_684_800_000_000;
use crate::engine::live::sql_views;

struct Schema(&'static crate::schema::Dataset);
impl PredicateSchema for Schema {
    fn table(&self) -> &str {
        &self.0.name
    }
    fn ticks(&self) -> i64 {
        1_000_000
    }
    fn index(&self, name: &str) -> Result<usize> {
        self.0
            .columns
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| format!("400 unknown run column {name}"))
    }
    fn kind(&self, i: usize) -> &str {
        match self.0.columns[i].data_type.as_str() {
            "uuid" => "text",
            kind => kind,
        }
    }
}
fn schema(name: &str) -> Result<Schema> {
    sql_views::schema(name)
        .map(Schema)
        .ok_or_else(|| "400 unknown run table".into())
}

fn dependencies(f: &Filter, needed: &mut [bool]) {
    match f {
        Filter::All(fs) | Filter::Any(fs) => {
            for part in fs {
                dependencies(part, needed);
            }
        }
        Filter::Pattern(i, ..) | Filter::Test(i, ..) => needed[*i] = true,
    }
}

struct Group {
    // Typed inputs share one response summary in stats[0] for every measure.
    // COUNT(*) also includes requests with no response time.
    requests: u64,
    stats: Vec<Summary<i128>>,
    floats: Vec<Summary<f64>>,
    histograms: Vec<Hist>,
}

#[derive(PartialEq)]
enum Output {
    Bucket,
    Percentile(usize, f64),
    Key(usize),
    Measure(String, Option<usize>),
    Float(String, usize),
}

pub(crate) enum RunInput<'a> {
    Row(&'a mut Row),
    Response(i64, Option<i64>),
    // One additive second, including failed requests and nullable durations.
    Partial {
        key: &'a Value,
        time: i64,
        rows: u64,
        n: u64,
        sum: i64,
        min: Option<i64>,
        max: Option<i64>,
    },
}

pub(crate) fn run_sql(
    sql: &str,
    scan: impl FnOnce(&Value, &mut dyn FnMut(RunInput<'_>) -> Result<bool>) -> Result<()>,
) -> Result<Value> {
    let mut p = Parser::new(sql)?;
    if p.eat("show") {
        if p.eat("values") {
            return p.value_page(|table, column, page| {
                let s = schema(table)?;
                let i = s.index(column)?;
                if s.kind(i) != "text" {
                    return Err("400 SHOW VALUES requires a text column".into());
                }
                let q = json!({"table":table,"columns":[column],"start_us":0,"end_us":i64::MAX - EPOCH, "distinct":true});
                scan(&q, &mut |input| {
                    let RunInput::Row(row) = input else { unreachable!() };
                    if let Some(value) = row[i].as_str() {
                        page.add(value);
                    }
                    Ok(true)
                })
            });
        }
        let views_only = p.eat("views");
        if !views_only {
            p.expect("tables")?;
        }
        p.end()?;
        use crate::schema::Kind;
        let mut rows: Vec<_> = crate::schema::builtins()
            .datasets()
            .filter(|d| matches!(d.kind, Kind::RunInput | Kind::RunTelemetry))
            .map(|d| [&d.name])
            .collect();
        rows.extend(
            sql_views::CATALOG
                .datasets()
                .filter(|d| d.kind == Kind::RunInput)
                .map(|d| [&d.name]),
        );
        rows.sort_by_key(|[n]| match n.as_str() {
            "requests_raw" => 0,
            "transactions" => 1,
            "requests_error" => 2,
            _ => 3,
        });
        if views_only {
            rows.clear();
        }
        let views: Vec<_> = sql_views::CATALOG
            .datasets()
            .filter(|d| d.kind == Kind::RunView)
            .map(|d| &d.name)
            .collect();
        rows.extend(views.iter().map(|n| [*n]));
        return Ok(json!({"columns":["table"],"rows":rows,"views":views}));
    }
    if p.eat("describe") {
        let s = schema(&p.name()?)?;
        p.end()?;
        let rows: Vec<_> =
            s.0.columns
                .iter()
                .map(|c| {
                    let kind = match c.data_type.as_str() {
                        "timestamp with time zone" => "timestamp_us",
                        "integer" => "int32",
                        "bigint" => "int64",
                        "double precision" => "float64",
                        other => other,
                    };
                    json!([c.name, kind, c.nullable])
                })
                .collect();
        return Ok(json!({"columns":["column","type","nullable"],"rows":rows}));
    }
    let explain = p.eat("explain");
    p.expect("select")?;
    let distinct = p.eat("distinct");
    let mut items = p.list(Parser::item)?;
    p.expect("from")?;
    let s = schema(&p.name()?)?;
    let cols = &s.0.columns;
    let (bounds, predicates) = p.conditions(&s)?;
    let c = p.clauses(&items)?;
    if c.fill.is_some()
        || c.having.is_some()
        || c.offset != 0
        || c.slimit.is_some()
        || c.soffset != 0
        || c.groups.len() > 2
    {
        return Err("400 run SQL supports a time bucket, one grouping column and LIMIT".into());
    }
    if items.len() == 1 && matches!(items[0].expr, Expr::Star) {
        items = cols
            .iter()
            .map(|col| Item {
                expr: Expr::Column(col.name.clone()),
                label: col.name.clone(),
            })
            .collect();
    }
    if distinct || series::needed(&items, true) {
        let plan = series::Plan::new(items, &s, &c, distinct, 10_000)?;
        let mut needed = vec![false; cols.len()];
        for &i in &plan.columns {
            needed[i] = true;
        }
        for f in &predicates {
            dependencies(f, &mut needed);
        }
        let columns: Vec<_> = cols
            .iter()
            .zip(needed)
            .filter(|(_, yes)| *yes)
            .map(|(c, _)| &c.name)
            .collect();
        let start = (bounds["start"].as_i64().unwrap() - EPOCH).max(0);
        let end = (bounds["end"].as_i64().unwrap() - EPOCH).max(0);
        let q = json!({"table":s.table(),"start_us":start,"end_us":end,"columns":columns});
        if explain {
            return Ok(json!({"operation":"run_series","request":q}));
        }
        let mut ranked = plan
            .rank()
            .map(|(i, n, desc)| relation::RawRows::bounded(n, Some(i), desc));
        let mut matched = 0usize;
        let mut rows = vec![];
        let mut bytes = 0;
        let mut scanned = 0;
        if start < end {
            scan(&q, &mut |input| {
                let RunInput::Row(row) = input else {
                    return Err("409 expected raw series".into());
                };
                scanned += 1;
                if scanned % 4096 == 0 {
                    memory::admit("/query")?;
                }
                row[0] = Value::from(row[0].as_i64().ok_or("409 invalid run time")? + EPOCH);
                if predicates.iter().all(|f| f.matches(row)) {
                    matched += 1;
                    if let Some(heap) = &mut ranked {
                        let projected = plan.columns.iter().map(|&i| row[i].clone()).collect();
                        heap.accept(Cow::Owned(projected), 0, &[])?;
                        return Ok(true);
                    }
                    bytes += plan
                        .columns
                        .iter()
                        .map(|&i| size_of::<Value>() + relation::payload(&row[i]))
                        .sum::<usize>();
                    if rows.len() >= 100_000 || bytes > 8 << 20 {
                        return Err("413 narrow run series time range".into());
                    }
                    rows.push(Value::Array(
                        plan.columns.iter().map(|&i| row[i].clone()).collect(),
                    ));
                }
                Ok(true)
            })?;
        }
        if let Some(heap) = ranked {
            rows = heap.into_rows().into_iter().map(Value::Array).collect()
        }
        let mut result = plan.finish(rows, &s, &c)?;
        result["plan"] =
            json!({"scanned_rows":scanned,"matched_rows":matched,"source":"ordered_series"});
        return Ok(result);
    }
    let mut groups = c.groups.clone();
    let mut bucket = None;
    for item in &items {
        if let Expr::Bucket(width, fill, offset) = &item.expr {
            if bucket.is_some() || *fill {
                return Err("400 expected one TIME_BUCKET without gap filling".into());
            }
            let pos = groups
                .iter()
                .position(|g| g == &item.label)
                .ok_or("400 GROUP BY the time bucket alias")?;
            groups.remove(pos);
            let width = duration(width, s.ticks())?;
            let origin = if let Some(raw) = offset {
                let t = duration(raw.strip_prefix('-').unwrap_or(raw), s.ticks())?;
                if raw.starts_with('-') { -t } else { t }
            } else {
                0
            };
            bucket = Some((width, origin));
        }
    }
    if groups.len() > 1 {
        return Err("400 expected at most one grouping column".into());
    }
    let grouped = groups.first().map(|name| s.index(name)).transpose()?;
    let aggregate =
        bucket.is_some() || grouped.is_some() || items.iter().any(|i| i.expr.aggregate());
    let mut hist_columns = Vec::new();
    let limit = c.limit.unwrap_or(10_000);
    if limit > 10_000 || items.len() > 32 {
        return Err("400 run SQL allows 32 columns and LIMIT up to 10000".into());
    }
    let mut needed = vec![false; cols.len()];
    needed[0] = true;
    if let Some(i) = grouped {
        needed[i] = true;
    }
    let mut output = vec![];
    let mut labels = vec![];
    for item in &mut items {
        if labels.contains(&item.label) {
            return Err("400 use unique column aliases".into());
        }
        labels.push(std::mem::take(&mut item.label));
        bind(&mut item.expr, false, &mut |leaf, math| {
            let out = match leaf {
                Expr::Bucket(..) => Output::Bucket,
                Expr::Percentile(name, fraction) => {
                    let i = s.index(&name)?;
                    if s.kind(i) != "integer" {
                        return Err("400 run percentiles require an integer column".into());
                    }
                    needed[i] = true;
                    let slot = hist_columns
                        .iter()
                        .position(|&n| n == i)
                        .unwrap_or_else(|| {
                            hist_columns.push(i);
                            hist_columns.len() - 1
                        });
                    Output::Percentile(slot, fraction)
                }
                Expr::Column(name) => {
                    let i = s.index(&name)?;
                    if aggregate && grouped != Some(i) {
                        return Err("400 expected grouped column".into());
                    }
                    if math && !expr::numeric(s.kind(i)) {
                        return Err("400 arithmetic requires numbers".into());
                    }
                    needed[i] = true;
                    Output::Key(i)
                }
                Expr::Measure(op, name)
                    if matches!(
                        op.as_str(),
                        "count" | "sum" | "avg" | "min" | "max" | "delta"
                    ) =>
                {
                    let index = if op == "count" && name == "*" {
                        None
                    } else {
                        let i = s.index(&name)?;
                        if op != "count" && !expr::numeric(s.kind(i)) {
                            return Err("400 expected numeric measure".into());
                        }
                        needed[i] = true;
                        Some(i)
                    };
                    match index {
                        Some(i) if op != "count" && s.kind(i) == "double precision" => {
                            Output::Float(op, i)
                        }
                        _ => Output::Measure(op, index),
                    }
                }
                Expr::Measure(op, _) => return Err(format!("400 unsupported run function {op}")),
                _ => return Err("400 unsupported run expression".into()),
            };
            if !aggregate && let Output::Key(i) = out {
                return Ok(i);
            }
            if let Some(i) = output.iter().position(|o| o == &out) {
                return Ok(i);
            }
            if output.len() >= 64 {
                return Err("400 too many run measures".into());
            }
            output.push(out);
            Ok(output.len() - 1)
        })?;
    }
    // Complete raw previews already have the final column order. Keep the
    // retained row rather than cloning every value into a second allocation.
    let identity = (aggregate || items.len() == cols.len())
        && items
            .iter()
            .enumerate()
            .all(|(i, item)| matches!(item.expr,Expr::Slot(j) if j==i));
    let order = c
        .order
        .as_ref()
        .map(|key| {
            let selected = labels.iter().position(|l| l == key);
            if aggregate {
                return selected
                    .ok_or_else(|| "400 order by a selected column or alias".to_string());
            }
            let i = match selected.map(|i| &items[i].expr) {
                Some(Expr::Slot(i)) => *i,
                Some(_) => return Err("400 order raw rows by a column".into()),
                None => s.index(key)?,
            };
            needed[i] = true;
            Ok(i)
        })
        .transpose()?;
    let mut pushed = json!({});
    let mut residual = vec![];
    for f in predicates {
        if s.table() == "requests_raw"
            && let Filter::Test(i, "eq" | "in", v) = &f
            && s.kind(*i) == "text"
            && pushed.get(&cols[*i].name).is_none()
        {
            pushed[&cols[*i].name] = v.clone();
        } else {
            dependencies(&f, &mut needed);
            residual.push(f);
        }
    }
    let columns: Vec<_> = cols
        .iter()
        .zip(needed)
        .filter(|(_, yes)| *yes)
        .map(|(c, _)| &c.name)
        .collect();
    let start = (bounds["start"].as_i64().unwrap() - EPOCH).max(0);
    let end = (bounds["end"].as_i64().unwrap() - EPOCH).max(0);
    // Only the sampler and transaction survive in the one-second grouping.
    // In particular, success and response code cannot be applied after merging.
    let dimension = |name: &str| matches!(name, "sampler_name" | "transaction_name");
    let response_stats = aggregate
        && s.table() == "requests_raw"
        && residual.is_empty()
        && output.iter().all(|o| match o {
            Output::Measure(_, Some(i)) => cols[*i].name == "response_time",
            Output::Percentile(slot, _) => cols[hist_columns[*slot]].name == "response_time",
            _ => true,
        });
    const SECOND: i64 = 1_000_000;
    let aligned = start % SECOND == 0
        && (end == i64::MAX - EPOCH || end % SECOND == 0)
        && bucket.is_none_or(|(w, o)| w % SECOND == 0 && o % SECOND == 0);
    let mut q =
        json!({"table":s.table(),"start_us":start,"end_us":end,"columns":columns,"filters":pushed});
    if response_stats
        && aligned
        && hist_columns.is_empty()
        && grouped.is_none_or(|i| dimension(&cols[i].name))
        && pushed.as_object().unwrap().keys().all(|k| dimension(k))
    {
        q["allow_partials"] = json!(true);
        q["dimension"] = json!(grouped.map(|i| &cols[i].name));
    } else if response_stats && grouped.is_none() && pushed.as_object().unwrap().is_empty() {
        q["response_only"] = json!(true);
    }
    if explain {
        return Ok(
            json!({"operation":"run_scan","request":q,"aggregate":aggregate,"group_by":c.groups,"bucket_us":bucket.map(|b| b.0),"histograms":hist_columns.len(),
            "residual_conditions":residual.len(),"limit":limit,"order_by":c.order,"descending":c.desc}),
        );
    }

    let mut raw = relation::RawRows::bounded(limit, order, c.desc);
    let mut groups = std::collections::HashMap::<(i64, Value), usize>::new();
    // An unbucketed sampler/transaction can probe the map with a
    // borrowed str. Only a new group has to own its label.
    let mut labels_by_name = std::collections::HashMap::<String, usize>::new();
    let mut states = Vec::new();
    // Adjacent observations usually share a bucket. Keep a slot, not a
    // reference, so late blocks can revisit any earlier group.
    let mut last_bucket = None;
    let floats = if output.iter().any(|o| matches!(o, Output::Float(..))) {
        output.len()
    } else {
        0
    };
    let empty = || Group {
        floats: (0..floats).map(|_| Summary::default()).collect(),
        requests: 0,
        stats: (0..output.len()).map(|_| Summary::default()).collect(),
        histograms: vec![Hist::default(); hist_columns.len()],
    };
    if aggregate && grouped.is_none() && bucket.is_none() {
        groups.insert((0, Value::Null), 0);
        states.push(empty());
        last_bucket = Some((0, 0));
    }
    let mut bytes = 0;
    let mut matched = 0usize;
    let mut scanned = 0usize;
    let mut partials = false;
    if start < end {
        scan(&q, &mut |mut input| {
            scanned += 1;
            if scanned % 4096 == 0 {
                memory::admit("/query")?;
            }
            let (t, key) = match input {
                RunInput::Row(ref mut row) => {
                    let t = row[0].as_i64().ok_or("409 invalid run time")? + EPOCH;
                    row[0] = Value::from(t);
                    if !residual.iter().all(|f| f.matches(row)) {
                        return Ok(true);
                    }
                    matched += 1;
                    if !aggregate {
                        if matched > limit && c.limit.is_none() {
                            return Err("413 add LIMIT up to 10000".into());
                        }
                        raw.accept(Cow::Borrowed(row), t, &[])?;
                        return Ok(order.is_some() || matched < limit || c.limit.is_none());
                    }
                    (t, grouped.map(|i| &row[i]))
                }
                RunInput::Response(time, _) => {
                    matched += 1;
                    (time + EPOCH, None)
                }
                RunInput::Partial {
                    time, rows, key, ..
                } => {
                    partials = true;
                    matched += rows as usize;
                    (time + EPOCH, Some(key))
                }
            };
            let slot = if let Some((tick, slot)) = last_bucket
                && bucket.is_none_or(|(width, _)| t >= tick && t.saturating_sub(tick) < width)
            {
                slot
            } else {
                let tick = if let Some((width, origin)) = bucket {
                    let delta = i128::from(t) - i128::from(origin);
                    i64::try_from(i128::from(t) - delta.rem_euclid(i128::from(width)))
                        .map_err(|_| "400 bucket overflow")?
                } else {
                    0
                };
                let mut allocate = |payload: usize| -> Result<usize> {
                    bytes += size_of::<u64>()
                        + payload
                        + output.len() * size_of::<Summary<i128>>()
                        + floats * size_of::<Summary<f64>>()
                        + hist_columns.len() * size_of::<Hist>();
                    if states.len() >= 10_000 || bytes > 8 << 20 {
                        return Err("413 narrow run grouping".into());
                    }
                    states.push(empty());
                    Ok(states.len() - 1)
                };
                let slot = if bucket.is_none()
                    && grouped.is_some()
                    && let Some(label) = key.and_then(Value::as_str)
                {
                    if let Some(&slot) = labels_by_name.get(label) {
                        slot
                    } else {
                        let slot = allocate(label.len())?;
                        labels_by_name.insert(label.to_owned(), slot);
                        slot
                    }
                } else {
                    let key = (tick, key.cloned().unwrap_or(Value::Null));
                    match groups.entry(key) {
                        std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                        std::collections::hash_map::Entry::Vacant(e) => {
                            let slot = allocate(relation::payload(&e.key().1))?;
                            *e.insert(slot)
                        }
                    }
                };
                if grouped.is_none() {
                    last_bucket = Some((tick, slot));
                }
                slot
            };
            let group = &mut states[slot];
            let mut record = |h: &mut Hist, n: i64| -> Result<()> {
                let before = h.retained_bytes();
                h.add(n as i32, 1);
                bytes = bytes - before + h.retained_bytes();
                if bytes > 8 << 20 {
                    return Err("413 narrow run percentile range".into());
                }
                Ok(())
            };
            match input {
                RunInput::Partial {
                    rows,
                    n,
                    sum,
                    min,
                    max,
                    ..
                } => {
                    group.requests += rows;
                    if n > 0 {
                        let stat = &mut group.stats[0];
                        let lo = i128::from(min.ok_or("409 missing response minimum")?);
                        let hi = i128::from(max.ok_or("409 missing response maximum")?);
                        if stat.count == 0 || lo < stat.min {
                            stat.min = lo;
                        }
                        if stat.count == 0 || hi > stat.max {
                            stat.max = hi;
                        }
                        stat.count += n;
                        stat.sum += i128::from(sum);
                    }
                }
                RunInput::Response(_, value) => {
                    group.requests += 1;
                    if let Some(n) = value {
                        group.stats[0].push(i128::from(n));
                        if let Some(h) = group.histograms.first_mut() {
                            record(h, n)?;
                        }
                    }
                }
                RunInput::Row(row) => {
                    for (&i, h) in hist_columns.iter().zip(&mut group.histograms) {
                        if let Some(n) = row[i].as_i64() {
                            record(h, n)?;
                        }
                    }
                    for (out, stat) in output.iter().zip(&mut group.floats) {
                        if let Output::Float(_, i) = out
                            && let Some(n) = row[*i].as_f64()
                        {
                            stat.push(n);
                        }
                    }
                    for (out, stat) in output.iter().zip(&mut group.stats) {
                        if let Output::Measure(op, index) = out {
                            if op == "count" {
                                stat.count += u64::from(index.is_none_or(|i| !row[i].is_null()));
                            } else if let Some(n) = row[index.unwrap()].as_i64() {
                                stat.push(i128::from(n));
                            }
                        }
                    }
                }
            }
            Ok(true)
        })?;
    }
    let mut rows = if aggregate {
        groups
            .into_iter()
            .chain(
                labels_by_name
                    .into_iter()
                    .map(|(name, slot)| ((0, Value::String(name)), slot)),
            )
            .map(|((tick, key), slot)| {
                let group = &states[slot];
                let values = output
                    .iter()
                    .zip(&group.stats)
                    .enumerate()
                    .map(|(slot, (out, stat))| {
                        let stat = if group.requests > 0 {
                            &group.stats[0]
                        } else {
                            stat
                        };
                        match out {
                            Output::Measure(_, None) if group.requests > 0 => json!(group.requests),
                            Output::Float(op, _) => {
                                let stat = &group.floats[slot];
                                match op.as_str() {
                                    _ if stat.count == 0 => Value::Null,
                                    "sum" => json!(stat.sum),
                                    "avg" => json!(average(stat.sum, stat.count)),
                                    "min" => json!(stat.min),
                                    "max" => json!(stat.max),
                                    "delta" => json!(stat.max - stat.min),
                                    _ => unreachable!(),
                                }
                            }
                            Output::Key(_) => key.clone(),
                            Output::Bucket => json!(tick),
                            Output::Percentile(i, fraction) => {
                                let h = &group.histograms[*i];
                                let n = h.total();
                                if n == 0 {
                                    Value::Null
                                } else {
                                    json!(stats::sorted_quantiles(h, n, [*fraction])[0])
                                }
                            }
                            Output::Measure(op, _) => match op.as_str() {
                                "count" => json!(stat.count),
                                _ if stat.count == 0 => Value::Null,
                                "avg" => json!(average(stat.sum as f64, stat.count)),
                                "sum" => json!(stat.sum),
                                "delta" => json!(stat.max - stat.min),
                                "max" => json!(stat.max),
                                _ => json!(stat.min),
                            },
                        }
                    })
                    .collect::<Row>();
                if identity {
                    Ok(values)
                } else {
                    items
                        .iter()
                        .map(|item| item.expr.evaluate(&values))
                        .collect()
                }
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        raw.into_rows()
    };
    if let Some(i) = order {
        rows.sort_by(|a, b| {
            if a[i].is_null() || b[i].is_null() {
                return a[i].is_null().cmp(&b[i].is_null());
            }
            let cmp = filters::compare(&a[i], &b[i]).unwrap();
            if c.desc { cmp.reverse() } else { cmp }
        });
    }
    rows.truncate(limit);
    if !aggregate && !identity {
        for row in &mut rows {
            *row = items
                .iter()
                .map(|item| item.expr.evaluate(row))
                .collect::<Result<Row>>()?;
        }
    }
    let mut result = query_result(json!(labels), rows, false);
    result["plan"] = json!({"scanned_rows":scanned,"matched_rows":matched});
    if partials {
        result["plan"]["source"] = json!("aggregate_state");
    }
    Ok(result)
}
