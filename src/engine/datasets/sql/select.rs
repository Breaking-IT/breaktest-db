use super::{
    expr::{Expr, Item, Projection},
    relation::Relation,
    *,
};

#[cfg(feature = "run-sql")]
mod run;
mod series;
#[cfg(feature = "run-sql")]
pub(crate) use run::{RunInput, run_sql};

pub(super) fn duration(s: &str, ticks: i64) -> Result<i64> {
    let n = s.bytes().take_while(u8::is_ascii_digit).count();
    duration_parts(&s[..n], s[n..].trim(), ticks)
}

fn duration_parts(amount: &str, unit: &str, ticks: i64) -> Result<i64> {
    let value = amount
        .parse::<i64>()
        .map_err(|_| "400 expected positive interval")?;
    let nanos: i128 = match unit.to_ascii_lowercase().as_str() {
        "ns" => 1,
        "us" => 1000,
        "ms" => 1_000_000,
        "s" | "second" | "seconds" => 1_000_000_000,
        "m" | "minute" | "minutes" => 60_000_000_000,
        "h" | "hour" | "hours" => 3_600_000_000_000,
        "d" | "day" | "days" => 86_400_000_000_000,
        "w" | "week" | "weeks" => 604_800_000_000_000,
        _ => return Err("400 expected ns, us, ms, s, m, h or d".into()),
    };
    let unit = 1_000_000_000 / i128::from(ticks);
    let total = i128::from(value) * nanos;
    if total == 0 || total % unit != 0 {
        return Err("400 interval not representable in table ticks".into());
    }
    i64::try_from(total / unit).map_err(|_| "400 interval overflow".into())
}

pub(super) fn now(ticks: i64) -> Result<i64> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(storage)?;
    i64::try_from(elapsed.as_nanos() / (1_000_000_000 / ticks as u128))
        .map_err(|_| "400 timestamp overflow".into())
}

impl Parser {
    pub(super) fn string(&mut self) -> Result<String> {
        match self.0.next() {
            Some(Token::SingleQuotedString(s)) => Ok(s),
            _ => Err("400 expected quoted string".into()),
        }
    }

    fn lookback(&mut self, ticks: i64) -> Result<i64> {
        if self.eat("interval") {
            return duration(&self.string()?, ticks);
        }
        match (self.0.next(), self.0.next()) {
            (Some(Token::Number(amount, false)), Some(Token::Word(unit)))
                if unit.quote_style.is_none() =>
            {
                duration_parts(&amount, &unit.value, ticks)
            }
            _ => Err("400 expected a duration such as 5 days or INTERVAL '5 days'".into()),
        }
    }

    pub(super) fn instant(&mut self, ticks: i64, now: i64) -> Result<i64> {
        if self.eat("now") {
            self.expect("(")?;
            self.expect(")")?;
            if self.eat("-") {
                return Ok((now - self.lookback(ticks)?).max(0));
            }
            return Ok(now);
        }
        if matches!(self.0.peek(), Some(Token::SingleQuotedString(_))) {
            let mut value = self.string()?;
            // A calendar date denotes the start of that UTC day. Times of
            // day still require an explicit zone, independent of server TZ.
            if value.len() == 10 {
                value.push_str("T00:00:00Z");
            }
            let dt = chrono::DateTime::parse_from_rfc3339(&value).map_err(
                |_| "400 expected YYYY-MM-DD or an ISO timestamp with Z or a UTC offset",
            )?;
            let nanos = i128::from(dt.timestamp()) * 1_000_000_000
                + i128::from(dt.timestamp_subsec_nanos());
            let unit = 1_000_000_000 / i128::from(ticks);
            if nanos < 0 || nanos % unit != 0 {
                return Err("400 timestamp not representable".into());
            }
            return i64::try_from(nanos / unit).map_err(|_| "400 timestamp overflow".into());
        }
        self.literal()?
            .as_i64()
            .filter(|v| *v >= 0)
            .ok_or_else(|| "400 expected time in table ticks".into())
    }

    pub(super) fn select(
        &mut self,
        rel: Relation<'_>,
        mut items: Vec<Item>,
        distinct: bool,
        explain: bool,
        wire: Option<&mut Vec<u8>>,
    ) -> Result<Value> {
        let plan = rel.plan;
        let (mut q, filters) = self.conditions(&rel)?;
        let mut clauses = self.clauses(&items)?;
        if series::needed(&items, false) {
            if rel.join.is_some() {
                return Err("400 ordered series require one table".into());
            }
            let series = series::Plan::new(items, &rel, &clauses, distinct, 100_000)?;
            if explain {
                return Ok(
                    json!({"operation":"sql_series","request":q,"projection":series.columns}),
                );
            }
            let rank = series.rank();
            let mut raw = rel.raw(
                &q,
                &filters,
                rank.map(|(_, n, _)| n),
                rank.is_some_and(|(_, _, desc)| desc),
                false,
                false,
                rank.map(|(i, _, _)| i),
                &series.columns,
            )?;
            return series.finish(
                std::mem::take(raw["rows"].as_array_mut().unwrap()),
                &rel,
                &clauses,
            );
        }
        // DISTINCT shares the bounded native tuple map and its exact NULL
        // key. COUNT(DISTINCT x) excludes that key before computing the count.
        let count_distinct =
            matches!(&items[..], [Item {expr:Expr::Measure(op,_),..}] if op == "count_distinct");
        if distinct || count_distinct {
            if !clauses.groups.is_empty()
                || clauses.fill.is_some()
                || clauses.having.is_some()
                || rel.join.is_some()
                || count_distinct && (distinct || clauses.order.is_some())
            {
                return Err("400 DISTINCT needs a simple column projection".into());
            }
            if count_distinct && let Expr::Measure(_, col) = &items[0].expr {
                items[0].expr = Expr::Column(col.clone());
            }
            for item in &items {
                let Expr::Column(col) = &item.expr else {
                    return Err("400 SELECT DISTINCT expects grouping columns".into());
                };
                clauses.groups.push(col.clone());
            }
        }
        let Output {
            items,
            labels,
            proj,
            simple,
            bucket,
            gapfill,
            scalar,
            sort_by,
        } = Output::bind(items, &rel, &mut q, &clauses, distinct || count_distinct)?;
        let Clauses {
            having,
            fill,
            limit,
            offset,
            slimit,
            soffset,
            mut desc,
            ..
        } = clauses;
        let paging = slimit.is_some() || soffset != 0;
        if paging && proj.dims.is_empty() {
            return Err("400 series paging requires grouped dimensions".into());
        }
        if count_distinct && (paging || offset != 0) {
            return Err("400 paging on scalar distinct count".into());
        }
        let limit = limit.map(|n| n + offset);
        if limit.is_some_and(|n| n > 100_000) {
            return Err("400 LIMIT plus OFFSET exceeds 100000".into());
        }
        let aggregate = proj.aggregate;
        let rank = if !aggregate && let Some(i) = sort_by {
            let Expr::Slot(column) = items[i].expr else {
                return Err("400 raw ORDER BY needs a selected numeric column".into());
            };
            if limit.is_none()
                || !proj.windows.is_empty()
                || rel.join.is_some()
                || !expr::numeric(rel.kind(column))
            {
                return Err("400 raw ORDER BY needs a numeric column and LIMIT".into());
            }
            Some(column)
        } else {
            None
        };
        // The native reducer can qualify a single signed measure with a
        // dictionary mask. Keep joins, ordered measures and arbitrary
        // boolean expressions on the projected SQL reader.
        let range_scan = aggregate
            && proj.dims.is_empty()
            && q["aggregates"].as_array().is_some_and(|metrics| {
                metrics.iter().all(|m| {
                    !matches!(
                        m[0].as_str(),
                        Some("first" | "last" | "first_time" | "last_time")
                    )
                })
            })
            && (filters.len() == 1
                || tagged_range(plan, &filters, &q["aggregates"])
                || filters.first().is_some_and(|first| {
                    let Filter::Test(col, _, _) = first else {
                        return false;
                    };
                    filters.iter().all(|f| {
                        matches!(f,
                    Filter::Test(i, "lt" | "le" | "gt" | "ge", _) if i == col)
                    })
                }));
        let native_filters = filters
            .iter()
            .map(|f| f.native(plan, aggregate, range_scan))
            .collect::<Option<Vec<_>>>();
        let native = rel.join.is_none()
            && proj.windows.is_empty()
            && proj.scales.is_empty()
            && native_filters.is_some()
            && rank.is_none();
        if native && !filters.is_empty() {
            q["filters"] = Value::Array(native_filters.unwrap())
        }
        if native
            && aggregate
            && !gapfill
            && sort_by.is_none()
            && having.is_none()
            && proj.dims.is_empty()
            && filters.is_empty()
        {
            if desc {
                q["order"] = json!("desc");
                desc = false;
            }
            if let Some(n) = limit {
                q["limit"] = json!(n)
            }
        }
        let fill = if gapfill {
            Some(gaps::Gaps::new(&q, proj.dims.len(), fill)?)
        } else {
            None
        };
        if explain {
            if aggregate {
                analytics::validate_sql(plan, &q, &proj.dims)?;
            } else {
                raw_selection::Selection::new(plan, &q, false)?;
            }
            let operation = if !native {
                "sql_scan"
            } else if aggregate {
                "aggregate"
            } else {
                "query"
            };
            let mut answer = json!({
                "operation":operation,"request":q,"columns":labels,
                "reverse":desc,"limit":limit
            });
            if !native || !simple || gapfill || sort_by.is_some() {
                let quantiles = proj
                    .percentiles
                    .iter()
                    .map(|(i, p)| json!({"field":plan.columns[*i].0,"fraction":p}))
                    .collect::<Vec<_>>();
                answer["sql"] = json!({
                    "filter_terms":filters.len(),"percentiles":quantiles,
                    "windows":proj.windows.len(),"gapfill":gapfill,
                    "join":rel.join.as_ref().map(|j|&j.table),
                    "order_column":sort_by.map(|i|&labels[i]),"aggregate":aggregate
                });
            }
            if let Some((i, op, value)) = &having {
                answer["sql"]["having"] = json!([labels[*i], op, value]);
            }
            if !proj.scales.is_empty() {
                answer["sql"]["sum_multipliers"] = json!(proj.scales);
            }
            if count_distinct {
                answer["sql"]["count_distinct"] = json!(true);
            }
            return Ok(answer);
        }
        // Keep canonical HTTP reads on the streaming native serializer.
        if native
            && aggregate
            && !gapfill
            && !desc
            && sort_by.is_none()
            && having.is_none()
            && limit.is_none()
            && bucket.is_some()
            && !paging
            && offset == 0
            && canonical(&items, &labels, &proj, &q)
        {
            return rel.data.analytics(&q, wire);
        }
        // A time-first subset in storage order can be decoded directly into
        // the final layout. Exclude expressions, windows and ranked reads.
        let mut projection = Vec::new();
        if !aggregate
            && native
            && simple
            && limit.is_some()
            && plan.columns.len() <= 64
            && items.len() < plan.columns.len()
        {
            for item in &items {
                let Expr::Slot(i) = item.expr else { break };
                projection.push(i);
            }
            if projection.len() != items.len()
                || projection.first() != Some(&0)
                || !projection.windows(2).all(|pair| pair[0] < pair[1])
            {
                projection.clear();
            }
        }
        let mut result = if aggregate {
            if native {
                rel.data.analytics(&q, None)?
            } else {
                rel.data
                    .sql_scan(rel.table, &q, &proj.dims, &filters, &proj.scales)?
            }
        } else {
            // Retain only the best N observations when the executor can
            // discard rows without changing any later window calculation.
            let keep = if proj.windows.is_empty()
                || !desc && !proj.windows.iter().any(|w| w.looks_ahead())
            {
                limit
            } else if desc && rel.join.is_none() {
                // A descending LIMIT needs only the requested tail and the
                // largest preceding offset for unpartitioned LAG windows.
                let extra = proj
                    .windows
                    .iter()
                    .try_fold(0, |n, w| w.lag_history().map(|m| n.max(m)));
                limit
                    .zip(extra)
                    .map(|(n, m)| n + m)
                    .filter(|&n| n <= 100_000)
            } else {
                None
            };
            if native && keep.is_none() {
                rel.data.analytical_query(rel.table, &q)?
            } else {
                rel.raw(
                    &q,
                    &filters,
                    keep,
                    desc,
                    native,
                    proj.windows.is_empty(),
                    rank,
                    &projection,
                )?
            }
        };
        let rows = result["rows"].as_array_mut().ok_or("503 missing rows")?;
        if count_distinct {
            let count = rows.iter().filter(|row| !row[1].is_null()).count();
            return Ok(query_result(json!(labels), vec![vec![json!(count)]], false));
        }
        if scalar && rows.is_empty() {
            let mut row = vec![Value::Null];
            row.extend(q["aggregates"].as_array().unwrap().iter().map(|m| {
                if m[0] == "count" {
                    json!(0)
                } else {
                    Value::Null
                }
            }));
            rows.push(Value::Array(row))
        }
        if paging {
            let key = |row: &Value| {
                serde_json::to_vec(&row.as_array().unwrap()[1..1 + proj.dims.len()])
                    .map_err(storage)
            };
            let mut keys = BTreeSet::new();
            for row in rows.iter() {
                keys.insert(key(row)?);
            }
            let chosen: BTreeSet<_> = keys
                .into_iter()
                .skip(soffset)
                .take(slimit.unwrap_or(usize::MAX))
                .collect();
            rows.retain(|row| chosen.contains(&key(row).unwrap()));
        }
        if let Some(gaps) = fill {
            gaps.apply(rows)?
        }
        if rows.len() * proj.windows.len() > 500_000 {
            return Err("400 narrow window query".into());
        }
        let mut retained = 0;
        for window in &proj.windows {
            window.apply(rows, &rel, &[], &mut retained)?;
        }
        if let Some((i, op, rhs)) = &having {
            project(rows, &items, simple)?;
            let i = *i;
            if rows.iter().any(|r| !r[i].is_number() && !r[i].is_null()) {
                return Err("400 HAVING expects numeric results".into());
            }
            rows.retain(|row| Filter::test_value(&row[i], op, rhs));
        }
        if sort_by.is_none() {
            if desc {
                rows.reverse()
            }
            if let Some(n) = limit {
                rows.truncate(n)
            }
        }
        if having.is_none() && projection.is_empty() {
            project(rows, &items, simple)?;
        }
        if let Some(i) = sort_by {
            rows.sort_by(|a, b| {
                let (x, y) = (&a[i], &b[i]);
                if x.is_null() || y.is_null() {
                    return x.is_null().cmp(&y.is_null());
                }
                let order = filters::compare(x, y).unwrap_or(std::cmp::Ordering::Equal);
                if desc { order.reverse() } else { order }
            });
            if let Some(n) = limit {
                rows.truncate(n)
            }
        }
        if offset > 0 {
            rows.drain(..offset.min(rows.len()));
        }
        result["columns"] = json!(labels);
        Ok(result)
    }

    fn clauses(&mut self, items: &[Item]) -> Result<Clauses> {
        let mut groups = vec![];
        if self.eat("group") {
            self.expect("by")?;
            groups = self.list(|p| {
                if matches!(p.0.peek(), Some(Token::Number(..))) {
                    let pos = p
                        .literal()?
                        .as_u64()
                        .filter(|n| (1..=items.len() as u64).contains(n))
                        .ok_or("400 invalid GROUP BY position")?;
                    let item = &items[pos as usize - 1];
                    return match &item.expr {
                        Expr::Bucket(..) => Ok(item.label.clone()),
                        Expr::Column(c) => Ok(c.clone()),
                        _ => Err("400 cannot group by a measure".into()),
                    };
                }
                p.reference()
            })?;
        }
        let having = if self.eat("having") {
            let name = self.name()?;
            let index = if self.eat("(") {
                let Expr::Measure(op, col) = self.function(name)? else {
                    return Err("400 HAVING expects a selected aggregate".into());
                };
                items
                    .iter()
                    .position(|i| matches!(&i.expr, Expr::Measure(o,c) if o == &op && c == &col))
            } else {
                items
                    .iter()
                    .position(|i| i.label == name && i.expr.aggregate())
            }
            .ok_or("400 HAVING requires a selected aggregate or its alias")?;
            let op = self.comparison()?;
            let rhs = self.literal()?;
            if !rhs.is_number() {
                return Err("400 HAVING expects a numeric literal".into());
            }
            Some((index, op, rhs))
        } else {
            None
        };
        let fill = if self.eat("fill") {
            self.expect("(")?;
            let mode = if self.eat("previous") {
                gaps::Fill::Previous
            } else if self.eat("linear") {
                gaps::Fill::Linear
            } else {
                let v = self.literal()?;
                if !v.is_null() && !v.is_number() {
                    return Err("400 FILL expects NULL, PREVIOUS, LINEAR or a number".into());
                }
                gaps::Fill::Constant(v)
            };
            self.expect(")")?;
            Some(mode)
        } else {
            None
        };
        let mut desc = false;
        let order = if self.eat("order") {
            self.expect("by")?;
            let key = self.reference()?;
            desc = self.eat("desc");
            if !desc {
                self.eat("asc");
            }
            Some(key)
        } else {
            None
        };
        let limit = if self.eat("limit") {
            Some(
                self.literal()?
                    .as_u64()
                    .filter(|n| (1..=100_000).contains(n))
                    .ok_or("400 LIMIT must be 1..100000")? as usize,
            )
        } else {
            None
        };
        let offset = if self.eat("offset") {
            self.page_size(true)?
        } else {
            0
        };
        let slimit = if self.eat("slimit") {
            Some(self.page_size(false)?)
        } else {
            None
        };
        let soffset = if self.eat("soffset") {
            self.page_size(true)?
        } else {
            0
        };
        self.end()?;
        Ok(Clauses {
            offset,
            slimit,
            soffset,
            having,
            groups,
            fill,
            order,
            desc,
            limit,
        })
    }
}

fn tagged_range(plan: &Plan, filters: &[Filter], measures: &Value) -> bool {
    let mut measure = None;
    for filter in filters {
        let Filter::Test(col, op, _) = filter else {
            return false;
        };
        let Some((name, kind)) = plan.columns.get(*col) else {
            return false;
        };
        if kind == "text" {
            continue;
        }
        if !matches!(*op, "lt" | "le" | "gt" | "ge")
            || !matches!(kind.as_str(), "integer" | "bigint")
            || measure.is_some_and(|prev| prev != name)
        {
            return false;
        }
        measure = Some(name);
    }
    let Some(name) = measure else { return false };
    measures.as_array().is_some_and(|metrics| {
        metrics.iter().all(|m| {
            (m[0] == "count" && m[1] == "*")
                || (matches!(
                    m[0].as_str(),
                    Some("count" | "avg" | "sum" | "min" | "max" | "median" | "percentile")
                ) && m[1].as_str() == Some(name.as_str()))
        })
    })
}
impl Parser {
    fn page_size(&mut self, zero: bool) -> Result<usize> {
        self.literal()?
            .as_u64()
            .filter(|n| *n <= 100_000 && (zero || *n > 0))
            .map(|n| n as usize)
            .ok_or("400 invalid paging bound".into())
    }
}
struct Clauses {
    offset: usize,
    slimit: Option<usize>,
    soffset: usize,
    having: Option<(usize, &'static str, Value)>,
    groups: Vec<String>,
    fill: Option<gaps::Fill>,
    order: Option<String>,
    desc: bool,
    limit: Option<usize>,
}

// Storage always returns bucket, dimensions, then native measures. Bind
// output slots once, independent of the order and aliases in the statement.
struct Output {
    items: Vec<Item>,
    labels: Vec<String>,
    proj: Projection,
    simple: bool,
    bucket: Option<i64>,
    gapfill: bool,
    scalar: bool,
    sort_by: Option<usize>,
}
impl Output {
    fn bind(
        mut items: Vec<Item>,
        rel: &Relation<'_>,
        q: &mut Value,
        clauses: &Clauses,
        distinct: bool,
    ) -> Result<Self> {
        let plan = rel.plan;
        let mut groups = clauses.groups.clone();
        let fill = &clauses.fill;
        let order = clauses.order.as_deref();
        if items.len() > 128 {
            return Err("400 at most 128 output columns".into());
        }
        let aggregate = distinct || items.iter().any(|i| i.expr.aggregate());
        if aggregate && rel.join.is_some() {
            return Err("400 JOIN supports raw projections only".into());
        }
        let mut proj = Projection {
            aggregate,
            width: plan.columns.len() + rel.join.as_ref().map_or(0, |j| j.width()),
            ..Projection::default()
        };
        let mut bucket = None;
        let mut gapfill = fill.is_some();
        let mut time_label = "time".to_owned();
        if items.len() == 1 && matches!(items[0].expr, Expr::Star) {
            if rel.join.is_some() {
                return Err("400 list JOIN columns explicitly".into());
            }
            if items[0].label != "*" {
                return Err("400 cannot alias *".into());
            }
            items = plan
                .columns
                .iter()
                .map(|(n, _)| Item {
                    label: n.clone(),
                    expr: Expr::Column(n.clone()),
                })
                .collect()
        }
        let mut labels = Vec::with_capacity(items.len());
        let mut expected = vec![];
        for item in &items {
            if labels.contains(&item.label) {
                return Err("400 duplicate result name".into());
            }
            labels.push(item.label.clone());
            match &item.expr {
                Expr::Star => return Err("400 use SELECT * alone".into()),
                Expr::Column(c) => {
                    let i = rel.index(c)?;
                    if i == 0 {
                        time_label = item.label.clone();
                    }
                    if aggregate {
                        expected.push(c.clone());
                        proj.dims.push(plan.columns[i].0.clone());
                    }
                }
                Expr::Bucket(width, fill, offset) => {
                    if bucket.is_some() {
                        return Err("400 one time_bucket allowed".into());
                    }
                    gapfill |= *fill;
                    bucket = Some(duration(width, plan.time.0)?);
                    if let Some(offset) = offset {
                        let n = duration(offset.strip_prefix('-').unwrap_or(offset), plan.time.0)?;
                        q["origin"] = json!(if offset.starts_with('-') { -n } else { n });
                    }
                    time_label = item.label.clone();
                    expected.push(time_label.clone())
                }
                _ => {}
            }
        }
        if !aggregate && (!groups.is_empty() || bucket.is_some()) {
            return Err("400 grouping requires aggregates".into());
        }
        if gapfill && bucket.is_none() {
            return Err("400 FILL requires TIME_BUCKET".into());
        }
        let mut sort_by = None;
        if let Some(key) = order {
            let time = key == time_label || key == "time" || rel.index(key).is_ok_and(|i| i == 0);
            if !time || aggregate && bucket.is_none() {
                sort_by = Some(
                    labels
                        .iter()
                        .position(|n| n == key)
                        .ok_or("400 unknown ORDER BY result")?,
                );
            }
        }
        let scalar = aggregate && bucket.is_none() && proj.dims.is_empty();
        if aggregate {
            for group in &mut groups {
                if let Some(item) = items.iter().find(|i| i.label == *group)
                    && let Expr::Column(c) = &item.expr
                {
                    *group = c.clone();
                }
            }
            groups.sort();
            expected.sort();
            if groups != expected {
                return Err(
                    "400 GROUP BY must match selected dimensions and time bucket alias".into(),
                );
            }
            if let Some(width) = bucket {
                q["interval"] = json!(width);
            } else {
                let start = q["start"].as_i64().unwrap();
                q["origin"] = json!(start);
                q["interval"] = json!(q["end"].as_i64().unwrap() - start)
            }
            if !proj.dims.is_empty() {
                q["group_by"] = json!(proj.dims)
            }
        }
        for i in &mut items {
            proj.bind(&mut i.expr, rel, false)?;
        }
        if proj.windows.len() > 16 || proj.measures.len() > 64 {
            return Err("400 too many windows or measures".into());
        }
        if aggregate {
            // The native grouping compiler expects at least one measure.
            if proj.measures.is_empty() {
                proj.measures.push(json!(["count", "*"]))
            }
            q["aggregates"] = Value::Array(std::mem::take(&mut proj.measures));
        }
        let mut slots = BTreeSet::new();
        let mut simple = true;
        for item in &items {
            if let Expr::Slot(index) = item.expr {
                if !slots.insert(index) {
                    return Err("400 duplicate result expression".into());
                }
            } else {
                simple = false;
            }
        }

        Ok(Self {
            items,
            labels,
            proj,
            simple,
            bucket,
            gapfill,
            scalar,
            sort_by,
        })
    }
}

fn canonical(items: &[Item], labels: &[String], proj: &Projection, q: &Value) -> bool {
    items
        .iter()
        .enumerate()
        .all(|(i, item)| matches!(item.expr,Expr::Slot(j) if j==i))
        && labels[0] == "time"
        && labels[1..1 + proj.dims.len()] == proj.dims
        && q["aggregates"]
            .as_array()
            .unwrap()
            .iter()
            .zip(&labels[1 + proj.dims.len()..])
            .all(|(m, label)| {
                let c = m[1].as_str().unwrap();
                *label
                    == format!(
                        "{}_{}",
                        m[0].as_str().unwrap(),
                        if c == "*" { "all" } else { c }
                    )
            })
}

fn project(rows: &mut [Value], items: &[Item], simple: bool) -> Result<()> {
    if !simple && rows.len() * items.len() > 1_000_000 {
        return Err("400 narrow SQL projection".into());
    }
    let identity = simple
        && rows
            .first()
            .is_none_or(|r| r.as_array().unwrap().len() == items.len())
        && items
            .iter()
            .enumerate()
            .all(|(i, item)| matches!(item.expr,Expr::Slot(j) if j==i));
    if !identity {
        for row in rows.iter_mut() {
            let cells = row.as_array_mut().ok_or("503 invalid result")?;
            *cells = if simple {
                items
                    .iter()
                    .map(|item| {
                        if let Expr::Slot(i) = item.expr {
                            cells[i].take()
                        } else {
                            unreachable!()
                        }
                    })
                    .collect()
            } else {
                items
                    .iter()
                    .map(|item| item.expr.evaluate(cells))
                    .collect::<Result<_>>()?
            };
        }
    }
    Ok(())
}

// Only leaves reach the scanner. Repeated measures share a slot even across expressions.
fn bind(
    e: &mut Expr,
    math: bool,
    resolve: &mut impl FnMut(Expr, bool) -> Result<usize>,
) -> Result<()> {
    match e {
        Expr::Number(_) => (),
        Expr::Call(_, a, b) => {
            bind(a, true, resolve)?;
            if let Some(b) = b {
                bind(b, true, resolve)?;
            }
        }
        Expr::Math(_, a, b) => {
            bind(a, true, resolve)?;
            bind(b, true, resolve)?;
        }
        Expr::ScaledSum(name, n) => {
            let i = resolve(Expr::Measure("sum".into(), std::mem::take(name)), true)?;
            *e = Expr::Math('*', Box::new(Expr::Slot(i)), Box::new(Expr::Number(*n)));
        }
        Expr::Measure(op, col) if op == "median" => {
            *e = Expr::Slot(resolve(Expr::Percentile(std::mem::take(col), 0.5), true)?);
        }
        _ => *e = Expr::Slot(resolve(std::mem::replace(e, Expr::Star), math)?),
    }
    Ok(())
}
