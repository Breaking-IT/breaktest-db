use super::{relation::Relation, *};

pub(super) struct Item {
    pub expr: Expr,
    pub label: String,
}
pub(super) enum Expr {
    Star,
    Column(String),
    Bucket(String, bool, Option<String>),
    Measure(String, String),
    ScaledSum(String, f64),
    Percentile(String, f64),
    Selector(String, String, usize),
    Forecast(String, usize, usize),
    Number(f64),
    Call(math::Function, Box<Expr>, Option<Box<Expr>>),
    Math(char, Box<Expr>, Box<Expr>),
    Window(String, String, Option<String>, usize, Option<String>),
    Slot(usize),
}
impl Expr {
    pub fn aggregate(&self) -> bool {
        match self {
            Self::Measure(..) | Self::ScaledSum(..) | Self::Percentile(..) => true,
            Self::Call(_, a, b) => a.aggregate() || b.as_deref().is_some_and(Self::aggregate),
            Self::Math(_, a, b) => a.aggregate() || b.aggregate(),
            _ => false,
        }
    }
    fn label(&self) -> String {
        match self {
            Self::Star => "*".into(),
            Self::Column(c) => c.rsplit('.').next().unwrap().into(),
            Self::Bucket(..) => "time".into(),
            Self::ScaledSum(c, _) => format!("sum_{}", c.rsplit('.').next().unwrap()),
            Self::Measure(op, c) => format!(
                "{op}_{}",
                if c == "*" {
                    "all"
                } else {
                    c.rsplit('.').next().unwrap()
                }
            ),
            Self::Percentile(c, p) => {
                format!("p{}_{}", (p * 100.).to_string().replace('.', "_"), c)
            }
            Self::Call(f, ..) => f.name().to_owned(),
            Self::Selector(op, ..) | Self::Window(op, ..) => op.to_owned(),
            Self::Forecast(..) => "holt_winters".into(),
            _ => "expr".into(),
        }
    }
    pub fn evaluate(&self, row: &Row) -> Result<Value> {
        match self {
            Self::Slot(i) => Ok(row[*i].clone()),
            Self::Number(n) => Ok(json!(n)),
            Self::Call(f, a, b) => f.apply(
                a.evaluate(row)?,
                b.as_ref().map(|arg| arg.evaluate(row)).transpose()?,
            ),
            Self::Math(op, a, b) => {
                let (x, y) = (a.evaluate(row)?, b.evaluate(row)?);
                if x.is_null() || y.is_null() {
                    return Ok(Value::Null);
                }
                let (x, y) = (
                    x.as_f64().ok_or("400 expected number")?,
                    y.as_f64().ok_or("400 expected number")?,
                );
                let result = match op {
                    '+' => x + y,
                    '-' => x - y,
                    '*' => x * y,
                    '/' if y == 0. => return Err("400 division by zero".into()),
                    '/' => x / y,
                    _ => unreachable!(),
                };
                if !result.is_finite() {
                    return Err("400 arithmetic overflow".into());
                }
                Ok(json!(result))
            }
            _ => unreachable!(),
        }
    }
}

impl Parser {
    pub(super) fn item(&mut self) -> Result<Item> {
        let expr = if self.eat("*") {
            Expr::Star
        } else {
            self.expression(0, 0, &mut 0)?
        };
        let label = if self.eat("as") {
            self.name()?
        } else {
            expr.label()
        };
        Ok(Item { expr, label })
    }
    fn expression(&mut self, min: u8, depth: u8, nodes: &mut usize) -> Result<Expr> {
        *nodes += 1;
        if depth > 12 || *nodes > 32 {
            return Err("400 expression too complex".into());
        }
        let mut expr = if self.eat("(") {
            let inner = self.expression(0, depth + 1, nodes)?;
            self.expect(")")?;
            inner
        } else if matches!(self.0.peek(), Some(Token::Number(..) | Token::Minus)) {
            Expr::Number(self.literal()?.as_f64().ok_or("400 expected number")?)
        } else {
            let field = self.reference()?;
            if self.eat("(") {
                if let Some(f) = math::Function::parse(&field) {
                    let x = self.expression(0, depth + 1, nodes)?;
                    let y = if self.eat(",") {
                        Some(Box::new(self.expression(0, depth + 1, nodes)?))
                    } else {
                        None
                    };
                    f.check(y.is_some())?;
                    self.expect(")")?;
                    Expr::Call(f, Box::new(x), y)
                } else {
                    self.function(field)?
                }
            } else {
                Expr::Column(field)
            }
        };
        loop {
            let (op, prec) = match self.0.peek() {
                Some(Token::Plus) => ('+', 1),
                Some(Token::Minus) => ('-', 1),
                Some(Token::Mul) => ('*', 2),
                Some(Token::Div) => ('/', 2),
                _ => break,
            };
            if prec < min {
                break;
            }
            self.0.next();
            let right = self.expression(prec + 1, depth + 1, nodes)?;
            expr = Expr::Math(op, Box::new(expr), Box::new(right));
        }
        Ok(expr)
    }
    pub(super) fn function(&mut self, op: String) -> Result<Expr> {
        if matches!(op.as_str(), "time_bucket" | "time_bucket_gapfill") {
            self.eat("interval");
            let width = self.string()?;
            self.expect(",")?;
            self.expect("time")?;
            let offset = if self.eat(",") {
                Some(self.string()?)
            } else {
                None
            };
            self.expect(")")?;
            return Ok(Expr::Bucket(width, op == "time_bucket_gapfill", offset));
        }
        let op = match op.as_str() {
            "mean" => "avg".to_string(),
            "spread" => "delta".to_string(),
            _ => op,
        };
        let fraction = |p: &mut Parser| {
            p.literal()?
                .as_f64()
                .filter(|v| (0.0..=1.0).contains(v))
                .ok_or_else(|| String::from("400 percentile fraction must be 0..1"))
        };
        if op == "percentile_cont" {
            let p = fraction(self)?;
            self.expect(")")?;
            self.expect("within")?;
            self.expect("group")?;
            self.expect("(")?;
            self.expect("order")?;
            self.expect("by")?;
            let col = self.reference()?;
            self.eat("asc");
            self.expect(")")?;
            return Ok(Expr::Percentile(col, p));
        }
        if op == "count" && self.eat("distinct") {
            let nested = self.eat("(");
            let col = self.reference()?;
            if nested {
                self.expect(")")?;
            }
            self.expect(")")?;
            return Ok(Expr::Measure("count_distinct".into(), col));
        }
        if op == "histogram" {
            return Err(
                "400 HISTOGRAM is not an InfluxQL function. Use GROUP BY for counts.".into(),
            );
        }
        let col = if op == "row_number" {
            String::new()
        } else if self.eat("*") {
            "*".into()
        } else {
            self.reference()?
        };
        if op == "sum" && self.eat("*") {
            let factor = self
                .literal()?
                .as_f64()
                .ok_or("400 SUM multiplier must be numeric")?;
            self.expect(")")?;
            return Ok(Expr::ScaledSum(col, factor));
        }
        if op == "percentile" || op == "quantile" {
            self.expect(",")?;
            let p = fraction(self)?;
            self.expect(")")?;
            return Ok(Expr::Percentile(col, p));
        }
        if matches!(op.as_str(), "top" | "bottom" | "sample" | "holt_winters") {
            self.expect(",")?;
            let n = self.frame_size()?;
            if !(1..=10000).contains(&n) {
                return Err("400 expected size 1..10000".into());
            }
            if op == "holt_winters" {
                self.expect(",")?;
                let period = self.frame_size()?;
                self.expect(")")?;
                return Ok(Expr::Forecast(col, n, period));
            }
            self.expect(")")?;
            return Ok(Expr::Selector(op, col, n));
        }
        if op == "integral" && self.eat(",") {
            let unit = self.string()?;
            self.expect(")")?;
            let ns = select::duration(&unit, 1_000_000_000)?;
            return Ok(Expr::Math(
                '*',
                Box::new(Expr::Measure(op, col)),
                Box::new(Expr::Number(1e9 / ns as f64)),
            ));
        }
        let technical = indicator::Indicator::parse(&op).is_some();
        let transform = transform::Kind::parse(&op);
        let unit = if transform.is_some_and(|kind| kind.time_unit()) && self.eat(",") {
            Some(self.string()?)
        } else {
            None
        };
        let offset = if technical || transform.is_some_and(|kind| kind.period()) {
            self.expect(",")?;
            self.frame_size()?
        } else if matches!(op.as_str(), "lag" | "lead") && self.eat(",") {
            self.frame_size()?
        } else {
            1
        };
        self.expect(")")?;
        if matches!(op.as_str(), "p50" | "p90" | "p95" | "p99") {
            return Ok(Expr::Percentile(
                col,
                op[1..].parse::<f64>().unwrap() / 100.,
            ));
        }
        if !self.eat("over") {
            if technical || transform.is_some() {
                return Ok(Expr::Window(op, col, None, offset, unit));
            }
            return Ok(Expr::Measure(op, col));
        }
        let rolling = matches!(op.as_str(), "avg" | "sum");
        if !technical
            && transform.is_none()
            && !rolling
            && !matches!(op.as_str(), "lag" | "lead" | "row_number")
        {
            return Err("400 unsupported window function".into());
        }
        self.expect("(")?;
        let partition = if self.eat("partition") {
            self.expect("by")?;
            Some(self.reference()?)
        } else {
            None
        };
        self.expect("order")?;
        self.expect("by")?;
        self.expect("time")?;
        self.eat("asc");
        let size = if rolling {
            self.expect("rows")?;
            let between = self.eat("between");
            let n = self.frame_size()?;
            self.expect("preceding")?;
            if between {
                self.expect("and")?;
                self.expect("current")?;
                self.expect("row")?;
            }
            n
        } else {
            offset
        };
        self.expect(")")?;
        Ok(Expr::Window(op, col, partition, size, unit))
    }
    fn frame_size(&mut self) -> Result<usize> {
        self.literal()?
            .as_u64()
            .filter(|n| *n <= 100_000)
            .map(|n| n as usize)
            .ok_or_else(|| "400 expected window offset 0..100000".into())
    }
}

pub(super) fn numeric(kind: &str) -> bool {
    matches!(
        kind,
        "smallint"
            | "integer"
            | "bigint"
            | "uint32"
            | "uint64"
            | "real"
            | "double precision"
            | "timestamp with time zone"
    )
}
#[derive(Default)]
pub(super) struct Projection {
    pub dims: Vec<String>,
    pub measures: Vec<Value>,
    pub scales: Vec<(usize, f64)>,
    pub percentiles: Vec<(usize, f64)>,
    pub windows: Vec<Window>,
    pub aggregate: bool,
    pub width: usize,
}
impl Projection {
    // Resolve identifiers and repeated measures once. Execution only indexes
    // cells, even for expressions such as 100 * SUM(errors) / SUM(total).
    pub fn bind(&mut self, e: &mut Expr, r: &Relation<'_>, math: bool) -> Result<()> {
        let index = match e {
            Expr::Column(c) => {
                let i = r.index(c)?;
                if math && !numeric(r.kind(i)) {
                    return Err("400 arithmetic requires numbers".into());
                }
                if self.aggregate {
                    1 + self
                        .dims
                        .iter()
                        .position(|n| *n == r.plan.columns[i].0)
                        .ok_or("400 group by projected dimensions")?
                } else {
                    i
                }
            }
            Expr::Bucket(..) if !math => 0,
            Expr::ScaledSum(col, factor) => {
                let i = r.index(col)?;
                if i == 0 || !numeric(r.kind(i)) {
                    return Err("400 SUM needs a numeric field".into());
                }
                let spec = json!(["sum", r.plan.columns[i].0]);
                if self.measures.contains(&spec) {
                    return Err("400 only one scaled SUM per column".into());
                }
                self.measures.push(spec);
                self.scales.push((i, *factor));
                self.dims.len() + self.measures.len()
            }
            Expr::Measure(op, col) => {
                if op == "count_distinct" {
                    return Err("400 use COUNT(DISTINCT column) as the sole expression".into());
                }
                if col != "*" {
                    let i = r.index(col)?;
                    if op == "sum" && self.scales.iter().any(|&(c, _)| c == i) {
                        return Err("400 cannot mix scaled and plain SUM on one column".into());
                    }
                    if i == 0 && matches!(op.as_str(), "min" | "max") {
                        *op = if op == "min" { "first" } else { "last" }.into();
                    }
                    if math
                        && !matches!(op.as_str(), "count" | "first_time" | "last_time")
                        && !numeric(r.kind(i))
                    {
                        return Err("400 arithmetic requires numbers".into());
                    }
                    *col = r.plan.columns[i].0.clone();
                }
                let spec = json!([op, col]);
                let idx = self
                    .measures
                    .iter()
                    .position(|v| v == &spec)
                    .unwrap_or_else(|| {
                        self.measures.push(spec);
                        self.measures.len() - 1
                    });
                1 + self.dims.len() + idx
            }
            Expr::Percentile(col, p) => {
                let i = r.index(col)?;
                if !numeric(r.kind(i)) {
                    return Err("400 percentile requires numbers".into());
                }
                self.percentiles.push((i, *p));
                let spec = json!(["percentile", r.plan.columns[i].0, *p]);
                let idx = self
                    .measures
                    .iter()
                    .position(|v| v == &spec)
                    .unwrap_or_else(|| {
                        self.measures.push(spec);
                        self.measures.len() - 1
                    });
                1 + self.dims.len() + idx
            }
            Expr::Window(op, col, partition, offset, unit) => {
                if self.aggregate {
                    return Err("400 windows require raw samples".into());
                }
                let i = if op == "row_number" { 0 } else { r.index(col)? };
                let key = partition.as_deref().map(|name| r.index(name)).transpose()?;
                self.windows.push(Window::new(
                    op,
                    i,
                    key,
                    *offset,
                    unit.as_deref(),
                    r.plan.time.0,
                    math,
                    r.kind(i),
                )?);
                self.width + self.windows.len() - 1
            }
            Expr::Number(_) => return Ok(()),
            Expr::Call(_, a, b) => {
                self.bind(a, r, true)?;
                if let Some(y) = b {
                    self.bind(y, r, true)?;
                }
                return Ok(());
            }
            Expr::Math(_, a, b) => {
                self.bind(a, r, true)?;
                return self.bind(b, r, true);
            }
            _ => return Err("400 unexpected expression".into()),
        };
        *e = Expr::Slot(index);
        Ok(())
    }
}
pub(super) struct Window {
    op: String,
    col: usize,
    key: Option<usize>,
    offset: usize,
    transform: Option<transform::Transform>,
    indicator: Option<indicator::Indicator>,
}
impl Window {
    pub fn new(
        op: &str,
        col: usize,
        key: Option<usize>,
        offset: usize,
        unit: Option<&str>,
        ticks: i64,
        math: bool,
        kind: &str,
    ) -> Result<Self> {
        let transform = transform::Kind::parse(op)
            .map(|k| transform::Transform::bind(k, ticks, unit, k.period().then_some(offset)))
            .transpose()?;
        let indicator = indicator::Indicator::parse(op);
        if indicator.is_some() && offset == 0 {
            return Err("400 expected positive indicator period".into());
        }
        if (math || indicator.is_some() || transform.is_some() || op == "sum" || op == "avg")
            && !numeric(kind)
        {
            return Err("400 numeric window required".into());
        }
        Ok(Self {
            op: op.into(),
            col,
            key,
            offset,
            transform,
            indicator,
        })
    }
    pub fn remap(&mut self, remap: impl Fn(usize) -> usize) {
        self.col = remap(self.col);
        self.key = self.key.map(remap);
    }
    pub fn lag_history(&self) -> Option<usize> {
        (self.op == "lag" && self.key.is_none()).then_some(self.offset)
    }
    pub fn looks_ahead(&self) -> bool {
        self.op == "lead"
    }
    pub fn apply(
        &self,
        rows: &mut [Value],
        r: &impl filters::PredicateSchema,
        projection: &[usize],
        retained: &mut usize,
    ) -> Result<()> {
        let mut partitions = BTreeMap::new();
        let mut bytes = 0;
        for (i, row) in rows.iter().enumerate() {
            let key = if let Some(k) = self.key {
                segments::cell(&row[k], r.kind(projection.get(k).copied().unwrap_or(k)))?
            } else {
                None
            };
            bytes += key.as_ref().map_or(0, Vec::len);
            if bytes > 32 << 20 {
                return Err("400 narrow window partition".into());
            }
            partitions.entry(key).or_insert_with(Vec::new).push(i);
        }
        for ids in partitions.values() {
            let mut state = transform::State::default();
            let mut technical = indicator::State::default();
            let (mut sum, mut count) = (0., 0usize);
            for (j, &i) in ids.iter().enumerate() {
                let v = if let Some(kind) = self.indicator {
                    technical.step(kind, self.offset, &rows[i][self.col])?
                } else if let Some(spec) = self.transform {
                    state.step(spec, rows[i][0].as_i64().unwrap(), &rows[i][self.col])?
                } else {
                    match self.op.as_str() {
                        "row_number" => json!(j + 1),
                        "lag" | "lead" => {
                            let pos = if self.op == "lag" {
                                j.checked_sub(self.offset)
                            } else {
                                Some(j + self.offset)
                            };
                            pos.and_then(|n| ids.get(n))
                                .map_or(Value::Null, |&k| rows[k][self.col].clone())
                        }
                        _ => {
                            if j > self.offset
                                && let Some(v) = rows[ids[j - self.offset - 1]][self.col].as_f64()
                            {
                                sum -= v;
                                count -= 1;
                            }
                            if let Some(v) = rows[i][self.col].as_f64() {
                                sum += v;
                                count += 1;
                            }
                            if !sum.is_finite() {
                                return Err("400 window overflow".into());
                            }
                            if count == 0 {
                                sum = 0.;
                                Value::Null
                            } else if self.op == "avg" {
                                json!(sum / count as f64)
                            } else {
                                json!(sum)
                            }
                        }
                    }
                };
                *retained += relation::payload(&v);
                if *retained > 32 << 20 {
                    return Err("400 narrow window payload".into());
                }
                rows[i].as_array_mut().unwrap().push(v)
            }
        }
        Ok(())
    }
}
