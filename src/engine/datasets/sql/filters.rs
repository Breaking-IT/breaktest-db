//! Compile once per statement. Extract only conjunctive time ranges: a
//! disjunction must never remove a row before both sides have been tested.
use super::*;
use super::{relation::Relation, select::now};
use std::cmp::Ordering;

pub(in crate::engine::datasets) enum Filter {
    All(Vec<Filter>),
    Any(Vec<Filter>),
    Test(usize, &'static str, Value),
    Pattern(usize, &'static str, String, predicate::Test),
}

fn integer(v: &Value) -> Option<i128> {
    v.as_i64()
        .map(i128::from)
        .or_else(|| v.as_u64().map(i128::from))
}
pub(super) fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    if a.is_number() && b.is_number() {
        if let (Some(a), Some(b)) = (integer(a), integer(b)) {
            return Some(a.cmp(&b));
        }
        return a.as_f64()?.partial_cmp(&b.as_f64()?);
    }
    if a.is_boolean() {
        return Some(a.as_bool()?.cmp(&b.as_bool()?));
    }
    Some(a.as_str()?.cmp(b.as_str()?))
}
// Parse literals once per block and compare unboxed values. Integer
// predicates stay exact across the entire signed and unsigned 64-bit range.
fn numeric_mask<T: Copy + PartialOrd>(
    xs: &[T],
    op: &str,
    rhs: &Value,
    literal: impl Fn(&Value) -> T,
    valid: impl Fn(T) -> bool,
    interval: impl FnOnce(&[T]) -> Option<(T, T)>,
) -> Vec<bool> {
    if matches!(op, "in" | "not_in") {
        let keys: Vec<_> = rhs.as_array().unwrap().iter().map(literal).collect();
        if let Some((lo, hi)) = interval(&keys) {
            let range = crate::engine::selection::Range::Between(lo, hi);
            let include = op == "in";
            return xs
                .iter()
                .map(|&x| valid(x) && range.matches(x) == include)
                .collect();
        }
        return xs
            .iter()
            .map(|&x| {
                if !valid(x) {
                    return false;
                }
                crate::engine::selection::contains_sorted(&keys, &x) == (op == "in")
            })
            .collect();
    }
    let b = literal(rhs);
    use crate::engine::selection::Range;
    let range = match op {
        "eq" => Range::Eq(b),
        "ne" => Range::Ne(b),
        "lt" => Range::Lt(b),
        "le" => Range::Le(b),
        "gt" => Range::Gt(b),
        "ge" => Range::Ge(b),
        _ => unreachable!("validated numeric comparison"),
    };
    xs.iter().map(|&x| valid(x) && range.matches(x)).collect()
}

impl Filter {
    fn pattern(col: usize, op: &'static str, value: String) -> Result<Self> {
        let test = predicate::Test::pattern(op, &value)?;
        Ok(Self::Pattern(col, op, value, test))
    }

    // Push NOT to the leaves rather than complementing a two-valued row
    // mask. A comparison with NULL remains unknown under negation.
    fn negate(self) -> Self {
        let inverse = |op| match op {
            "eq" => "ne",
            "ne" => "eq",
            "lt" => "ge",
            "ge" => "lt",
            "le" => "gt",
            "gt" => "le",
            "in" => "not_in",
            "not_in" => "in",
            "is_null" => "is_not_null",
            "is_not_null" => "is_null",
            "starts_with" => "not_starts_with",
            "not_starts_with" => "starts_with",
            "like" => "not_like",
            "not_like" => "like",
            "ilike" => "not_ilike",
            "not_ilike" => "ilike",
            "regexp" => "not_regexp",
            "not_regexp" => "regexp",
            _ => unreachable!("validated comparison"),
        };
        match self {
            Self::Test(col, op, rhs) => Self::Test(col, inverse(op), rhs),
            Self::Pattern(col, op, rhs, predicate::Test::Pattern(re, negate)) => {
                Self::Pattern(col, inverse(op), rhs, predicate::Test::Pattern(re, !negate))
            }
            Self::Pattern(..) => unreachable!(),
            Self::All(parts) => Self::alternatives(parts.into_iter().map(Self::negate).collect()),
            Self::Any(parts) => Self::All(parts.into_iter().map(Self::negate).collect()),
        }
    }

    // Fold only a disjunction of positive equalities on the same column.
    // The parser still charges every predicate before normalization.
    fn alternatives(parts: Vec<Self>) -> Self {
        let Self::Test(col, _, _) = &parts[0] else {
            return Self::Any(parts);
        };
        let col = *col;
        let mut values = vec![];
        for part in &parts {
            match part {
                Self::Test(i, "eq", v) if *i == col => values.push(v.clone()),
                Self::Test(i, "in", Value::Array(vs))
                    if *i == col && values.len() + vs.len() <= 256 =>
                {
                    values.extend_from_slice(vs)
                }
                _ => return Self::Any(parts),
            }
        }
        if values.len() > 256 {
            return Self::Any(parts);
        }
        values.sort_unstable_by(|a, b| compare(a, b).unwrap());
        values.dedup();
        Self::Test(col, "in", Value::Array(values))
    }

    pub(in crate::engine::datasets) fn matches(&self, row: &Row) -> bool {
        let Self::Test(col, op, b) = self else {
            return match self {
                Self::Pattern(i, _, _, test) => test.matches(row[*i].as_str().map(str::as_bytes)),
                Self::All(v) => v.iter().all(|f| f.matches(row)),
                Self::Any(v) => v.iter().any(|f| f.matches(row)),
                _ => unreachable!(),
            };
        };
        Self::test_value(&row[*col], op, b)
    }

    pub(super) fn test_value(a: &Value, op: &str, b: &Value) -> bool {
        match op {
            "is_null" => a.is_null(),
            "is_not_null" => !a.is_null(),
            _ if a.is_null() => false,
            "in" | "not_in" => {
                let values = b.as_array().unwrap();
                let found = if values.len() > 8 {
                    values.binary_search_by(|v| compare(v, a).unwrap()).is_ok()
                } else {
                    values
                        .iter()
                        .any(|v| compare(a, v) == Some(Ordering::Equal))
                };
                found == (op == "in")
            }
            "starts_with" | "not_starts_with" => {
                a.as_str().unwrap().starts_with(b.as_str().unwrap()) == (op == "starts_with")
            }
            _ => compare(a, b).is_some_and(|o| match op {
                "eq" => o.is_eq(),
                "ne" => o.is_ne(),
                "ge" => o.is_ge(),
                "le" => o.is_le(),
                "lt" => o.is_lt(),
                "gt" => o.is_gt(),
                _ => false,
            }),
        }
    }

    // Only prune OR if every branch has a necessary block condition.
    // Within AND any impossible term rules out the entire block.
    fn block_expr<'a>(&'a self, plan: &'a Plan) -> Option<text_skip::Expr<'a>> {
        use text_skip::Expr;
        match self {
            Self::Pattern(col, _, _, test) => Some(Expr::Test(
                *col,
                Box::new(move |v| test.matches(v.as_str().map(str::as_bytes))),
            )),
            Self::Test(col, op, rhs) if plan.columns[*col].1 == "text" => Some(Expr::Test(
                *col,
                Box::new(move |v| Self::test_value(v, op, rhs)),
            )),
            Self::Test(col, op, rhs)
                if projected::Numbers::supports(&plan.columns[*col].1) && *op != "is_null" =>
            {
                Some(Expr::Range(
                    *col,
                    &plan.columns[*col].1,
                    Box::new(move |bounds| {
                        let [lo, hi] = bounds else {
                            return false;
                        };
                        let within = |v: &Value| {
                            compare(lo, v) != Some(Ordering::Greater)
                                && compare(hi, v) != Some(Ordering::Less)
                        };
                        match *op {
                            "in" => rhs.as_array().unwrap().iter().any(within),
                            "eq" => within(rhs),
                            "ne" | "not_in" => lo != hi || Self::test_value(lo, op, rhs),
                            "lt" | "le" => Self::test_value(lo, op, rhs),
                            "gt" | "ge" => Self::test_value(hi, op, rhs),
                            _ => true,
                        }
                    }),
                ))
            }
            Self::All(parts) => {
                let terms: Vec<_> = parts.iter().filter_map(|f| f.block_expr(plan)).collect();
                (!terms.is_empty()).then_some(Expr::All(terms))
            }
            Self::Any(parts) => parts
                .iter()
                .map(|f| f.block_expr(plan))
                .collect::<Option<_>>()
                .map(Expr::Any),
            _ => None,
        }
    }

    pub(in crate::engine::datasets) fn pruner<'a>(
        terms: &'a [Self],
        plan: &'a Plan,
    ) -> Result<Option<text_skip::Pruner<'a>>> {
        text_skip::Pruner::new(
            plan.columns.len(),
            terms.iter().filter_map(|f| f.block_expr(plan)).collect(),
        )
    }

    // Combine row masks, not independent block-level matches. Alternatives
    // must keep every row matched by either branch, including NULL tests.
    pub(in crate::engine::datasets) fn select(
        terms: &[Self],
        reader: &mut projected::Reader,
        plan: &Plan,
        bytes: &[u8],
    ) -> Result<Vec<bool>> {
        Self::mask(terms, false, reader, plan, bytes)
    }

    fn mask(
        terms: &[Self],
        any: bool,
        reader: &mut projected::Reader,
        plan: &Plan,
        bytes: &[u8],
    ) -> Result<Vec<bool>> {
        let mut selected: Vec<bool> = vec![];
        for term in terms {
            let hits = match term {
                Self::Pattern(col, _, _, test) => {
                    reader.test(plan, bytes, *col, |v| test.matches(v))?
                }
                Self::Test(col, op, b) if projected::Numbers::supports(&plan.columns[*col].1) => {
                    let values = reader.numbers(plan, bytes, *col)?;
                    match values {
                        _ if matches!(*op, "is_null" | "is_not_null") => {
                            values.nulls(*op == "is_null")
                        }
                        projected::Numbers::Float(xs) => numeric_mask(
                            xs,
                            op,
                            b,
                            |v| v.as_f64().unwrap(),
                            |x| !x.is_nan(),
                            |_| None,
                        ),
                        projected::Numbers::Int(xs) => numeric_mask(
                            xs,
                            op,
                            b,
                            |v| integer(v).unwrap(),
                            |x| x != i128::MIN,
                            crate::engine::selection::consecutive,
                        ),
                    }
                }
                Self::Test(col, op, b) => {
                    let kind = &plan.columns[*col].1;
                    reader.test(plan, bytes, *col, |a| {
                        if kind == "text"
                            && matches!(*op, "eq" | "ne" | "in" | "not_in")
                            && b.as_array().is_none_or(|items| items.len() <= 8)
                        {
                            return a.is_some_and(|bytes| {
                                let label = std::str::from_utf8(bytes).unwrap();
                                crate::engine::selection::label_matches(Some(label), b)
                                    == matches!(*op, "eq" | "in")
                            });
                        }
                        Self::test_value(&segments::value(a.map(<[u8]>::to_vec), kind), op, b)
                    })?
                }
                Self::All(xs) => Self::mask(xs, false, reader, plan, bytes)?,
                Self::Any(xs) => Self::mask(xs, true, reader, plan, bytes)?,
            };
            if crate::engine::selection::combine(&mut selected, hits, any) {
                break;
            }
        }
        Ok(selected)
    }

    fn split(self, start: &mut i64, end: &mut i64, out: &mut Vec<Filter>) -> Result<()> {
        match self {
            Self::All(parts) => {
                for f in parts {
                    f.split(start, end, out)?
                }
            }
            Self::Test(0, op @ ("ge" | "gt" | "le" | "lt" | "eq"), v) => {
                let t = v.as_i64().ok_or("400 invalid timestamp")?;
                let next = || t.checked_add(1).ok_or("400 timestamp overflow");
                match op {
                    "ge" => *start = (*start).max(t),
                    "gt" => *start = (*start).max(next()?),
                    "lt" => *end = (*end).min(t),
                    "le" => *end = (*end).min(next()?),
                    _ => {
                        *start = (*start).max(t);
                        *end = (*end).min(next()?);
                    }
                }
            }
            f => out.push(f),
        }
        Ok(())
    }

    pub(super) fn native(&self, plan: &Plan, aggregate: bool, range_scan: bool) -> Option<Value> {
        if range_scan
            && let Self::Any(parts) = self
            && let [Self::Test(i, "lt", lo), Self::Test(j, "gt", hi)]
            | [Self::Test(j, "gt", hi), Self::Test(i, "lt", lo)] = parts.as_slice()
            && i == j
            && *i != 0
            && projected::Numbers::supports(&plan.columns.get(*i)?.1)
        {
            return Some(json!([plan.columns[*i].0, "not_between", [lo, hi]]));
        }
        if let Self::Pattern(i, op, value, _) = self {
            let (name, _) = plan.columns.get(*i)?;
            return aggregate.then(|| json!([name, op, value]));
        }
        let Self::Test(i, op, v) = self else {
            return None;
        };
        let (name, kind) = plan.columns.get(*i)?;
        if *i == 0 {
            return None;
        }
        if range_scan
            && matches!(*op, "lt" | "le" | "gt" | "ge")
            && projected::Numbers::supports(kind)
        {
            return Some(json!([name, op, v]));
        }
        if aggregate && matches!(*op, "is_null" | "is_not_null") {
            return Some(json!([name, op]));
        }
        // Broad exclusions benefit from streaming whole matching blocks.
        // Keep selective IN on the range-pruned numeric SQL reader.
        if aggregate
            && *op == "not_in"
            && matches!(
                kind.as_str(),
                "smallint" | "integer" | "bigint" | "uint32" | "uint64"
            )
        {
            return Some(json!([name, op, v]));
        }
        if kind == "text"
            && (*op == "eq"
                || aggregate
                    && matches!(
                        *op,
                        "ne" | "in" | "not_in" | "starts_with" | "not_starts_with"
                    ))
            || !aggregate
                && *op == "gt"
                && matches!(kind.as_str(), "smallint" | "integer" | "bigint")
                && v.is_i64()
        {
            return Some(json!([name, op, v]));
        }
        None
    }
}

pub(super) trait PredicateSchema {
    fn index(&self, name: &str) -> Result<usize>;
    fn kind(&self, index: usize) -> &str;
    fn ticks(&self) -> i64;
    fn table(&self) -> &str;
}

impl PredicateSchema for Relation<'_> {
    fn index(&self, name: &str) -> Result<usize> {
        self.index(name)
    }
    fn kind(&self, index: usize) -> &str {
        self.kind(index)
    }
    fn ticks(&self) -> i64 {
        self.plan.time.0
    }
    fn table(&self) -> &str {
        self.table
    }
}

impl Parser {
    pub(super) fn conditions(
        &mut self,
        rel: &impl PredicateSchema,
    ) -> Result<(Value, Vec<Filter>)> {
        let (mut start, mut end, mut filters) = (0, i64::MAX, vec![]);
        if self.eat("where") {
            let mut count = 0;
            self.predicate(rel, now(rel.ticks())?, 0, &mut count)?
                .split(&mut start, &mut end, &mut filters)?;
        }
        if end <= start {
            return Err("400 invalid time range".into());
        }
        Ok((
            json!({"table":rel.table(),"start":start,"end":end}),
            filters,
        ))
    }
    fn predicate(
        &mut self,
        rel: &impl PredicateSchema,
        at: i64,
        depth: u8,
        count: &mut usize,
    ) -> Result<Filter> {
        if depth > 12 {
            return Err("400 predicate nesting limit".into());
        }
        let mut alternatives = vec![];
        loop {
            let mut conjunction = vec![];
            loop {
                let mut negate = false;
                while self.eat("not") {
                    negate = !negate;
                }
                let f = if self.eat("(") {
                    let expr = self.predicate(rel, at, depth + 1, count)?;
                    self.expect(")")?;
                    expr
                } else {
                    *count += 1;
                    if *count > 32 {
                        return Err("400 at most 32 predicates".into());
                    }
                    self.test(rel, at)?
                };
                conjunction.push(if negate { f.negate() } else { f });
                if !self.eat("and") {
                    break;
                }
            }
            alternatives.push(if conjunction.len() == 1 {
                conjunction.pop().unwrap()
            } else {
                Filter::All(conjunction)
            });
            if !self.eat("or") {
                break;
            }
        }
        Ok(if alternatives.len() == 1 {
            alternatives.pop().unwrap()
        } else {
            Filter::alternatives(alternatives)
        })
    }
    fn test(&mut self, rel: &impl PredicateSchema, at: i64) -> Result<Filter> {
        use Filter::Test;
        if self.eat("regexp_like") {
            self.expect("(")?;
            let i = rel.index(&self.reference()?)?;
            if rel.kind(i) != "text" {
                return Err("400 REGEXP_LIKE requires text".into());
            }
            self.expect(",")?;
            let value = self.string()?;
            self.expect(")")?;
            return Filter::pattern(i, "regexp", value);
        }
        let i = rel.index(&self.reference()?)?;
        let kind = rel.kind(i);
        if self.eat("is") {
            let op = if self.eat("not") {
                "is_not_null"
            } else {
                "is_null"
            };
            self.expect("null")?;
            return Ok(Test(i, op, Value::Null));
        }
        let literal = |p: &mut Parser| -> Result<Value> {
            if kind == "timestamp with time zone" {
                return Ok(json!(p.instant(rel.ticks(), at)?));
            }
            let mut v = p.literal()?;
            let ok = match kind {
                "text" => v.is_string(),
                "boolean" => v.is_boolean(),
                "real" | "double precision" => types::normalize(&mut v, kind),
                "integer" | "bigint" | "smallint" | "uint32" | "uint64" => integer(&v).is_some(),
                _ => false,
            };
            if !ok {
                return Err(format!(
                    "400 expected {kind} comparison value (use IS NULL for nulls)"
                ));
            }
            Ok(v)
        };
        let not = self.eat("not");
        if self.eat("in") {
            self.expect("(")?;
            let mut vs = self.list(literal)?;
            self.expect(")")?;
            if vs.len() > 256 {
                return Err("400 at most 256 IN values".into());
            }
            // The list has one validated type. Sort once for logarithmic
            // membership checks on the raw path.
            if vs.len() > 8 {
                vs.sort_unstable_by(|a, b| compare(a, b).unwrap());
            }
            return Ok(Test(i, if not { "not_in" } else { "in" }, Value::Array(vs)));
        }
        if self.eat("between") {
            let lo = literal(self)?;
            self.expect("and")?;
            let hi = literal(self)?;
            return Ok(if not {
                Filter::Any(vec![Test(i, "lt", lo), Test(i, "gt", hi)])
            } else {
                Filter::All(vec![Test(i, "ge", lo), Test(i, "le", hi)])
            });
        }
        if kind == "text" {
            if self.eat("like") {
                let pattern = self.string()?;
                if let Some(prefix) = pattern.strip_suffix('%')
                    && !prefix.contains(['%', '_', '\\'])
                {
                    return Ok(Test(
                        i,
                        if not {
                            "not_starts_with"
                        } else {
                            "starts_with"
                        },
                        json!(prefix),
                    ));
                }
                return Filter::pattern(i, if not { "not_like" } else { "like" }, pattern);
            }
            if self.eat("ilike") {
                return Filter::pattern(i, if not { "not_ilike" } else { "ilike" }, self.string()?);
            }
            if self.eat("regexp") || self.0.next_if(|t| *t == Token::Tilde).is_some() {
                return Filter::pattern(
                    i,
                    if not { "not_regexp" } else { "regexp" },
                    self.string()?,
                );
            }
        }
        if not {
            return Err("400 expected IN, BETWEEN, LIKE, ILIKE or REGEXP".into());
        }
        let op = self.comparison()?;
        Ok(Test(i, op, literal(self)?))
    }

    pub(super) fn comparison(&mut self) -> Result<&'static str> {
        let op = match self.0.next() {
            Some(Token::Eq) => "eq",
            Some(Token::Neq) => "ne",
            Some(Token::Gt) => "gt",
            Some(Token::Lt) => "lt",
            Some(Token::GtEq) => "ge",
            Some(Token::LtEq) => "le",
            _ => return Err("400 expected comparison".into()),
        };
        Ok(op)
    }
}

#[test]
fn integer_membership_preserves_nulls_gaps_and_unsigned_extremes() {
    let high = u64::MAX as i128;
    let xs = [i128::MIN, -1, 0, 1, high - 1, high];
    for keys in [
        json!([-1, 0, 1]),
        json!([-1, 1]),
        json!([u64::MAX - 1, u64::MAX]),
    ] {
        for op in ["in", "not_in"] {
            let hits = numeric_mask(
                &xs,
                op,
                &keys,
                |v| integer(v).unwrap(),
                |x| x != i128::MIN,
                crate::engine::selection::consecutive,
            );
            for (&x, hit) in xs.iter().zip(hits) {
                let found = keys
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|k| integer(k) == Some(x));
                assert_eq!(hit, x != i128::MIN && found == (op == "in"));
            }
        }
    }
}
