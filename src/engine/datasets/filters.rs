use super::*;
use crate::engine::codec::adaptive::project::filter_bytes;
pub(super) enum Test {
    Eq(String),
    Ne(String),
    Prefix(String),
    Suffix(String),
    List(std::collections::HashSet<Vec<u8>>, bool),
    Exclude(String),
    Null(bool),
    Pattern(regex_lite::Regex),
    Compare(Numeric, bool, bool),
}

impl Test {
    // Compare normalized literals once at compile time. In particular,
    // equality and singleton membership can compile to the same test.
    pub(super) fn same(&self, other: &Self) -> bool {
        use Test::*;
        match (self, other) {
            (Eq(a), Eq(b))
            | (Ne(a), Ne(b))
            | (Prefix(a), Prefix(b))
            | (Suffix(a), Suffix(b))
            | (Exclude(a), Exclude(b)) => a == b,
            (List(a, x), List(b, y)) => x == y && a == b,
            (Null(a), Null(b)) => a == b,
            (Pattern(a), Pattern(b)) => a.as_str() == b.as_str(),
            (Compare(a, x, y), Compare(b, u, v)) => x == u && y == v && a == b,
            _ => false,
        }
    }

    pub(super) fn matches(&self, value: Option<&[u8]>) -> bool {
        if let Self::Null(want) = self {
            return value.is_none() == *want;
        }
        let Some(v) = value else {
            return false;
        };
        match self {
            Self::Pattern(re) => std::str::from_utf8(v).is_ok_and(|s| re.is_match(s)),
            Self::Compare(rhs, greater, inclusive) => rhs.compare(v).is_some_and(|o| {
                if o.is_eq() {
                    *inclusive
                } else {
                    o.is_gt() == *greater
                }
            }),
            Self::Eq(x) => v == x.as_bytes(),
            Self::Suffix(x) => v.ends_with(x.as_bytes()),
            Self::List(set, include) => set.contains(v) == *include,
            Self::Ne(x) => v != x.as_bytes(),
            Self::Prefix(x) => v.starts_with(x.as_bytes()),
            Self::Exclude(x) => !v.starts_with(x.as_bytes()),
            Self::Null(_) => unreachable!(),
        }
    }
}

// project starts with the requested dimensions, then hidden filter columns.
// Only the requested prefix contributes to the output grouping key.
pub(super) fn filters(
    plan: &Plan,
    input: Option<&Value>,
    project: &mut Vec<usize>,
    maintenance: bool,
) -> Result<Vec<(usize, Test)>> {
    let Some(input) = input else {
        return Ok(vec![]);
    };
    let specs = input
        .as_array()
        .filter(|v| (1..=32).contains(&v.len()))
        .ok_or("400 expected 1 to 32 filters")?;
    let mut out = vec![];
    for spec in specs {
        let parts = spec
            .as_array()
            .filter(|v| matches!(v.len(), 2 | 3))
            .ok_or("400 invalid filter")?;
        let col = plan
            .columns
            .iter()
            .position(|(name, _)| Some(name.as_str()) == parts[0].as_str())
            .filter(|&i| i != 0)
            .ok_or("400 unknown filter column")?;
        let op = parts[1].as_str().ok_or("400 invalid filter operator")?;
        let test = match (op, parts.len()) {
            ("is_null" | "is_not_null", 2) => Test::Null(op == "is_null"),
            ("regex", 3) if plan.columns[col].1 == "text" => {
                let pattern = parts[2]
                    .as_str()
                    .filter(|s| (1..=4096).contains(&s.len()))
                    .ok_or("400 invalid regex")?;
                Test::Pattern(
                    regex_lite::RegexBuilder::new(pattern)
                        .size_limit(256 << 10)
                        .nest_limit(64)
                        .build()
                        .map_err(|_| "400 invalid or oversized regex")?,
                )
            }
            ("gt" | "gte" | "lt" | "lte", 3) => {
                let kind = &plan.columns[col].1;
                let rhs = literal(&parts[2], kind)?;
                Test::Compare(
                    Numeric::parse(kind, &rhs).ok_or("400 numeric column required")?,
                    op.starts_with('g'),
                    op.ends_with('e'),
                )
            }
            ("in" | "not_in", 3) => {
                let items = parts[2]
                    .as_array()
                    .filter(|v| (1..=65536).contains(&v.len()))
                    .ok_or("400 expected nonempty list")?;
                let set = items
                    .iter()
                    .map(|value| literal(value, &plan.columns[col].1))
                    .collect::<Result<_>>()?;
                Test::List(set, op == "in")
            }
            ("eq" | "ne", 3) if plan.columns[col].1 != "text" => Test::List(
                std::collections::HashSet::from([literal(&parts[2], &plan.columns[col].1)?]),
                op == "eq",
            ),
            (_, 3) if plan.columns[col].1 == "text" => {
                let value = parts[2]
                    .as_str()
                    .filter(|v| v.len() <= 65536)
                    .ok_or("400 expected text filter")?
                    .to_owned();
                if maintenance
                    && value.is_empty()
                    && matches!(op, "starts_with" | "ends_with" | "not_starts_with")
                {
                    return Err("400 empty pattern".into());
                }
                match op {
                    "eq" => Test::Eq(value),
                    "ne" => Test::Ne(value),
                    "ends_with" => Test::Suffix(value),
                    "starts_with" => Test::Prefix(value),
                    "not_starts_with" => Test::Exclude(value),
                    _ => return Err("400 unsupported filter operator".into()),
                }
            }
            _ => return Err("400 invalid filter for column".into()),
        };
        let pos = project.iter().position(|&i| i == col).unwrap_or_else(|| {
            project.push(col);
            project.len() - 1
        });
        out.push((pos, test));
    }
    Ok(out)
}

fn literal(value: &Value, kind: &str) -> Result<Vec<u8>> {
    let mut value = value.clone();
    if !types::normalize(&mut value, kind) {
        return Err("400 invalid filter value".into());
    }
    segments::cell(&value, kind)?.ok_or_else(|| "400 null filter value".into())
}

// Compare in the declared type. Routing uint64 or fixed-point thresholds
// through f64 would silently round large identifiers and precise decimals.
#[derive(PartialEq)]
pub(super) enum Numeric {
    Integer(i128),
    Unsigned(u64),
    Float(f64),
    Decimal(bigdecimal::BigDecimal),
}
impl Numeric {
    fn parse(kind: &str, v: &[u8]) -> Option<Self> {
        Some(match kind {
            "smallint" | "integer" | "bigint" => Self::Integer(Self::signed(v)?),
            "uint32" | "uint64" => Self::Unsigned(Self::unsigned(v)?),
            "real" | "double precision" => Self::Float(Self::float(v)?),
            "decimal" => Self::Decimal(std::str::from_utf8(v).ok()?.parse().ok()?),
            _ => return None,
        })
    }
    pub(super) fn signed(v: &[u8]) -> Option<i128> {
        Some(match v.len() {
            2 => i16::from_be_bytes(v.try_into().ok()?) as i128,
            4 => i32::from_be_bytes(v.try_into().ok()?) as i128,
            8 => i64::from_be_bytes(v.try_into().ok()?) as i128,
            _ => return None,
        })
    }
    pub(super) fn unsigned(v: &[u8]) -> Option<u64> {
        Some(match v.len() {
            4 => u32::from_be_bytes(v.try_into().ok()?) as u64,
            8 => u64::from_be_bytes(v.try_into().ok()?),
            _ => return None,
        })
    }
    fn float(v: &[u8]) -> Option<f64> {
        Some(match v.len() {
            4 => f32::from_be_bytes(v.try_into().ok()?) as f64,
            8 => f64::from_be_bytes(v.try_into().ok()?),
            _ => return None,
        })
    }
    fn compare(&self, v: &[u8]) -> Option<std::cmp::Ordering> {
        match self {
            Self::Integer(x) => Self::signed(v)?.partial_cmp(x),
            Self::Unsigned(x) => Self::unsigned(v)?.partial_cmp(x),
            Self::Float(x) => Self::float(v)?.partial_cmp(x),
            Self::Decimal(x) => std::str::from_utf8(v)
                .ok()?
                .parse::<bigdecimal::BigDecimal>()
                .ok()?
                .partial_cmp(x),
        }
    }
}

// Query-local postings for repeating series layouts. The decoder verifies the
// current frame before lookup. Index the predicate in isolation, never the
// time window, deletion mask or other predicates from a particular block.
#[derive(Default)]
pub(super) struct SeriesIndex {
    positions: std::collections::HashMap<(usize, usize, [u8; 32]), Box<[u16]>>,
    scratch: Vec<bool>,
    attempts: usize,
}

impl SeriesIndex {
    pub fn positions(&self, col: usize, n: usize, digest: &[u8]) -> Option<&[u16]> {
        self.positions
            .get(&(col, n, digest.try_into().unwrap()))
            .map(Box::as_ref)
    }
    pub fn filter(
        &mut self,
        col: usize,
        data: &[u8],
        digest: &[u8],
        keep: &mut [bool],
        test: &Test,
    ) -> Result<()> {
        let n = keep.len();
        if n < 256 || !matches!(test, Test::Eq(_) | Test::List(_, true)) {
            return filter_bytes(data, keep, |v| test.matches(v));
        }
        let key = (col, n, digest.try_into().unwrap());
        if let Some(rows) = self.positions.get(&key) {
            let mut start = 0;
            for &row in rows.iter() {
                let i = row as usize;
                keep[start..i].fill(false);
                start = i + 1;
            }
            keep[start..].fill(false);
            return Ok(());
        }
        if self.attempts >= 64 {
            return filter_bytes(data, keep, |v| test.matches(v));
        }
        self.attempts += 1;
        self.scratch.clear();
        self.scratch.resize(n, true);
        filter_bytes(data, &mut self.scratch, |v| test.matches(v))?;
        let mut rows = Vec::new();
        for (i, (ok, &hit)) in keep.iter_mut().zip(&self.scratch).enumerate() {
            *ok &= hit;
            if hit && rows.len() <= 256 {
                rows.push(i as u16);
            }
        }
        if rows.len() <= 256 {
            self.positions.insert(key, rows.into_boxed_slice());
        }
        Ok(())
    }
}
