//! Compile once per query. Evaluate against dictionary entries, never samples.
use super::*;

pub(super) enum Predicate {
    Eq(String),
    Set(HashSet<String>, bool),
    Exists(bool),
    Regex(regex_lite::Regex),
}
impl Predicate {
    pub(super) fn matches(&self, value: Option<&str>) -> bool {
        if let Self::Exists(want) = self {
            return value.is_some() == *want;
        }
        value.is_some_and(|v| match self {
            Self::Eq(x) => x == v,
            Self::Set(values, include) => values.contains(v) == *include,
            Self::Regex(re) => re.is_match(v),
            Self::Exists(_) => unreachable!(),
        })
    }
}
pub(super) fn predicates(q: &Value) -> Result<BTreeMap<String, Predicate>> {
    let Some(raw) = q.get("tag_filters") else {
        return Ok(Default::default());
    };
    let obj = raw
        .as_object()
        .filter(|o| o.len() <= 64)
        .ok_or("400 invalid tag_filters")?;
    let mut left = 4096usize;
    obj.iter()
        .map(|(key, value)| {
            if !bt_ingest::valid_metadata_key(key) {
                return Err("400 invalid tag key".into());
            }
            let test = if let Some(v) = value.as_str() {
                Predicate::Eq(v.to_owned())
            } else {
                let (op, arg) = if value.is_array() {
                    ("in", value)
                } else {
                    let (op, arg) = value
                        .as_object()
                        .filter(|o| o.len() == 1)
                        .and_then(|o| o.iter().next())
                        .ok_or("400 expected one tag operator")?;
                    (op.as_str(), arg)
                };
                match op {
                    "in" | "not_in" => {
                        let values = arg
                            .as_array()
                            .filter(|a| !a.is_empty())
                            .ok_or("400 expected nonempty tag list")?;
                        left = left
                            .checked_sub(values.len())
                            .ok_or("413 tag list budget")?;
                        Predicate::Set(
                            values
                                .iter()
                                .map(|v| {
                                    v.as_str()
                                        .map(str::to_owned)
                                        .ok_or("400 expected tag string")
                                })
                                .collect::<std::result::Result<_, _>>()?,
                            op == "in",
                        )
                    }
                    "regex" => {
                        let re = arg
                            .as_str()
                            .filter(|s| (1..=4096).contains(&s.len()))
                            .ok_or("400 invalid tag regex")?;
                        Predicate::Regex(
                            regex_lite::RegexBuilder::new(re)
                                .size_limit(256 << 10)
                                .nest_limit(64)
                                .build()
                                .map_err(|_| "400 invalid or oversized tag regex")?,
                        )
                    }
                    "exists" => {
                        Predicate::Exists(arg.as_bool().ok_or("400 expected exists boolean")?)
                    }
                    _ => return Err("400 unknown tag operator".into()),
                }
            };
            Ok((key.clone(), test))
        })
        .collect()
}

#[derive(Clone, Copy)]
pub(super) struct Rank {
    top: bool,
    n: usize,
    column: usize,
}
impl Rank {
    pub(super) fn parse(q: &Value) -> Result<Option<Self>> {
        let (top, n) = match (q.get("top_n"), q.get("bottom_n")) {
            (None, None) if q.get("rank_by").is_none() => return Ok(None),
            (Some(n), None) => (true, n),
            (None, Some(n)) => (false, n),
            _ => return Err("400 use exactly one of top_n and bottom_n".into()),
        };
        let n = n
            .as_u64()
            .filter(|n| (1..=100_000).contains(n))
            .ok_or("400 invalid rank limit")? as usize;
        let column = match q.get("rank_by") {
            None => 0,
            Some(v) => ["count", "errors", "avg_ms", "p95_ms", "p99_ms"]
                .iter()
                .position(|k| v == *k)
                .ok_or("400 invalid rank_by")?,
        };
        Ok(Some(Self { top, n, column }))
    }
    // Preserve group-key order for ties, place missing statistics last.
    pub(super) fn apply(self, rows: &mut Vec<Vec<Value>>, dimensions: usize) {
        let col = 1 + dimensions + self.column;
        rows.sort_by(|a, b| {
            a[0].as_i64().cmp(&b[0].as_i64()).then_with(|| {
                match (a[col].as_f64(), b[col].as_f64()) {
                    (Some(a), Some(b)) if self.top => b.total_cmp(&a),
                    (Some(a), Some(b)) => a.total_cmp(&b),
                    (a, b) => b.is_some().cmp(&a.is_some()),
                }
            })
        });
        let (mut last, mut n) = (None, 0);
        rows.retain(|row| {
            let t = row[0].as_i64();
            if t != last {
                last = t;
                n = 0;
            }
            n += 1;
            n <= self.n
        });
    }
}
