//! Shared predicates for raw and grouped reads, including pending rows.
use super::*;

#[derive(Clone)]
pub(super) enum Test {
    Eq(String),
    In(BTreeSet<String>, bool),
    IntegerIn(BTreeSet<Vec<u8>>, bool),
    Ne(String),
    Prefix(String),
    Exclude(String),
    Null(bool),
    Range(numeric::Filter),
    #[cfg(feature = "patterns")]
    Pattern(regex_lite::Regex, bool),
}

impl Test {
    pub fn matches(&self, value: Option<&[u8]>) -> bool {
        if let Self::Null(want) = self {
            return value.is_none() == *want;
        }
        let Some(v) = value else {
            return false;
        };
        match self {
            Self::In(set, include) => {
                std::str::from_utf8(v).is_ok_and(|s| set.contains(s) == *include)
            }
            Self::Range(filter) => filter.cell(v),
            Self::IntegerIn(set, include) => set.contains(v) == *include,
            Self::Eq(x) => v == x.as_bytes(),
            Self::Ne(x) => v != x.as_bytes(),
            Self::Prefix(x) => v.starts_with(x.as_bytes()),
            Self::Exclude(x) => !v.starts_with(x.as_bytes()),
            #[cfg(feature = "patterns")]
            Self::Pattern(pattern, negate) => {
                std::str::from_utf8(v).is_ok_and(|s| pattern.is_match(s) != *negate)
            }
            Self::Null(_) => unreachable!(),
        }
    }

    pub fn integer_set(kind: &str, op: &str, rhs: &Value) -> Result<Self> {
        if !matches!(
            kind,
            "smallint" | "integer" | "bigint" | "uint32" | "uint64"
        ) {
            return Err("400 invalid filter for column".into());
        }
        let values = rhs
            .as_array()
            .filter(|a| (1..=1024).contains(&a.len()))
            .ok_or("400 expected 1 to 1024 integer values")?;
        let mut set = BTreeSet::new();
        for v in values {
            if !v.is_i64() && !v.is_u64() {
                return Err("400 expected integer filter".into());
            }
            // Out-of-range literals cannot match any stored value. Never
            // narrow them by casting, especially for unsigned columns.
            if let Ok(Some(bytes)) = segments::cell(v, kind) {
                set.insert(bytes);
            }
        }
        Ok(Self::IntegerIn(set, op == "in"))
    }

    pub fn text(op: &str, rhs: &Value) -> Result<Self> {
        if matches!(op, "in" | "not_in") {
            let values = rhs
                .as_array()
                .filter(|a| (1..=1024).contains(&a.len()))
                .ok_or("400 expected 1 to 1024 text values")?;
            let mut set = BTreeSet::new();
            for v in values {
                set.insert(
                    v.as_str()
                        .filter(|s| s.len() <= 65536)
                        .ok_or("400 expected text filter")?
                        .to_owned(),
                );
            }
            return Ok(Self::In(set, op == "in"));
        }
        let value = rhs
            .as_str()
            .filter(|s| s.len() <= 65536)
            .ok_or("400 expected text filter")?
            .to_owned();
        Ok(match op {
            "eq" => Self::Eq(value),
            "ne" => Self::Ne(value),
            "starts_with" => Self::Prefix(value),
            "not_starts_with" => Self::Exclude(value),
            #[cfg(feature = "patterns")]
            "like" | "not_like" | "ilike" | "not_ilike" | "regexp" | "not_regexp" => {
                Self::pattern(op, &value)?
            }
            _ => return Err("400 unsupported filter operator".into()),
        })
    }
}

#[cfg(feature = "patterns")]
impl Test {
    pub fn pattern(op: &str, value: &str) -> Result<Self> {
        if value.len() > 1024 {
            return Err("400 pattern exceeds 1024 bytes".into());
        }
        let like = op.ends_with("like");
        let mut pattern = String::new();
        if like {
            // Anchor LIKE to the entire string. Quote regex metacharacters
            // and let an escaped wildcard represent a literal % or _.
            pattern.push_str(r"\A");
            let mut chars = value.chars();
            while let Some(c) = chars.next() {
                let literal = match c {
                    '%' => {
                        pattern.push_str(".*");
                        continue;
                    }
                    '_' => {
                        pattern.push('.');
                        continue;
                    }
                    '\\' => chars.next().ok_or("400 trailing LIKE escape")?,
                    other => other,
                };
                if r"\.^$|?*+()[]{}".contains(literal) {
                    pattern.push('\\');
                }
                pattern.push(literal);
            }
            pattern.push_str(r"\z");
        }
        let re = regex_lite::RegexBuilder::new(if like { &pattern } else { value })
            .size_limit(64 * 1024)
            .nest_limit(32)
            .case_insensitive(op.ends_with("ilike"))
            .dot_matches_new_line(like)
            .build()
            .map_err(|e| format!("400 invalid or oversized pattern: {e}"))?;
        Ok(Self::Pattern(re, op.starts_with("not_")))
    }
}
