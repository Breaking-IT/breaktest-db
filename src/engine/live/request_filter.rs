//! requests_raw stores sample columns as nullable signed integers. Preserve
//! JSON equality (including null and the distinction between 1 and 1.0).
use crate::engine::selection::{Range, contains_sorted};
use serde_json::Value;

pub(super) enum IntegerFilter<'a> {
    Equal(Option<i64>),
    Interval(Range<i64>, bool),
    Set(Vec<i64>, bool),
    Legacy(&'a [Value]),
    Never,
}

impl<'a> IntegerFilter<'a> {
    pub(super) fn new(wanted: &'a Value) -> Self {
        match wanted {
            Value::Null => Self::Equal(None),
            // Preserve arbitrarily long legacy lists without duplicating them.
            Value::Array(items) if items.len() > 1024 => Self::Legacy(items),
            Value::Array(items) => {
                let mut keys: Vec<_> = items.iter().filter_map(Value::as_i64).collect();
                keys.sort_unstable();
                keys.dedup();
                let null = items.iter().any(Value::is_null);
                // Only collapse consecutive keys, after removing duplicates.
                if let Some((lo, hi)) = crate::engine::selection::consecutive(&keys) {
                    return Self::Interval(Range::Between(lo, hi), null);
                }
                Self::Set(keys, null)
            }
            _ => wanted
                .as_i64()
                .map_or(Self::Never, |n| Self::Equal(Some(n))),
        }
    }

    #[inline]
    pub(super) fn matches(&self, value: Option<i64>) -> bool {
        match self {
            Self::Equal(key) => *key == value,
            Self::Interval(range, null) => value.map_or(*null, |x| range.matches(x)),
            Self::Set(keys, null) => value.map_or(*null, |v| contains_sorted(keys, &v)),
            Self::Legacy(items) => items.contains(&Value::from(value)),
            Self::Never => false,
        }
    }
}
