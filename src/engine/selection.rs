//! Shared by dataset predicates and run scans. Callers own type validation,
//! null semantics and the lifetime of the dictionary or sorted literals.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Match {
    None,
    Some,
    All,
}

impl Match {
    /// An empty summary means unknown. Only pass complete dictionaries here.
    pub(super) fn classify(mut hits: impl Iterator<Item = bool>) -> Self {
        let Some(first) = hits.next() else {
            return Self::Some;
        };
        if hits.any(|hit| hit != first) {
            Self::Some
        } else if first {
            Self::All
        } else {
            Self::None
        }
    }
}

/// Short lists are cheaper to scan. SQL validates comparable numeric literals
/// before sorting, and excludes non-finite samples before lookup.
#[inline]
pub(super) fn contains_sorted<T: PartialOrd>(keys: &[T], value: &T) -> bool {
    if keys.len() <= 8 {
        keys.contains(value)
    } else {
        keys.binary_search_by(|key| key.partial_cmp(value).unwrap())
            .is_ok()
    }
}

#[derive(Clone, Copy)]
pub(super) enum Range<T> {
    #[cfg(feature = "sql")]
    Eq(T),
    #[cfg(feature = "sql")]
    Ne(T),
    Lt(T),
    Le(T),
    Gt(T),
    Ge(T),
    Between(T, T),
    Outside(T, T),
}

impl<T: Copy + PartialOrd> Range<T> {
    #[inline]
    pub(super) fn matches(self, x: T) -> bool {
        match self {
            #[cfg(feature = "sql")]
            Self::Eq(b) => x == b,
            #[cfg(feature = "sql")]
            Self::Ne(b) => x != b,
            Self::Lt(b) => x < b,
            Self::Le(b) => x <= b,
            Self::Gt(b) => x > b,
            Self::Ge(b) => x >= b,
            Self::Between(a, b) => x >= a && x <= b,
            Self::Outside(a, b) => x < a || x > b,
        }
    }

    pub(super) fn possible(self, lo: T, hi: T) -> bool {
        match self {
            #[cfg(feature = "sql")]
            Self::Eq(b) => lo <= b && b <= hi,
            Self::Between(a, b) => a <= b && hi >= a && lo <= b,
            _ => self.matches(lo) || self.matches(hi),
        }
    }
}

/// Collapse only sorted consecutive integers. Checking each pair also
/// handles duplicate SQL literals without turning a gap into a match.
pub(super) fn consecutive<T: Copy + Into<i128>>(keys: &[T]) -> Option<(T, T)> {
    let (&lo, &hi) = (keys.first()?, keys.last()?);
    keys.windows(2)
        .all(|w| w[0].into().checked_add(1) == Some(w[1].into()))
        .then_some((lo, hi))
}

/// Compare borrowed text without constructing a JSON string per row.
/// Run lists need not be sorted and may include null or unrelated types.
pub(super) fn label_matches(actual: Option<&str>, wanted: &serde_json::Value) -> bool {
    let test =
        |v: &serde_json::Value| actual.map_or_else(|| v.is_null(), |x| v.as_str() == Some(x));
    wanted
        .as_array()
        .map_or_else(|| test(wanted), |options| options.iter().any(test))
}

/// One answer per dictionary code. A partial cache never proves absence.
/// Dataset blocks know their full size. Run scans cap the cache independently.
pub(super) struct Dictionary(Vec<std::cell::Cell<Option<bool>>>);

impl Dictionary {
    pub(super) fn new(size: usize) -> Self {
        Self(vec![std::cell::Cell::new(None); size])
    }

    #[inline]
    pub(super) fn matches(&self, id: usize, test: impl FnOnce() -> bool) -> bool {
        let Some(entry) = self.0.get(id) else {
            return test();
        };
        entry.get().unwrap_or_else(|| {
            let yes = test();
            entry.set(Some(yes));
            yes
        })
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
}

/// Merge row-aligned results, returning true when no later clause can
/// change the answer. An empty accumulator means this is the first term.
pub(super) fn combine(selected: &mut Vec<bool>, hits: Vec<bool>, any: bool) -> bool {
    if selected.is_empty() {
        *selected = hits;
    } else {
        assert_eq!(selected.len(), hits.len());
        for (keep, hit) in selected.iter_mut().zip(hits) {
            *keep = if any { *keep || hit } else { *keep && hit };
        }
    }
    !selected.contains(&!any)
}

/// Half-open scan interval in the caller's timestamp unit. Stored block
/// bounds are inclusive. An absent end includes i64::MAX.
#[derive(Clone, Copy)]
pub(super) struct TimeRange {
    start: i64,
    end: Option<i64>,
}

impl TimeRange {
    #[inline]
    pub(super) fn new(start: i64, end: impl Into<Option<i64>>) -> Self {
        Self {
            start,
            end: end.into(),
        }
    }

    #[inline]
    pub(super) fn contains(self, t: i64) -> bool {
        t >= self.start && self.end.is_none_or(|end| t < end)
    }

    #[inline]
    pub(super) fn classify(self, min: i64, max: i64) -> Match {
        if max < self.start || self.end.is_some_and(|end| end <= self.start || min >= end) {
            Match::None
        } else if min >= self.start && self.end.is_none_or(|end| max < end) {
            Match::All
        } else {
            Match::Some
        }
    }
}

#[test]
fn block_classification_agrees_with_point_selection() {
    use Match::*;
    for start in -3..=3 {
        for end in (-3..=3).map(Option::Some).chain([Option::None]) {
            let range = TimeRange::new(start, end);
            for lo in -3..=3 {
                for hi in lo..=3 {
                    assert!(
                        range.classify(lo, hi)
                            == Match::classify((lo..=hi).map(|t| range.contains(t)))
                    );
                }
            }
        }
    }
    assert!(TimeRange::new(i64::MIN, Option::None).classify(i64::MIN, i64::MAX) == All);
    assert!(TimeRange::new(0, i64::MAX).classify(i64::MAX, i64::MAX) == None);
}

#[test]
fn integer_intervals_require_exact_adjacency() {
    assert_eq!(
        consecutive(&[i64::MAX - 1, i64::MAX]),
        Some((i64::MAX - 1, i64::MAX))
    );
    assert_eq!(consecutive(&[i64::MIN, i64::MAX]), None);
    assert_eq!(consecutive(&[1, 1, 3]), None);
    assert_eq!(consecutive(&[3, 2]), None);
    assert_eq!(consecutive(&[i128::MAX, i128::MIN]), None);
    assert_eq!(consecutive::<i64>(&[]), None);
}

#[test]
fn dictionary_caches_negative_hits_and_falls_back_outside_budget() {
    let d = Dictionary::new(1);
    assert!(!d.matches(0, || false));
    assert!(!d.matches(0, || panic!("duplicate evaluation")));
    assert!(!d.matches(1, || false));
    assert!(d.matches(1, || true));
}

#[test]
fn conjunction_and_disjunction_stop_only_on_decisive_masks() {
    for any in [true, false] {
        let mut mask = vec![];
        assert!(!combine(&mut mask, vec![true, false], any));
        assert!(!combine(&mut mask, vec![true, false], any));
        assert!(combine(&mut mask, vec![false, true], any));
        assert_eq!(mask, [any, any]);
    }
}

/// Block-local map from physical ordinals to rows in scan order. Only
/// qualifying rows own output slots. Callers bound the block or chunk.
pub(super) struct Picks<T> {
    slots: Vec<u16>,
    pub(super) rows: Vec<T>,
}

impl<T> Picks<T> {
    pub(super) fn new(n: usize) -> Self {
        assert!(n <= 8192);
        Self {
            slots: vec![u16::MAX; n],
            rows: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, ordinal: usize, row: T) {
        debug_assert_eq!(self.slots[ordinal], u16::MAX);
        self.slots[ordinal] = self.rows.len() as u16;
        self.rows.push(row);
    }

    #[inline]
    pub(super) fn get(&mut self, ordinal: usize) -> Option<&mut T> {
        self.rows.get_mut(*self.slots.get(ordinal)? as usize)
    }
}
