//! The last 64 closed seconds stay individually addressable. Beyond that,
//! only incomplete seconds can receive corrections. Contiguous seconds with
//! the same missing membership and revision share one half-open range.
use super::*;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Span {
    end: i64,
    missing: Vec<usize>,
    revision: u64,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(super) struct History(BTreeMap<i64, Span>);

impl History {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn validate(&self, sources: usize, frontier: i64) -> bool {
        let mut previous_end = 0;
        for (&start, span) in &self.0 {
            if start < previous_end
                || start >= span.end
                || span.end > frontier
                || span.missing.is_empty()
                || span.missing.iter().any(|&i| i >= sources)
            {
                return false;
            }
            previous_end = span.end;
        }
        true
    }

    fn find(&self, sec: i64) -> Option<(i64, &Span)> {
        self.0
            .range(..=sec)
            .next_back()
            .and_then(|(&start, span)| (sec < span.end).then_some((start, span)))
    }

    pub(super) fn accepts(&self, sec: i64, source: usize) -> bool {
        self.find(sec)
            .is_some_and(|(_, span)| span.missing.contains(&source))
    }

    pub(super) fn historical(&self, sec: i64) -> Bucket {
        let span = self.find(sec).map(|(_, span)| span);
        Bucket {
            groups: BTreeMap::new(),
            missing: span.map_or_else(Vec::new, |v| v.missing.clone()),
            revision: span.map_or(0, |v| v.revision),
            file: Some(format!("@{sec}")),
        }
    }

    pub(super) fn evict(&mut self, sec: i64, bucket: Bucket) {
        if !bucket.missing.is_empty() {
            self.append(
                sec,
                Span {
                    end: sec + 1,
                    missing: bucket.missing,
                    revision: bucket.revision,
                },
            );
        }
    }

    fn append(&mut self, start: i64, span: Span) {
        if let Some(mut last) = self.0.last_entry() {
            let prev = last.get_mut();
            if prev.end == start && prev.missing == span.missing && prev.revision == span.revision {
                prev.end = span.end;
                return;
            }
        }
        self.0.insert(start, span);
    }

    pub(super) fn correct(&mut self, sec: i64) {
        let (start, span) = self.find(sec).unwrap();
        let mut tail = span.clone();
        if start < sec {
            self.0.get_mut(&start).unwrap().end = sec;
        }
        if sec + 1 < tail.end {
            self.0.insert(sec + 1, tail.clone());
        }
        tail.end = sec + 1;
        tail.revision += 1;
        self.0.insert(sec, tail);
    }

    pub(super) fn advance(&mut self, sources: &[Source]) -> Vec<std::ops::Range<i64>> {
        let through = |i: usize| {
            if sources[i].terminal() {
                i64::MAX
            } else {
                sources[i].watermark.div_euclid(1_000_000)
            }
        };
        let mut changed = Vec::new();
        if !self
            .0
            .iter()
            .any(|(&start, s)| s.missing.iter().any(|&i| through(i) > start))
        {
            return changed;
        }
        for (start, span) in std::mem::take(&mut self.0) {
            let mut edges = vec![span.end];
            for &i in &span.missing {
                let t = through(i);
                if t > start && t < span.end {
                    edges.push(t);
                }
            }
            edges.sort_unstable();
            edges.dedup();
            let mut left = start;
            for end in edges {
                let missing: Vec<_> = span
                    .missing
                    .iter()
                    .copied()
                    .filter(|&i| through(i) <= left)
                    .collect();
                let revised = missing.len() != span.missing.len();
                if revised {
                    changed.push(left..end);
                }
                if !missing.is_empty() {
                    self.append(
                        left,
                        Span {
                            end,
                            missing,
                            revision: span.revision + u64::from(revised),
                        },
                    );
                }
                left = end;
            }
        }
        changed
    }
}

#[test]
fn restored_ranges_are_disjoint_and_reference_existing_sources() {
    let valid = |end: i64, missing: Vec<usize>| {
        let history: History = serde_json::from_value(json!({
            "0":{"end":end,"missing":missing,"revision":0},
            "2":{"end":4,"missing":[1],"revision":1}
        }))
        .unwrap();
        history.validate(2, 4)
    };
    assert!(valid(2, vec![0, 1]));
    assert!(!valid(3, vec![0]));
    assert!(!valid(0, vec![0]));
    assert!(!valid(1, vec![]));
    assert!(!valid(1, vec![2]));
}
