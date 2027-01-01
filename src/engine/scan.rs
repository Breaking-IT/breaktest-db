//! Physical column dependencies for projections with up to 64 fields.
//! Logical output order stays with each adapter. Column zero is time.
#[derive(Clone, Copy, Default)]
pub(super) struct Columns(u64);

impl Columns {
    pub(super) fn timed() -> Self {
        Self(1)
    }

    pub(super) fn require(&mut self, index: usize) {
        assert!(index < 64);
        self.0 |= 1u64 << index;
    }

    pub(super) fn include(&mut self, indices: &[usize]) {
        for &index in indices {
            self.require(index);
        }
    }

    pub(super) fn mask(self) -> u64 {
        self.0
    }

    pub(super) fn ordered(self) -> Vec<usize> {
        let mut bits = self.0;
        let mut indices = Vec::with_capacity(bits.count_ones() as usize);
        while bits != 0 {
            indices.push(bits.trailing_zeros() as usize);
            bits &= bits - 1;
        }
        indices
    }
}

#[test]
fn dependencies_are_sorted_and_unique_including_last_column() {
    let mut cols = Columns::timed();
    cols.include(&[63, 2, 1, 2, 0]);
    assert_eq!(cols.mask(), (1 << 63) | 7);
    assert_eq!(cols.ordered(), [0, 1, 2, 63]);
}

use super::selection::{Match, TimeRange};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Order {
    Storage,
    Ascending,
    Descending,
}

/// Bound source requirements. Adapters resolve logical field names and
/// types first, including dictionary-backed fields and required counts.
pub(super) enum Input {
    Key(usize),
    Output(usize),
    Observation(usize),
}

/// Dependencies of a two-stage scan. Predicates and group keys are
/// available before reading measures. Shared inputs need decoding once.
#[derive(Clone, Copy)]
pub(super) struct Projection {
    pub keys: Columns,
    pub output: Columns,
    pub raw: bool,
}

impl Projection {
    pub fn compile(inputs: impl IntoIterator<Item = Input>) -> Self {
        let mut plan = Self {
            keys: Columns::timed(),
            output: Columns::default(),
            raw: false,
        };
        for input in inputs {
            match input {
                Input::Key(col) => plan.keys.require(col),
                Input::Output(col) => plan.output.require(col),
                Input::Observation(col) => {
                    plan.raw = true;
                    plan.output.require(col);
                }
            }
        }
        plan
    }

    pub fn remaining(self) -> u64 {
        self.output.mask() & !self.keys.mask()
    }
    pub fn all(self) -> Columns {
        Columns(self.keys.mask() | self.output.mask())
    }
}

pub(super) enum Flow {
    Next,
    Stop,
    Cutoff(i64),
}

/// Time ticks remain in source units. Readers supply physical blocks lazily
/// and can expand an index page into their cursor without building a list.
pub(super) struct Plan {
    pub start: i64,
    pub end: Option<i64>,
    pub order: Order,
}

impl Plan {
    pub fn new(start: i64, end: impl Into<Option<i64>>, order: Order) -> Self {
        Self {
            start,
            end: end.into(),
            order,
        }
    }

    pub fn range(&self) -> TimeRange {
        TimeRange::new(self.start, self.end)
    }

    /// The bounds callback may reject a stream before accessing its index.
    /// A cutoff is legal only after an ordered consumer has filled its heap.
    #[inline]
    pub fn execute<C, B, E>(
        &mut self,
        cursor: &mut C,
        mut next: impl FnMut(&mut C) -> Option<B>,
        mut bounds: impl FnMut(&B) -> Option<(i64, i64)>,
        mut visit: impl FnMut(&mut C, B, Match, &Self) -> Result<Flow, E>,
    ) -> Result<bool, E> {
        while let Some(block) = next(cursor) {
            let Some((lo, hi)) = bounds(&block) else {
                continue;
            };
            let coverage = self.range().classify(lo, hi);
            if coverage == Match::None {
                continue;
            }
            match visit(cursor, block, coverage, self)? {
                Flow::Next => {}
                Flow::Stop => return Ok(false),
                Flow::Cutoff(t) => {
                    match self.order {
                        Order::Descending if t == i64::MAX => return Ok(false),
                        Order::Descending => self.start = self.start.max(t + 1),
                        Order::Ascending => self.end = Some(self.end.map_or(t, |end| end.min(t))),
                        Order::Storage => unreachable!("cutoff requires ordered scan"),
                    }
                    if self.end.is_some_and(|end| self.start >= end) {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}

#[test]
fn cutoffs_recheck_remaining_blocks_and_stop_is_immediate() {
    let mut plan = Plan::new(0, None, Order::Descending);
    let mut visited = vec![];
    let mut blocks = [(10, 20), (0, 10), (10, 30), (25, 40)].into_iter();
    let more = plan
        .execute(
            &mut blocks,
            Iterator::next,
            |b| Some(*b),
            |_, b, coverage, _| {
                visited.push(b);
                Ok::<_, ()>(if coverage == Match::All {
                    Flow::Cutoff(10)
                } else {
                    Flow::Stop
                })
            },
        )
        .unwrap();
    assert!(!more);
    assert_eq!(visited, [(10, 20), (10, 30)]);
    assert_eq!(blocks.next(), Some((25, 40)));
}

#[test]
fn overlapping_keys_and_measures_are_bound_once() {
    let plan = Projection::compile([Input::Key(2), Input::Output(2), Input::Observation(63)]);
    assert!(plan.raw);
    assert_eq!(plan.all().ordered(), [0, 2, 63]);
    assert_eq!(plan.remaining(), 1 << 63);
}

#[test]
fn ascending_cutoff_prunes_late_blocks_and_propagates_errors() {
    let mut plan = Plan::new(1, 100, Order::Ascending);
    let mut blocks = [(5, 9), (20, 30), (1, 8)].into_iter();
    let mut visited = vec![];
    let result = plan.execute(
        &mut blocks,
        Iterator::next,
        |b| Some(*b),
        |_, b, _, _| {
            visited.push(b);
            if b.0 == 1 {
                Err("decode")
            } else {
                Ok(Flow::Cutoff(7))
            }
        },
    );
    assert_eq!(result, Err("decode"));
    assert_eq!(visited, [(5, 9), (1, 8)]);
}
