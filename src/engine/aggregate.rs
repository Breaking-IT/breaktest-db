//! Numeric reductions shared by dataset scans, persisted rollups and run
//! histograms. Callers handle nulls, units and wire-specific empty results.

#[derive(Default)]
pub(super) struct Summary<T> {
    pub count: u64,
    pub sum: T,
    pub min: T,
    pub max: T,
    // Float rollups can continue a previous sum in physical order. The
    // extrema and count above always describe just this fragment.
    pub prior: u64,
}

impl<T: Copy + PartialOrd + std::ops::AddAssign> Summary<T> {
    #[inline]
    pub fn push(&mut self, value: T) {
        self.add(value, value, 1);
    }

    #[inline]
    fn add(&mut self, value: T, contribution: T, weight: u64) {
        self.sum += contribution;
        // Strict comparisons preserve the first zero's sign on ties.
        if self.count == 0 || value < self.min {
            self.min = value;
        }
        if self.count == 0 || value > self.max {
            self.max = value;
        }
        self.count += weight;
    }
}

impl Summary<i128> {
    // Block lengths fit in u32, so even i32::MIN repeated across the
    // entire block fits in a signed 64-bit lane. Widen before combining.
    pub fn dense_i32(values: &[i32]) -> Self {
        debug_assert!(values.len() <= u32::MAX as usize);
        let mut sum = 0i64;
        let mut min = i32::MAX;
        let mut max = i32::MIN;
        for &x in values {
            sum += i64::from(x);
            min = min.min(x);
            max = max.max(x);
        }
        Self {
            count: values.len() as u64,
            sum: i128::from(sum),
            min: i128::from(min),
            max: i128::from(max),
            prior: 0,
        }
    }

    pub fn histogram(bins: impl Iterator<Item = (i32, u64)>) -> Self {
        let mut result = Self::default();
        for (value, n) in bins {
            if n != 0 {
                let x = i128::from(value);
                result.add(x, x * i128::from(n), n);
            }
        }
        result
    }
}

#[inline]
pub(super) fn average(sum: f64, count: u64) -> Option<f64> {
    (count != 0).then(|| sum / count as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_and_individual_samples_agree() {
        let bins = [(i32::MIN, 2), (0, 0), (i32::MAX, 3)];
        let weighted = Summary::histogram(bins.into_iter());
        let mut plain = Summary::default();
        for (x, n) in bins {
            for _ in 0..n {
                plain.push(i128::from(x));
            }
        }
        let fields =
            |s: Summary<i128>| (s.count, s.sum, s.min, s.max, average(s.sum as f64, s.count));
        assert_eq!(fields(weighted), fields(plain));
        assert_eq!(average(0., 0), None);
        let wide = Summary::histogram([(i32::MAX, u64::MAX)].into_iter());
        assert_eq!(wide.sum, i128::from(i32::MAX) * i128::from(u64::MAX));
    }

    #[test]
    fn dense_signed_block_widens_before_summing() {
        let block = [i32::MIN; 8192];
        let s = Summary::dense_i32(&block);
        assert_eq!(s.count, 8192);
        assert_eq!(s.sum, 8192 * i128::from(i32::MIN));
        assert_eq!((s.min, s.max), (i128::from(i32::MIN), i128::from(i32::MIN)));
    }

    #[test]
    fn tied_extrema_keep_first_sign() {
        let mut s = Summary::<f64>::default();
        s.push(-0.);
        s.push(0.);
        assert!(s.min.is_sign_negative() && s.max.is_sign_negative());
    }
}

/// Block-local partial reductions. The slot hint selects a lane, never
/// determines identity. Flush collisions before loading the next group's
/// running state so that non-associative sums retain their input order.
pub(super) struct GroupBuffer<K, V, const N: usize> {
    lanes: [Option<(K, V)>; N],
}

impl<K: Eq + Copy, V, const N: usize> GroupBuffer<K, V, N> {
    pub fn new() -> Self {
        Self {
            lanes: std::array::from_fn(|_| None),
        }
    }

    #[inline]
    pub fn get(&mut self, hint: usize, key: K, load: impl FnOnce(Option<(K, V)>) -> V) -> &mut V {
        let lane = &mut self.lanes[hint % N];
        if lane.as_ref().is_none_or(|(current, _)| *current != key) {
            let value = load(lane.take());
            *lane = Some((key, value));
        }
        &mut lane.as_mut().unwrap().1
    }

    pub fn finish(self, mut flush: impl FnMut(K, V)) {
        for (key, value) in self.lanes.into_iter().flatten() {
            flush(key, value);
        }
    }
}

#[test]
fn colliding_groups_resume_in_input_order() {
    let mut groups = GroupBuffer::<usize, Summary<f64>, 2>::new();
    let mut sums = [0.; 3];
    for (key, x) in [(0, 1e16), (2, 5.), (0, -1e16), (1, 3.), (0, 1.)] {
        groups
            .get(key, key, |old| {
                if let Some((id, s)) = old {
                    sums[id] = s.sum;
                }
                Summary {
                    sum: sums[key],
                    ..Default::default()
                }
            })
            .push(x);
    }
    groups.finish(|id, s| sums[id] = s.sum);
    assert_eq!(sums, [1., 3., 5.]);
}
