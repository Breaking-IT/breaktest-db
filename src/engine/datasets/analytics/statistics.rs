//! Raw-only numeric measures. Reuse the selector payload slot so ordinary
//! aggregates do not pay for a sample vector or per-bucket allocation.
use super::*;

#[derive(Default)]
pub(super) enum Payload {
    #[default]
    Empty,
    Selected(Value),
    Samples(Vec<f64>),
    Sorted(Vec<f64>),
    Distribution(Box<Distribution>),
    Moments {
        mean: f64,
        m2: f64,
    },
}

// One bounded array shared by all ranks of a signed integer column.
// Pending values outside the dense domain keep the ordinary sample budget.
#[derive(Default)]
pub(super) struct Distribution {
    bins: Vec<u64>,
    outside: Vec<f64>,
}

impl Distribution {
    fn quantile(&mut self, count: u64, p: f64) -> f64 {
        self.outside.sort_unstable_by(f64::total_cmp);
        let below = self.outside.partition_point(|&v| v < 0.) as u64;
        let dense = count - self.outside.len() as u64;
        let at = |i: u64| {
            if i < below {
                return self.outside[i as usize];
            }
            if i - below >= dense {
                return self.outside[(i - dense) as usize];
            }
            let mut rank = i - below;
            for (value, &weight) in self.bins.iter().enumerate() {
                if rank < weight {
                    return value as f64;
                }
                rank -= weight;
            }
            unreachable!("rank exceeds distribution")
        };
        let pos = (count - 1) as f64 * p;
        let fraction = pos.fract();
        at(pos.floor() as u64) * (1. - fraction) + at(pos.ceil() as u64) * fraction
    }
}

impl Op {
    pub(super) fn raw(self) -> bool {
        matches!(
            self,
            First | Last | MinTime | MaxTime | Median | Percentile { .. } | Moments { .. }
        )
    }
}

impl State {
    pub(super) fn set_distribution(&mut self, bins: Vec<u64>) {
        self.payload = Payload::Distribution(Box::new(Distribution {
            bins,
            outside: Vec::new(),
        }));
    }

    fn observe(&mut self, op: Op, time: i64, value: f64, budget: &mut Budget) -> Result<()> {
        match op {
            Median | Percentile { .. } => {
                if let Payload::Distribution(d) = &mut self.payload
                    && (0.0..65536.0).contains(&value)
                {
                    let index = value as usize;
                    if d.bins.len() <= index {
                        d.bins.resize((index + 1).next_power_of_two(), 0);
                    }
                    d.bins[index] += 1;
                    self.count += 1;
                    return Ok(());
                }
                if matches!(op, Percentile { .. }) {
                    budget.samples += 1;
                    if budget.samples > 1_000_000 {
                        return Err(
                            "400 narrow percentile query (one million numeric samples)".into()
                        );
                    }
                }
                if matches!(self.payload, Payload::Empty) {
                    self.payload = Payload::Samples(Vec::new())
                }
                let xs = match &mut self.payload {
                    Payload::Samples(xs) => xs,
                    Payload::Distribution(d) => &mut d.outside,
                    _ => unreachable!(),
                };
                // Charge capacity, including spare slots, against the same
                // query-wide budget as variable-length FIRST/LAST results.
                if xs.len() == xs.capacity() {
                    let growth = xs.capacity().max(1);
                    budget.bytes += growth * size_of::<f64>();
                    if budget.bytes > MAX_PAYLOAD {
                        return Err(LIMIT.into());
                    }
                    xs.reserve_exact(growth);
                }
                xs.push(value);
            }
            Moments { .. } => {
                if self.count == 0 {
                    self.payload = Payload::Moments { mean: 0., m2: 0. }
                }
                let Payload::Moments { mean, m2 } = &mut self.payload else {
                    unreachable!()
                };
                let delta = value - *mean;
                *mean += delta / (self.count + 1) as f64;
                *m2 += delta * (value - *mean);
            }
            MinTime | MaxTime => {
                if self.count == 0
                    || (op == MinTime && value < self.float)
                    || (op == MaxTime && value > self.float)
                    || (value == self.float && time < self.time)
                {
                    self.time = time;
                    self.float = value;
                }
            }
            _ => unreachable!(),
        }
        self.count += 1;
        Ok(())
    }

    pub(super) fn observe_float(
        &mut self,
        op: Op,
        time: i64,
        x: f64,
        budget: &mut Budget,
    ) -> Result<()> {
        if matches!(op, First | Last) {
            return self.add(op, true, time, &Value::from(x), budget);
        }
        self.observe(op, time, x, budget)
    }

    pub(super) fn observe_int(
        &mut self,
        op: Op,
        time: i64,
        x: i128,
        budget: &mut Budget,
    ) -> Result<()> {
        match op {
            MinTime | MaxTime => {
                if self.count == 0
                    || (op == MinTime && x < self.integer)
                    || (op == MaxTime && x > self.integer)
                    || (x == self.integer && time < self.time)
                {
                    self.time = time;
                    self.integer = x;
                }
                self.count += 1;
                Ok(())
            }
            Moments { .. } => {
                // Center before converting large counters to floating point.
                if self.count == 0 {
                    self.integer = x;
                }
                self.observe(op, time, (x - self.integer) as f64, budget)
            }
            _ => self.observe(op, time, x as f64, budget),
        }
    }

    pub(super) fn moments(&mut self, values: &[f64]) {
        let (mut mean, mut m2) = match self.payload {
            Payload::Moments { mean, m2 } => (mean, m2),
            Payload::Empty => (0., 0.),
            _ => unreachable!(),
        };
        let mut count = self.count;
        for &x in values {
            if x.is_nan() {
                continue;
            }
            count += 1;
            let delta = x - mean;
            mean += delta / count as f64;
            m2 += delta * (x - mean);
        }
        self.count = count;
        self.payload = Payload::Moments { mean, m2 };
    }

    pub(super) fn raw_result(&mut self, op: Op) -> Result<Value> {
        if matches!(op, MinTime | MaxTime) {
            return Ok(json!(self.time));
        }
        let fraction = if let Percentile { fraction, sorted } = op {
            if sorted && let Payload::Samples(xs) = &mut self.payload {
                xs.sort_unstable_by(f64::total_cmp);
                self.payload = Payload::Sorted(std::mem::take(xs));
            }
            fraction
        } else {
            0.5
        };
        let value = match &mut self.payload {
            Payload::Selected(value) => return Ok(value.take()),
            Payload::Samples(xs) => quantile(xs, fraction, false),
            Payload::Sorted(xs) => quantile(xs, fraction, true),
            Payload::Distribution(d) => d.quantile(self.count, fraction),
            Payload::Moments { m2, .. } => {
                let Moments { sample, root } = op else {
                    unreachable!()
                };
                let divisor = self.count - u64::from(sample);
                if divisor == 0 {
                    return Ok(Value::Null);
                }
                let v = *m2 / divisor as f64;
                if root { v.sqrt() } else { v }
            }
            Payload::Empty => unreachable!(),
        };
        if !value.is_finite() {
            return Err("400 aggregate result overflow".into());
        }
        Ok(json!(value))
    }
}

fn quantile(values: &mut [f64], p: f64, sorted: bool) -> f64 {
    let pos = (values.len() - 1) as f64 * p;
    let frac = pos.fract();
    let lo = pos.floor() as usize;
    let (a, b) = if sorted {
        (values[lo], values[pos.ceil() as usize])
    } else {
        let (_, v, above) = values.select_nth_unstable_by(lo, f64::total_cmp);
        let next = if frac == 0. {
            *v
        } else {
            above.iter().copied().min_by(f64::total_cmp).unwrap_or(*v)
        };
        (*v, next)
    };
    a * (1. - frac) + b * frac
}

#[test]
fn large_integer_ranks_share_counts_and_interpolate_across_gaps() {
    let mut state = State {
        count: 100_000_000,
        ..State::default()
    };
    state.set_distribution(vec![0, 50_000_000, 45_000_000, 0, 0, 0, 0, 0, 0, 5_000_000]);
    for (p, expected) in [(0., 1.), (0.50, 1.5), (0.95, 2.35), (0.99, 9.), (1., 9.)] {
        let value = state
            .raw_result(Percentile {
                fraction: p,
                sorted: true,
            })
            .unwrap();
        assert!((value.as_f64().unwrap() - expected).abs() < 1e-6);
    }
    let Payload::Distribution(d) = state.payload else {
        panic!()
    };
    assert_eq!(d.bins.len(), 10);
    assert!(d.outside.is_empty());
}

#[test]
fn median_respects_shared_budget_before_growing() {
    let mut state = State::default();
    let mut bytes = Budget {
        bytes: MAX_PAYLOAD - size_of::<f64>(),
        samples: 0,
    };
    state.observe_float(Median, 0, 1., &mut bytes).unwrap();
    assert_eq!(bytes.bytes, MAX_PAYLOAD);
    assert_eq!(
        state.observe_float(Median, 1, 2., &mut bytes).unwrap_err(),
        LIMIT
    );
    assert_eq!(state.count, 1);
}

#[test]
fn moments_do_not_retain_samples() {
    let mut state = State::default();
    let mut bytes = Budget::default();
    let op = Moments {
        sample: false,
        root: false,
    };
    for i in 0..100_000 {
        state
            .observe_int(op, i, i128::from(u64::MAX) - i128::from(i % 2), &mut bytes)
            .unwrap();
    }
    assert_eq!(bytes.bytes, 0);
    assert_eq!(state.raw_result(op).unwrap(), json!(0.25));
}
