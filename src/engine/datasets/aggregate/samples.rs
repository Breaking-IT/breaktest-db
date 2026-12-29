//! Raw-only measures. A field owns one vector of order statistics and one
//! time-ordered counter history per bucket, regardless of output count.
use super::*;

#[derive(serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Weight {
    interpolation: Interpolation,
    max_gap: u64,
}
#[derive(serde::Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Interpolation {
    Step,
    Linear,
}

pub(super) enum Samples {
    Weighted {
        options: Weight,
        outputs: Vec<(usize, bool)>,
        values: Vec<Vec<(i64, Option<f64>)>>,
    },
    Percentiles {
        ranks: Vec<(usize, usize)>,
        values: Vec<Vec<u64>>,
        kind: Kind,
    },
    Counter {
        outputs: Vec<(usize, bool)>,
        values: Vec<Vec<(i64, u64)>>,
        float: bool,
    },
    Conditional {
        bit: u64,
        op: Op,
        fraction: bool,
        percentile: Option<Box<Samples>>,
    },
    Moments(Vec<(usize, bool, bool)>),
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Signed,
    Unsigned,
    Float,
}

// Map each type reversibly to an unsigned sort key. In particular, never
// round an integer through a double or allocate a JSON number per sample.
const SIGN: u64 = 1 << 63;
impl Kind {
    fn from_type(ty: &str) -> Self {
        match ty {
            "uint32" | "uint64" => Self::Unsigned,
            "real" | "double precision" => Self::Float,
            _ => Self::Signed,
        }
    }

    fn encode(self, v: &Value) -> Result<u64> {
        Ok(match self {
            Self::Signed => v.as_i64().ok_or("503 invalid integer")? as u64 ^ SIGN,
            Self::Unsigned => v.as_u64().ok_or("503 invalid unsigned integer")?,
            Self::Float => {
                let x = v.as_f64().ok_or("503 invalid float")?.to_bits();
                if x & SIGN == 0 { x ^ SIGN } else { !x }
            }
        })
    }
    fn decode(self, k: u64) -> Value {
        match self {
            Self::Signed => json!((k ^ SIGN) as i64),
            Self::Unsigned => json!(k),
            Self::Float => json!(f64::from_bits(if k & SIGN == 0 { !k } else { k ^ SIGN })),
        }
    }
}

fn append<T>(buckets: &mut Vec<Vec<T>>, slot: usize, x: T, bytes: &mut usize) -> Result<()> {
    *bytes += std::mem::size_of::<T>();
    if *bytes > MAX_PAYLOAD {
        return Err(LIMIT.into());
    }
    if buckets.len() <= slot {
        buckets.resize_with(slot + 1, Vec::new);
    }
    buckets[slot].push(x);
    Ok(())
}

pub(super) fn integer(v: &Value) -> Option<i128> {
    v.as_i64()
        .map(i128::from)
        .or_else(|| v.as_u64().map(i128::from))
}

fn set(metrics: &mut [Metric], id: usize, slot: usize, value: Value) -> Result<()> {
    if value.is_null() {
        return Err("400 aggregate result overflow".into());
    }
    let s = &mut metrics[id].states[slot];
    s.count = 1;
    s.selected = value;
    Ok(())
}

impl Samples {
    pub(super) fn conditional(
        plan: &Plan,
        name: &str,
        conditions: &mut Vec<(usize, filters::Test)>,
        predicate: &Value,
        rank: Option<&Value>,
    ) -> Result<Self> {
        let op = match name {
            "count" | "fraction" => Count,
            "sum" => Sum,
            "min" => Min,
            "max" => Max,
            "avg" => Avg,
            "percentile" => Sample,
            _ => return Err("400 unsupported conditional aggregate".into()),
        };
        let mut cols = vec![];
        let (_, test) =
            filters::filters(plan, Some(&json!([predicate])), &mut cols, false)?.remove(0);
        let id = conditions
            .iter()
            .position(|(col, other)| *col == cols[0] && other.same(&test))
            .unwrap_or_else(|| {
                conditions.push((cols[0], test));
                conditions.len() - 1
            });
        Ok(Self::Conditional {
            bit: 1u64 << id,
            op,
            fraction: name == "fraction",
            percentile: if op == Sample {
                Self::parse(name, rank, 0)?.map(Box::new)
            } else {
                None
            },
        })
    }

    pub(super) fn parse(name: &str, arg: Option<&Value>, id: usize) -> Result<Option<Self>> {
        let p = match name {
            "integral" | "time_weighted_avg" => {
                let options: Weight =
                    serde_json::from_value(arg.ok_or("400 missing interpolation")?.clone())
                        .map_err(|_| "400 expected interpolation and max_gap")?;
                if options.max_gap == 0 {
                    return Err("400 max_gap must be positive".into());
                }
                return Ok(Some(Self::Weighted {
                    options,
                    outputs: vec![(id, name == "integral")],
                    values: vec![],
                }));
            }
            "percentile" => arg
                .and_then(Value::as_u64)
                .filter(|&p| p <= 100)
                .ok_or("400 percentile requires 0..100")?,
            "median" | "p50" => 50,
            "p90" => 90,
            "p95" => 95,
            "p99" => 99,
            "increase" | "counter_rate" => {
                return Ok(Some(Self::Counter {
                    outputs: vec![(id, name == "counter_rate")],
                    values: vec![],
                    float: false,
                }));
            }
            "variance" | "variance_sample" | "stddev" | "stddev_sample" => {
                return Ok(Some(Self::Moments(vec![(
                    id,
                    name.ends_with("_sample"),
                    name.starts_with("stddev"),
                )])));
            }
            _ => return Ok(None),
        };
        Ok(Some(Self::Percentiles {
            ranks: vec![(p as usize, id)],
            values: vec![],
            kind: Kind::Signed,
        }))
    }

    // Only the owner participates in the scan. Other metrics still have
    // output slots, populated by the owner after the last block.
    pub(super) fn register(
        mut self,
        ty: &str,
        fields: &[usize],
        metrics: &mut [Metric],
    ) -> Option<Box<Self>> {
        match &mut self {
            Self::Conditional {
                percentile: Some(inner),
                ..
            } => {
                if let Self::Percentiles { ranks, kind, .. } = inner.as_mut() {
                    ranks[0].1 = metrics.len();
                    *kind = Kind::from_type(ty);
                }
            }
            Self::Percentiles { kind, .. } => {
                *kind = Kind::from_type(ty);
            }
            Self::Counter { float, .. } => *float = matches!(ty, "real" | "double precision"),
            _ => {}
        }
        for &id in fields {
            match (metrics[id].samples.as_deref_mut(), &self) {
                (
                    Some(Self::Weighted {
                        options, outputs, ..
                    }),
                    Self::Weighted {
                        options: b,
                        outputs: extra,
                        ..
                    },
                ) if options == b => {
                    outputs.extend(extra);
                    return None;
                }
                (
                    Some(Self::Conditional {
                        bit: a,
                        percentile: Some(owner),
                        ..
                    }),
                    Self::Conditional {
                        bit: b,
                        percentile: Some(next),
                        ..
                    },
                ) if a == b => {
                    if let (
                        Self::Percentiles { ranks, .. },
                        Self::Percentiles { ranks: extra, .. },
                    ) = (owner.as_mut(), next.as_ref())
                    {
                        ranks.extend(extra);
                        ranks.sort_unstable();
                        return None;
                    }
                }
                (Some(Self::Percentiles { ranks, .. }), Self::Percentiles { ranks: extra, .. }) => {
                    ranks.extend(extra);
                    ranks.sort_unstable();
                    return None;
                }
                (Some(Self::Moments(outputs)), Self::Moments(extra)) => {
                    outputs.extend(extra);
                    return None;
                }
                (Some(Self::Counter { outputs, .. }), Self::Counter { outputs: extra, .. }) => {
                    outputs.extend(extra);
                    return None;
                }
                _ => {}
            }
        }
        Some(Box::new(self))
    }

    pub(super) fn push(
        &mut self,
        slot: usize,
        t: i64,
        v: &Value,
        bytes: &mut usize,
        state: &mut State,
        float: bool,
        matches: u64,
    ) -> Result<()> {
        match self {
            Self::Weighted { values, .. } => append(values, slot, (t, v.as_f64()), bytes),
            _ if v.is_null() => Ok(()),
            Self::Conditional {
                bit,
                op,
                fraction,
                percentile,
                ..
            } => {
                if *fraction {
                    state.time += 1;
                }
                if matches & *bit == 0 {
                    return Ok(());
                }
                if let Some(inner) = percentile {
                    return inner.push(slot, t, v, bytes, state, float, matches);
                }
                state.add(*op, float, t, v, bytes)
            }
            Self::Percentiles { values, kind, .. } => append(values, slot, kind.encode(v)?, bytes),
            Self::Counter { values, float, .. } => {
                let bits = if *float {
                    v.as_f64()
                        .filter(|x| *x >= 0.)
                        .ok_or("400 negative counter")?
                        .to_bits()
                } else {
                    v.as_u64().ok_or("400 negative counter")?
                };
                append(values, slot, (t, bits), bytes)
            }
            Self::Moments(_) => {
                // Center in integer space first. Welford then sees the exact
                // distance between adjacent readings even near u64::MAX.
                let x = if let Some(n) = integer(v) {
                    if state.count == 0 {
                        state.integer = n;
                    }
                    (n - state.integer) as f64
                } else {
                    v.as_f64().ok_or("503 invalid float")?
                };
                state.count += 1;
                let delta = x - state.float;
                state.float += delta / state.count as f64;
                state.prefix += delta * (x - state.float);
                Ok(())
            }
        }
    }

    pub(super) fn finish<'a>(
        self,
        owner: usize,
        slots: impl Iterator<Item = (&'a (i64, crate::Row), &'a usize)>,
        metrics: &mut [Metric],
        seconds: impl Fn(i64) -> f64,
        ticks: f64,
    ) -> Result<()> {
        match self {
            Self::Weighted {
                options,
                outputs,
                mut values,
            } => {
                for (slot, bucket) in values.iter_mut().enumerate() {
                    bucket.sort_unstable_by_key(|x| x.0);
                    let mut area = 0.;
                    let mut duration = 0u64;
                    for pair in bucket.windows(2) {
                        let [(t, a), (u, b)] = [pair[0], pair[1]];
                        let dt = u.abs_diff(t);
                        if dt == 0 && a != b {
                            return Err("400 conflicting samples at same timestamp".into());
                        }
                        let (Some(a), Some(b)) = (a, b) else { continue };
                        if dt == 0 || dt > options.max_gap {
                            continue;
                        }
                        let height = match options.interpolation {
                            Interpolation::Step => a,
                            Interpolation::Linear => a * 0.5 + b * 0.5,
                        };
                        duration += dt;
                        area += height * (dt as f64 / ticks);
                    }
                    if duration > 0 {
                        for &(id, integral) in &outputs {
                            set(
                                metrics,
                                id,
                                slot,
                                json!(if integral {
                                    area
                                } else {
                                    area / (duration as f64 / ticks)
                                }),
                            )?;
                        }
                    }
                }
            }
            Self::Percentiles {
                ranks,
                mut values,
                kind,
            } => {
                for (slot, bucket) in values.iter_mut().enumerate() {
                    if bucket.is_empty() {
                        continue;
                    }
                    // Ranks are ordered. Each selection leaves all higher
                    // ranks in the suffix, including ties at the pivot.
                    let mut lo = 0;
                    for &(p, id) in &ranks {
                        let rank = (bucket.len() * p).div_ceil(100).saturating_sub(1);
                        if rank >= lo {
                            bucket[lo..].select_nth_unstable(rank - lo);
                            lo = rank + 1;
                        }
                        set(metrics, id, slot, kind.decode(bucket[rank]))?;
                    }
                }
            }
            Self::Conditional {
                op,
                fraction,
                percentile,
                ..
            } => {
                if let Some(inner) = percentile {
                    return inner.finish(owner, slots, metrics, seconds, ticks);
                }
                let m = &mut metrics[owner];
                for state in &mut m.states {
                    state.selected = if fraction {
                        if state.time == 0 {
                            continue;
                        }
                        json!(state.count as f64 / state.time as f64)
                    } else {
                        state.result(op, m.float)?
                    };
                    state.count = 1;
                }
            }
            Self::Moments(outputs) => {
                for slot in 0..metrics[owner].states.len() {
                    let state = &metrics[owner].states[slot];
                    let (count, m2) = (state.count, state.prefix);
                    for &(id, sample, sqrt) in &outputs {
                        let denominator = count.saturating_sub(u64::from(sample));
                        if denominator == 0 {
                            metrics[id].states[slot].count = 0;
                            continue;
                        }
                        let variance = m2 / denominator as f64;
                        set(
                            metrics,
                            id,
                            slot,
                            json!(if sqrt { variance.sqrt() } else { variance }),
                        )?;
                    }
                }
            }
            Self::Counter {
                outputs,
                mut values,
                float,
            } => {
                let mut previous = std::collections::HashMap::new();
                for ((time, key), &slot) in slots {
                    let Some(bucket) = values.get_mut(slot).filter(|v| !v.is_empty()) else {
                        continue;
                    };
                    bucket.sort_by_key(|v| v.0);
                    let last = previous.entry(key).or_insert(bucket[0].1);
                    let mut total = 0u128;
                    let mut sum = 0.;
                    for &(_, n) in bucket.iter() {
                        if float {
                            let (a, b) = (f64::from_bits(*last), f64::from_bits(n));
                            sum += if b < a { b } else { b - a };
                        } else {
                            total += u128::from(n.checked_sub(*last).unwrap_or(n));
                        }
                        *last = n;
                    }
                    if !float {
                        sum = total as f64;
                    }
                    for &(id, rate) in &outputs {
                        set(
                            metrics,
                            id,
                            slot,
                            json!(if rate { sum / seconds(*time) } else { sum }),
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}
