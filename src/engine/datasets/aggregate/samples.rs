//! Raw-only measures. A field owns one vector of order statistics and one
//! time-ordered counter history per bucket, regardless of output count.
use super::*;

pub(super) enum Samples {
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
    Stddev,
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
    pub(super) fn parse(name: &str, arg: Option<&Value>, id: usize) -> Result<Option<Self>> {
        let p = match name {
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
            "stddev" => return Ok(Some(Self::Stddev)),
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
            Self::Percentiles { kind, .. } => {
                *kind = match ty {
                    "uint32" | "uint64" => Kind::Unsigned,
                    "real" | "double precision" => Kind::Float,
                    _ => Kind::Signed,
                }
            }
            Self::Counter { float, .. } => *float = matches!(ty, "real" | "double precision"),
            _ => {}
        }
        for &id in fields {
            match (metrics[id].samples.as_deref_mut(), &self) {
                (Some(Self::Percentiles { ranks, .. }), Self::Percentiles { ranks: extra, .. }) => {
                    ranks.extend(extra);
                    ranks.sort_unstable();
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
    ) -> Result<()> {
        if v.is_null() {
            return Ok(());
        }
        match self {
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
            Self::Stddev => {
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
        seconds: f64,
    ) -> Result<()> {
        match self {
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
            Self::Stddev => {
                for s in &mut metrics[owner].states {
                    if s.count > 0 {
                        s.selected = json!((s.prefix / s.count as f64).sqrt());
                        if s.selected.is_null() {
                            return Err("400 aggregate result overflow".into());
                        }
                    }
                }
            }
            Self::Counter {
                outputs,
                mut values,
                float,
            } => {
                let mut previous = std::collections::HashMap::new();
                for ((_, key), &slot) in slots {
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
                            json!(if rate { sum / seconds } else { sum }),
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}
