//! Ordered numeric transforms. SQL and native reads both supply time-sorted rows.
use super::*;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Difference,
    NonNegativeDifference,
    Increase,
    Derivative,
    NonNegativeDerivative,
    Elapsed,
    CumulativeSum,
    MovingAverage,
    ExponentialMovingAverage,
    RunningIntegral,
}

impl Kind {
    pub fn parse(name: &str) -> Option<Self> {
        use Kind::*;
        Some(match name {
            "difference" => Difference,
            "non_negative_difference" => NonNegativeDifference,
            "increase" => Increase,
            "derivative" => Derivative,
            "non_negative_derivative" => NonNegativeDerivative,
            "elapsed" => Elapsed,
            "cumulative_sum" => CumulativeSum,
            "moving_average" => MovingAverage,
            "exponential_moving_average" => ExponentialMovingAverage,
            "running_integral" => RunningIntegral,
            _ => return None,
        })
    }
    pub fn time_unit(self) -> bool {
        matches!(
            self,
            Self::Elapsed | Self::Derivative | Self::NonNegativeDerivative | Self::RunningIntegral
        )
    }
    pub fn period(self) -> bool {
        matches!(self, Self::MovingAverage | Self::ExponentialMovingAverage)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Transform {
    kind: Kind,
    unit_ns: i128,
    tick_ns: i128,
    period: usize,
}

impl Transform {
    pub fn bind(kind: Kind, ticks: i64, unit: Option<&str>, period: Option<usize>) -> Result<Self> {
        if unit.is_some() && !kind.time_unit()
            || kind.period() != period.is_some()
            || period.is_some_and(|n| !(1..=100_000).contains(&n))
        {
            return Err("400 invalid transform unit or period".into());
        }
        let unit_ns = if let Some(s) = unit {
            let at = s.bytes().take_while(u8::is_ascii_digit).count();
            let n = s[..at]
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or("400 positive transform unit required")?;
            let ns: i64 = match s[at..].trim() {
                "ns" => 1,
                "us" | "µs" => 1_000,
                "ms" => 1_000_000,
                "s" => 1_000_000_000,
                "m" => 60_000_000_000,
                "h" => 3_600_000_000_000,
                "d" => 86_400_000_000_000,
                "w" => 604_800_000_000_000,
                _ => return Err("400 unknown transform unit".into()),
            };
            i128::from(n) * i128::from(ns)
        } else if matches!(kind, Kind::Elapsed) {
            1
        } else {
            1_000_000_000
        };
        Ok(Self {
            kind,
            unit_ns,
            tick_ns: 1_000_000_000 / i128::from(ticks),
            period: period.unwrap_or(0),
        })
    }
}

#[derive(Default)]
pub(super) struct State {
    previous: Option<(i64, f64, Option<i128>)>,
    running: f64,
    values: std::collections::VecDeque<f64>,
}

impl State {
    pub fn step(&mut self, spec: Transform, time: i64, value: &Value) -> Result<Value> {
        use Kind::*;
        let Some(x) = value.as_f64() else {
            return Ok(Value::Null);
        };
        let integer = value
            .as_i64()
            .map(i128::from)
            .or_else(|| value.as_u64().map(i128::from));
        let prev = self.previous.replace((time, x, integer));
        let result = match spec.kind {
            CumulativeSum => {
                self.running += x;
                self.running
            }
            MovingAverage => {
                if self.values.len() == spec.period {
                    self.running -= self.values.pop_front().unwrap();
                }
                self.values.push_back(x);
                self.running += x;
                if self.values.len() < spec.period {
                    return Ok(Value::Null);
                }
                self.running / spec.period as f64
            }
            ExponentialMovingAverage => {
                self.running = if prev.is_none() {
                    x
                } else {
                    self.running + 2. / (spec.period as f64 + 1.) * (x - self.running)
                };
                self.running
            }
            _ => {
                let Some((t, y, old)) = prev else {
                    return Ok(Value::Null);
                };
                let nanos = (i128::from(time) - i128::from(t)) * spec.tick_ns;
                let dt = nanos as f64 / spec.unit_ns as f64;
                let diff = match (integer, old) {
                    (Some(a), Some(b)) => (a - b) as f64,
                    _ => x - y,
                };
                match spec.kind {
                    NonNegativeDifference | NonNegativeDerivative if diff < 0. => {
                        return Ok(Value::Null);
                    }
                    Difference | NonNegativeDifference => diff,
                    Increase => {
                        if diff < 0. {
                            x
                        } else {
                            diff
                        }
                    }
                    Derivative | NonNegativeDerivative if dt <= 0. => return Ok(Value::Null),
                    Derivative | NonNegativeDerivative => diff / dt,
                    Elapsed => (nanos / spec.unit_ns) as f64,
                    RunningIntegral => {
                        self.running += (x * 0.5 + y * 0.5) * dt;
                        self.running
                    }
                    _ => unreachable!(),
                }
            }
        };
        if !result.is_finite() {
            return Err("400 transform overflow".into());
        }
        Ok(json!(result))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    op: String,
    field: String,
    partition_by: Option<String>,
    unit: Option<String>,
    period: Option<usize>,
    #[serde(rename = "as")]
    alias: Option<String>,
}
pub(super) struct Bound {
    spec: Transform,
    col: usize,
    key: Option<usize>,
    pub label: String,
}
pub(super) fn compile(plan: &Plan, q: &Value, rollup: bool) -> Result<Vec<Bound>> {
    let Some(v) = q.get("transforms") else {
        return Ok(Vec::new());
    };
    let items = v
        .as_array()
        .filter(|a| !rollup && (1..=16).contains(&a.len()))
        .ok_or("400 expected 1..16 raw transforms")?;
    let mut result: Vec<Bound> = vec![];
    let index = |name: &str| {
        plan.columns
            .iter()
            .position(|(n, _)| n == name)
            .ok_or("400 unknown transform field")
    };
    for item in items {
        let s: Spec = serde_json::from_value(item.clone()).map_err(|_| "400 invalid transform")?;
        let kind = Kind::parse(&s.op).ok_or("400 unknown transform")?;
        let col = index(&s.field)?;
        if !matches!(
            plan.columns[col].1.as_str(),
            "integer"
                | "bigint"
                | "smallint"
                | "uint32"
                | "uint64"
                | "real"
                | "double precision"
                | "timestamp with time zone"
        ) {
            return Err("400 numeric transform field required".into());
        }
        let label = s.alias.unwrap_or_else(|| format!("{}_{}", s.op, s.field));
        if !valid(&label) || index(&label).is_ok() || result.iter().any(|b| b.label == label) {
            return Err("400 invalid or duplicate transform label".into());
        }
        result.push(Bound {
            spec: Transform::bind(kind, plan.time.0, s.unit.as_deref(), s.period)?,
            col,
            key: s.partition_by.as_deref().map(index).transpose()?,
            label,
        });
    }
    Ok(result)
}
impl Bound {
    pub fn apply(&self, rows: &mut [Row], plan: &Plan) -> Result<()> {
        let mut states = BTreeMap::<Option<Vec<u8>>, State>::new();
        let mut bytes = 0;
        for row in rows {
            let key = if let Some(k) = self.key {
                segments::cell(&row[k], &plan.columns[k].1)?
            } else {
                None
            };
            bytes += key.as_ref().map_or(0, Vec::len);
            if bytes > 32 << 20 {
                return Err("400 narrow transform partitions".into());
            }
            let v = states.entry(key).or_default().step(
                self.spec,
                row[0].as_i64().unwrap(),
                &row[self.col],
            )?;
            row.push(v);
        }
        Ok(())
    }
}
