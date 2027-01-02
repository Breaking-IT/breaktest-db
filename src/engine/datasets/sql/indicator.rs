//! SQL-only technical windows. One state per active partition. Missing values
//! neither consume periods nor reset history.
use super::*;

#[derive(Clone, Copy)]
pub(super) enum Indicator {
    Dema,
    Tema,
    Trix,
    Rsi,
    Cmo,
    Efficiency,
    Adaptive,
}
impl Indicator {
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "double_exponential_moving_average" => Self::Dema,
            "triple_exponential_moving_average" => Self::Tema,
            "triple_exponential_derivative" => Self::Trix,
            "relative_strength_index" => Self::Rsi,
            "chande_momentum_oscillator" => Self::Cmo,
            "kaufmans_efficiency_ratio" => Self::Efficiency,
            "kaufmans_adaptive_moving_average" => Self::Adaptive,
            _ => return None,
        })
    }
}
#[derive(Default)]
pub(super) struct State {
    count: usize,
    previous: f64,
    ema: [f64; 3],
    up: f64,
    down: f64,
    history: std::collections::VecDeque<f64>,
}
impl State {
    pub fn step(&mut self, kind: Indicator, n: usize, value: &Value) -> Result<Value> {
        use Indicator::*;
        let Some(x) = value.as_f64() else {
            return Ok(Value::Null);
        };
        let last = std::mem::replace(&mut self.previous, x);
        self.count += 1;
        let p = n as f64;
        if self.count == 1 {
            self.ema = [x; 3];
        }
        let result = match kind {
            Dema | Tema | Trix => {
                let old = self.ema[2];
                let mut y = x;
                for layer in &mut self.ema {
                    *layer += (y - *layer) * (2. / (p + 1.));
                    y = *layer;
                }
                let [a, b, c] = self.ema;
                match kind {
                    Dema => 2. * a - b,
                    Tema => 3. * (a - b) + c,
                    _ if self.count == 1 || old == 0. => return Ok(Value::Null),
                    _ => 100. * (c / old - 1.),
                }
            }
            Rsi | Cmo | Efficiency | Adaptive => {
                if self.count == 1 {
                    return Ok(Value::Null);
                }
                let d = x - last;
                if matches!(kind, Rsi) {
                    // Seed Wilder's smoothing with the first n changes.
                    let weight = 1. / (self.count - 1).min(n) as f64;
                    self.up += (d.max(0.) - self.up) * weight;
                    self.down += ((-d).max(0.) - self.down) * weight;
                } else {
                    if self.history.len() == n {
                        let drop = self.history.pop_front().unwrap();
                        self.up -= drop.max(0.);
                        self.down -= (-drop).max(0.);
                    }
                    self.history.push_back(d);
                    self.up += d.max(0.);
                    self.down += (-d).max(0.);
                }
                if self.count <= n {
                    self.ema[0] = x;
                    return Ok(Value::Null);
                }
                let total = self.up + self.down;
                let momentum = if total > 0. {
                    ((self.up - self.down) / total).clamp(-1., 1.)
                } else {
                    0.
                };
                match kind {
                    Rsi => 50. * (momentum + 1.),
                    Cmo => 100. * momentum,
                    Efficiency => momentum.abs(),
                    _ => {
                        let slow = 2. / 31.;
                        self.ema[0] +=
                            (x - self.ema[0]) * (slow + momentum.abs() * (2. / 3. - slow)).powi(2);
                        self.ema[0]
                    }
                }
            }
        };
        if !result.is_finite() {
            return Err("400 indicator overflow".into());
        }
        Ok(json!(result))
    }
}
