//! Generate missing buckets only for observed series. Bounds and cell
//! budgets are checked before allocating any dense output.
use super::*;

pub(super) enum Fill {
    Constant(Value),
    Previous,
    Linear,
}
pub(super) struct Gaps {
    first: i64,
    width: i64,
    count: usize,
    dims: usize,
    defaults: Row,
    previous: bool,
    linear: bool,
}
impl Gaps {
    pub fn new(q: &Value, dims: usize, mode: Option<Fill>) -> Result<Self> {
        let start = q["start"].as_i64().unwrap();
        let end = q["end"].as_i64().unwrap();
        let width = q["interval"].as_i64().unwrap();
        let origin = q["origin"].as_i64().unwrap_or(0);
        let first =
            start - (i128::from(start) - i128::from(origin)).rem_euclid(i128::from(width)) as i64;
        let count = (i128::from(end) - 1 - i128::from(first)) / i128::from(width) + 1;
        if end == i64::MAX || count > 100_000 {
            return Err("400 gap filling needs a finite end and at most 100000 buckets".into());
        }
        let mut defaults: Row = q["aggregates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| {
                if mode.is_none() && m[0] == "count" {
                    json!(0)
                } else {
                    Value::Null
                }
            })
            .collect();
        let linear = matches!(mode, Some(Fill::Linear));
        let previous = matches!(mode, Some(Fill::Previous));
        if let Some(Fill::Constant(v)) = mode {
            defaults.fill(v)
        }
        let result = Self {
            first,
            width,
            count: count as usize,
            dims,
            defaults,
            previous,
            linear,
        };
        result.check(1)?;
        Ok(result)
    }
    fn check(&self, series: usize) -> Result<()> {
        let rows = self.count.saturating_mul(series);
        if rows > 100_000 || rows.saturating_mul(self.dims + 1 + self.defaults.len()) > 500_000 {
            return Err("400 narrow gap-fill range or reduce series".into());
        }
        Ok(())
    }
    pub fn apply(self, rows: &mut Vec<Value>) -> Result<()> {
        let mut series = BTreeMap::<Vec<u8>, (Row, Vec<Value>)>::new();
        if self.dims == 0 {
            series.insert(vec![], (vec![], vec![]));
        }
        let mut bytes = 0;
        for row in rows.drain(..) {
            let dims = &row.as_array().unwrap()[1..1 + self.dims];
            let key = if self.dims == 0 {
                vec![]
            } else {
                serde_json::to_vec(dims).map_err(storage)?
            };
            if !series.contains_key(&key) {
                self.check(series.len() + 1)?;
                bytes += key.len().saturating_mul(self.count);
                if bytes > 32 << 20 {
                    return Err("400 gap-fill payload too large".into());
                }
            }
            series
                .entry(key)
                .or_insert_with(|| (dims.to_vec(), vec![]))
                .1
                .push(row);
        }
        let mut output = Vec::with_capacity(series.len() * self.count);
        for (dims, points) in series.into_values() {
            let mut last: Option<usize> = None;
            let mut observed = points.into_iter().peekable();
            let mut fill = &self.defaults[..];
            let mut previous;
            let mut extra = 0;
            for k in 0..self.count {
                let time = (i128::from(self.first) + k as i128 * i128::from(self.width)) as i64;
                if observed.peek().is_some_and(|p| p[0] == time) {
                    let row = observed.next().unwrap();
                    if self.previous {
                        previous = row.as_array().unwrap()[1 + self.dims..].to_vec();
                        fill = &previous;
                        extra = serde_json::to_vec(fill).map_err(storage)?.len();
                    }
                    last = Some(output.len());
                    output.push(row);
                } else {
                    bytes += extra;
                    if bytes > 32 << 20 {
                        return Err("400 gap-fill payload too large".into());
                    }
                    let mut row = vec![json!(time)];
                    row.extend_from_slice(&dims);
                    if self.linear
                        && let (Some(i), Some(right)) = (last, observed.peek())
                    {
                        let left = &output[i];
                        let a = left[0].as_i64().unwrap();
                        let b = right[0].as_i64().unwrap();
                        let ratio = (i128::from(time) - i128::from(a)) as f64
                            / (i128::from(b) - i128::from(a)) as f64;
                        for j in 1 + self.dims..1 + self.dims + fill.len() {
                            row.push(match (left[j].as_f64(), right[j].as_f64()) {
                                (Some(x), Some(y)) => json!(x * (1. - ratio) + y * ratio),
                                _ => Value::Null,
                            });
                        }
                    } else {
                        row.extend_from_slice(fill);
                    }
                    output.push(Value::Array(row));
                }
            }
        }
        output.sort_by_key(|r| r[0].as_i64());
        *rows = output;
        Ok(())
    }
}
