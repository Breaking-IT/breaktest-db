//! Preserve the declared tick width. Convert API bounds only, never persisted samples.
use super::{Result, Value};

#[derive(Clone, Copy)]
pub(super) struct Time(pub i64);
impl Time {
    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "timestamp_s" => Ok(Self(1)),
            "timestamp_ms" => Ok(Self(1000)),
            "timestamp_us" => Ok(Self(1_000_000)),
            "timestamp_ns" => Ok(Self(1_000_000_000)),
            _ => Err("400 invalid timestamp type".into()),
        }
    }
    pub fn micros(self, us: i64) -> Result<i64> {
        let scaled = i128::from(us) * i128::from(self.0);
        if scaled % 1_000_000 != 0 {
            return Err("400 timestamp not representable in table ticks".into());
        }
        i64::try_from(scaled / 1_000_000).map_err(|_| "400 timestamp overflow".into())
    }
    pub fn bounds(self, q: &Value) -> Result<(i64, i64, Option<i64>)> {
        let legacy = q.get("start_us").is_some() || q.get("end_us").is_some();
        if legacy && (q.get("start").is_some() || q.get("end").is_some())
            || q.get("interval").is_some() && q.get("interval_us").is_some()
        {
            return Err("400 ambiguous timestamp units".into());
        }
        let bound = |name: &str| -> Result<i64> {
            let key = if legacy {
                format!("{name}_us")
            } else {
                name.to_string()
            };
            let n = q[&key].as_i64().ok_or_else(|| format!("400 {key}"))?;
            if legacy { self.micros(n) } else { Ok(n) }
        };
        let (start, end) = (bound("start")?, bound("end")?);
        if start < 0 || end <= start {
            return Err("400 invalid time range".into());
        }
        let width = if let Some(v) = q.get("interval_us") {
            Some(self.micros(v.as_i64().ok_or("400 interval_us")?)?)
        } else {
            q.get("interval")
                .map(|v| v.as_i64().ok_or("400 interval"))
                .transpose()?
        };
        Ok((start, end, width))
    }
    pub fn period(self, t: i64, monthly: bool) -> Result<u32> {
        use chrono::Datelike;
        let dt = chrono::DateTime::from_timestamp(t / self.0, 0)
            .ok_or("400 timestamp outside UTC calendar")?;
        Ok((dt.year() as u32) * 100 + if monthly { dt.month() } else { 0 })
    }
}
