//! One UTC boundary per civil midnight. All scans share this bounded table.
use super::*;
use chrono::TimeZone;

pub(super) fn boundaries(name: &str, start: i64, end: i64, ticks: i64) -> Result<Arc<Vec<i64>>> {
    let tz = name
        .parse::<chrono_tz::Tz>()
        .map_err(|_| "400 invalid IANA timezone")?;
    let mut date = chrono::DateTime::from_timestamp(start.div_euclid(ticks), 0)
        .ok_or("400 calendar start out of range")?
        .with_timezone(&tz)
        .date_naive();
    let mut edges = Vec::new();
    loop {
        let local = date.and_hms_opt(0, 0, 0).unwrap();
        let midnight = tz
            .from_local_datetime(&local)
            .earliest()
            .ok_or("400 timezone has nonexistent midnight")?;
        let tick = midnight
            .timestamp()
            .checked_mul(ticks)
            .ok_or("400 calendar boundary overflow")?;
        edges.push(tick);
        if tick >= end {
            return Ok(Arc::new(edges));
        }
        if edges.len() > 100_000 {
            return Err(LIMIT.into());
        }
        date = date.succ_opt().ok_or("400 calendar end out of range")?;
    }
}

impl Query<'_> {
    pub(super) fn upper(&self, lower: i64) -> i64 {
        if let Some(edges) = &self.days {
            return edges[edges.partition_point(|&t| t <= lower)];
        }
        lower.saturating_add(self.interval)
    }
    pub(super) fn describe(&self, plan: &mut Value) {
        if let Some(zone) = &self.zone {
            plan["calendar"] = json!("day");
            plan["timezone"] = json!(zone);
            plan.as_object_mut().unwrap().remove("bucket_interval");
        }
    }
}

#[test]
fn negative_fractional_second_starts_on_previous_day() {
    assert_eq!(
        &**boundaries("UTC", -1, 1, 1000).unwrap(),
        &[-86_400_000, 0, 86_400_000]
    );
}
