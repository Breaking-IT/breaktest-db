//! One UTC boundary per civil midnight. All scans share this bounded table.
use super::*;
use jiff::{Timestamp, tz};

pub(super) fn boundaries(name: &str, start: i64, end: i64, ticks: i64) -> Result<Arc<Vec<i64>>> {
    // The bundled zones are one read-only blob. Only the requested zone is
    // read and parsed, so processes without calendar queries pay nothing.
    let zone = tz::TimeZoneDatabase::bundled()
        .get(name)
        .map_err(|_| "400 invalid IANA timezone")?;
    let mut date = Timestamp::from_second(start.div_euclid(ticks))
        .map(|t| zone.to_datetime(t).date())
        .map_err(|_| "400 calendar start out of range")?;
    let mut edges = Vec::new();
    loop {
        let midnight = date.to_datetime(jiff::civil::Time::midnight());
        // The first occurrence of a repeated midnight starts the day.
        let offset = match zone.to_ambiguous_timestamp(midnight).offset() {
            tz::AmbiguousOffset::Unambiguous { offset } => offset,
            tz::AmbiguousOffset::Fold { before, .. } => before,
            tz::AmbiguousOffset::Gap { .. } => {
                return Err("400 timezone has nonexistent midnight".into());
            }
        };
        let tick = offset
            .to_timestamp(midnight)
            .map_err(|_| "400 calendar end out of range")?
            .as_second()
            .checked_mul(ticks)
            .ok_or("400 calendar boundary overflow")?;
        edges.push(tick);
        if tick >= end {
            return Ok(Arc::new(edges));
        }
        if edges.len() > 100_000 {
            return Err(LIMIT.into());
        }
        date = date
            .tomorrow()
            .map_err(|_| "400 calendar end out of range")?;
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

#[test]
fn boundaries_follow_transitions_and_future_rules() {
    let days = |zone: &str, start: i64, end: i64| boundaries(zone, start, end, 1);
    // Amsterdam: 23 hours in March 2025, 25 in October, and the same
    // recurring rule well beyond the explicit transitions in the database.
    for (start, hours) in [(1743289200i64, 23), (1761429600, 25), (2531948400, 23)] {
        let end = start + hours * 3600;
        assert_eq!(
            **days("Europe/Amsterdam", start, end).unwrap(),
            [start, end]
        );
    }
    // Havana repeats midnight on 2024-11-03. Sao Paulo skipped it on 2018-11-04.
    assert_eq!(
        **days("America/Havana", 1730606400, 1730606401).unwrap(),
        [1730606400, 1730696400]
    );
    assert!(days("America/Sao_Paulo", 1541214000, 1541300400).is_err());
    assert!(days("Europe/Nowhere", 0, 1).is_err());
}
