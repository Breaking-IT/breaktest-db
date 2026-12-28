//! One UTC boundary per civil midnight. All scans share this bounded table.
use super::*;
use jiff::{
    Timestamp,
    tz::{AmbiguousOffset, TimeZoneDatabase},
};
use std::sync::LazyLock;

// A bundled IANA database decodes only the requested zone, without eagerly
// relocating every IANA zone's static transition table into each DB process.
static ZONES: LazyLock<TimeZoneDatabase> = LazyLock::new(TimeZoneDatabase::bundled);

pub(super) fn boundaries(name: &str, start: i64, end: i64, ticks: i64) -> Result<Arc<Vec<i64>>> {
    let tz = ZONES.get(name).map_err(|_| "400 invalid IANA timezone")?;
    if tz.is_unknown() {
        return Err("400 invalid IANA timezone".into());
    }
    let mut date = Timestamp::from_second(start.div_euclid(ticks))
        .map_err(|_| "400 calendar start out of range")?
        .to_zoned(tz.clone())
        .date();
    let mut edges = Vec::new();
    loop {
        let local = date.at(0, 0, 0, 0);
        let midnight = tz.to_ambiguous_timestamp(local);
        if matches!(midnight.offset(), AmbiguousOffset::Gap { .. }) {
            return Err("400 timezone has nonexistent midnight".into());
        }
        let tick = midnight
            .earlier()
            .map_err(|_| "400 calendar boundary out of range")?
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
fn folded_midnight_uses_earliest_instant() {
    assert_eq!(
        &**boundaries("America/Havana", 1_730_606_400, 1_730_696_400, 1).unwrap(),
        &[1_730_606_400, 1_730_696_400]
    );
    // Starting at the later copy of midnight still uses the first boundary.
    assert_eq!(
        &**boundaries("America/Havana", 1_730_610_000, 1_730_696_400, 1).unwrap(),
        &[1_730_606_400, 1_730_696_400]
    );
}

#[test]
fn skipped_civil_day_does_not_silently_shift() {
    assert!(boundaries("Pacific/Apia", 1_325_152_800, 1_325_239_200, 1).is_err());
}

#[test]
fn fractional_utc_offset_preserves_exact_boundary() {
    assert_eq!(
        &**boundaries("Asia/Kathmandu", 1_704_046_500, 1_704_132_900, 1).unwrap(),
        &[1_704_046_500, 1_704_132_900]
    );
    assert!(boundaries("Invalid/Nonexistent", 0, 1, 1).is_err());
}
