//! Stream dense JSON rows into the same validated representation as `prepare`.
//! Serde still owns the JSON grammar and integer conversion. Anything requiring
//! normalization, unescaping, null offsets or general object handling goes back
//! to the regular decoder before there are any side effects.
use super::{Column, Plan, Prepared};
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use std::collections::BTreeMap;
use std::fmt;

pub(in crate::engine::datasets) fn dense_json(
    plans: &BTreeMap<String, Plan>,
    bytes: &[u8],
    monthly: bool,
) -> Option<(String, Prepared, usize, Option<String>)> {
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let parsed = decoder.deserialize_map(Append { plans, monthly }).ok()?;
    decoder.end().ok()?;
    Some(parsed)
}

struct Append<'a> {
    plans: &'a BTreeMap<String, Plan>,
    monthly: bool,
}

impl<'de> Visitor<'de> for Append<'_> {
    type Value = (String, Prepared, usize, Option<String>);

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a table and its rows")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut id = None;
        let mut key = map.next_key::<&str>()?;
        if key == Some("request_id") {
            id = Some(map.next_value::<String>()?);
            key = map.next_key::<&str>()?;
        }
        if key != Some("table") {
            return Err(M::Error::custom("table first"));
        }
        let name = map.next_value::<&str>()?;
        let plan = self
            .plans
            .get(name)
            .ok_or_else(|| M::Error::custom("table"))?;
        let mut key = map.next_key::<&str>()?;
        if key == Some("request_id") && id.is_none() {
            id = Some(map.next_value::<String>()?);
            key = map.next_key::<&str>()?;
        }
        if key != Some("rows") {
            return Err(M::Error::custom("rows"));
        }
        let mut columns = Vec::with_capacity(plan.columns.len() - 1);
        for (_, kind) in &plan.columns[1..] {
            let stride = match kind.as_str() {
                "text" => 0,
                "integer" => 4,
                "bigint" => 8,
                _ => return Err(M::Error::custom("unsupported column")),
            };
            columns.push(Column {
                stride,
                ..Column::default()
            });
        }
        let mut rows = Rows {
            plan,
            monthly: self.monthly,
            day: None,
            period: 0,
            // Compact {"name":[...]}, with each row accounting for a comma
            // in lieu of the closing array bracket. See wal::binary::json_size.
            logical: name.len() + 6,
            batch: Prepared {
                columns,
                rows: Vec::new(),
            },
        };
        map.next_value_seed(&mut rows)?;
        let mut key = map.next_key::<&str>()?;
        if key == Some("request_id") && id.is_none() {
            id = Some(map.next_value::<String>()?);
            key = map.next_key::<&str>()?;
        }
        if rows.batch.rows.is_empty() || key.is_some() {
            return Err(M::Error::custom("expected only table and nonempty rows"));
        }
        Ok((name.to_owned(), rows.batch, rows.logical, id))
    }
}

struct Rows<'a> {
    plan: &'a Plan,
    monthly: bool,
    day: Option<i64>,
    period: u32,
    logical: usize,
    batch: Prepared,
}

impl<'de> DeserializeSeed<'de> for &mut Rows<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for &mut Rows<'_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("rows")
    }
    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
        while seq.next_element_seed(Row(self))?.is_some() {}
        Ok(())
    }
}

struct Row<'a, 'b>(&'a mut Rows<'b>);

impl<'de> DeserializeSeed<'de> for Row<'_, '_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}

fn digits(x: i64) -> usize {
    x.unsigned_abs().max(1).ilog10() as usize + 1 + usize::from(x < 0)
}

impl<'de> Visitor<'de> for Row<'_, '_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a dense row")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut row: S) -> Result<(), S::Error> {
        let out = self.0;
        let invalid = || S::Error::custom("invalid dense row");
        if out.batch.rows.len() == 65536 {
            return Err(invalid());
        }
        let tick = row
            .next_element::<i64>()?
            .filter(|&t| t >= 0)
            .ok_or_else(invalid)?;
        let day = tick / (out.plan.time.0 * 86400);
        if out.day != Some(day) {
            out.period = out
                .plan
                .time
                .period(tick, out.monthly)
                .map_err(S::Error::custom)?;
            out.day = Some(day);
        }
        let mut cost = 8 + 4 * out.batch.columns.len();
        out.logical += 2 + out.plan.columns.len() + digits(tick);
        for column in &mut out.batch.columns {
            if column.stride == 0 {
                let text = row.next_element::<&str>()?.ok_or_else(invalid)?;
                if text.len() > 65536 {
                    return Err(invalid());
                }
                // A borrowed str cannot contain JSON escapes.
                column.data.extend_from_slice(text.as_bytes());
                column.ends.push(column.data.len() as u32);
                out.logical += text.len() + 2;
                cost += text.len();
            } else {
                let x = row.next_element::<i64>()?.ok_or_else(invalid)?;
                if column.stride == 4 {
                    let x = i32::try_from(x).map_err(|_| invalid())?;
                    column.data.extend_from_slice(&x.to_be_bytes());
                } else {
                    column.data.extend_from_slice(&x.to_be_bytes());
                }
                out.logical += digits(x);
                cost += column.stride;
            }
        }
        // serde_json checks for ']' when this visitor returns, rejecting
        // extra cells, trailing commas and partial rows.
        out.batch.rows.push((out.period, tick, cost));
        Ok(())
    }
}
