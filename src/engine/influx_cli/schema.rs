//! Schema inference is independent of point order. Keep only the lowest
//! hashes per tag so inspecting a large high-cardinality export stays bounded.
use super::*;
use influxdb_line_protocol::{FieldValue, parse_lines};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};

#[derive(Default)]
pub(super) struct Schema {
    tables: BTreeMap<String, Table>,
    points: u64,
    missing: u64,
    hash: RandomState,
}
#[derive(Default)]
struct Table {
    tags: BTreeMap<String, Column>,
    fields: BTreeMap<String, Column>,
    rows: u64,
}
#[derive(Default)]
struct Column {
    kinds: BTreeSet<&'static str>,
    last_line: u64,
    seen: u64,
    hashes: BTreeSet<u64>,
    sampled: bool,
}

impl Column {
    fn observe(&mut self, row: u64, kind: &'static str) -> Result<()> {
        if row == self.last_line {
            return Err("duplicate key within a tag set or field set".into());
        }
        self.kinds.insert(kind);
        self.last_line = row;
        self.seen += 1;
        Ok(())
    }
    fn observe_tag(&mut self, hash: u64) {
        self.hashes.insert(hash);
        if self.hashes.len() > 256 {
            self.sampled = true;
            self.hashes.pop_last();
        }
    }
    fn cardinality(&self) -> u64 {
        if self.sampled {
            // The kth sorted uniform hash estimates the fraction k / cardinality.
            let fraction = *self.hashes.last().unwrap() as f64 / u64::MAX as f64;
            ((255.0 / fraction).round() as u64).clamp(257, self.seen)
        } else {
            self.hashes.len() as u64
        }
    }
}

fn column<'a>(map: &'a mut BTreeMap<String, Column>, key: &str) -> Result<&'a mut Column> {
    if key.is_empty() || key.len() > 1024 {
        return Err("empty key or key over 1024 bytes".into());
    }
    Ok(map.entry(key.to_owned()).or_default())
}

impl Schema {
    pub(super) fn add(&mut self, line: &str, precision: i64) -> Result<()> {
        let p = parse_lines(line)
            .next()
            .and_then(|r| r.ok())
            .ok_or("invalid line protocol")?;
        match p.timestamp {
            Some(t) if t < 0 || chrono::DateTime::from_timestamp(t / precision, 0).is_none() => {
                return Err("timestamp outside UTC calendar".into());
            }
            None => self.missing += 1,
            _ => {}
        }
        let name = p.series.measurement.as_str();
        if !valid(name) {
            return Err("measurement must be a dataset table name (1–64 lowercase letters, digits or underscores)".into());
        }
        let table = self.tables.entry(name.to_owned()).or_default();
        table.rows += 1;
        self.points += 1;
        for (k, v) in p.series.tag_set.into_iter().flatten() {
            if v.as_str().len() > 65536 {
                return Err("tag over 65536 bytes".into());
            }
            let col = column(&mut table.tags, k.as_str())?;
            col.observe(table.rows, "text")?;
            col.observe_tag(self.hash.hash_one(v.as_str()));
        }
        for (k, v) in p.field_set {
            let kind = match v {
                FieldValue::I64(_) => "int64",
                FieldValue::U64(_) => "uint64",
                FieldValue::Boolean(_) => "boolean",
                FieldValue::F64(v) if v.is_finite() => "float64",
                FieldValue::F64(_) => return Err("non-finite float".into()),
                FieldValue::String(v) if v.as_str().len() <= 65536 => "text",
                FieldValue::String(_) => return Err("text over 65536 bytes".into()),
            };
            column(&mut table.fields, k.as_str())?.observe(table.rows, kind)?;
        }
        if table.tags.len() + table.fields.len() > 63 {
            return Err("table exceeds 63 keys plus time".into());
        }
        if self.tables.len() > 64 {
            return Err("more than 64 measurements".into());
        }
        Ok(())
    }

    pub(super) fn report(self, opts: &Options) -> Result<Value> {
        if self.points == 0 {
            return Err("no line protocol points".into());
        }
        let mut profile = json!({"version":1,"lifecycle":"continuous",
            "settings":{"partition":"month","flush_ms":60000,"flush_rows":100000,"flush_bytes":8388608},
            "tables":{},"tags":{}});
        let mut route = json!({"dataset":opts.dataset,"token_env":opts.token_env,"tables":{}});
        let mut measurements = json!({});
        let mut conflicts = vec![];
        for (name, t) in self.tables {
            let mut used = BTreeSet::from(["time".to_owned()]);
            let mut columns = vec![json!(["time", format!("timestamp_{}", opts.unit), false])];
            let mut tags = vec![];
            let mut stats = vec![];
            let mut aliases = json!({"aliases_only":true,"tag_aliases":{},"field_aliases":{}});
            // Reserve unambiguous source names first. A generated suffix must
            // never steal the name of an existing column (for example radio_tag).
            let mut counts = BTreeMap::new();
            for key in t.tags.keys().chain(t.fields.keys()) {
                *counts.entry(base(opts.mode, key)).or_insert(0usize) += 1;
            }
            used.extend(
                counts
                    .iter()
                    .filter(|(_, count)| **count == 1)
                    .map(|(key, _)| key.clone()),
            );
            for (role, cols) in [("tag", t.tags), ("field", t.fields)] {
                for (key, col) in cols {
                    let mut target = base(opts.mode, &key);
                    let collision = counts[&target] > 1 || target == "time";
                    if collision {
                        let prefix = target;
                        target = unique(&mut used, &prefix, role);
                    }
                    if col.kinds.len() != 1 {
                        conflicts.push(json!({"table":name,"field":key,"types":col.kinds}));
                    }
                    let mut info = json!({"role":role,"key":key,"column":target,"missing":t.rows-col.seen,"collision":collision});
                    if role == "tag" {
                        tags.push(target.clone());
                        info["cardinality"] = json!(col.cardinality());
                        info["estimated"] = json!(col.sampled);
                    }
                    stats.push(info);
                    aliases[format!("{role}_aliases")][&key] = json!(target);
                    columns.push(json!([target, col.kinds.first().unwrap(), true]));
                }
            }
            if !tags.is_empty() {
                profile["tags"][&name] = json!(tags)
            }
            profile["tables"][&name] = json!(columns);
            route["tables"][&name] = aliases;
            measurements[&name] = json!({"points":t.rows,"keys":stats});
        }
        if profile.to_string().len() > 128 * 1024 {
            return Err("profile exceeds 128 KiB, split the export by measurement".into());
        }
        if !conflicts.is_empty() {
            // Never provide a usable profile with an arbitrary first type.
            profile = Value::Null;
            route = Value::Null;
        }
        Ok(
            json!({"measurements":measurements, "points":self.points,"missing_timestamps":self.missing,
            "type_conflicts":conflicts,"profile":profile,"routes":{(&opts.dataset):route}}),
        )
    }
}

// Invalid source keys still get a legal, explicit alias. No input key is dropped.
fn base(mode: NormalizeKeys, key: &str) -> String {
    mode.normalize(key)
        .chars()
        .take(64)
        .map(|c| {
            if c.is_ascii_lowercase() || c.is_ascii_digit() {
                c
            } else {
                '_'
            }
        })
        .collect()
}
fn unique(used: &mut BTreeSet<String>, prefix: &str, role: &str) -> String {
    let mut n = 1;
    loop {
        let suffix = if n == 1 {
            format!("_{role}")
        } else {
            format!("_{role}_{n}")
        };
        let candidate = format!(
            "{}{}",
            &prefix[..prefix.len().min(64 - suffix.len())],
            suffix
        );
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}
