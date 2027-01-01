//! Translate Influx tag and field namespaces to the table's column slots.
use super::*;
use std::borrow::Cow;
use std::collections::HashMap;

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NormalizeKeys {
    #[default]
    None,
    HyphenToUnderscore,
    SnakeCase,
}

impl NormalizeKeys {
    pub(crate) fn normalize(self, key: &str) -> Cow<'_, str> {
        match self {
            Self::None => Cow::Borrowed(key),
            Self::HyphenToUnderscore if key.contains('-') => Cow::Owned(key.replace('-', "_")),
            Self::HyphenToUnderscore => Cow::Borrowed(key),
            Self::SnakeCase => {
                if !key.bytes().any(|b| b.is_ascii_uppercase() || b == b'-') {
                    return Cow::Borrowed(key);
                }
                let mut out = String::with_capacity(key.len());
                let mut chars = key.chars().peekable();
                let mut prev = '_';
                while let Some(c) = chars.next() {
                    if c.is_ascii_uppercase()
                        && (prev.is_ascii_lowercase()
                            || prev.is_ascii_digit()
                            || (prev.is_ascii_uppercase()
                                && chars.peek().is_some_and(char::is_ascii_lowercase)))
                    {
                        out.push('_');
                    }
                    out.push(if c == '-' {
                        '_'
                    } else {
                        c.to_ascii_lowercase()
                    });
                    prev = c;
                }
                Cow::Owned(out)
            }
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::engine::datasets) enum Collision {
    #[default]
    Error,
    Suffix,
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(in crate::engine::datasets) struct Mapping {
    aliases: BTreeMap<String, String>,
    tag_aliases: BTreeMap<String, String>,
    field_aliases: BTreeMap<String, String>,
    string_fallback: BTreeMap<String, String>,
    aliases_only: bool,
    drop_unknown: bool,
    ignore_keys: BTreeSet<String>,
    normalize_keys: Option<NormalizeKeys>,
    collision: Option<Collision>,
    extra: Option<String>,
    extra_tag_prefix: Option<String>,
    coerce: bool,
    // Dataset schemas are fixed for the lifetime of a route. Replacing the
    // routes file drops these plans together with the old configuration.
    #[serde(skip)]
    compiled: OnceLock<Result<Compiled>>,
}

#[derive(Clone)]
struct Compiled {
    columns: HashMap<String, usize>,
    aliases: [HashMap<String, usize>; 2],
    suffixes: HashMap<String, [usize; 2]>,
    normalize: NormalizeKeys,
    extra: Option<usize>,
    measurement: Option<usize>,
    string_fallback: Vec<Option<usize>>,
}

impl Mapping {
    fn compile(&self, plan: &Plan, name: &str, route: &Route) -> Result<Compiled> {
        let mut columns = HashMap::with_capacity(plan.columns.len());
        for (i, (name, _)) in plan.columns.iter().enumerate() {
            columns.insert(name.clone(), i);
        }
        let extra = columns
            .get(self.extra.as_deref().unwrap_or("influx_extra"))
            .copied()
            .filter(|&i| plan.columns[i].1 == "json");
        if self.drop_unknown && extra.is_some() {
            return Err("503 drop_unknown conflicts with overflow column".into());
        }
        if self.ignore_keys.iter().any(String::is_empty) {
            return Err("503 empty ignored key".into());
        }
        if (self.extra.is_some() || self.extra_tag_prefix.is_some()) && extra.is_none() {
            return Err("503 invalid overflow column".into());
        }
        if self
            .extra_tag_prefix
            .as_ref()
            .is_some_and(|s| s.len() > 64 || s.is_empty())
        {
            return Err("503 invalid overflow prefix".into());
        }
        let text_slot = |key: &str| {
            columns
                .get(key)
                .copied()
                .filter(|&j| j != 0 && Some(j) != extra && plan.columns[j].1 == "text")
        };
        let measurement = if route.default_table.as_deref() == Some(name)
            && let Some(key) = &route.measurement_column
        {
            Some(text_slot(key).ok_or("503 invalid measurement column")?)
        } else {
            None
        };
        if route.capture_measurement
            && (plan.time.0 != 1_000_000_000 || plan.columns[0].0 != "time")
        {
            return Err("503 dynamic Influx routing requires a time column in nanoseconds".into());
        }
        // Fallback keys are target columns after aliasing and normalization.
        // Leave the vector unallocated on ordinary routes.
        let mut string_fallback = Vec::new();
        if !self.string_fallback.is_empty() {
            string_fallback.resize(plan.columns.len(), None);
            for (source, target) in &self.string_fallback {
                let Some(&j) = columns.get(source) else {
                    return Err("503 invalid string fallback source".into());
                };
                if j == 0
                    || Some(j) == extra
                    || !matches!(
                        plan.columns[j].1.as_str(),
                        "bigint" | "uint64" | "double precision" | "decimal"
                    )
                {
                    return Err("503 invalid string fallback source".into());
                }
                let destination = text_slot(target)
                    .filter(|&k| Some(k) != measurement)
                    .ok_or("503 invalid string fallback destination")?;
                string_fallback[j] = Some(destination);
            }
        }
        let mut aliases = [HashMap::new(), HashMap::new()];
        for (role, specific) in [&self.tag_aliases, &self.field_aliases]
            .into_iter()
            .enumerate()
        {
            for (key, target) in self.aliases.iter().chain(specific) {
                let Some(&j) = columns.get(target) else {
                    return Err("503 invalid alias destination".into());
                };
                if key.is_empty() || j == 0 || Some(j) == extra {
                    return Err("503 invalid alias destination".into());
                }
                aliases[role].insert(key.clone(), j);
            }
        }
        // Choose by schema rather than by keys present on the current line.
        // Sparse points must use the same columns as full points.
        let mut suffixes = HashMap::new();
        if self.collision.unwrap_or(route.collision) == Collision::Suffix {
            for (name, &j) in &columns {
                if let Some(base) = name.strip_suffix("_tag")
                    && let Some(&k) = columns.get(&format!("{base}_field"))
                {
                    if columns.contains_key(base) {
                        return Err("503 ambiguous suffix columns".into());
                    }
                    suffixes.insert(base.to_owned(), [j, k]);
                }
            }
        }
        Ok(Compiled {
            columns,
            measurement,
            string_fallback,
            aliases,
            suffixes,
            extra,
            normalize: self.normalize_keys.unwrap_or(route.normalize_keys),
        })
    }
}

/// Normalize only keys that need it. Cache positive lookups for the request,
/// bounded independently of client-supplied key cardinality.
pub(super) struct Mapper<'a> {
    plan: &'a Plan,
    mapping: Option<(&'a Mapping, &'a Compiled)>,
    extra: Option<usize>,
    capture_measurement: bool,
    normalized: [HashMap<String, usize>; 2],
}

impl<'a> Mapper<'a> {
    pub(super) fn new(plan: &'a Plan, name: &str, route: Option<&'a Route>) -> Result<Self> {
        let (mapping, extra) = if let Some(r) = route {
            let m = r.tables.get(name).ok_or("403 measurement not allowed")?;
            let c = m
                .compiled
                .get_or_init(|| m.compile(plan, name, r))
                .as_ref()
                .map_err(Clone::clone)?;
            (Some((m, c)), c.extra)
        } else {
            (
                None,
                plan.columns
                    .iter()
                    .position(|(n, t)| n == "influx_extra" && t == "json"),
            )
        };
        Ok(Self {
            plan,
            mapping,
            extra,
            capture_measurement: route.is_some_and(|r| r.capture_measurement),
            normalized: Default::default(),
        })
    }

    fn lookup(&mut self, role: usize, key: &str) -> Option<usize> {
        let Some((m, c)) = self.mapping else {
            return self.plan.columns.iter().position(|(name, _)| name == key);
        };
        if let Some(&j) = c.aliases[role].get(key) {
            return Some(j);
        }
        if m.aliases_only || key.len() > 64 {
            return None;
        }
        if let Some(&j) = c.columns.get(key) {
            return Some(j);
        }
        if let Some(&j) = self.normalized[role].get(key) {
            return Some(j);
        }
        let name = c.normalize.normalize(key);
        let j = c
            .suffixes
            .get(name.as_ref())
            .map(|pair| pair[role])
            .or_else(|| c.columns.get(name.as_ref()).copied())?;
        if self.normalized[role].len() < 128 {
            self.normalized[role].insert(key.to_owned(), j);
        }
        Some(j)
    }

    pub(super) fn fill<'b>(
        &mut self,
        row: &mut Row,
        line: &'b influxdb_line_protocol::ParsedLine<'_>,
        catch_all: bool,
    ) -> Result<usize> {
        // Reserve the original measurement before resolving any user keys.
        if catch_all && let Some(j) = self.mapping.and_then(|(_, c)| c.measurement) {
            row[j] = Value::from(line.series.measurement.as_str());
        }
        let mut other = serde_json::Map::new();
        let mut dropped = BTreeSet::new();
        let mut put = |tag: bool, k: &'b str, mut v: Value| -> Result<()> {
            let role = usize::from(!tag);
            if let Some(mut j) = self.lookup(role, k) {
                // A quoted field is distinct from a tag and from an integer
                // converted to decimal text. Check the final slot in either
                // field order so an existing state is never overwritten.
                if !tag
                    && v.is_string()
                    && let Some((_, c)) = self.mapping
                    && let Some(&Some(target)) = c.string_fallback.get(j)
                {
                    j = target;
                }
                if j == 0 || Some(j) == self.extra || !row[j].is_null() {
                    return Err("400 reserved or duplicate key".into());
                }
                if let Some((m, _)) = self.mapping {
                    let kind = self.plan.columns[j].1.as_str();
                    if kind == "decimal" && v.is_number() {
                        v = Value::String(v.to_string());
                    } else if m.coerce {
                        coerce(&mut v, kind);
                    }
                }
                row[j] = v;
            } else {
                if !tag
                    && self.mapping.is_some_and(|(m, _)| {
                        m.extra_tag_prefix
                            .as_deref()
                            .is_some_and(|prefix| !prefix.is_empty() && k.starts_with(prefix))
                    })
                    && self.capture_measurement
                {
                    return Err("400 field uses reserved tag prefix".into());
                }
                if self
                    .mapping
                    .is_some_and(|(m, _)| m.drop_unknown || m.ignore_keys.contains(k))
                {
                    if !dropped.insert((tag, k)) {
                        return Err("400 unknown or duplicate key".into());
                    }
                    return Ok(());
                }
                let prefix = self
                    .mapping
                    .and_then(|(m, _)| m.extra_tag_prefix.as_deref())
                    .filter(|_| tag);
                if self.extra.is_none()
                    || other
                        .insert(
                            prefix.map_or_else(|| k.to_owned(), |p| format!("{p}{k}")),
                            v,
                        )
                        .is_some()
                {
                    return Err("400 unknown or duplicate key".into());
                }
            }
            Ok(())
        };
        for (k, v) in line.series.tag_set.iter().flatten() {
            put(true, k.as_str(), Value::from(v.as_str()))?;
        }
        for (k, v) in &line.field_set {
            let value = match v {
                FieldValue::I64(x) => Value::from(*x),
                FieldValue::U64(x) => Value::from(*x),
                FieldValue::F64(x) if x.is_finite() => Value::from(*x),
                FieldValue::F64(_) => return Err("400 non-finite value".into()),
                FieldValue::Boolean(x) => Value::from(*x),
                FieldValue::String(x) => Value::from(x.as_str()),
            };
            put(false, k.as_str(), value)?;
        }
        if let Some(j) = self.extra
            && (!other.is_empty() || self.mapping.is_some_and(|(m, _)| m.extra.is_some()))
        {
            row[j] = Value::Object(other);
        }
        Ok(dropped.len())
    }
}

// Convert only well-formed values. Keep unconvertible input unchanged so the
// dataset's ordinary type/range validation rejects the whole batch.
fn coerce(value: &mut Value, kind: &str) {
    match kind {
        "bigint" | "integer" | "smallint" => {
            if let Some(n) = value.as_str().and_then(|s| s.parse::<i64>().ok()) {
                *value = n.into();
            } else if value.is_f64()
                && let Some(n) = value.as_f64()
                && n.fract() == 0.
                && (i64::MIN as f64..-(i64::MIN as f64)).contains(&n)
            {
                *value = (n as i64).into();
            }
        }
        "double precision" | "real" => {
            if let Some(n) = value
                .as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|n| n.is_finite())
            {
                *value = n.into();
            }
        }
        "boolean" => {
            if let Some(s) = value.as_str() {
                if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("t") || s == "1" {
                    *value = true.into();
                } else if s.eq_ignore_ascii_case("false") || s.eq_ignore_ascii_case("f") || s == "0"
                {
                    *value = false.into();
                }
            }
        }
        "text" if !value.is_string() => {
            *value = Value::String(match value {
                Value::Bool(true) => "True".into(),
                Value::Bool(false) => "False".into(),
                _ => value.to_string(),
            });
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_uses_wire_type_and_post_alias_slot_before_coercion() {
        let profile: Profile = serde_json::from_value(json!({
            "version":1,"lifecycle":"continuous",
            "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
            "tables":{"events":[["time","timestamp_us",false],["source","text",true],
                ["bytes","decimal",true],["alarm","text",true],["signal","int64",true]]}
        }))
        .unwrap();
        let plan = profile.compile().unwrap().remove("events").unwrap();
        let route: Route = serde_json::from_value(json!({
            "default_table":"events", "measurement_column":"source",
            "tables":{"events":{"coerce":true, "field_aliases":{"count":"bytes"},
                "string_fallback":{"bytes":"alarm","signal":"alarm"}}}
        }))
        .unwrap();
        let mut mapper = Mapper::new(&plan, "events", Some(&route)).unwrap();
        let mut read = |s: &str| -> Result<Value> {
            let mut row = vec![Value::Null; plan.columns.len()];
            mapper.fill(&mut row, &parse_lines(s).next().unwrap().unwrap(), true)?;
            Ok(Value::Array(row))
        };
        assert_eq!(
            read(r#"outlet count=18446744073709551615u,signal="42""#).unwrap(),
            json!([null, "outlet", "18446744073709551615", "42", null])
        );
        assert_eq!(
            read(r#"outlet,signal=42 count="11""#).unwrap(),
            json!([null, "outlet", null, "11", 42])
        );
        for fields in [
            r#"count="a",alarm="b""#,
            r#"alarm="b",count="a""#,
            r#"count="a",signal="b""#,
        ] {
            assert!(read(&format!("outlet {fields}")).is_err());
        }
    }
}

#[cfg(feature = "influx-query")]
pub(crate) struct QueryLayout {
    pub table: String,
    pub measurement: String,
    pub tags: BTreeMap<String, String>,
    pub fields: BTreeMap<String, String>,
    pub extra: Option<String>,
    pub prefix: String,
    pub legacy: bool,
}

#[cfg(feature = "influx-query")]
impl QueryLayout {
    pub(crate) fn legacy() -> Self {
        let identity = |names: &[&str]| {
            names
                .iter()
                .map(|&name| (name.into(), name.into()))
                .collect()
        };
        Self {
            table: "samples".into(),
            measurement: "unit".into(),
            tags: identity(&["domain", "entity_id", "friendly_name"]),
            fields: identity(&["state", "value"]),
            extra: Some("attributes".into()),
            prefix: "tag:".into(),
            legacy: true,
        }
    }

    pub(super) fn from_route(route: &Route) -> Result<Self> {
        let bad = "503 non-reversible Influx query mapping";
        let table = route.default_table.as_ref().ok_or(bad)?;
        let measurement = route.measurement_column.as_ref().ok_or(bad)?;
        let m = route.tables.get(table).ok_or(bad)?;
        let prefix = m.extra_tag_prefix.clone().unwrap_or_default();
        let mut columns = BTreeSet::from(["time"]);
        if !route.capture_measurement
            || !m.aliases_only
            || !m.aliases.is_empty()
            || !m.string_fallback.is_empty()
            || m.coerce
            || (m.extra.is_some() && prefix.is_empty())
            || !columns.insert(measurement)
            || m.tag_aliases
                .values()
                .chain(m.field_aliases.values())
                .chain(&m.extra)
                .any(|c| !columns.insert(c))
        {
            return Err(bad.into());
        }
        Ok(Self {
            table: table.clone(),
            measurement: measurement.clone(),
            tags: m.tag_aliases.clone(),
            fields: m.field_aliases.clone(),
            extra: m.extra.clone(),
            prefix,
            legacy: false,
        })
    }
}
