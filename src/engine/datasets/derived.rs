//! Optional materialized windows. Raw input remains authoritative. Each
//! checkpoint follows a durable flush of every destination in its window.
use super::*;
use bigdecimal::BigDecimal;
use std::str::FromStr;
use std::sync::atomic::{AtomicI64, Ordering};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    start_us: i64,
    width_us: i64,
    delay_us: i64,
    rules: Vec<Rule>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    source: String,
    target: String,
    #[serde(default)]
    matches: BTreeMap<String, String>,
    #[serde(default)]
    present: Option<String>,
    #[serde(default)]
    dimensions: Vec<String>,
    metrics: Vec<(Operation, String)>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Min,
    Max,
    Avg,
    Delta,
}

pub(super) struct Windows {
    cfg: Config,
    next: AtomicI64,
    retry: AtomicI64,
    pub error: Mutex<Option<String>>,
}

fn column(plan: &Plan, name: &str) -> Result<usize> {
    plan.columns
        .iter()
        .position(|(n, _)| n == name)
        .ok_or_else(|| format!("503 unknown window field {name}"))
}

fn integer(kind: &str) -> bool {
    matches!(
        kind,
        "smallint" | "integer" | "bigint" | "uint32" | "uint64"
    )
}

fn numeric(kind: &str) -> bool {
    integer(kind) || matches!(kind, "real" | "double precision" | "decimal")
}

impl Windows {
    pub fn open(root: &Path, plans: &BTreeMap<String, Plan>) -> Result<Option<Self>> {
        let file = root.join("windows.json");
        if !file.try_exists().map_err(storage)? {
            return Ok(None);
        }
        let cfg: Config =
            serde_json::from_slice(&fs::read(file).map_err(storage)?).map_err(storage)?;
        let mut targets = BTreeSet::new();
        if cfg.width_us < 1_000_000
            || cfg.start_us < 0
            || cfg.delay_us < 0
            || cfg.start_us % cfg.width_us != 0
            || cfg.rules.is_empty()
        {
            return Err("503 invalid window settings".into());
        }
        for r in &cfg.rules {
            let from = plans.get(&r.source).ok_or("503 unknown window source")?;
            let to = plans.get(&r.target).ok_or("503 unknown window target")?;
            if !targets.insert(&r.target)
                || cfg.rules.iter().any(|other| other.source == r.target)
                || from.time.0 != 1_000_000
                || to.time.0 != 1_000_000
                || r.metrics.is_empty()
                || to.columns.len() != 1 + r.dimensions.len() + r.metrics.len()
            {
                return Err("503 invalid window projection".into());
            }
            if let Some(name) = &r.present {
                column(from, name)?;
            }
            for name in r.matches.keys() {
                if from.columns[column(from, name)?].1 != "text" {
                    return Err(format!("503 window match {name} requires text"));
                }
            }
            for (i, name) in r.dimensions.iter().enumerate() {
                if from.columns[column(from, name)?].1 != "text" || to.columns[i + 1].1 != "text" {
                    return Err(format!(
                        "503 window dimension {name} requires text input and output"
                    ));
                }
            }
            for ((op, name), (field, kind)) in
                r.metrics.iter().zip(&to.columns[1 + r.dimensions.len()..])
            {
                let input = &from.columns[column(from, name)?].1;
                if !numeric(input) || !numeric(kind) {
                    return Err(format!(
                        "503 window metric {}.{name} -> {}.{field} requires numeric columns",
                        r.source, r.target
                    ));
                }
                if matches!(op, Operation::Avg) && integer(kind) {
                    return Err(format!(
                        "503 window avg target {}.{field} must be float32, float64 or decimal",
                        r.target
                    ));
                }
            }
        }
        let checkpoint = root.join("windows-through.json");
        let next = if checkpoint.try_exists().map_err(storage)? {
            serde_json::from_slice(&fs::read(checkpoint).map_err(storage)?).map_err(storage)?
        } else {
            cfg.start_us
        };
        if next < cfg.start_us || next % cfg.width_us != 0 {
            return Err("503 invalid window checkpoint".into());
        }
        Ok(Some(Self {
            cfg,
            next: AtomicI64::new(next),
            retry: AtomicI64::new(0),
            error: Mutex::new(None),
        }))
    }
    pub fn through(&self) -> i64 {
        self.next.load(Ordering::Acquire)
    }
    pub fn maintain(&self, db: &Dataset) {
        let now = now_us();
        let start = self.through();
        let Some(end) = start.checked_add(self.cfg.width_us) else {
            return;
        };
        if end > now.saturating_sub(self.cfg.delay_us) || now < self.retry.load(Ordering::Relaxed) {
            return;
        }
        if db.root.join("windows.paused").try_exists().unwrap_or(true) {
            return;
        }
        let result = self.finish(db, start, end);
        if let Err(e) = &result {
            self.retry.store(now + 10_000_000, Ordering::Relaxed);
            eprintln!("window materialization: {e}");
        }
        *self.error.lock().unwrap() = result.err();
    }
    fn finish(&self, db: &Dataset, start: i64, end: i64) -> Result<()> {
        for rule in &self.cfg.rules {
            let rows = rule.reduce(db, start, end)?;
            let previous = db.range(&rule.target, start, end)?;
            // Recovery after a crash between a table flush and the cursor.
            if !previous.is_empty() {
                if previous != rows {
                    return Err(format!("503 conflicting window {} at {start}", rule.target));
                }
                continue;
            }
            if !rows.is_empty() {
                let size = serde_json::to_vec(&rows).map_err(storage)?.len();
                db.append(&rule.target, rows, size)?;
            }
        }
        db.persist(false)?;
        let tmp = db.root.join(".windows-through.tmp");
        if tmp.try_exists().map_err(storage)? {
            fs::remove_file(&tmp).map_err(storage)?;
        }
        write_json(&tmp, &end)?;
        publish(&tmp, db.root.join("windows-through.json")).map_err(storage)?;
        sync_directory(&db.root).map_err(storage)?;
        self.next.store(end, Ordering::Release);
        Ok(())
    }
}

pub(super) fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

impl Dataset {
    pub(super) fn range(&self, table: &str, start: i64, end: i64) -> Result<Vec<Row>> {
        let mut v = self.query(table, &json!({"start":start,"end":end}))?;
        serde_json::from_value(v["rows"].take()).map_err(storage)
    }
}

impl Rule {
    fn reduce(&self, db: &Dataset, start: i64, end: i64) -> Result<Vec<Row>> {
        let src = &db.plans[&self.source];
        let dest = &db.plans[&self.target];
        let dims = self
            .dimensions
            .iter()
            .map(|n| column(src, n))
            .collect::<Result<Vec<_>>>()?;
        let filters = self
            .matches
            .iter()
            .map(|(n, v)| Ok((column(src, n)?, v)))
            .collect::<Result<Vec<_>>>()?;
        let present = self.present.as_ref().map(|n| column(src, n)).transpose()?;
        let metrics = self
            .metrics
            .iter()
            .map(|(op, n)| Ok((*op, column(src, n)?)))
            .collect::<Result<Vec<_>>>()?;
        let mut groups = BTreeMap::<Vec<Option<String>>, Vec<Row>>::new();
        for row in db.range(&self.source, start, end)? {
            if filters.iter().any(|(i, v)| row[*i] != **v)
                || present.is_some_and(|i| row[i].is_null())
            {
                continue;
            }
            let key = dims
                .iter()
                .map(|&i| match &row[i] {
                    Value::Null => Ok(None),
                    Value::String(s) => Ok(Some(s.clone())),
                    _ => Err("503 window dimension must be text".to_owned()),
                })
                .collect::<Result<Vec<_>>>()?;
            groups.entry(key).or_default().push(row);
        }
        groups
            .into_iter()
            .map(|(key, rows)| {
                let mut out = vec![json!(start)];
                out.extend(key.into_iter().map(Value::from));
                for &(op, i) in &metrics {
                    let ty = dest.columns[out.len()].1.as_str();
                    let mut values = rows.iter().map(|r| &r[i]).filter(|v| !v.is_null());
                    if matches!(ty, "real" | "double precision") {
                        let mut nums = Vec::new();
                        for v in values {
                            nums.push(
                                v.as_f64()
                                    .or_else(|| v.as_str()?.parse().ok())
                                    .ok_or("503 invalid numeric input")?,
                            );
                        }
                        if nums.is_empty() {
                            out.push(Value::Null);
                            continue;
                        }
                        let lo = nums.iter().copied().fold(f64::INFINITY, f64::min);
                        let hi = nums.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                        let x = match op {
                            Operation::Avg => nums.iter().sum::<f64>() / nums.len() as f64,
                            Operation::Max => hi,
                            Operation::Min => lo,
                            Operation::Delta => hi - lo,
                        };
                        if !x.is_finite() {
                            return Err("503 invalid window float".into());
                        }
                        out.push(json!(x));
                    } else {
                        let mut nums = values
                            .by_ref()
                            .map(|v| BigDecimal::from_str(&scalar(v)?).map_err(storage))
                            .collect::<Result<Vec<_>>>()?;
                        if nums.is_empty() {
                            out.push(Value::Null);
                            continue;
                        }
                        nums.sort_unstable();
                        let x = match op {
                            Operation::Avg => {
                                nums.iter().sum::<BigDecimal>()
                                    / BigDecimal::from(nums.len() as i64)
                            }
                            Operation::Min => nums[0].clone(),
                            Operation::Max => nums.last().unwrap().clone(),
                            Operation::Delta => nums.last().unwrap() - &nums[0],
                        };
                        let s = x.normalized().to_plain_string();
                        out.push(if ty == "decimal" {
                            Value::String(s)
                        } else if matches!(ty, "uint32" | "uint64") {
                            json!(s.parse::<u64>().map_err(storage)?)
                        } else {
                            json!(s.parse::<i64>().map_err(storage)?)
                        });
                    }
                }
                Ok(out)
            })
            .collect()
    }
}
fn scalar(v: &Value) -> Result<String> {
    match v {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        _ => Err("400 expected numeric value".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_types_are_checked_before_materialization() {
        let root =
            std::env::temp_dir().join(format!("bt-windows-{}-{}", std::process::id(), now_us()));
        fs::create_dir(&root).unwrap();
        let check = |input: &str, dimension: &str, result: &str, op: &str, filter: &str| {
            let profile: Profile = serde_json::from_value(json!({
                "version":1,"lifecycle":"continuous",
                "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
                "tables":{
                    "raw":[["time","timestamp_us",false],["host","text",false],["x",input,false]],
                    "out":[["time","timestamp_us",false],["host",dimension,false],["y",result,false]]
                }
            })).unwrap();
            let config = json!({"start_us":0,"width_us":1000000,"delay_us":0,
                "rules":[{"source":"raw","target":"out","dimensions":["host"],
                "matches":{(filter):"a"},"metrics":[[op,"x"]]}]});
            fs::write(root.join("windows.json"), config.to_string()).unwrap();
            Windows::open(&root, &profile.compile().unwrap()).map(|_| ())
        };
        for ty in ["int16", "int32", "int64", "uint32", "uint64"] {
            assert!(check("int64", "text", ty, "avg", "host").is_err(), "{ty}");
            check("int64", "text", ty, "max", "host").unwrap();
        }
        for ty in ["float32", "float64", "decimal"] {
            check("int64", "text", ty, "avg", "host").unwrap();
        }
        assert!(check("text", "text", "float64", "min", "host").is_err());
        assert!(check("int64", "text", "boolean", "max", "host").is_err());
        assert!(check("int64", "int64", "decimal", "avg", "host").is_err());
        assert!(check("int64", "text", "decimal", "avg", "x").is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
