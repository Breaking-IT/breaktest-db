//! InfluxDB reads require both operator opt-in and a dataset reader grant.
use super::{Database, HashMap, Result, database, influx_http, memory};
use crate::engine::datasets::influx::QueryLayout;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
mod flux;
mod influxql;
mod parse;
mod points;
use parse::{Parser, SECOND, stamp};
use points::{Sample, reduce};

const BAD: &str = "400 unsupported Influx query";
const LIMIT: &str = "413 reduce query range";
const ROWS: usize = 100_000;
const BYTES: usize = 16 << 20;
type Fields = BTreeMap<String, Value>;
type Tags = BTreeMap<String, String>;

pub(super) fn route(method: &str, path: &str) -> bool {
    match path.as_bytes().get(1) {
        Some(b'q') => {
            matches!(method, "POST" | "GET") && (path == "/query" || path.starts_with("/query?"))
        }
        Some(b'a') => {
            method == "POST" && (path == "/api/v2/query" || path.starts_with("/api/v2/query?"))
        }
        _ => false,
    }
}

fn decode(s: &str) -> Result<String> {
    let mut out = Vec::with_capacity(s.len());
    let mut bytes = s.bytes();
    while let Some(c) = bytes.next() {
        out.push(match c {
            b'+' => b' ',
            b'%' => {
                let mut hex = || (bytes.next().ok_or(BAD)? as char).to_digit(16).ok_or(BAD);
                (16 * hex()? + hex()?) as u8
            }
            _ => c,
        });
    }
    String::from_utf8(out).map_err(|_| BAD.into())
}

fn params(url: &str, body: &str) -> Result<BTreeMap<String, String>> {
    let mut args = BTreeMap::new();
    for pair in [url, body]
        .into_iter()
        .filter(|s| !s.is_empty())
        .flat_map(|s| s.split('&'))
    {
        let (k, v) = pair.split_once('=').ok_or(BAD)?;
        if args.len() >= 16 || args.insert(decode(k)?, decode(v)?).is_some() {
            return Err(BAD.into());
        }
    }
    Ok(args)
}

struct Reader<'a> {
    db: &'a Database,
    id: String,
    bucket: String,
    layout: QueryLayout,
    visible: Vec<String>,
    token: &'a str,
}
impl Reader<'_> {
    fn read(&self, op: &str, body: Value) -> Result<Value> {
        self.db.dataset(
            &format!("/datasets/{}/{op}", self.id),
            &memory::encode(&body)?,
            None,
            self.token,
            false,
        )
    }
    fn check(&self) -> Result<()> {
        self.read("tags", json!({"table":self.layout.table}))
            .map(|_| ())
    }
}

// Limit simultaneous compatibility reads independently of platform workers.
static ACTIVE: AtomicUsize = AtomicUsize::new(0);
struct Slot;
impl Drop for Slot {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

#[inline(never)]
pub(super) fn respond(
    db: &Database,
    path: &str,
    h: &HashMap<String, String>,
    body: &[u8],
    v2: bool,
) -> Result<Vec<u8>> {
    let legacy = std::env::var("BREAKTEST_DB_INFLUX_QUERY_DATASET").ok();
    let buckets = std::env::var("BREAKTEST_DB_INFLUX_QUERY_BUCKETS").ok();
    if legacy.is_none() && buckets.is_none() {
        return Err("404 Influx queries disabled".into());
    }
    let token = influx_http::token(h.get("authorization").ok_or("401 reader required")?, !v2)?;
    if h.get("content-encoding").is_some_and(|s| s != "identity") {
        return Err(BAD.into());
    }
    memory::admit("/query")?;
    ACTIVE
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < 2).then_some(n + 1)
        })
        .map_err(|_| "429 Influx query busy")?;
    let _slot = Slot;
    let store = db.datasets.get_or_init(Default::default);
    let mut layouts = BTreeMap::new();
    if let Some(id) = legacy.filter(|id| crate::engine::datasets::valid(id)) {
        layouts.insert(id.clone(), (id, QueryLayout::legacy()));
    }
    if let Some(buckets) = buckets {
        for bucket in buckets.split(',') {
            if !crate::engine::datasets::valid(bucket)
                || layouts.len() >= 32
                || layouts.contains_key(bucket)
            {
                return Err("503 invalid Influx query buckets".into());
            }
            layouts.insert(bucket.to_owned(), store.influx_layout(bucket)?);
        }
    }
    layouts.retain(|_, (id, _)| {
        database::dataset_reader(store, &format!("/datasets/{id}/query"), &token)
    });
    if layouts.is_empty() {
        return Err("401 dataset reader required".into());
    }
    let mut select = |name: Option<&str>| -> Result<Reader<'_>> {
        let visible = layouts.keys().cloned().collect::<Vec<_>>();
        let name = name.unwrap_or(&visible[0]);
        let (bucket, (id, layout)) = layouts.remove_entry(name).ok_or("400 unknown bucket")?;
        Ok(Reader {
            db,
            id,
            layout,
            bucket,
            visible,
            token: &token,
        })
    };
    let raw = path.split_once('?').map_or("", |(_, q)| q);
    let text = std::str::from_utf8(body).map_err(|_| BAD)?;
    if v2 {
        let args = params(raw, "")?;
        if args.keys().any(|k| !matches!(k.as_str(), "org" | "orgID")) {
            return Err(BAD.into());
        }
        let doc: Value;
        let q = if h
            .get("content-type")
            .is_some_and(|t| t.starts_with("application/vnd.flux"))
        {
            text
        } else {
            doc = serde_json::from_slice(body).map_err(|_| BAD)?;
            if doc.get("params").is_some() || doc.get("type").is_some_and(|t| t != "flux") {
                return Err(BAD.into());
            }
            doc["query"].as_str().ok_or(BAD)?
        };
        let mut probe = Parser::new(q)?;
        while probe.take("import") {
            probe.name()?;
        }
        let bucket = if probe.take("from") {
            probe.expect("( bucket :")?;
            Some(probe.name()?)
        } else {
            None
        };
        flux::run(&select(bucket.as_deref())?, Parser::new(q)?)
    } else {
        let args = params(raw, text)?;
        if args
            .keys()
            .any(|k| !matches!(k.as_str(), "db" | "q" | "epoch" | "pretty" | "rp"))
            || args
                .get("rp")
                .is_some_and(|s| !matches!(s.as_str(), "" | "autogen"))
        {
            return Err(BAD.into());
        }
        let reader = select(args.get("db").map(String::as_str))?;
        let sql = args.get("q").ok_or(BAD)?;
        let p = Parser::new(sql)?;
        if !args.contains_key("db") && reader.visible.len() > 1 {
            let mut probe = Parser::new(sql)?;
            probe.expect("show databases")?;
            probe.done()?;
        }
        let result = influxql::run(
            &reader,
            p,
            args.get("epoch").map(String::as_str),
            args.contains_key("db"),
        )?;
        let bytes = memory::encode(&result)?;
        if bytes.len() > BYTES {
            return Err(LIMIT.into());
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_routes_and_form_framing() {
        assert!(route("GET", "/query?db=ha"));
        assert!(route("POST", "/api/v2/query?org=home"));
        for path in [
            "/runs/demo/query",
            "/datasets/ha/query",
            "/querymore",
            "/api/v2/query/",
        ] {
            assert!(!route("POST", path));
        }
        assert!(!route("GET", "/api/v2/query"));
        assert_eq!(
            params("db=ha", "q=select+%C2%B0C%2B%25").unwrap()["q"],
            "select °C+%"
        );
        for bad in ["db=other", "%64b=ha", "q=%ff", "q=%A", "q=%xy", "q"] {
            assert!(params("db=ha", bad).is_err());
        }
    }

    #[test]
    fn rejects_script_tails_bad_durations_and_unbounded_nesting() {
        let q = "SHOW DATABASES; DROP DATABASE ha";
        let mut p = Parser::new(q).unwrap();
        p.expect("show databases").unwrap();
        assert!(p.done().is_err());
        for width in ["0s", "1000000000000000000w", "-1d", "1mo"] {
            assert!(parse::duration(width).is_err());
        }
        let nested = "(".repeat(128);
        assert!(Parser::new(&nested).unwrap().conditions(false, 0).is_err());
        assert!(Parser::new(&"word ".repeat(1025)).is_err());
    }

    #[test]
    fn strict_nanosecond_bounds_and_quoted_conditions() {
        let mut p=Parser::new(r#"time > '2025-02-19T21:20:00.000000001Z' and time <= 1740000000000000007 and "entity_id" = 'hall'"#).unwrap();
        p.conditions(false, 0).unwrap();
        p.done().unwrap();
        assert_eq!((p.start, p.end), (1740000000000000002, 1740000000000000008));
        assert!(p.predicates[0].matches(Some(&json!("hall"))));
    }
}
