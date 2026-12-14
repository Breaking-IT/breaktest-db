//! Read a page of records from a time-partitioned native stream.
use super::monitor_store::{self as store, Res, bad};
use serde::Deserialize;
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    stream: String,
    columns: Vec<String>,
    start_us: Option<i64>,
    end_us: Option<i64>,
    #[serde(default)]
    filters: BTreeMap<String, Value>,
    #[serde(default)]
    coalesce: store::Aliases,
    #[serde(default)]
    required: Vec<String>,
    #[serde(default)]
    order: Vec<(String, bool)>, // true sorts descending, including nulls first
    #[serde(default)]
    offset: usize,
    limit: usize,
    first_per: Option<String>,
}

#[derive(Eq, PartialEq, Ord, PartialOrd)]
enum Cell {
    Bool(bool),
    Integer(i64),
    Number(OrderedFloat),
    Text(String),
    Null,
}
#[derive(PartialEq)]
struct OrderedFloat(f64);
impl Eq for OrderedFloat {}
impl PartialOrd for OrderedFloat {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for OrderedFloat {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.partial_cmp(&other.0).unwrap()
    }
}
fn cell(v: &Value) -> Cell {
    match v {
        Value::Bool(v) => Cell::Bool(*v),
        Value::Number(v) if v.is_i64() => Cell::Integer(v.as_i64().unwrap()),
        Value::Number(v) => Cell::Number(OrderedFloat(v.as_f64().unwrap())),
        Value::String(v) => Cell::Text(v.clone()),
        _ => Cell::Null,
    }
}
struct Entry {
    key: Vec<(Cell, bool)>,
    index: usize,
    row: Vec<Value>,
}
impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        for ((a, desc), (b, _)) in self.key.iter().zip(&other.key) {
            let ord = if *desc { b.cmp(a) } else { a.cmp(b) };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.index.cmp(&other.index)
    }
}
impl PartialOrd for Entry {
    fn partial_cmp(&self, b: &Self) -> Option<Ordering> {
        Some(self.cmp(b))
    }
}
impl PartialEq for Entry {
    fn eq(&self, b: &Self) -> bool {
        self.cmp(b) == Ordering::Equal
    }
}
impl Eq for Entry {}

pub(crate) fn read(tenant: &Path, state: &Value, p: &Value) -> Res<Value> {
    let req: Request =
        serde_json::from_value(p.clone()).map_err(|e| store::Fail::Bad(e.to_string()))?;
    let schema = store::columns(&req.stream)?;
    let fields = |name: &str| schema.iter().find(|(k, _)| k == name);
    if schema[0].1 != "TIMESTAMPTZ"
        || req.columns.is_empty()
        || req
            .columns
            .iter()
            .chain(req.filters.keys())
            .chain(&req.required)
            .chain(&req.first_per)
            .chain(req.order.iter().map(|(key, _)| key))
            .any(|k| fields(k).is_none() && !req.coalesce.contains_key(k))
    {
        return bad("invalid record columns");
    }
    let keep = req
        .offset
        .checked_add(req.limit)
        .ok_or_else(|| store::Fail::Bad("invalid page".into()))?;
    let mut projection = vec![schema[0].0.as_str()];
    projection.extend(req.columns.iter().map(String::as_str));
    let filters = projection.len();
    projection.extend(req.filters.keys().map(String::as_str));
    let required = projection.len();
    projection.extend(req.required.iter().map(String::as_str));
    let sort = projection.len();
    projection.extend(req.order.iter().map(|(key, _)| key.as_str()));
    let group = projection.len();
    projection.extend(req.first_per.as_deref());
    let mut groups = BTreeMap::<Cell, Entry>::new();
    let mut count = 0;
    let mut heap = BinaryHeap::<Entry>::new();
    store::scan_fields(
        tenant,
        state,
        &req.stream,
        &projection,
        &req.coalesce,
        req.start_us.unwrap_or(i64::MIN),
        req.end_us,
        |_, row| {
            if row[required..sort].iter().any(Value::is_null)
                || !req
                    .filters
                    .values()
                    .zip(&row[filters..required])
                    .all(|(filter, value)| match filter {
                        Value::Array(items) => items.contains(value),
                        v => v == value,
                    })
            {
                return;
            }
            count += 1;
            if keep == 0 && req.first_per.is_none() {
                return;
            }
            let entry = Entry {
                key: row[sort..group]
                    .iter()
                    .zip(&req.order)
                    .map(|(v, (_, desc))| (cell(v), *desc))
                    .collect(),
                index: count,
                row: row[1..filters].to_vec(),
            };
            if req.first_per.is_some() {
                use std::collections::btree_map::Entry as Group;
                match groups.entry(cell(&row[group])) {
                    Group::Vacant(slot) => {
                        slot.insert(entry);
                    }
                    Group::Occupied(mut slot) if entry < *slot.get() => {
                        slot.insert(entry);
                    }
                    _ => {}
                }
                return;
            }
            if heap.len() == keep {
                if heap.peek().is_some_and(|last| last <= &entry) {
                    return;
                }
                heap.pop();
            }
            heap.push(entry);
        },
    )?;
    if req.first_per.is_some() {
        count = groups.len();
        heap.extend(groups.into_values());
    }
    let mut rows = Vec::new();
    for entry in heap
        .into_sorted_vec()
        .into_iter()
        .skip(req.offset)
        .take(req.limit)
    {
        let mut row = serde_json::Map::new();
        for (name, mut value) in req.columns.iter().zip(entry.row) {
            if fields(name).is_some_and(|(_, kind)| kind == "TIMESTAMPTZ") {
                if let Some(time) = value.as_i64() {
                    value = json!(store::date_string(time)?);
                }
            }
            row.insert(name.clone(), value);
        }
        rows.push(Value::Object(row));
    }
    Ok(json!({"total":count,"rows":rows}))
}
