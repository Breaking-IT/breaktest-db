//! Projected reads. Filter-only columns never become JSON rows.
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use std::cmp::Ordering;

// Tighten only after a full page of matching rows. Equality must still
// be visited: an earlier physical row can win a timestamp tie.
#[derive(Default)]
pub(super) struct TimePage {
    pub reverse: bool,
    cutoff: std::cell::Cell<Option<i64>>,
}
impl TimePage {
    pub fn accepts(&self, lo: i64, hi: i64) -> bool {
        self.cutoff
            .get()
            .is_none_or(|t| if self.reverse { hi >= t } else { lo <= t })
    }
}

// Integer projections can borrow the decoder's word directly. Variable-size
// values still use the common segment conversion and own their output bytes.
pub(super) fn projected_value(v: Option<&[u8]>, kind: &str) -> Result<Value> {
    let Some(bytes) = v else {
        return Ok(Value::Null);
    };
    Ok(match kind {
        "smallint" | "integer" | "bigint" => {
            Value::from(filters::Numeric::signed(bytes).ok_or("503 invalid integer")? as i64)
        }
        "uint32" | "uint64" => {
            Value::from(filters::Numeric::unsigned(bytes).ok_or("503 invalid unsigned integer")?)
        }
        _ => segments::value(Some(bytes.to_vec()), kind),
    })
}

// One suffix hint per dataset. A new published index invalidates it. The
// suffix contains a winner for every key, even when some series end early.
pub(super) struct Tail {
    index: std::sync::Weak<Index>,
    table: String,
    col: usize,
    end: i64,
    start: i64,
    oldest: i64,
}

struct PageOrder {
    pos: usize,
    desc: bool,
    by_time: bool,
    bounded: bool,
    offset: usize,
    cap: usize,
}

fn scan_order<T>(
    mut items: impl DoubleEndedIterator<Item = T>,
    reverse: bool,
) -> impl Iterator<Item = T> {
    std::iter::from_fn(move || {
        if reverse {
            items.next_back()
        } else {
            items.next()
        }
    })
}

mod dictionary;
mod latest;
use dictionary::Columns;

fn raw_result(q: &Value, names: Value, rows: Vec<Row>, transpose: bool) -> Value {
    if q.get("format").and_then(Value::as_str) != Some("dictionary") {
        return query_result(names, rows, transpose);
    }
    let mut result = Columns::new(names.as_array().unwrap().len());
    for row in rows {
        result.push(row)
    }
    result.finish(names)
}

impl Dataset {
    pub(super) fn projected(
        &self,
        table: &str,
        plan: &Plan,
        snapshot: &Snapshot,
        range: std::ops::Range<i64>,
        cols: &[usize],
        conditions: Option<&Value>,
        page: &TimePage,
        mut emit: impl FnMut(bool, Row) -> Result<()>,
    ) -> Result<()> {
        self.project_into(
            table, plan, snapshot, range, cols, conditions, page, None, &mut emit,
        )
    }

    // Keep a single copy of the block decoder for row pages, latest rows,
    // dictionaries and Influx reads. Dispatch once per emitted row, never
    // per column or predicate.
    fn project_into(
        &self,
        table: &str,
        plan: &Plan,
        snapshot: &Snapshot,
        range: std::ops::Range<i64>,
        cols: &[usize],
        conditions: Option<&Value>,
        page: &TimePage,
        mut compact: Option<&mut Columns>,
        emit: &mut dyn FnMut(bool, Row) -> Result<()>,
    ) -> Result<()> {
        let mut projection = cols.to_vec();
        let tests = filters::filters(plan, conditions, &mut projection, false)?;
        let mask = cols.iter().fold(0u64, |m, c| m | (1 << c));
        let width = plan.columns.len();
        let mut by_col: Vec<Vec<_>> = (0..width).map(|_| vec![]).collect();
        for (pos, test) in &tests {
            by_col[projection[*pos]].push(test);
        }
        // A table uses either columnar chunks or row buffers. For descending
        // time pages, visit the active buffer before frozen and persisted data
        // so a hit there can avoid decoding older blocks entirely. Reverse the
        // scan ordinal too, keeping ties consistent with a full forward scan.
        let pending = |emit: &mut dyn FnMut(bool, Row) -> Result<()>| -> Result<()> {
            let chunks = snapshot
                .frozen
                .iter()
                .filter_map(|b| b.chunks.get(table))
                .flatten()
                .chain(&snapshot.chunks);
            for chunk in scan_order(chunks, page.reverse) {
                if chunk.min >= range.end
                    || chunk.max < range.start
                    || !page.accepts(chunk.min, chunk.max)
                {
                    continue;
                }
                for (i, &t) in scan_order(chunk.times().iter().enumerate(), page.reverse) {
                    if range.contains(&t)
                        && page.accepts(t, t)
                        && tests
                            .iter()
                            .all(|(p, test)| test.matches(chunk.cell(projection[*p], i)))
                    {
                        emit(
                            page.reverse,
                            cols.iter()
                                .map(|&c| {
                                    if c == 0 {
                                        json!(t)
                                    } else {
                                        segments::value(
                                            chunk.cell(c, i).map(<[u8]>::to_vec),
                                            &plan.columns[c].1,
                                        )
                                    }
                                })
                                .collect(),
                        )?;
                    }
                }
            }
            let pending = snapshot
                .frozen
                .iter()
                .filter_map(|b| b.rows.get(table))
                .flatten()
                .chain(&snapshot.active);
            'row: for row in scan_order(pending, page.reverse) {
                let t = row[0].as_i64().unwrap();
                if !range.contains(&t) || !page.accepts(t, t) {
                    continue;
                }
                for (p, test) in &tests {
                    let c = projection[*p];
                    if !test.matches(segments::cell(&row[c], &plan.columns[c].1)?.as_deref()) {
                        continue 'row;
                    }
                }
                emit(page.reverse, cols.iter().map(|&c| row[c].clone()).collect())?;
            }
            Ok(())
        };
        if page.reverse {
            pending(emit)?;
        }
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let mut lanes = Vec::new();
        let mut series = filters::SeriesIndex::default();
        let mut block = |source: project::Block<'_>, deleted: container::Deleted| {
            memory::admit("/query")?;
            let mut keep = vec![];
            let mut times = vec![];
            // Evaluate predicates, including projected columns, before owning
            // any output values. Dictionary conditions run once per code.
            let predicates = tests
                .iter()
                .fold(1u64, |m, (p, _)| m | (1 << projection[*p]));
            decoder.scan_frames(source, width, predicates, |c, n, data, digest, _| {
                if c == 0 {
                    times = project::times(data, n);
                    keep = times
                        .iter()
                        .enumerate()
                        .map(|(i, t)| range.contains(t) && page.accepts(*t, *t) && !deleted.has(i))
                        .collect::<Vec<_>>();
                } else if keep.contains(&true) {
                    if let [filters::Test::Compare(filters::Numeric::Integer(rhs), gt, eq)] =
                        by_col[c].as_slice()
                        && project::dense_i32(data, n, &plan.columns[c].1, &mut lanes)
                    {
                        for (ok, &v) in keep.iter_mut().zip(&lanes) {
                            let ord = i128::from(v).cmp(rhs);
                            *ok &= if ord.is_eq() { *eq } else { ord.is_gt() == *gt };
                        }
                        return Ok(());
                    }
                    if let [test] = by_col[c].as_slice()
                        && plan.columns[c].1 == "text"
                    {
                        return series.filter(c, data, digest, &mut keep, test);
                    }
                    project::filter_bytes(data, &mut keep, |v| {
                        by_col[c].iter().all(|test| test.matches(v))
                    })?;
                }
                Ok(())
            })?;
            let selected: Vec<_> = keep
                .iter()
                .enumerate()
                .filter_map(|(i, &ok)| ok.then_some(i))
                .collect();
            if selected.is_empty() {
                return Ok(());
            }
            if let Some(out) = compact.as_deref_mut() {
                if out.times.len() + selected.len() > 100_000 {
                    return Err("400 narrow dataset query".into());
                }
                out.times.extend(selected.iter().map(|&i| times[i]));
                if let Some(pos) = cols.iter().position(|&c| c == 0) {
                    for &i in &selected {
                        out.fields[pos].push(Value::from(times[i]));
                    }
                }
            }
            let mut rows: Vec<_> = if compact.is_some() {
                vec![]
            } else {
                selected
                    .iter()
                    .map(|_| vec![Value::Null; cols.len()])
                    .collect()
            };
            if let Some(pos) = cols.iter().position(|&c| c == 0) {
                for (row, &i) in rows.iter_mut().zip(&selected) {
                    row[pos] = Value::from(times[i]);
                }
            }
            decoder.scan(source, width, mask & !1, |c, n, data| {
                let pos = cols.iter().position(|&x| x == c).unwrap();
                let kind = &plan.columns[c].1;
                // Equality already established the exact non-null bytes.
                if let [filters::Test::Eq(value)] = by_col[c].as_slice() {
                    if let Some(out) = compact.as_deref_mut() {
                        for _ in &selected {
                            out.fields[pos].push(Value::String(value.clone()));
                        }
                    } else {
                        for row in &mut rows {
                            row[pos] = Value::String(value.clone());
                        }
                    }
                    return Ok(());
                }
                if let Some((dict, ids)) = project::byte_dictionary(data, n) {
                    if let Some(out) = compact.as_deref_mut() {
                        return out.fields[pos].gather(&dict, ids, &selected, kind);
                    }
                    for (row, &i) in rows.iter_mut().zip(&selected) {
                        row[pos] = projected_value(dict[ids[i] as usize], kind)?;
                    }
                    return Ok(());
                }
                if project::gather_i32(data, n, kind, &selected, &mut lanes) {
                    if let Some(out) = compact.as_deref_mut() {
                        for &v in &lanes {
                            out.fields[pos].push(Value::from(v));
                        }
                        return Ok(());
                    }
                    for (row, &v) in rows.iter_mut().zip(&lanes) {
                        row[pos] = Value::from(v);
                    }
                    return Ok(());
                }
                let mut out = rows.iter_mut();
                project::visit_bytes(data, n, |i, v| {
                    if keep[i] {
                        let cell = projected_value(v, kind)?;
                        if let Some(columns) = compact.as_deref_mut() {
                            columns.fields[pos].push(cell);
                        } else {
                            out.next().unwrap()[pos] = cell;
                        }
                    }
                    Ok(())
                })
            })?;
            for (row, i) in scan_order(rows.into_iter().zip(selected), page.reverse) {
                if page.accepts(times[i], times[i]) {
                    emit(page.reverse, row)?
                }
            }
            Ok(())
        };
        // Reverse all persisted sources together, then use negative ordinals
        // to retain the original tie order ahead of pending rows.
        let mut paths = snapshot.paths.iter();
        let mut index = snapshot.index.as_ref();
        loop {
            let path = if page.reverse && index.is_some() {
                None
            } else if page.reverse {
                paths.next_back()
            } else {
                paths.next()
            };
            if let Some(path) = path {
                if let Some(raw) = raw_segment(path, table)? {
                    segments::ordered_blocks(
                        &raw,
                        Some(range.start),
                        Some(range.end - 1),
                        page.reverse,
                        |lo, hi| page.accepts(lo, hi),
                        |schema, source| {
                            if schema != &plan.columns {
                                return Err(storage("unexpected dataset schema"));
                            }
                            let data = aggregate::select::read_segment(source)?;
                            block(project::Block::Segment(&data), Default::default())
                        },
                    )?;
                }
            } else if let Some(index) = index.take() {
                index.page_blocks(
                    &self.root,
                    table,
                    range.start,
                    range.end,
                    page,
                    |data, deleted| block(project::Block::VerifiedContainer(data), deleted),
                )?;
            } else {
                break;
            }
        }
        if !page.reverse {
            pending(emit)?;
        }
        Ok(())
    }

    pub(super) fn select_rows(
        &self,
        table: &str,
        plan: &Plan,
        q: &Value,
        start: i64,
        end: i64,
        transpose: bool,
    ) -> Result<Value> {
        let find = |name: &Value| {
            plan.columns
                .iter()
                .position(|c| Some(c.0.as_str()) == name.as_str())
                .ok_or("400 unknown column")
        };
        let mut cols: Vec<usize> = match q.get("columns") {
            None => (0..plan.columns.len()).collect(),
            Some(v) => v
                .as_array()
                .filter(|a| !a.is_empty() && a.len() <= plan.columns.len())
                .ok_or("400 invalid columns")?
                .iter()
                .map(find)
                .collect::<std::result::Result<_, _>>()?,
        };
        if cols.iter().collect::<BTreeSet<_>>().len() != cols.len() {
            return Err("400 duplicate column".into());
        }
        let names: Vec<_> = cols.iter().map(|&i| &plan.columns[i].0).collect();
        if let Some(keys) = q.get("latest_by") {
            let keys = keys
                .as_array()
                .filter(|v| v.len() == 1)
                .ok_or("400 latest_by requires one text column")?;
            let col = find(&keys[0])?;
            if plan.columns[col].1 != "text"
                || ["limit", "offset", "order", "order_by"]
                    .iter()
                    .any(|k| q.get(*k).is_some())
            {
                return Err(
                    "400 latest_by requires a text column and no ordering or paging".into(),
                );
            }
            let rows =
                self.latest_rows(table, plan, start..end, &mut cols, col, q.get("filters"))?;
            return Ok(raw_result(q, json!(names), rows, transpose));
        }
        if q["format"] == "dictionary"
            && ["limit", "offset", "order", "order_by"]
                .iter()
                .all(|k| q.get(*k).is_none())
        {
            let snap = self.snapshot(table);
            if snap.active.is_empty() && snap.chunks.is_empty() && snap.frozen.is_none() {
                let mut out = Columns::new(cols.len());
                self.project_into(
                    table,
                    plan,
                    &snap,
                    start..end,
                    &cols,
                    q.get("filters"),
                    &TimePage::default(),
                    Some(&mut out),
                    &mut |_, _| Err("503 unexpected pending row".into()),
                )?;
                return Ok(out.finish(json!(names)));
            }
        }
        let descending = |value: &Value| match value.as_str() {
            Some("asc") => Ok(false),
            Some("desc") => Ok(true),
            _ => Err("400 invalid direction"),
        };
        let (key, desc) = match (q.get("order"), q.get("order_by")) {
            (None, None) => (0, false),
            (Some(direction), None) => (0, descending(direction)?),
            (None, Some(v)) => {
                let a = v
                    .as_array()
                    .filter(|a| a.len() == 2)
                    .ok_or("400 expected [column, direction]")?;
                (find(&a[0])?, descending(&a[1])?)
            }
            (Some(_), Some(_)) => return Err("400 specify either order or order_by".into()),
        };
        let kind = plan.columns[key].1.as_str();
        if matches!(kind, "json" | "binary") {
            return Err("400 cannot order by json or binary".into());
        }
        let pos = cols.iter().position(|&c| c == key).unwrap_or_else(|| {
            cols.push(key);
            cols.len() - 1
        });
        let size = |name: &str, default: usize| {
            q.get(name).map_or(Ok(default), |v| {
                v.as_u64()
                    .filter(|&n| n <= 100_000)
                    .map(|n| n as usize)
                    .ok_or("400 invalid page size")
            })
        };
        let offset = size("offset", 0)?;
        let limit = size("limit", 100_000 - offset)?;
        let cap = limit + offset;
        if limit == 0 || cap > 100_000 {
            return Err("400 invalid page range".into());
        }
        let bounded = q.get("limit").is_some();
        let order = PageOrder {
            pos,
            desc,
            by_time: key == 0,
            bounded,
            offset,
            cap,
        };
        // Decimal keys travel with the retained rows. Other sorts use a zero-sized
        // key and compare the projected values directly.
        let mut rows = if kind == "decimal" {
            self.ordered_rows(
                table,
                plan,
                start..end,
                &cols,
                q.get("filters"),
                order,
                |v| v.as_str()?.parse::<bigdecimal::BigDecimal>().ok(),
                |_, _, a, b| a.cmp(b),
            )?
        } else {
            self.ordered_rows(
                table,
                plan,
                start..end,
                &cols,
                q.get("filters"),
                order,
                |_| (),
                |x, y, _, _| compare(kind, x, y),
            )?
        };
        if cols.len() > names.len() {
            for row in &mut rows {
                row.truncate(names.len());
            }
        }
        Ok(raw_result(q, json!(names), rows, transpose))
    }

    fn ordered_rows<K>(
        &self,
        table: &str,
        plan: &Plan,
        range: std::ops::Range<i64>,
        cols: &[usize],
        filters: Option<&Value>,
        order: PageOrder,
        cache: impl Fn(&Value) -> K,
        compare: impl Fn(&Value, &Value, &K, &K) -> Ordering,
    ) -> Result<Vec<Row>> {
        let PageOrder {
            pos,
            desc,
            by_time,
            bounded,
            offset,
            cap,
        } = order;
        let mut rows = Vec::new();
        let page = TimePage {
            reverse: bounded && by_time && desc,
            ..Default::default()
        };
        // Keep only the best page plus one batch. The sequence breaks ties
        // deterministically even across unordered segments and pending writes.
        let cmp = |a: &(i64, Row, K), b: &(i64, Row, K)| {
            let (x, y) = (&a.1[pos], &b.1[pos]);
            let o = if x.is_null() || y.is_null() {
                x.is_null().cmp(&y.is_null())
            } else {
                let o = compare(x, y, &a.2, &b.2);
                if desc { o.reverse() } else { o }
            };
            o.then_with(|| a.0.cmp(&b.0))
        };
        let mut seq = 0i64;
        self.projected(
            table,
            plan,
            &self.snapshot(table),
            range,
            cols,
            filters,
            &page,
            |reverse, row| {
                seq += 1;
                if seq % 1024 == 0 {
                    memory::admit("/query")?;
                }
                if !bounded && seq > 100_000 {
                    return Err("400 narrow dataset query".into());
                }
                let cached = cache(&row[pos]);
                let entry = (if reverse { -seq } else { seq }, row, cached);
                // The pivot remains in place between reductions. Reject rows
                // behind it without repartitioning a large offset repeatedly.
                if bounded && rows.len() >= cap && cmp(&entry, &rows[cap - 1]).is_gt() {
                    return Ok(());
                }
                if bounded && by_time && cap == 1 {
                    // Tighten on every improvement, including late arrivals.
                    // Older timestamps can now skip the whole subtree.
                    page.cutoff.set(entry.1[pos].as_i64());
                    rows.clear();
                    rows.push(entry);
                    return Ok(());
                }
                rows.push(entry);
                if bounded && (rows.len() == cap || rows.len() >= cap + cap.clamp(256, 8192)) {
                    rows.select_nth_unstable_by(cap - 1, cmp);
                    rows.truncate(cap);
                    if by_time {
                        page.cutoff.set(rows[cap - 1].1[pos].as_i64());
                    }
                }
                Ok(())
            },
        )?;
        if rows.len() > cap {
            rows.select_nth_unstable_by(cap, cmp);
            rows.truncate(cap);
        }
        if offset > 0 && rows.len() > offset {
            rows.select_nth_unstable_by(offset, cmp);
        }
        if rows.len() > offset {
            rows[offset..].sort_unstable_by(cmp);
        }
        Ok(rows
            .into_iter()
            .skip(offset)
            .map(|(_, row, _)| row)
            .collect())
    }
}

fn compare(kind: &str, x: &Value, y: &Value) -> Ordering {
    match kind {
        "real" | "double precision" => x
            .as_f64()
            .partial_cmp(&y.as_f64())
            .unwrap_or(Ordering::Equal),
        "uint32" | "uint64" => x.as_u64().cmp(&y.as_u64()),
        "bigint" | "integer" | "smallint" | "timestamp with time zone" => {
            x.as_i64().cmp(&y.as_i64())
        }
        "boolean" => x.as_bool().cmp(&y.as_bool()),
        _ => x.as_str().cmp(&y.as_str()),
    }
}

#[test]
fn decimal_sort_extracts_one_key_per_row_across_pivot_reductions() {
    let root = std::env::temp_dir().join(format!("decimal-keys-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    write_json(
        &root.join("profile.json"),
        &json!({
            "version":1,"lifecycle":"continuous","settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608},
            "tables":{"points":[["time","timestamp_s",false],["cost","decimal",false]]}
        }),
    )
    .unwrap();
    let db = Dataset::open(root.clone(), false, Policy::default()).unwrap();
    // Descending input keeps replacing the pivot of an ascending page.
    let rows = (0..1024)
        .map(|i| vec![json!(i), json!((1024 - i).to_string())])
        .collect();
    db.append("points", rows, 32768).unwrap();
    let calls = std::cell::Cell::new(0);
    let order = PageOrder {
        pos: 1,
        desc: false,
        by_time: false,
        bounded: true,
        offset: 10,
        cap: 20,
    };
    let page = db
        .ordered_rows(
            "points",
            &db.plans["points"],
            0..1024,
            &[0, 1],
            None,
            order,
            |v| {
                calls.set(calls.get() + 1);
                v.as_str()
                    .unwrap()
                    .parse::<bigdecimal::BigDecimal>()
                    .unwrap()
            },
            |_, _, a, b| a.cmp(b),
        )
        .unwrap();
    assert_eq!(calls.get(), 1024);
    assert_eq!(page.len(), 10);
    assert_eq!(page[0][1], "11");
    assert_eq!(page[9][1], "20");
    drop(db);
    fs::remove_dir_all(root).unwrap();
}
