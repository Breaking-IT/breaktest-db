use super::*;
use std::borrow::Cow;

pub(super) struct Relation<'a> {
    pub table: &'a str,
    pub data: &'a Dataset,
    pub plan: &'a Plan,
    alias: String,
    pub join: Option<Join>,
}
pub(super) struct Join {
    pub table: String,
    data: Arc<Dataset>,
    alias: String,
    left: bool,
    keys: Vec<(usize, usize)>,
    using: bool,
}
// Estimate variable-sized cells without allocating serialized copies.
pub(super) fn payload(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        Value::Array(a) => {
            a.len() * std::mem::size_of::<Value>() + a.iter().map(payload).sum::<usize>()
        }
        Value::Object(o) => o
            .iter()
            .map(|(k, v)| k.len() + std::mem::size_of::<(String, Value)>() + payload(v))
            .sum(),
        _ => 0,
    }
}
fn find(plan: &Plan, name: &str) -> Option<usize> {
    plan.columns.iter().position(|(n, _)| n == name)
}
impl Parser {
    pub(super) fn reference(&mut self) -> Result<String> {
        let name = self.name()?;
        if self.0.next_if(|t| *t == Token::Period).is_some() {
            return Ok(format!("{name}.{}", self.name()?));
        }
        Ok(name)
    }
    pub(super) fn alias(&mut self, table: &str) -> Result<String> {
        if self.eat("as")
            || matches!(self.0.peek(),Some(Token::Word(w)) if w.quote_style.is_some() || !matches!(w.value.to_ascii_lowercase().as_str(),"where"|"group"|"order"|"offset"|"slimit"|"soffset"|"limit"|"join"|"left"|"inner"|"using"|"on"|"fill"|"right"|"full"|"cross"|"having"))
        {
            self.name()
        } else {
            Ok(table.to_owned())
        }
    }
    pub(super) fn relation<'a>(
        &mut self,
        table: &'a str,
        data: &'a Dataset,
        open: impl FnOnce(&str) -> Result<Arc<Dataset>>,
    ) -> Result<Relation<'a>> {
        let plan = data.plans.get(table).ok_or("400 unknown table")?;
        let alias = self.alias(table)?;
        let mut rel = Relation {
            table,
            data,
            plan,
            alias,
            join: None,
        };
        let left = self.eat("left");
        if left {
            self.eat("outer");
        }
        if left || self.eat("inner") {
            self.expect("join")?
        } else if !self.eat("join") {
            return Ok(rel);
        }
        let right = self.name()?;
        let alias = self.alias(&right)?;
        if alias == rel.alias {
            return Err("400 distinct table aliases required".into());
        }
        let data = open(&right)?;
        let other = data.plans.get(&right).ok_or("400 unknown joined table")?;
        if plan.time.0 != other.time.0 {
            return Err("400 JOIN requires matching timestamp units".into());
        }
        let using = self.eat("using");
        let pairs = if using {
            self.expect("(")?;
            let pairs = self.list(|p| {
                let n = p.name()?;
                Ok((n.clone(), n))
            })?;
            self.expect(")")?;
            pairs
        } else {
            self.expect("on")?;
            let mut pairs = vec![];
            loop {
                let a = self.reference()?;
                if !matches!(self.0.next(), Some(Token::Eq)) {
                    return Err("400 JOIN requires equality".into());
                }
                let b = self.reference()?;
                let prefix = |s: String| {
                    s.split_once('.')
                        .map(|(a, b)| (a.to_owned(), b.to_owned()))
                        .ok_or("400 qualify JOIN keys with table names")
                };
                let (a, x) = prefix(a)?;
                let (b, y) = prefix(b)?;
                if a == rel.alias && b == alias {
                    pairs.push((x, y))
                } else if b == rel.alias && a == alias {
                    pairs.push((y, x))
                } else {
                    return Err("400 invalid JOIN qualifier".into());
                }
                if !self.eat("and") {
                    break;
                }
            }
            pairs
        };
        let mut keys = vec![];
        for (x, y) in pairs {
            let i = find(plan, &x).ok_or("400 unknown left JOIN key")?;
            let j = find(other, &y).ok_or("400 unknown right JOIN key")?;
            let ty = plan.columns[i].1.as_str();
            if ty != other.columns[j].1
                || matches!(
                    ty,
                    "json" | "binary" | "real" | "double precision" | "decimal"
                )
                || keys.contains(&(i, j))
                || keys.len() >= 8
            {
                return Err("400 expected up to eight distinct matching time, text, integer, UUID or boolean JOIN keys".into());
            }
            keys.push((i, j));
        }
        if !keys.contains(&(0, 0)) {
            return Err("400 JOIN must match time on both sides".into());
        }
        rel.join = Some(Join {
            table: right,
            data,
            alias,
            left,
            keys,
            using,
        });
        Ok(rel)
    }
}

impl Relation<'_> {
    pub fn index(&self, reference: &str) -> Result<usize> {
        let (prefix, name) = reference
            .split_once('.')
            .map_or((None, reference), |(a, b)| (Some(a), b));
        let left = find(self.plan, name).filter(|_| prefix.is_none_or(|p| p == self.alias));
        if let Some(join) = &self.join {
            let right = find(&join.data.plans[&join.table], name)
                .filter(|_| prefix.is_none_or(|p| p == join.alias));
            if let Some(j) = right {
                if let Some(i) = left {
                    if join.using && join.keys.contains(&(i, j)) {
                        return Ok(i);
                    }
                    return Err(format!("400 ambiguous column {name}"));
                }
                return Ok(self.plan.columns.len() + j);
            }
        }
        left.ok_or_else(|| format!("400 unknown column {reference}"))
    }
    pub fn kind(&self, i: usize) -> &str {
        if i < self.plan.columns.len() {
            return &self.plan.columns[i].1;
        }
        let j = self.join.as_ref().unwrap();
        &j.data.plans[&j.table].columns[i - self.plan.columns.len()].1
    }

    pub fn raw(
        &self,
        q: &Value,
        filters: &[Filter],
        keep: Option<usize>,
        desc: bool,
        native: bool,
        prune: bool,
        rank: Option<usize>,
        projection: &[usize],
    ) -> Result<Value> {
        let mut result = RawRows {
            ranked: rank.map(|column| Ranked {
                column,
                desc,
                limit: keep.unwrap(),
                heap: Default::default(),
            }),
            top: keep
                .filter(|_| rank.is_none())
                .map(|n| Top::new(n, desc, desc && !prune)),
            rows: vec![],
            bytes: 0,
            native,
        };
        self.scan(q, filters, &mut result, prune, projection)?;
        if let Some(top) = result.top
            && top.window_tail
        {
            // Recover physical order for equal timestamps after heap replacements.
            result.rows = top
                .heap
                .into_sorted_vec()
                .into_iter()
                .rev()
                .map(|(_, _, slot)| std::mem::take(&mut result.rows[slot]))
                .collect();
        } else {
            result.rows.sort_by_key(|r| r[0].as_i64());
        }
        Ok(query_result(Value::Null, result.rows, false))
    }

    fn scan(
        &self,
        q: &Value,
        filters: &[Filter],
        result: &mut RawRows,
        prune: bool,
        projection: &[usize],
    ) -> Result<()> {
        let (start, end, _) = self.plan.time.bounds(q)?;
        let mut visits = 0usize;
        let mut check = || {
            visits += 1;
            if visits % 4096 == 0 {
                memory::admit("/query")?;
            }
            Ok::<(), String>(())
        };
        let Some(j) = &self.join else {
            let mask = projection.iter().fold(0u64, |mask, i| mask | (1 << i));
            let mut snapshot = self.data.snapshot(self.table);
            // All single-table LIMIT predicates use the same time bounds,
            // including predicates that cannot be expressed in the JSON API.
            let ordered = prune && result.top.is_some();
            if (ordered || !filters.is_empty() && snapshot.paths.is_empty())
                && let Some(index) = snapshot.index.take()
            {
                use container::FrameOrder;
                let order = match &result.top {
                    Some(top) if ordered && top.desc => FrameOrder::Descending,
                    Some(_) if ordered => FrameOrder::Ascending,
                    _ => FrameOrder::Storage,
                };
                let mut reader = projected::Reader::new()?;
                let mut pruner = Filter::pruner(filters, self.plan)?;
                index.walk_frames(
                    &self.data.root,
                    self.table,
                    0,
                    start,
                    Some(end),
                    order,
                    pruner.as_mut(),
                    |frame, lo, hi| {
                        memory::admit("/query")?;
                        let bytes = reader.begin(&frame)?;
                        let hits = Filter::select(filters, &mut reader, self.plan, bytes)?;
                        let projected = if mask != 0 {
                            container::late::gather_columns(
                                bytes,
                                &self.plan.columns,
                                crate::engine::selection::TimeRange::new(lo, hi),
                                &hits,
                                mask,
                            )?
                        } else {
                            None
                        };
                        if let Some(rows) = projected {
                            for row in rows {
                                let t = row[0].as_i64().ok_or("503 invalid timestamp")?;
                                result.accept(Cow::Owned(row), t, &[])?;
                            }
                        } else {
                            container::read_matching(
                                bytes,
                                &self.plan.columns,
                                lo,
                                hi,
                                &hits,
                                |mut r| {
                                    let t = r[0].as_i64().ok_or("503 invalid timestamp")?;
                                    if mask != 0 {
                                        r = projection.iter().map(|&i| r[i].take()).collect();
                                    }
                                    result.accept(Cow::Owned(r), t, &[])
                                },
                            )?;
                        }
                        Ok(result
                            .top
                            .as_ref()
                            .filter(|_| ordered)
                            .and_then(Top::cutoff))
                    },
                )?;
            }
            // Legacy, frozen and pending rows compete in the same heap.
            return self.data.scan_rows(
                snapshot,
                self.table,
                self.plan,
                start,
                Some(end),
                None,
                |r, _| {
                    check()?;
                    let t = r[0].as_i64().ok_or("503 invalid timestamp")?;
                    if (start..end).contains(&t) {
                        if mask == 0 {
                            result.accept(Cow::Borrowed(r), t, filters)?
                        } else if filters.iter().all(|f| f.matches(r)) {
                            let row = projection.iter().map(|&i| r[i].clone()).collect();
                            result.accept(Cow::Owned(row), t, &[])?
                        }
                    }
                    Ok(())
                },
            );
        };
        let right = &j.data.plans[&j.table];
        let key = |row: &Row, right_side: bool| -> Result<Option<crate::Row>> {
            let mut k = Vec::with_capacity(j.keys.len());
            for &(a, b) in &j.keys {
                let value = &row[if right_side { b } else { a }];
                if value.is_null() {
                    return Ok(None);
                }
                k.push(segments::cell(value, &self.plan.columns[a].1)?)
            }
            Ok(Some(k))
        };
        let mut index = BTreeMap::<crate::Row, Vec<Row>>::new();
        let (mut bytes, mut rows) = (0, 0);
        j.data
            .scan_snapshot(&j.table, right, start, Some(end), None, |r, _| {
                check()?;
                if !(start..end).contains(&r[0].as_i64().ok_or("503 invalid timestamp")?) {
                    return Ok(());
                }
                if let Some(k) = key(r, true)? {
                    bytes += r.iter().map(payload).sum::<usize>()
                        + r.len() * std::mem::size_of::<Value>()
                        + k.iter().flatten().map(Vec::len).sum::<usize>();
                    rows += 1;
                    if rows > 100_000 || bytes > 32 << 20 {
                        return Err("400 narrow JOIN right side".into());
                    }
                    index.entry(k).or_default().push(r.clone());
                }
                Ok(())
            })?;
        let mut pairs = 0;
        self.data
            .scan_snapshot(self.table, self.plan, start, Some(end), None, |r, _| {
                check()?;
                let t = r[0].as_i64().ok_or("503 invalid timestamp")?;
                if !(start..end).contains(&t) {
                    return Ok(());
                }
                let matches = key(r, false)?.and_then(|k| index.get(&k));
                if matches.is_none() && !j.left {
                    return Ok(());
                }
                let mut joined = r.clone();
                if let Some(matches) = matches {
                    for other in matches {
                        pairs += 1;
                        if pairs > 500_000 {
                            return Err("400 narrow JOIN fanout".into());
                        }
                        joined.truncate(r.len());
                        joined.extend_from_slice(other);
                        result.accept(Cow::Borrowed(&joined), t, filters)?
                    }
                } else {
                    joined.resize(r.len() + right.columns.len(), Value::Null);
                    result.accept(Cow::Borrowed(&joined), t, filters)?
                }
                Ok(())
            })
    }
}
impl Join {
    pub fn width(&self) -> usize {
        self.data.plans[&self.table].columns.len()
    }
}

// Shared by limited SQL reads and joins. A discarded sample
// never needs to be cloned or charged to the retained result.
struct Top {
    limit: usize,
    desc: bool,
    window_tail: bool,
    serial: usize,
    heap: std::collections::BinaryHeap<(i64, usize, usize)>,
}
impl Top {
    fn new(limit: usize, desc: bool, window_tail: bool) -> Self {
        Self {
            limit,
            desc,
            window_tail,
            serial: 0,
            heap: Default::default(),
        }
    }
    fn cutoff(&self) -> Option<i64> {
        if self.heap.len() < self.limit {
            return None;
        }
        let rank = self.heap.peek()?.0;
        Some(if self.desc { -rank } else { rank })
    }

    fn position(&mut self, time: i64) -> Option<usize> {
        let rank = if self.desc { -time } else { time };
        let n = self.heap.len();
        self.serial += 1;
        let tie = if self.window_tail {
            usize::MAX - self.serial
        } else {
            n
        };
        if n < self.limit {
            self.heap.push((rank, tie, n));
            return Some(n);
        }
        let mut worst = self.heap.peek_mut()?;
        if rank > worst.0 || (rank == worst.0 && !self.window_tail) {
            return None;
        }
        worst.0 = rank;
        if self.window_tail {
            worst.1 = tie;
        }
        Some(worst.2)
    }
}

// Keep at most LIMIT numeric keys. A value order cannot tighten a time
// bound, so every matching observation competes before projection.
struct Ranked {
    column: usize,
    desc: bool,
    limit: usize,
    heap: std::collections::BinaryHeap<Candidate>,
}

struct Candidate {
    value: Value,
    desc: bool,
    slot: usize,
}
impl Candidate {
    fn compare(&self, other: &Self) -> std::cmp::Ordering {
        if self.value.is_null() || other.value.is_null() {
            return self.value.is_null().cmp(&other.value.is_null());
        }
        let order = filters::compare(&self.value, &other.value).expect("numeric rank");
        if self.desc { order.reverse() } else { order }
    }
}
impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.compare(other).then_with(|| self.slot.cmp(&other.slot))
    }
}
impl Ranked {
    fn position(&mut self, row: &Row) -> Option<usize> {
        let slot = self.heap.len();
        let mut entry = Candidate {
            value: row[self.column].clone(),
            desc: self.desc,
            slot,
        };
        if slot < self.limit {
            self.heap.push(entry);
            return Some(slot);
        }
        let mut worst = self.heap.peek_mut()?;
        if !entry.compare(&worst).is_lt() {
            return None;
        }
        entry.slot = worst.slot;
        *worst = entry;
        Some(worst.slot)
    }
}

pub(super) struct RawRows {
    ranked: Option<Ranked>,
    top: Option<Top>,
    rows: Vec<Row>,
    bytes: usize,
    native: bool,
}

impl RawRows {
    #[cfg(feature = "run-sql")]
    pub(super) fn bounded(limit: usize, order: Option<usize>, desc: bool) -> Self {
        Self {
            ranked: order.filter(|&i| i != 0).map(|column| Ranked {
                column,
                desc,
                limit,
                heap: Default::default(),
            }),
            top: (order == Some(0)).then(|| Top::new(limit, desc, false)),
            rows: vec![],
            bytes: 0,
            native: false,
        }
    }

    #[cfg(feature = "run-sql")]
    pub(super) fn into_rows(self) -> Vec<Row> {
        self.rows
    }

    pub(super) fn accept(&mut self, row: Cow<'_, Row>, t: i64, filters: &[Filter]) -> Result<()> {
        if !filters.iter().all(|f| f.matches(&row)) {
            return Ok(());
        }
        let pos = if let Some(rank) = &mut self.ranked {
            let Some(i) = rank.position(&row) else {
                return Ok(());
            };
            i
        } else if let Some(top) = &mut self.top {
            let Some(i) = top.position(t) else {
                return Ok(());
            };
            i
        } else {
            self.rows.len()
        };
        // Preserve the extended SQL scan budgets. Native reads already have
        // a validated LIMIT of at most 100,000 rows.
        if !self.native {
            if pos < self.rows.len() {
                self.bytes -= self.rows[pos].iter().map(payload).sum::<usize>()
            }
            self.bytes += row.iter().map(payload).sum::<usize>();
            if pos >= 100_000 || (pos + 1) * row.len() > 1_000_000 || self.bytes > 32 << 20 {
                return Err("400 narrow SQL scan or add LIMIT".into());
            }
        }
        if pos < self.rows.len() {
            self.rows[pos] = row.into_owned()
        } else {
            self.rows.push(row.into_owned())
        }
        Ok(())
    }
}
