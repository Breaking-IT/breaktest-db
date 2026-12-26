//! Request tag plans compile dimensions to dense series lookups off the run lock.
use super::*;
use std::collections::{BTreeSet, HashSet};
use storage::live::SeriesRows;
pub(super) const METADATA: &str = "request_metadata";
pub(super) fn metadata_columns() -> Vec<(String, String)> {
    [
        ("time", "bigint"),
        ("run_id", "text"),
        ("sampler", "text"),
        ("location", "text"),
        ("elapsed", "integer"),
        ("metadata", "text"),
        ("source", "bigint"),
        ("sequence", "bigint"),
        ("offset", "integer"),
    ]
    .map(|(k, v)| (k.into(), v.into()))
    .to_vec()
}
type Tags = BTreeMap<String, String>;
const BUILTIN: [&str; 7] = [
    "sampler",
    "transaction",
    "success",
    "status",
    "location",
    "source",
    "run_id",
];
fn defaults(v: &Value) -> Result<Tags> {
    v.get("run_tags")
        .map(|tags| {
            serde_json::from_value(tags.clone())
                .map_err(|_| "400 run_tags must be a string map".to_owned())
        })
        .unwrap_or(Ok(Tags::new()))
}
pub(super) fn validate(v: &Value) -> Result<()> {
    let tags = defaults(v)?;
    if tags.len() > 64
        || tags.len() as u64 > v["max_tag_keys"].as_u64().unwrap_or(64)
        || (!tags.is_empty() && v["max_tag_values"] == 0)
        || tags
            .iter()
            .any(|(k, v)| !bt_ingest::valid_tag_key(k) || v.len() > 1024)
    {
        return Err("400 invalid run_tags".into());
    }
    for key in [
        "max_tag_sets",
        "max_tagged_series",
        "max_tag_bytes",
        "max_tag_values",
        "max_tag_keys",
    ] {
        if v.get(key).is_some_and(|x| x.as_u64().is_none()) {
            return Err(format!("400 invalid {key}"));
        }
    }
    if v.get("compact_request_columns")
        .is_some_and(|x| !x.is_boolean())
    {
        return Err("400 compact_request_columns must be boolean".into());
    }
    if v.get("tag_rollups").is_some_and(|x| !x.is_boolean()) {
        return Err("400 tag_rollups must be boolean".into());
    }
    if v.get("tag_rollup_us").is_some_and(|x| {
        !x.as_i64()
            .is_some_and(|w| (1_000_000..=3_600_000_000).contains(&w) && w % 1_000_000 == 0)
    }) {
        return Err("400 tag_rollup_us must be whole seconds up to one hour".into());
    }
    if let Some(keys) = v.get("tag_rollup_by") {
        let keys = keys.as_array().ok_or("400 tag_rollup_by array")?;
        if keys.is_empty()
            || keys.len() > 16
            || keys
                .iter()
                .any(|k| !k.as_str().is_some_and(bt_ingest::valid_metadata_key))
        {
            return Err("400 invalid tag_rollup_by".into());
        }
    }
    Ok(())
}
pub(super) fn admit(
    s: &State,
    source: usize,
    keys: &[Row],
) -> Result<BTreeMap<String, HashSet<String>>> {
    let mut added = BTreeMap::<String, HashSet<String>>::new();
    let e = s.engine.as_ref().unwrap();
    let mut new = HashSet::new();
    for key in keys {
        if let Some(Some(set)) = key.get(6) {
            if !e.tag_sets.contains_key(set) {
                new.insert(set);
            }
        }
    }
    if e.tag_sets.len() + new.len() > s.setting("max_tag_sets", 100_000) as usize {
        return Err("413 tag set limit".into());
    }
    if !new.is_empty() {
        // Validate the delta without mutating the committed catalog. Repeated
        // series do not rebuild or walk the run's distinct-value sets.
        let mut bytes = e.tag_bytes;
        // Borrow the usual unescaped strings, allocating only for a new
        // distinct key/value or a JSON escape that needs decoding.
        let mut insert = |k: &str, v: &str| {
            if !e.tag_values.get(k).is_some_and(|vs| vs.contains(v))
                && !added.get(k).is_some_and(|vs| vs.contains(v))
            {
                added.entry(k.to_owned()).or_default().insert(v.to_owned());
            }
        };
        for (k, v) in defaults(&s.config)? {
            insert(&k, &v);
        }
        for set in new {
            bytes += set.len();
            if bytes > s.setting("max_tag_bytes", 16 << 20) as usize {
                return Err("413 tag dictionary bytes".into());
            }
            let pairs: Vec<Pair<'_>> = serde_json::from_slice(set).unwrap();
            for Pair(k, v) in pairs {
                insert(&k, &v);
            }
        }
        let mut key_count = e.tag_values.len();
        for (k, values) in &added {
            let existing = e.tag_values.get(k);
            key_count += usize::from(existing.is_none());
            if values.len() + existing.map_or(0, HashSet::len)
                > s.setting("max_tag_values", 10_000) as usize
            {
                return Err("413 tag value limit".into());
            }
        }
        if key_count > s.setting("max_tag_keys", 64) as usize {
            return Err("413 tag key limit".into());
        }
    }
    let limit = s.setting("max_tagged_series", 250_000) as usize;
    if e.series.tagged.saturating_add(keys.len()) > limit {
        // At the limit compare canonical keys and count only distinct additions.
        // Equal wire sets are allowed to have different dictionary indices.
        let mut distinct = HashSet::new();
        for key in keys.iter().filter(|r| r.len() > 6) {
            if !e.series.contains_tagged(source, key)
                && distinct.insert(key)
                && e.series.tagged + distinct.len() > limit
            {
                return Err("413 tagged series limit".into());
            }
        }
    }
    Ok(added)
}
use std::borrow::Cow;
#[derive(serde::Deserialize)]
struct Pair<'a>(#[serde(borrow)] Cow<'a, str>, #[serde(borrow)] Cow<'a, str>);

/// Postings keep a single shared pair for every distinct dimension value.
/// The per-series forward index stores only references to these pairs.
struct Posting {
    pair: Arc<(String, String)>,
    owners: Vec<usize>,
}
impl std::ops::Deref for Posting {
    type Target = [usize];
    fn deref(&self) -> &Self::Target {
        &self.owners
    }
}
struct TagRefs(Vec<Arc<(String, String)>>);
impl TagRefs {
    fn keys(&self) -> impl Iterator<Item = &String> {
        self.0.iter().map(|p| &p.0)
    }
    fn get(&self, k: &str) -> Option<&String> {
        // Canonical pairs are strictly sorted by the wire validator.
        let i = self.0.binary_search_by(|p| p.0.as_str().cmp(k)).ok()?;
        Some(&self.0[i].1)
    }
}
#[derive(Default)]
pub(crate) struct Index {
    sets: HashMap<usize, TagRefs>,
    owners: Vec<usize>,
    postings: BTreeMap<String, BTreeMap<String, Posting>>,
}
/// The run configuration and series IDs are immutable. Resolve only the
/// appended suffix, even if a concurrent reader still pins an older index.
/// Store IDs instead of cloning potentially large dimension strings.
#[derive(Default)]
pub(crate) struct Projection {
    groups: HashMap<u64, Vec<i32>>,
    ids: Vec<i32>,
}
impl Projection {
    pub(crate) fn representatives(&mut self, rows: &SeriesRows, config: &Value) -> Option<&[i32]> {
        use std::hash::BuildHasher;
        let keys = config["tag_rollup_by"].as_array()?;
        if self.ids.len() == rows.len() {
            return Some(&self.ids);
        }
        let defaults = defaults(config).unwrap();
        // A reader may still pin the previous query index. Never rebuild all
        // postings under the write lock just to project the appended suffix.
        let tuple = |i: usize| {
            let row = &rows[i];
            let pairs: Vec<Pair<'_>> = rows
                .tag_bytes(row)
                .map(|b| serde_json::from_slice(b).unwrap())
                .unwrap_or_default();
            keys.iter()
                .map(|k| k.as_str().unwrap())
                .chain(["success"])
                .map(|k| {
                    if let Some(col) = BUILTIN.iter().position(|&x| x == k) {
                        return builtin(row, col).map(Cow::Borrowed);
                    }
                    match pairs.binary_search_by(|pair| pair.0.as_ref().cmp(k)) {
                        Ok(pos) => Some(pairs[pos].1.clone()),
                        Err(_) => defaults.get(k).map(|v| Cow::Borrowed(v.as_str())),
                    }
                })
                .collect::<Vec<_>>()
        };
        for id in self.ids.len()..rows.len() {
            let values = tuple(id);
            let hash = self.groups.hasher().hash_one(&values);
            let candidates = self.groups.entry(hash).or_default();
            let rep = candidates
                .iter()
                .copied()
                .find(|&prev| tuple(prev as usize) == values)
                .unwrap_or_else(|| {
                    candidates.push(id as i32);
                    id as i32
                });
            self.ids.push(rep);
        }
        Some(&self.ids)
    }
}
fn builtin(row: &Row, col: usize) -> Option<&str> {
    let b = row.get(col)?.as_deref()?;
    if col == 2 {
        Some(if b == [1] { "true" } else { "false" })
    } else {
        std::str::from_utf8(b).ok()
    }
}
impl Index {
    fn build(rows: &SeriesRows) -> Self {
        let mut index = Self::default();
        for r in rows.iter() {
            index.append(r);
        }
        index
    }
    pub(crate) fn append(&mut self, r: &Row) {
        let id = self.owners.len();
        let owner = match r.get(7).and_then(Option::as_deref) {
            None => usize::MAX,
            Some(b) if b.len() == 4 => i32v(b) as usize,
            Some(b) => {
                let pairs: Vec<Pair<'_>> = serde_json::from_slice(b).unwrap();
                let mut refs = Vec::with_capacity(pairs.len());
                for Pair(k, v) in pairs {
                    let values = match self.postings.get_mut(k.as_ref()) {
                        Some(values) => values,
                        None => self.postings.entry(k.to_string()).or_default(),
                    };
                    let posting = match values.get_mut(v.as_ref()) {
                        Some(posting) => posting,
                        None => values.entry(v.to_string()).or_insert_with(|| Posting {
                            pair: Arc::new((k.into_owned(), v.into_owned())),
                            owners: Vec::new(),
                        }),
                    };
                    posting.owners.push(id);
                    refs.push(posting.pair.clone());
                }
                self.sets.insert(id, TagRefs(refs));
                id
            }
        };
        self.owners.push(owner);
    }
    fn value<'a>(
        &'a self,
        id: usize,
        row: &'a Row,
        k: &str,
        defaults: &'a Tags,
    ) -> Option<&'a str> {
        if let Some(i) = BUILTIN.iter().position(|&x| x == k) {
            return builtin(row, i);
        }
        self.sets
            .get(&self.owners[id])
            .and_then(|set| set.get(k))
            .or_else(|| defaults.get(k))
            .map(String::as_str)
    }
}
#[derive(Default)]
struct Group {
    n: u64,
    errors: u64,
    sum: i128,
    timed: u64,
    h: Hist,
}
impl Group {
    fn observe(&mut self, x: i32, n: u64) {
        self.timed += n;
        self.sum += i128::from(x) * i128::from(n);
        self.h.add(x, n);
    }
}
mod query;
pub(super) fn plan(s: &State, q: &Value) -> Result<read::DeferredWire> {
    let e = s.engine.as_ref().ok_or("409 full run required")?;
    let series = e.series.rows.clone();
    let defaults = defaults(&s.config)?;
    let coverage = s.stream_coverage();
    let filters = query::predicates(q)?;
    let rank = query::Rank::parse(q)?;
    if q.get("filters").is_some() {
        return Err("400 use tag_filters".into());
    }
    if q["table"] == "tags" {
        if rank.is_some() {
            return Err("400 ranking requires grouped metrics".into());
        }
        let bytes = e.tag_bytes;
        return Ok(Box::new(move |_| {
            let idx = series.tag_index.get_or_init(|| Index::build(&series));
            let mut tags = BTreeMap::<&str, BTreeSet<&str>>::new();
            let mut size = 0;
            let mut matching_series = 0usize;
            for (id, row) in series.iter().enumerate() {
                if !filters
                    .iter()
                    .all(|(k, f)| f.matches(idx.value(id, row, k, &defaults)))
                {
                    continue;
                }
                matching_series += 1;
                for k in BUILTIN
                    .into_iter()
                    .chain(defaults.keys().map(String::as_str))
                    .chain(
                        idx.sets
                            .get(&idx.owners[id])
                            .into_iter()
                            .flat_map(|m| m.keys().map(String::as_str)),
                    )
                {
                    if let Some(v) = idx.value(id, row, k, &defaults) {
                        if tags.entry(k).or_default().insert(v) {
                            size += v.len() + 16;
                        }
                    }
                }
                if size > 8 << 20 {
                    return Err("413 tag discovery budget".into());
                }
            }
            let cardinality: BTreeMap<_, _> = tags.iter().map(|(&k, v)| (k, v.len())).collect();
            // Conservative Cartesian upper bound with a separate missing bucket.
            let mut choices: Vec<_> = cardinality
                .iter()
                .filter(|(k, n)| !BUILTIN.contains(k) && **n > 1 && **n <= 64)
                .map(|(&k, &n)| (n, k))
                .collect();
            choices.sort_unstable();
            let mut groups = 1;
            let mut recommended = Vec::new();
            for (n, k) in choices {
                if groups * (n + 1) > 256 || recommended.len() == 3 {
                    break;
                }
                recommended.push(k);
                groups *= n + 1;
            }
            Ok(
                json!({"tags":tags,"cardinality":cardinality,"matching_series":matching_series,"recommended_tag_rollup_by":recommended,"series":series.len(),"tag_sets":idx.sets.len(),"tag_bytes":bytes,"coverage":coverage}),
            )
        }));
    }
    let start = q["start_us"].as_i64().ok_or("400 start_us")?;
    let end = q["end_us"].as_i64().ok_or("400 end_us")?;
    if start < 0 || start >= end || end > MAX_SECONDS * 1_000_000 {
        return Err("400 tag range".into());
    }
    if q["table"] == METADATA {
        if !filters.is_empty() || rank.is_some() {
            return Err("400 metadata does not support tag filters or ranking".into());
        }
        let limit = q
            .get("limit")
            .map_or(Some(100), Value::as_u64)
            .filter(|n| (1..=1000).contains(n))
            .ok_or("400 metadata limit")?;
        let p = e.plan_projected(METADATA, start, end, &[0, 1, 2, 3, 4, 5, 6, 7, 8]);
        return Ok(Box::new(move |_| {
            let mut rows = Vec::new();
            let mut size = 0;
            p.scan(start, end, |r| {
                if rows.len() < limit as usize && size < 8 << 20 {
                    size += r.iter().flatten().map(Vec::len).sum::<usize>();
                    let data: Value = serde_json::from_slice(r[5].as_deref().unwrap()).unwrap();
                    rows.push(json!([
                        int64(&r[0]),
                        text(&r[2]),
                        text(&r[3]),
                        i32v(r[4].as_deref().unwrap()),
                        data,
                        int64(&r[6]),
                        int64(&r[7]),
                        i32v(r[8].as_deref().unwrap())
                    ]));
                }
            });
            Ok(
                json!({"columns":["time","sampler","location","elapsed","metadata","source","sequence","offset"],"rows":rows,"coverage":coverage}),
            )
        }));
    }
    let width = q
        .get("bucket_us")
        .map_or(Some(end - start), Value::as_i64)
        .filter(|v| *v > 0)
        .ok_or("400 bucket_us")?;
    let keys: Vec<String> = serde_json::from_value(q.get("group_by").cloned().unwrap_or(json!([])))
        .map_err(|_| "400 group_by")?;
    if keys.len() > 16
        || filters.len() > 64
        || keys.iter().collect::<HashSet<_>>().len() != keys.len()
        || keys
            .iter()
            .chain(filters.keys())
            .any(|k| !bt_ingest::valid_metadata_key(k))
        || q.get("filters").is_some()
    {
        return Err("400 invalid tag query, use tag_filters".into());
    }
    if q["table"] == "transactions_by_tag" {
        let p = e.plan_projected(TX, start, end, &[0, 1, 2, 3, 4, 5, 6]);
        return Ok(Box::new(move |_| {
            // The column codec dictionaries repeated tag tuples. Resolve a
            // transaction's full key only on its first appearance in this scan.
            let mut ids = HashMap::<Row, Option<usize>>::new();
            let mut names = HashMap::<Vec<Option<String>>, usize>::new();
            let mut totals = Totals::default();
            let mut bins = 0;
            let mut bytes = 0;
            let mut exceeded = false;
            p.scan(start, end, |mut row| {
                if exceeded {
                    return;
                }
                let time = int64(&row[0]);
                let elapsed = row[5].take().map(|b| i32v(&b));
                row[0] = None;
                let failed = row[4].as_deref() == Some(&[0]);
                let id = if let Some(id) = ids.get(&row) {
                    *id
                } else {
                    bytes += row.iter().flatten().map(Vec::len).sum::<usize>();
                    if ids.len() >= 100_000 || bytes > 16 << 20 {
                        exceeded = true;
                        return;
                    }
                    let pairs: bt_ingest::TagSet =
                        serde_json::from_slice(row[6].as_deref().unwrap()).unwrap();
                    let mut labels: Tags = pairs.into_iter().collect();
                    for (i, key) in [(1, "run_id"), (2, "location"), (3, "transaction")] {
                        if let Some(v) = text(&row[i]) {
                            labels.insert(key.into(), v);
                        }
                    }
                    labels.insert("success".into(), (!failed).to_string());
                    let value = |k: &String| labels.get(k).or_else(|| defaults.get(k));
                    let id = filters
                        .iter()
                        .all(|(k, v)| v.matches(value(k).map(String::as_str)))
                        .then(|| {
                            let tuple = keys.iter().map(|k| value(k).cloned()).collect();
                            let next = names.len();
                            *names.entry(tuple).or_insert(next)
                        });
                    ids.insert(row, id);
                    id
                };
                if let Some(id) = id {
                    let bucket = start + (time - start) / width * width;
                    let g = totals.entry((bucket, id)).or_default();
                    g.n += 1;
                    g.errors += u64::from(failed);
                    if let Some(x) = elapsed {
                        let before = g.h.len();
                        g.observe(x, 1);
                        bins += g.h.len() - before;
                    }
                    exceeded = totals.len() > 100_000 || bins > 2_000_000;
                }
            });
            if exceeded {
                return Err("413 transaction tag budget".into());
            }
            let mut tuples = vec![vec![]; names.len()];
            for (tuple, id) in names {
                tuples[id] = tuple;
            }
            render(totals, tuples, keys, coverage, false, rank)
        }));
    }
    let interval = s.config["tag_rollup_us"].as_i64().unwrap_or(1_000_000);
    let compatible = s.config["tag_rollup_by"].as_array().is_none_or(|allowed| {
        keys.iter()
            .chain(filters.keys())
            .all(|k| k == "success" || allowed.iter().any(|v| v == k.as_str()))
    });
    let roll = compatible
        && s.config["tag_rollups"] == true
        && [start, end, width].iter().all(|v| v % interval == 0);
    let mut p = if roll {
        e.plan_projected("request_tag_1s", start, end, &[0, 1, 2, 3])
    } else {
        e.plan_projected("requests_raw", start, end, &[0, 1, 6])
    };
    Ok(Box::new(move |_| {
        let index = series.tag_index.get_or_init(|| Index::build(&series));
        let mut names = HashMap::<Vec<Option<&str>>, usize>::new();
        let mut selected = Vec::with_capacity(series.len());
        let mut mask = Vec::with_capacity(series.len());
        for (id, r) in series.iter().enumerate() {
            let matches = filters.iter().all(|(k, v)| {
                if let query::Predicate::Eq(v) = v
                    && !defaults.contains_key(k)
                    && !BUILTIN.contains(&k.as_str())
                {
                    index
                        .postings
                        .get(k)
                        .and_then(|m| m.get(v))
                        .is_some_and(|ids| ids.binary_search(&index.owners[id]).is_ok())
                } else {
                    v.matches(index.value(id, r, k, &defaults))
                }
            });
            mask.push(matches);
            selected.push(matches.then(|| {
                let tuple = keys
                    .iter()
                    .map(|k| index.value(id, r, k, &defaults))
                    .collect();
                let next = names.len();
                (
                    *names.entry(tuple).or_insert(next),
                    r[2].as_deref() == Some(&[0]),
                )
            }));
            if names.len() > 100_000 {
                return Err("413 too many tag groups".into());
            }
        }
        if !roll && !filters.is_empty() {
            p.restrict_tags(mask);
        }
        let mut totals = HashMap::<(i64, usize), Group, crate::engine::FxBuild>::default();
        // A whole-range percentile needs only a direct integer lookup.
        let single = width >= end - start;
        let mut dense: Vec<Group> = if single {
            (0..names.len()).map(|_| Group::default()).collect()
        } else {
            vec![]
        };
        let mut bins = 0usize;
        // Whole-range raw queries have no bucket lookup. Count common
        // durations directly (at most 2 MiB) and fold them into the same
        // exact histogram as outliers once per distinct value.
        if !roll && single && (1..=1024).contains(&dense.len()) {
            let mut counters = vec![[0u64; 256]; dense.len()];
            p.scan_numeric_while(false, |v| {
                if let Some((id, failed)) = selected[v[1].unwrap() as usize] {
                    let g = &mut dense[id];
                    g.n += 1;
                    g.errors += u64::from(failed);
                    if let Some(x) = v[2] {
                        if (x as u64) < 256 {
                            counters[id][x as usize] += 1;
                        } else {
                            let before = g.h.len();
                            g.observe(x as i32, 1);
                            bins += g.h.len() - before;
                        }
                    }
                }
                bins <= 2_000_000
            });
            for (g, counts) in dense.iter_mut().zip(counters) {
                for (ms, count) in counts.into_iter().enumerate() {
                    if count != 0 {
                        bins += 1;
                        if bins > 2_000_000 {
                            return Err("413 tag result budget".into());
                        }
                        g.observe(ms as i32, count);
                    }
                }
            }
        } else {
            let mut consume = |t: i64, id: usize, n: u64, x: Option<i32>, hist: Option<&[u8]>| {
                if totals.len() > 100_000 || bins > 2_000_000 {
                    return;
                }
                if let Some((group, failed)) = selected[id] {
                    let g = if single {
                        &mut dense[group]
                    } else {
                        let bucket = start + (t - start) / width * width;
                        totals.entry((bucket, group)).or_default()
                    };
                    g.n += n;
                    if failed {
                        g.errors += n;
                    }
                    let before = g.h.len();
                    if let Some(b) = hist {
                        stats::visit_hist(b, |x, n| g.observe(x, n));
                    }
                    if let Some(x) = x {
                        g.observe(x, 1);
                    }
                    bins += g.h.len() - before;
                }
            };
            if !names.is_empty() {
                if roll {
                    p.scan(start, end, |r| {
                        consume(
                            int64(&r[0]),
                            i32v(r[1].as_deref().unwrap()) as usize,
                            int64(&r[2]) as u64,
                            None,
                            r[3].as_deref(),
                        )
                    });
                } else {
                    p.scan_numeric(|v| {
                        consume(
                            v[0].unwrap(),
                            v[1].unwrap() as usize,
                            1,
                            v[2].map(|x| x as i32),
                            None,
                        )
                    });
                }
            }
        }
        if totals.len() > 100_000 || bins > 2_000_000 {
            return Err("413 tag result budget".into());
        }
        for (i, g) in dense.into_iter().enumerate() {
            if g.n > 0 {
                totals.insert((start, i), g);
            }
        }
        let mut tuples = vec![vec![]; names.len()];
        for (tuple, id) in names {
            tuples[id] = tuple;
        }
        render(totals, tuples, keys, coverage, roll, rank)
    }))
}

type Totals = HashMap<(i64, usize), Group, crate::engine::FxBuild>;
fn render<T: AsRef<str> + Ord + serde::Serialize>(
    totals: Totals,
    tuples: Vec<Vec<Option<T>>>,
    keys: Vec<String>,
    coverage: Value,
    roll: bool,
    rank: Option<query::Rank>,
) -> Result<Value> {
    let mut rows = Vec::new();
    let mut sorted: Vec<_> = totals.into_iter().collect();
    sorted.sort_unstable_by(|((t, a), _), ((u, b), _)| (t, &tuples[*a]).cmp(&(u, &tuples[*b])));
    let mut size = 0;
    for ((t, id), g) in sorted {
        let mut row = vec![json!(t)];
        for v in &tuples[id] {
            size += v.as_ref().map_or(4, |s| s.as_ref().len());
            row.push(json!(v));
        }
        if size > 16 << 20 {
            return Err("413 tag result bytes".into());
        }
        let ps = stats::percentiles(&g.h);
        row.extend([
            json!(g.n),
            json!(g.errors),
            json!((g.timed > 0).then(|| g.sum as f64 / g.timed as f64)),
            ps[3].clone(),
            ps[4].clone(),
        ]);
        rows.push(row);
    }
    if let Some(rank) = rank {
        rank.apply(&mut rows, keys.len());
    }
    let columns = std::iter::once("time")
        .chain(keys.iter().map(String::as_str))
        .chain(["count", "errors", "avg_ms", "p95_ms", "p99_ms"])
        .collect::<Vec<_>>();
    Ok(json!({"columns":columns,"rows":rows,"coverage":coverage,"rollup":roll}))
}
pub(super) const TX: &str = "transaction_tags";
pub(super) fn tx_columns() -> Vec<(String, String)> {
    [
        ("time", "bigint"),
        ("run_id", "text"),
        ("location", "text"),
        ("transaction", "text"),
        ("success", "boolean"),
        ("elapsed", "integer"),
        ("tags", "text"),
    ]
    .map(|(k, v)| (k.into(), v.into()))
    .to_vec()
}

#[test]
fn appending_series_preserves_projection_and_pinned_postings() {
    let mut rows = SeriesRows::default();
    let mut projection = Projection::default();
    let config = json!({"tag_rollup_by":["service"],"run_tags":{"service":"api"}});
    let row = |success: bool, tag: Option<Vec<u8>>| {
        let mut r = vec![None; 8];
        r[2] = Some(vec![u8::from(success)]);
        r[7] = tag;
        r
    };
    rows.extend([row(true, Some(br#"[["service","api"]]"#.to_vec()))]);
    assert_eq!(projection.representatives(&rows, &config).unwrap(), [0]);
    rows.extend([row(false, i32cell(0)), row(true, None)]);
    assert_eq!(
        projection.representatives(&rows, &config).unwrap(),
        [0, 1, 0]
    );
    rows.tag_index.get_or_init(|| Index::build(&rows));
    let pinned = rows.clone();
    rows.extend([
        row(true, Some(br#"[["service","shop"]]"#.to_vec())),
        row(false, None),
        row(true, Some(br#"[["service","shop\n"]]"#.to_vec())),
        row(true, i32cell(5)),
    ]);
    assert_eq!(
        projection.representatives(&rows, &config).unwrap(),
        [0, 1, 0, 3, 1, 5, 5]
    );
    let old = pinned.tag_index.get().unwrap();
    assert_eq!(old.owners.len(), 3);
    assert!(!old.postings["service"].contains_key("shop"));
    assert!(rows.tag_index.get().is_none(), "rollup rebuilt query index");
    let current = rows.tag_index.get_or_init(|| Index::build(&rows));
    assert_eq!(current.postings["service"]["shop"].owners, [3]);
    assert_eq!(current.owners, Index::build(&rows).owners);
}
