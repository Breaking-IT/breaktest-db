//! Lazy text dictionaries and numeric bounds for immutable raw container extents.
//! Read-only clients reopen the catalog on each request. Key summaries by
//! the full leaf digest from its checksummed parent and the column ordinal,
//! never a path or offset that could be reused by an import or replacement.
use super::*;
use crate::engine::{codec::adaptive::project, memory};
use std::collections::{HashMap, VecDeque};

const SHARDS: usize = 16;
// Include the logical type. Equal encoded bytes can mean signed,
// unsigned or floating-point values in different datasets.
type Key = ([u8; 32], usize, u8);
fn tag(kind: &str) -> u8 {
    match kind {
        "text" => 0,
        "smallint" => 1,
        "integer" => 2,
        "bigint" => 3,
        "uint32" => 4,
        "uint64" => 5,
        "real" => 6,
        "double precision" => 7,
        _ => unreachable!("unsupported block summary type"),
    }
}

// Learn bounds only from a column the predicate already decoded. On a
// miss the normal reader runs, so a cold query never decodes twice here.
// For numeric entries [] denotes an all-null block and [lo, hi] excludes nulls.
pub(super) fn remember(hash: [u8; 32], col: usize, kind: &str, values: &projected::Numbers) {
    remember_bounds(hash, col, kind, || values.bounds());
}

pub(super) fn remember_bounds(
    hash: [u8; 32],
    col: usize,
    kind: &str,
    compute: impl FnOnce() -> Values,
) {
    let key = (hash, col, tag(kind));
    let cache = shard(&hash, col);
    if cache.lock().unwrap().entries.contains_key(&key) {
        return;
    }
    let bounds = compute();
    cache.lock().unwrap().insert(key, bounds);
}

// An empty slice means "unknown", e.g. a high-cardinality column.
type Values = Box<[Value]>;

#[derive(Default)]
struct Shard {
    entries: HashMap<Key, Values>,
    fifo: VecDeque<Key>,
}
static CACHE: OnceLock<[Mutex<Shard>; SHARDS]> = OnceLock::new();

fn shard(hash: &[u8; 32], col: usize) -> &'static Mutex<Shard> {
    &CACHE.get_or_init(Default::default)[(hash[0] as usize ^ col) % SHARDS]
}

pub(super) fn remember_text(hash: [u8; 32], col: usize, data: &[u8], n: usize) {
    let key = (hash, col, tag("text"));
    let cache = shard(&hash, col);
    if cache.lock().unwrap().entries.contains_key(&key) {
        return;
    }
    let values = summary(data, n);
    // An unknown set cannot exclude a block. Avoid evicting useful
    // bounds for other columns on scans larger than the cache.
    if !values.is_empty() {
        cache.lock().unwrap().insert(key, values);
    }
}

fn summary(data: &[u8], n: usize) -> Values {
    project::small_value_set(data, n)
        .into_iter()
        .map(|v| segments::value(v.map(<[u8]>::to_vec), "text"))
        .collect()
}

// An unknown summary must still contribute every value. Decode only that
// column, with no row materialization or increase to the shared cache budget.
#[cfg(feature = "sql")]
pub(super) fn visit_values(
    index: &Index,
    root: &Path,
    table: &str,
    width: usize,
    col: usize,
    decoder: &mut project::Decoder,
    mut visit: impl FnMut(&str),
) -> Result<()> {
    index.raw_leaves(root, table, |digest, load| {
        memory::admit("/query")?;
        let mut hash = [0; 32];
        hex::decode_to_slice(digest, &mut hash).map_err(storage)?;
        let key = (hash, col, tag("text"));
        let shard = shard(&hash, col);
        let cached = shard.lock().unwrap().entries.get(&key).cloned();
        if let Some(values) = cached.as_deref().filter(|v| !v.is_empty()) {
            values.iter().filter_map(Value::as_str).for_each(&mut visit);
            return Ok(());
        }
        let frame = load()?;
        decoder.scan(
            project::Block::VerifiedContainer(frame.verified()?),
            width,
            1 << col,
            |_, n, data| {
                if cached.is_none() {
                    let values = summary(data, n);
                    let complete = !values.is_empty();
                    values.iter().filter_map(Value::as_str).for_each(&mut visit);
                    shard.lock().unwrap().insert(key, values);
                    if complete {
                        return Ok(());
                    }
                }
                project::visit_text_values(data, n, |bytes| {
                    visit(std::str::from_utf8(bytes).map_err(storage)?);
                    Ok(())
                })
            },
        )
    })
}

pub(in crate::engine) fn clear() {
    if let Some(shards) = CACHE.get() {
        for shard in shards {
            *shard.lock().unwrap() = Shard::default();
        }
    }
}

impl Shard {
    fn insert(&mut self, key: Key, values: Values) {
        // Four short values at most. Reserve conservatively for table,
        // queue and allocation overhead. Admission pressure drops all shards.
        let limit = (memory::limit() / 64 / 384).min(24_576) as usize / SHARDS;
        if limit == 0 || self.entries.contains_key(&key) {
            return;
        }
        if self.entries.len() >= limit {
            let victim = self.fifo.pop_front().unwrap();
            self.entries.remove(&victim);
        }
        self.fifo.push_back(key);
        self.entries.insert(key, values);
    }
}

pub(super) enum Expr<'a> {
    Range(usize, &'a str, Box<dyn Fn(&[Value]) -> bool + Sync + 'a>),
    Test(usize, Box<dyn Fn(&Value) -> bool + Sync + 'a>),
    All(Vec<Self>),
    Any(Vec<Self>),
}

pub(super) use crate::engine::selection::Match;

impl Expr<'_> {
    fn evaluate(&self, check: &mut impl FnMut(&Self) -> Result<Match>) -> Result<Match> {
        let (terms, stop, mut result) = match self {
            Self::Test(..) | Self::Range(..) => return check(self),
            Self::All(terms) => (terms, Match::None, Match::All),
            Self::Any(terms) => (terms, Match::All, Match::None),
        };
        for term in terms {
            let verdict = term.evaluate(check)?;
            if verdict == stop {
                return Ok(stop);
            }
            if verdict == Match::Some {
                result = Match::Some;
            }
        }
        Ok(result)
    }
}

pub(super) struct Pruner<'a> {
    expr: Expr<'a>,
    width: usize,
    decoder: project::Decoder,
    // A fused reader can learn text summaries on its worker while it
    // decodes the predicate. Avoid a second decode on the producer.
    pub defer_text: bool,
    pub skipped: usize,
    pub numeric_skipped: usize,
}

impl<'a> Pruner<'a> {
    pub fn new(width: usize, terms: Vec<Expr<'a>>) -> Result<Option<Self>> {
        if terms.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            expr: Expr::All(terms),
            width,
            decoder: project::Decoder::streaming().map_err(storage)?,
            defer_text: false,
            skipped: 0,
            numeric_skipped: 0,
        }))
    }

    // Defer reading and hashing the leaf until a predicate needs a column
    // we haven't seen. Never hold the cache lock while performing I/O.
    pub fn check<'b>(
        &mut self,
        digest: &str,
        mut load: impl FnMut() -> Result<&'b [u8]>,
    ) -> Result<Match> {
        let (verdict, numeric) = self.expr.classify(digest, |col| {
            if self.defer_text {
                return Ok(None);
            }
            memory::admit("/query")?;
            let mut values = Values::default();
            self.decoder.scan(
                project::Block::VerifiedContainer(load()?),
                self.width,
                1 << col,
                |_, n, data| {
                    values = summary(data, n);
                    Ok(())
                },
            )?;
            Ok(Some(values))
        })?;
        if verdict == Match::None {
            if numeric {
                self.numeric_skipped += 1;
            } else {
                self.skipped += 1;
            }
        }
        Ok(verdict)
    }

    pub fn deferred(&self) -> Option<&Expr<'a>> {
        self.defer_text.then_some(&self.expr)
    }
}

impl Expr<'_> {
    // Broad scans already decode the requested columns on their workers.
    // Reuse known exclusions there without serializing file I/O or sharing
    // mutable decoders across threads. Unknown values always need a read.
    pub fn cached(&self, digest: &str) -> Result<(Match, bool)> {
        self.classify(digest, |_| Ok(None))
    }

    fn classify(
        &self,
        digest: &str,
        mut load: impl FnMut(usize) -> Result<Option<Values>>,
    ) -> Result<(Match, bool)> {
        let mut hash = [0; 32];
        hex::decode_to_slice(digest, &mut hash).map_err(storage)?;
        let mut numeric = false;
        let verdict = self.evaluate(&mut |term| {
            let (col, test) = match term {
                Expr::Test(col, test) => (*col, test.as_ref()),
                Expr::Range(col, kind, possible) => {
                    let key = (hash, *col, tag(kind));
                    let cache = shard(&hash, *col).lock().unwrap();
                    return Ok(if cache.entries.get(&key).is_some_and(|v| !possible(v)) {
                        numeric = true;
                        Match::None
                    } else {
                        Match::Some
                    });
                }
                _ => unreachable!(),
            };
            let key = (hash, col, tag("text"));
            let shard = shard(&hash, col);
            let matches = |values: &[Value]| Match::classify(values.iter().map(test));
            if let Some(values) = shard.lock().unwrap().entries.get(&key) {
                return Ok(matches(values));
            }
            let Some(values) = load(col)? else {
                return Ok(Match::Some);
            };
            let result = matches(&values);
            shard.lock().unwrap().insert(key, values);
            Ok(result)
        })?;
        Ok((verdict, numeric))
    }
}
