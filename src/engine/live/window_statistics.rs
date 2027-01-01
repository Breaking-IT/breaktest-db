//! Exact response-time histograms for an arbitrary [start_us, end_us) window,
//! reduced from raw rows inside storage. The backend applies the same
//! percentile_cont as before, without transferring every raw request.
use super::*;
pub(super) mod hierarchy;
pub(super) mod rollup;

// Keep exact millisecond bins. Promote only busy series, and leave long
// durations and negative sentinels in the ordered sparse tail.
#[derive(Default)]
pub(super) struct Group {
    pub count: i64,
    pub failed: i64,
    dense: Vec<u64>,
    sparse: BTreeMap<i64, u64>,
}

impl Group {
    fn add(&mut self, success: Option<bool>, time: Option<i64>, successful_only: bool) {
        self.count += 1;
        self.failed += i64::from(success == Some(false));
        if successful_only && success == Some(false) {
            return;
        }
        if let Some(x) = time {
            if self.count >= 64 && self.dense.is_empty() && (0..512).contains(&x) {
                self.dense.resize(512, 0);
            }
            if let Some(n) = self
                .dense
                .get_mut(x as usize)
                .filter(|_| (0..512).contains(&x))
            {
                *n += 1;
            } else {
                *self.sparse.entry(x).or_default() += 1;
            }
        }
    }

    pub(super) fn bins(mut self) -> BTreeMap<i64, u64> {
        for (x, n) in self.dense.into_iter().enumerate() {
            if n > 0 {
                *self.sparse.entry(x as i64).or_default() += n;
            }
        }
        self.sparse
    }

    fn merge(&mut self, b: Group) {
        self.count += b.count;
        self.failed += b.failed;
        // Merge partial workers without converting dense bins to trees.
        if self.dense.is_empty() {
            self.dense = b.dense;
        } else {
            for (dst, n) in self.dense.iter_mut().zip(b.dense) {
                *dst += n;
            }
        }
        for (x, n) in b.sparse {
            if let Some(bin) = self
                .dense
                .get_mut(x as usize)
                .filter(|_| (0..512).contains(&x))
            {
                *bin += n;
            } else {
                *self.sparse.entry(x).or_default() += n;
            }
        }
    }
}

type Groups = BTreeMap<(Option<String>, Option<String>), Group>;

pub(super) fn requests(state: &State, start: i64, end: i64, successful_only: bool) -> Groups {
    hierarchy::query(
        state,
        hierarchy::Source::Requests { successful_only },
        start,
        end,
        |a, b, width, count| request_tiles(state, a, b, successful_only, width, count),
    )
}

fn request_tiles(
    state: &State,
    start: i64,
    end: i64,
    successful_only: bool,
    width: i64,
    count: usize,
) -> Vec<Groups> {
    let tile = |r: &[Option<i64>]| {
        if count == 1 {
            0
        } else {
            ((r[0].unwrap() - start) / width) as usize
        }
    };
    let _span = crate::engine::profile::span("window_requests");
    let engine = state.engine.as_ref().unwrap();
    let rows = &engine.series.rows;
    let status: Vec<_> = rows
        .iter()
        .take(4096)
        .map(|row| row[2].as_ref().map(|b| b[0] != 0))
        .collect();
    let init = || {
        (0..status.len() * count)
            .map(|_| Group::default())
            .collect::<Vec<_>>()
    };
    let mut hot = init();
    let mut cold: Vec<_> = (0..count).map(|_| HashMap::<usize, Group>::new()).collect();
    let add = |hot: &mut Vec<Group>, r: &[Option<i64>]| {
        let id = r[1].unwrap() as usize;
        hot[tile(r) * status.len() + id].add(status[id], r[2], successful_only);
    };
    if !(state.sealed
        && rows.len() <= 256
        && engine.parallel_requests(start..end, &[0, 1, 6], None, 8, init, add, |part| {
            for (total, partial) in hot.iter_mut().zip(part) {
                if partial.count > 0 {
                    total.merge(partial);
                }
            }
        }))
    {
        engine.scan_numeric("requests_raw", start, end, &[0, 1, 6], |r| {
            let id = r[1].unwrap() as usize;
            if id < status.len() {
                add(&mut hot, r);
            } else {
                let success = rows[id][2].as_ref().map(|b| b[0] != 0);
                cold[tile(r)]
                    .entry(id)
                    .or_default()
                    .add(success, r[2], successful_only);
            }
        });
    }
    let mut hot = hot.into_iter();
    cold.into_iter()
        .map(|extra| {
            let mut groups = Groups::new();
            for (id, g) in hot.by_ref().take(status.len()).enumerate().chain(extra) {
                if g.count == 0 {
                    continue;
                }
                let row = &rows[id];
                groups
                    .entry((text(&row[1]), text(&row[0])))
                    .or_default()
                    .merge(g);
            }
            groups
        })
        .collect()
}

// A transaction dictionary can change on each block. Borrow names for
// lookup, owning just one copy per distinct label over the whole scan.
#[derive(Default)]
struct TransactionGroups {
    named: BTreeMap<String, Group>,
    unnamed: Group,
}

impl TransactionGroups {
    fn add(
        &mut self,
        name: Option<&str>,
        success: Option<bool>,
        duration: Option<i64>,
        successful_only: bool,
    ) {
        match name {
            None => self.unnamed.add(success, duration, successful_only),
            Some(name) => {
                if let Some(group) = self.named.get_mut(name) {
                    group.add(success, duration, successful_only);
                } else {
                    let mut group = Group::default();
                    group.add(success, duration, successful_only);
                    self.named.insert(name.to_owned(), group);
                }
            }
        }
    }

    fn finish(self) -> Groups {
        let mut groups: Groups = self
            .named
            .into_iter()
            .map(|(name, group)| ((Some(name), None), group))
            .collect();
        if self.unnamed.count != 0 {
            groups.insert((None, None), self.unnamed);
        }
        groups
    }
}

pub(super) fn transactions(state: &State, start: i64, end: i64, successful_only: bool) -> Groups {
    let _span = crate::engine::profile::span("window_transactions");
    let engine = state.engine.as_ref().unwrap();
    let mut groups = Groups::new();
    if state.sealed {
        return hierarchy::query(
            state,
            hierarchy::Source::Transactions { successful_only },
            start,
            end,
            |a, b, width, count| {
                let mut tiles: Vec<_> = (0..count).map(|_| TransactionGroups::default()).collect();
                engine.scan_transaction_timings(a, b, |time, name, success, duration| {
                    let i = if count == 1 {
                        0
                    } else {
                        ((time - a) / width) as usize
                    };
                    tiles[i].add(name, success, duration.map(i64::from), successful_only);
                });
                tiles.into_iter().map(TransactionGroups::finish).collect()
            },
        );
    } else {
        engine.scan_projected("transactions", start, end, &[0, 3, 4, 7], |r| {
            groups.entry((text(&r[3]), None)).or_default().add(
                r[4].as_ref().map(|v| v[0] != 0),
                r[7].as_ref().map(|v| i32v(v) as i64),
                successful_only,
            );
        });
    }
    groups
}

pub(super) fn query(s: &State, q: &Value) -> Result<Value> {
    s.engine.as_ref().ok_or("409 shared engine required")?;
    let start = q["start_us"].as_i64().ok_or("400 start_us")?;
    let end = q["end_us"].as_i64().ok_or("400 end_us")?;
    let groups = match q["source"].as_str() {
        Some("requests") => requests(s, start, end, false),
        Some("transactions") => transactions(s, start, end, false),
        _ => return Err("400 source".into()),
    };
    let rows: Vec<Value> = groups
        .into_iter()
        .map(|((transaction, sampler), g)| {
            let (count, failed) = (g.count, g.failed);
            let hist: Vec<Value> = g.bins().into_iter().map(|(x, n)| json!([x, n])).collect();
            json!([transaction, sampler, count, failed, hist])
        })
        .collect();
    Ok(json!({
        "columns": ["transaction_name", "sampler_name", "count", "failed_count", "histogram"],
        "rows": rows,
        "coverage": {"frontier_us": s.frontier * 1_000_000, "sealed": s.sealed, "gaps": s.gaps, "unknown": s.unknown},
    }))
}

#[test]
fn exact_bins_preserve_sparse_tail_and_success_policy() {
    for successful_only in [true, false] {
        let mut group = Group::default();
        for _ in 0..100 {
            group.add(Some(true), Some(17), successful_only);
        }
        group.add(Some(false), Some(17), successful_only);
        group.add(None, None, successful_only);
        group.add(None, Some(-1), successful_only);
        let mut late = Group::default();
        late.add(Some(true), Some(512), successful_only);
        late.add(Some(true), Some(17), successful_only);
        group.merge(late);
        assert_eq!((group.count, group.failed), (105, 1));
        assert_eq!(
            group.bins(),
            BTreeMap::from([
                (-1, 1),
                (17, if successful_only { 101 } else { 102 }),
                (512, 1)
            ])
        );
    }
}

#[test]
fn merging_worker_histograms_preserves_dense_and_sparse_overlap() {
    let mut total = Group::default();
    for success in [true, false] {
        let mut partial = Group::default();
        for x in [Some(-1), Some(3), Some(512), None]
            .into_iter()
            .cycle()
            .take(400)
        {
            partial.add(Some(success), x, false);
        }
        total.merge(partial);
    }
    assert_eq!((total.count, total.failed), (800, 400));
    assert_eq!(
        total.bins(),
        BTreeMap::from([(-1, 200), (3, 200), (512, 200)])
    );
}

#[test]
fn interleaved_transaction_labels_keep_null_and_empty_distinct() {
    let mut groups = TransactionGroups::default();
    for _ in 0..100 {
        for label in [None, Some(""), Some("a"), Some("b")] {
            groups.add(label, Some(false), Some(1), true);
            groups.add(label, Some(true), Some(3), true);
        }
    }
    let result = groups.finish();
    assert_eq!(result.len(), 4);
    for ((_, sampler), g) in result {
        assert!(sampler.is_none());
        assert_eq!((g.count, g.failed), (200, 100));
        assert_eq!(g.bins(), BTreeMap::from([(3, 100)]));
    }
}
