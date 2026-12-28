//! Small direct commits publish immutable raw frames immediately. A bounded,
//! contiguous suffix can share one grouped reduction across many publications.
//! A writer lost before the reduction can recover it from the same raw frames.
use super::super::rollup::{Accumulator, Deferred};
use super::*;

const ROWS: usize = 65_536;
const BYTES: usize = 8 << 20;
const BLOCKS: usize = 1024;

impl Index {
    pub(super) fn validate_deferred(&self, profile: &super::super::Profile) -> Result<()> {
        if let Some(d) = &self.deferred
            && (!profile.grouped_rollups.contains_key(&d.table)
                || !self.audit.is_empty()
                || !self.retained.is_empty()
                || !(1..=ROWS).contains(&d.rows)
                || !(1..=BYTES).contains(&d.bytes)
                || !(1..=BLOCKS).contains(&d.blocks)
                || d.lo < 0
                || d.hi < d.lo
                || self
                    .partitions
                    .get(&d.period)
                    .and_then(|p| p.get(d.first.0))
                    .is_none_or(|p| d.first.1 > p.len))
        {
            return Err(storage("invalid deferred rollup extent"));
        }
        Ok(())
    }

    fn recover_chunks(&self, dataset: &Dataset, d: &Deferred) -> Result<Vec<Arc<Chunk>>> {
        let mut decoder = codec::adaptive::project::Decoder::new().map_err(storage)?;
        let mut chunks = Vec::with_capacity(d.blocks);
        let width = dataset.plans[&d.table].columns.len();
        let (mut rows, mut bytes) = (0, 0);
        self.selected_blocks(
            &dataset.root,
            &d.table,
            d.lo,
            d.hi.saturating_add(1),
            |(period, shard, at), _, _| period == d.period && (shard, at) >= d.first,
            |data, deleted, _| {
                if !deleted.is_empty() || chunks.len() >= d.blocks {
                    return Err(storage("invalid deferred rollup block"));
                }
                let chunk = Chunk::restore(&mut decoder, data, width, d.period, d.bytes - bytes)?;
                rows += chunk.len();
                bytes += chunk.size();
                chunks.push(chunk);
                Ok(())
            },
        )?;
        if chunks.len() != d.blocks
            || rows != d.rows
            || bytes != d.bytes
            || chunks.iter().map(|c| c.min).min() != Some(d.lo)
            || chunks.iter().map(|c| c.max).max() != Some(d.hi)
        {
            return Err(storage("inconsistent deferred rollup suffix"));
        }
        Ok(chunks)
    }
}

impl Transaction<'_> {
    /// Called once per commit before writing any raw frames. Only a single
    /// table and period can be pending. Drain before crossing either boundary,
    /// or when a post-rename retry reloaded the catalog without the RAM cache.
    pub(super) fn defer_grouped(
        &mut self,
        dataset: &Dataset,
        buffer: &Buffer,
        append: bool,
    ) -> Result<bool> {
        let eligible = dataset.direct_commit
            && append
            && buffer.count <= 16_384
            && self.next.audit.is_empty()
            && self.next.retained.is_empty()
            && dataset.direct_rollups;
        let Some((name, chunks)) = buffer.chunks.first_key_value().filter(|(name, chunks)| {
            eligible
                && buffer.chunks.len() == 1
                && dataset.plans[*name].grouped.is_some()
                && !chunks.is_empty()
                && chunks.len() <= BLOCKS
                && chunks
                    .iter()
                    .all(|c| c.period == chunks[0].period && c.encoded.get().is_none())
        }) else {
            self.drain_grouped(dataset)?;
            return Ok(false);
        };
        let period = chunks[0].period;
        let bytes = chunks.iter().map(|c| c.size()).sum::<usize>();
        if self.next.deferred.as_ref().is_some_and(|d| {
            d.table != *name
                || d.period != period
                || (d.chunks.is_empty() && d.accumulator.is_none())
                || d.rows + buffer.count > ROWS
                || d.bytes + bytes > BYTES
                || d.blocks + chunks.len() > BLOCKS
        }) {
            self.drain_grouped(dataset)?;
        }
        if bytes > BYTES {
            return Ok(false);
        }
        let mut d = self.next.deferred.take().unwrap_or_else(|| Deferred {
            table: name.clone(),
            period,
            first: self
                .next
                .partitions
                .get(&period)
                .and_then(|p| p.last().map(|part| (p.len() - 1, part.len)))
                .unwrap_or((0, HEADER)),
            lo: i64::MAX,
            hi: i64::MIN,
            rows: 0,
            bytes: 0,
            blocks: 0,
            chunks: vec![],
            accumulator: None,
        });
        if dataset.direct_accumulate && d.chunks.is_empty() {
            let plan = &dataset.plans[name];
            let grouped = plan.grouped.as_ref().unwrap();
            let update = || {
                let mut acc = if d.rows == 0 {
                    Accumulator::new(grouped)
                } else {
                    d.take_accumulator()?
                };
                acc.push(grouped, chunks, dataset.profile.settings.max_block_rows)
                    .then_some(acc)
            };
            // Keep both raw blocks parallel when a large publication fills
            // two chunks. If permits run out the caller does the remaining work.
            let lanes = if buffer.count >= 512 && chunks.len() <= 2 {
                compression_workers().min(1 + chunks.len())
            } else {
                1
            };
            let updated = if lanes > 1 {
                codec::parallel_chunks(lanes, 1, |begin, end| {
                    let result = if begin == 0 { update() } else { None };
                    for lane in begin.max(1)..end {
                        for chunk in chunks.iter().skip(lane - 1).step_by(lanes - 1) {
                            chunk.encoded.get_or_init(|| compress(chunk, &plan.columns));
                        }
                    }
                    result
                })
                .remove(0)
            } else {
                update()
            };
            d.accumulator = updated.map(|acc| Arc::new(std::sync::Mutex::new(Some(acc))));
            if d.accumulator.is_none() && d.rows > 0 {
                // A failed publish or budget overflow invalidates the entire
                // reduction. Restore only the already committed prefix once.
                d.chunks = self.next.recover_chunks(dataset, &d)?;
            }
        }
        if d.accumulator.is_none() {
            d.chunks.extend_from_slice(chunks);
        }
        d.bytes += bytes;
        d.blocks += chunks.len();
        for c in chunks {
            d.rows += c.len();
            d.lo = d.lo.min(c.min);
            d.hi = d.hi.max(c.max);
        }
        self.next.deferred = Some(d);
        Ok(true)
    }

    fn drain_grouped(&mut self, dataset: &Dataset) -> Result<()> {
        let Some(mut d) = self.next.deferred.take() else {
            return Ok(());
        };
        let grouped = dataset.plans[&d.table]
            .grouped
            .as_ref()
            .ok_or("503 missing deferred rollup profile")?;
        if let Some(acc) = d.take_accumulator() {
            return acc.finish(grouped, &d.table, |stream, rows, columns, edges| {
                let mut data = Vec::new();
                codec::adaptive::write_accumulated(&mut data, rows, columns);
                // Accumulated groups are sorted by tick and dimension tuple.
                let lo = crate::i64v(rows[0][0].as_ref().unwrap());
                let hi = crate::i64v(rows.last().unwrap()[0].as_ref().unwrap());
                self.append_frame(d.period, stream, lo, hi, &data, &endpoints::pack(edges)?)
            });
        }
        if d.chunks.is_empty() {
            d.chunks = self.next.recover_chunks(dataset, &d)?;
        }
        if self.append_consolidated(
            &d,
            &dataset.plans[&d.table],
            dataset.profile.settings.max_block_rows,
        )? {
            return Ok(());
        }
        grouped.write(
            &d.table,
            &d.chunks,
            dataset.profile.settings.max_block_rows,
            |stream, rows, columns, edges| self.block(d.period, stream, rows, columns, edges),
        )
    }
}

/// Caller holds the publication lock and syncs the directory after installing
/// the new view. Consolidation covers the same acknowledged checkpoint.
pub(in crate::engine::datasets) fn consolidate(dataset: &Dataset, index: &Index) -> Result<Index> {
    let mut tx = Transaction {
        root: &dataset.root,
        limit: dataset.profile.settings.max_file_bytes,
        next: index.clone(),
        active: None,
        parked: None,
        new_shard: false,
    };
    tx.next.link = None;
    tx.drain_grouped(dataset)?;
    tx.finish(false)
}

#[test]
fn pending_suffix_preserves_mixed_prefixes_and_restarts_across_periods() {
    for accumulate in [false, true] {
        check_pending_suffix(accumulate);
    }
}

#[cfg(test)]
fn check_pending_suffix(accumulate: bool) {
    let dir = std::env::temp_dir().join(format!("bt-rollup-{}-{accumulate}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let mut profile: super::super::Profile = serde_json::from_value(json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,
            "partition":"month","durable_writes":true,"max_file_bytes":65536},
        "tables":{"ports":[["time","timestamp_s",false],["device","text",true],
            ["watts","float64",true],["bytes","int64",false]]},
        "tags":{"ports":["device"]},
        "grouped_rollups":{"ports":{"dimensions":["device"],
            "fields":["watts","bytes"],"intervals":[10,20],"origin":3}}
    }))
    .unwrap();
    profile.stamp();
    fs::write(
        dir.join("profile.json"),
        serde_json::to_vec(&profile).unwrap(),
    )
    .unwrap();
    Index::init(&dir, &profile).unwrap();
    let open = |readonly| Dataset::open_with_direct(dir.clone(), readonly, true).unwrap();
    let mut db = open(false);
    db.direct_rollups = true;
    db.direct_accumulate = accumulate;
    db.direct_delta = true;
    let insert = |t: i64, v: f64| {
        let rows = vec![
            vec![json!(t), json!(""), json!(v), json!(i64::MAX)],
            vec![json!(t), json!(null), json!(null), json!(-1)],
        ];
        db.durable_batch(BTreeMap::from([("ports".into(), rows)]), false, None)
            .unwrap();
    };
    let feb = 31 * 86400;
    let check = |db: &Dataset| {
        for (start, end) in [
            (0, feb + 23),
            (1, 98),
            (3, 103),
            (3, 43),
            (23, 33),
            (21, 34),
        ] {
            for interval in [10, 20] {
                let mut q = json!({"table":"ports","start":start,"end":end,"interval":interval,"origin":3,
                    "group_by":["device"],"explain":true,
                    "aggregates":[["count","*"],["sum","watts"],["min","watts"],["max","watts"]]});
                let auto = db.aggregate(&q, None).unwrap();
                q["use_rollups"] = json!(false);
                let raw = db.aggregate(&q, None).unwrap();
                assert_eq!(auto["rows"], raw["rows"], "{q}: {auto}");
            }
        }
    };
    insert(3, -0.);
    insert(24, 1e20);
    db.persist(false).unwrap();
    insert(81, 2.);
    insert(25, -1e20);
    insert(26, 1.);
    check(&db);
    let before = open(true);
    check(&before);
    insert(feb + 4, 0.);
    insert(feb + 6, -0.);
    check(&db);
    let snapshot = db.snapshot("ports").index.unwrap();
    let deferred = snapshot.deferred.as_ref().unwrap();
    assert_eq!(deferred.rows, 4);
    assert_eq!(deferred.chunks.is_empty(), accumulate);
    assert_eq!(deferred.accumulator.is_some(), accumulate);
    let disk = Index::open(&dir, &profile, true).unwrap();
    let pending = disk.deferred.as_ref().unwrap();
    let restored = disk.recover_chunks(&db, pending).unwrap();
    for (a, b) in restored.iter().zip(&deferred.chunks) {
        for i in 0..a.len() {
            assert_eq!(a.cells(i), b.cells(i));
        }
    }
    let mut bad = pending.clone();
    bad.bytes -= 1;
    assert!(disk.recover_chunks(&db, &bad).is_err());
    bad.bytes += 1;
    bad.blocks += 1;
    assert!(disk.recover_chunks(&db, &bad).is_err());
    // A failed consolidation cannot replace the previous root or truncate
    // raw rows. Retrying after restart must rebuild from the published suffix.
    fs::create_dir(dir.join(PENDING)).unwrap();
    assert!(db.persist(false).is_err());
    fs::remove_dir(dir.join(PENDING)).unwrap();
    drop(db);
    let reopened = open(false);
    assert!(reopened.snapshot("ports").index.unwrap().deferred.is_none());
    check(&reopened);
    check(&before);
    drop(before);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}
