//! Exact frequencies for one time bucket grouped by one integer key.
//! Partial ranges still check every timestamp. Mixed and pending data are
//! merged via Grouped::slot using the same byte keys as the generic reader.
use super::*;
use std::sync::Mutex;

struct Frequencies {
    dense: Vec<u64>,
    other: BTreeMap<u64, u64>,
    nulls: u64,
    scratch: Vec<i32>,
}

impl Frequencies {
    fn new() -> Self {
        Self {
            dense: Vec::new(),
            other: BTreeMap::new(),
            nulls: 0,
            scratch: Vec::new(),
        }
    }

    fn ensure(&mut self, x: usize) {
        if self.dense.len() <= x {
            self.dense.resize((x + 1).next_power_of_two(), 0);
        }
    }

    fn add(&mut self, value: Option<i128>) {
        match value {
            None => self.nulls += 1,
            Some(x) if (0..65536).contains(&x) => {
                self.ensure(x as usize);
                self.dense[x as usize] += 1;
            }
            // Signed keys preserve their original two's complement bits.
            Some(x) => *self.other.entry(x as u64).or_default() += 1,
        }
    }

    // Bound per-worker sparse memory without imposing a per-worker limit
    // on query cardinality. The common dense path never takes the lock.
    fn flush_sparse(&mut self, shared: &Mutex<BTreeMap<u64, u64>>) -> Result<()> {
        if self.other.is_empty() {
            return Ok(());
        }
        let mut map = shared.lock().unwrap();
        for (x, count) in std::mem::take(&mut self.other) {
            *map.entry(x).or_default() += count;
            if map.len() > 100_000 {
                return Err(LIMIT.into());
            }
        }
        Ok(())
    }

    fn block(
        &mut self,
        decoder: &mut project::Decoder,
        block: project::Block<'_>,
        deleted: container::Deleted,
        width: usize,
        dim: usize,
        kind: &str,
        range: std::ops::Range<i64>,
        covered: bool,
        deadline: Option<Instant>,
    ) -> Result<()> {
        admit_block(deadline)?;
        let mut times = Vec::new();
        let mask = (1 << dim) | u64::from(!covered);
        decoder.scan(block, width, mask, |col, n, data| {
            if col == 0 {
                times = project::times(data, n);
                deleted.hide(&mut times);
                return Ok(());
            }
            if covered && project::packed_histogram(data, n, kind, &mut self.dense) {
                return Ok(());
            }
            if covered
                && project::dense_i32(data, n, kind, &mut self.scratch)
                && self.scratch.iter().all(|&x| (x as u32) < 65536)
            {
                self.ensure(*self.scratch.iter().max().unwrap() as usize);
                for &x in &self.scratch {
                    self.dense[x as usize] += 1;
                }
            } else {
                project::visit_integers(data, n, kind, |i, x| {
                    if covered || range.contains(&times[i]) {
                        self.add(x);
                    }
                })?;
            }
            Ok(())
        })
    }
}

impl Grouped<'_> {
    pub(super) fn histogram(
        &mut self,
        index: &container::Index,
        root: &std::path::Path,
        table: &str,
        a: i64,
        b: i64,
        report: &mut Report,
    ) -> Result<bool> {
        let [dim] = self.dims[..] else {
            return Ok(false);
        };
        if !self.filters.is_empty()
            || self.query.metrics.len() != 1
            || (self.query.fields[0].is_empty() && self.query.fields[dim].is_empty())
            || self.query.metrics[0].op != Count
            || self.query.lower(a)? != self.query.lower(b - 1)?
        {
            return Ok(false);
        }
        let columns = &self.query.plan.columns;
        let kind = columns[dim].1.as_str();
        let size = match kind {
            "smallint" => 2,
            "integer" | "uint32" => 4,
            "bigint" | "uint64" => 8,
            _ => return Ok(false),
        };
        let (_, _, blocks) = index.scan_size(table, a, b);
        let parts = (blocks / 32).clamp(1, 8);
        let sparse = Mutex::new(BTreeMap::new());
        let deadline = self.query.deadline;
        let results = crate::engine::codec::parallel_chunks(parts, 1, |begin, end| {
            if begin == end {
                return Ok(None);
            }
            let mut decoder = project::Decoder::new().map_err(storage)?;
            let mut local = Frequencies::new();
            let mut scanned = 0;
            index.aggregate_blocks(
                root,
                table,
                a..b,
                begin..end,
                parts,
                |bytes, deleted, lo, hi| {
                    scanned += 1;
                    local.block(
                        &mut decoder,
                        project::Block::VerifiedContainer(bytes),
                        deleted,
                        columns.len(),
                        dim,
                        kind,
                        a..b,
                        deleted.is_empty() && lo >= a && hi < b,
                        deadline,
                    )?;
                    if local.other.len() >= 4096 {
                        local.flush_sparse(&sparse)?;
                    }
                    Ok(())
                },
            )?;
            local.flush_sparse(&sparse)?;
            Ok::<_, String>(Some((local, scanned)))
        });
        let mut partial = Frequencies::new();
        let mut workers = 0;
        for result in results {
            let Some((local, scanned)) = result? else {
                continue;
            };
            workers += 1;
            report.raw_blocks += scanned;
            partial.nulls += local.nulls;
            if !local.dense.is_empty() {
                partial.ensure(local.dense.len() - 1);
                for (dst, count) in partial.dense.iter_mut().zip(local.dense) {
                    *dst += count;
                }
            }
        }
        report.scan_workers = report.scan_workers.max(workers);
        partial.other = sparse.into_inner().unwrap();
        // count(key) excludes nulls but must still emit the null group.
        if partial.nulls > 0 {
            let (_, slot) = self.slot(a, vec![None])?;
            self.query.row_count(slot, partial.nulls);
        }
        for (x, count) in partial
            .dense
            .into_iter()
            .enumerate()
            .map(|(i, c)| (i as u64, c))
            .chain(partial.other)
        {
            if count != 0 {
                let key = x.to_be_bytes()[8 - size..].to_vec();
                let (_, slot) = self.slot(a, vec![Some(key)])?;
                self.query.metrics[0].states[slot].count += count;
            }
        }
        Ok(true)
    }
}

#[test]
fn histogram_deadline_precedes_block_decode() {
    let dir = std::env::temp_dir().join(format!("bt-histogram-{}", std::process::id()));
    let profile = json!({"version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536,
            "partition":"month","durable_writes":true,"max_block_rows":1},
        "tables":{"points":[["time","timestamp_s",false],["watts","int32",true]]}});
    Store::default()
        .dispatch(
            &dir,
            "/datasets/test/create",
            &serde_json::to_vec(&profile).unwrap(),
            false,
            None,
        )
        .unwrap();
    let db = Dataset::open_with_direct(dir.join(".datasets/dataset-test"), false, true).unwrap();
    let rows = serde_json::from_value(json!([[1, 7], [2, null], [3, 7]])).unwrap();
    db.durable_batch(BTreeMap::from([("points".into(), rows)]), false, None)
        .unwrap();
    let q = json!({"table":"points","start":0,"end":10,"interval":10,
        "group_by":["watts"],"aggregates":[["count","*"]],"explain":true});
    // Bypass panels' final timeout check so a completed scan cannot mask the bug.
    let result = db.execute(&q, None, None, None).unwrap();
    let deadline = Some(Instant::now());
    let expired = db.execute(&q, None, None, deadline);
    drop(db);
    fs::remove_dir_all(dir).unwrap();
    assert_eq!(result["plan"]["raw_blocks"], 3);
    assert_eq!(result["rows"], json!([[0, null, 1], [0, 7, 2]]));
    let error = "503 dashboard deadline exceeded";
    assert_eq!(expired.unwrap_err(), error);

    // Empty bytes would fail decoding if the worker checked after the scan.
    let mut decoder = project::Decoder::new().unwrap();
    let invalid = project::Block::VerifiedContainer(&[]);
    let mut worker = Frequencies::new();
    assert_eq!(
        worker.block(
            &mut decoder,
            invalid,
            Default::default(),
            2,
            1,
            "integer",
            0..10,
            true,
            deadline
        ),
        Err(error.into())
    );
}
