//! The first series using a set owns its canonical JSON pairs. Later
//! series use a four-byte reference. A nonempty set always exceeds 4 bytes.
//! This keeps snapshots and checkpoint deltas self-contained and append-only.
use super::*;

impl SeriesRows {
    pub(crate) fn tag_bytes<'a>(&'a self, row: &'a Row) -> Option<&'a [u8]> {
        let b = row.get(7)?.as_deref()?;
        Some(if b.len() == 4 {
            self[i32v(b) as usize][7].as_deref().unwrap()
        } else {
            b
        })
    }
}
impl LiveFiles {
    pub(super) fn record_tag_set(&mut self, bytes: &[u8]) {
        let pairs: bt_ingest::TagSet = serde_json::from_slice(bytes).expect("canonical tag set");
        self.tag_bytes += bytes.len();
        for (k, v) in pairs {
            self.tag_values.entry(k).or_default().insert(v);
        }
        self.tag_sets
            .insert(bytes.to_vec(), self.series.rows.len() as u32);
    }
    pub(super) fn intern_tags(&mut self, key: &mut Row, source: &Option<Vec<u8>>) {
        let bytes = key[6].as_ref().unwrap();
        if let Some(&owner) = self.tag_sets.get(bytes) {
            // The very first series may itself recur. Keep its full key
            // when the remaining fields match (source inserted by caller).
            let first = &self.series.rows[owner as usize];
            if first[..5] != key[..5] || first[5] != *source || first[6] != key[5] {
                key[6] = i32cell(owner as i32);
            }
        } else {
            // Admission already collected the distinct values for this batch.
            self.tag_bytes += bytes.len();
            self.tag_sets
                .insert(bytes.clone(), self.series.rows.len() as u32);
        }
    }

    /// Optional exact, additive time-bucket summaries. A later batch may
    /// contribute another histogram to the same bucket.
    pub(super) fn tag_rollups(&mut self, rows: &[PackedRaw], config: &Value) {
        let reps = crate::engine::live::tags::representatives(&self.series.rows, config);
        let width = config["tag_rollup_us"].as_i64().unwrap_or(1_000_000);
        let rows = reduce(rows, reps, width, self.series.rows.len());
        self.auxiliary(
            "request_tag_1s",
            rows,
            [
                ("time", "bigint"),
                ("series_id", "integer"),
                ("count", "bigint"),
                ("histogram", "bytea"),
            ]
            .map(|(k, v)| (k.into(), v.into()))
            .to_vec(),
        );
    }
}

// Keep the normal sparse histogram for cold groups and outliers. Only
// allocate a small direct counter page after the group is demonstrably
// hot. Each page needs at least 64 rows, so counter pages take at most
// 16 bytes per row. Counters are batch-local (< 2^32 requests).
#[derive(Default)]
struct Counts {
    n: i64,
    hist: crate::engine::hist::Hist,
    page: Option<Box<[u32; 256]>>,
}
impl Counts {
    fn observe(&mut self, response: Option<i32>) {
        self.n += 1;
        if let Some(x) = response {
            if self.n >= 64 && (x as u32) < 256 {
                self.page.get_or_insert_with(|| Box::new([0; 256]))[x as usize] += 1;
            } else {
                self.hist.add(x, 1);
            }
        }
    }

    fn encode(mut self) -> Vec<u8> {
        if let Some(page) = self.page {
            for (i, &n) in page.iter().enumerate() {
                if n > 0 {
                    self.hist.add(i as i32, n as u64);
                }
            }
        }
        crate::engine::stats::hist_encode(&self.hist)
    }
}

fn reduce(rows: &[PackedRaw], reps: Option<&[i32]>, width: i64, series: usize) -> Vec<Row> {
    // Cache the latest bucket index per representative. Most
    // batches concern only one bucket. Bound scratch space for sparse runs.
    let mut hints = vec![usize::MAX; series.min(65_536).min(rows.len() * 4)];
    let mut groups = Vec::<(i64, i32, Counts)>::new();
    let mut lookup = HashMap::<(i64, i32), usize, FxBuild>::default();
    for r in rows {
        let id = reps.map_or(r.series, |v| v[r.series as usize]);
        let hint = hints.get_mut(id as usize);
        let hit = hint.as_deref().copied().unwrap_or(usize::MAX);
        let idx =
            if hit < groups.len() && (r.time.wrapping_sub(groups[hit].0) as u64) < width as u64 {
                hit
            } else {
                let time = (r.time / width) * width;
                let i = *lookup.entry((time, id)).or_insert_with(|| {
                    let i = groups.len();
                    groups.push((time, id, Counts::default()));
                    i
                });
                if let Some(hint) = hint {
                    *hint = i;
                }
                i
            };
        groups[idx].2.observe(r.response());
    }
    groups.sort_unstable_by_key(|g| (g.0, g.1));
    groups
        .into_iter()
        .map(|(time, id, counts)| {
            vec![
                i64cell(time),
                i32cell(id),
                i64cell(counts.n),
                Some(counts.encode()),
            ]
        })
        .collect()
}

#[test]
fn projected_counts_match_sorted_exact_pairs_across_page_and_bucket_boundaries() {
    // Duplicate representative, uncached representative and a null-only group.
    let mut reps: Vec<_> = (0..=70_001).collect();
    reps[1] = 0;
    let mut rows = vec![];
    let values = [
        None,
        Some(i32::MIN),
        Some(-1),
        Some(0),
        Some(1),
        Some(255),
        Some(256),
        Some(1025),
        Some(i32::MAX),
    ];
    for i in 0..2000 {
        let series = [0, 1, 70000, 70001][i % 4];
        let time = [1_000_000, 999_999, 0, 2_000_000, i64::MAX][i % 5];
        let elapsed = if series == 70001 {
            None
        } else {
            values[i % values.len()]
        };
        rows.push(PackedRaw::new(
            time,
            series,
            [None, None, None, None, elapsed],
        ));
    }
    for projected in [None, Some(reps.as_slice())] {
        let mut expected = BTreeMap::<_, (i64, BTreeMap<i32, u64>)>::new();
        for r in &rows {
            let id = projected.map_or(r.series, |p| p[r.series as usize]);
            let entry = expected
                .entry((r.time / 1_000_000 * 1_000_000, id))
                .or_default();
            entry.0 += 1;
            if let Some(v) = r.response() {
                *entry.1.entry(v).or_default() += 1;
            }
        }
        let result = reduce(&rows, projected, 1_000_000, reps.len());
        assert_eq!(result.len(), expected.len());
        for (row, ((start, id), (n, h))) in result.iter().zip(expected) {
            assert_eq!(row[0], i64cell(start));
            assert_eq!(row[1], i32cell(id));
            assert_eq!(row[2], i64cell(n));
            assert_eq!(row[3], Some(crate::engine::stats::hist_encode(&h)));
        }
    }
}
