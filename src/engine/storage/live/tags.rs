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
            self.record_tag_set(bytes);
        }
    }

    /// Optional exact, additive time-bucket summaries. A later batch may
    /// contribute another histogram to the same bucket.
    pub(super) fn tag_rollups(&mut self, rows: &[PackedRaw], config: &Value) {
        let reps = crate::engine::live::tags::representatives(&self.series.rows, config);
        let width = config["tag_rollup_us"].as_i64().unwrap_or(1_000_000);
        let mut groups =
            HashMap::<(i64, i32), (i64, crate::engine::hist::Hist), FxBuild>::default();
        for r in rows {
            let g = groups
                .entry((
                    r.time / width,
                    reps.map_or(r.series, |v| v[r.series as usize]),
                ))
                .or_default();
            g.0 += 1;
            if let Some(x) = r.response() {
                g.1.add(x, 1);
            }
        }
        let mut rows: Vec<_> = groups
            .into_iter()
            .map(|((sec, id), (n, h))| {
                vec![
                    i64cell(sec * width),
                    i32cell(id),
                    i64cell(n),
                    Some(crate::engine::stats::hist_encode(&h)),
                ]
            })
            .collect();
        rows.sort_unstable_by_key(|r| (int64(&r[0]), i32v(r[1].as_deref().unwrap())));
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
