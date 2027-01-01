//! A disposable cache of the pending grouped reduction. No references into
//! acknowledged raw batches survive push, and no partial results are emitted.
use super::{Bucket, Chunk, GroupedLevels, Result, Schema};
use std::{collections::HashMap, sync::Arc};

const BUDGET: usize = 8 << 20;

pub(in crate::engine::datasets) struct Accumulator {
    ids: HashMap<Vec<u8>, usize>,
    dimensions: Vec<crate::Row>,
    levels: Vec<Level>,
    remaining: usize,
}

struct Level {
    width: i64,
    phase: i64,
    bytes: usize,
    groups: Vec<Group>,
    index: HashMap<(i64, usize), usize>,
    // Most samples revisit the last bucket for this series. The full index
    // remains necessary for late data and interleaved senders.
    latest: Vec<usize>,
}

struct Group {
    tick: i64,
    id: usize,
    bucket: Bucket,
}

impl Level {
    fn bucket(
        &mut self,
        id: usize,
        time: i64,
        levels: &GroupedLevels,
        dimension_bytes: usize,
        max_rows: usize,
        remaining: &mut usize,
    ) -> Option<&mut Bucket> {
        use std::collections::hash_map::Entry;
        let tick = (time - (time - self.phase).rem_euclid(self.width)).max(0);
        let slot = &mut self.latest[id];
        if *slot == usize::MAX || self.groups[*slot].tick != tick {
            *slot = match self.index.entry((tick, id)) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    // Match GroupedLevels::write's drain condition.
                    let fields = &levels.measures.fields;
                    let bytes =
                        128 + 160 * fields.len() + 32 * levels.dimensions.len() + dimension_bytes;
                    if self.groups.len() + 1 >= max_rows || self.bytes + bytes >= 4 << 20 {
                        return None;
                    }
                    *remaining = remaining.checked_sub(bytes)?;
                    self.bytes += bytes;
                    let at = self.groups.len();
                    entry.insert(at);
                    self.groups.push(Group {
                        tick,
                        id,
                        bucket: Bucket {
                            rows: 0,
                            states: fields.iter().map(|(_, kind)| kind.empty()).collect(),
                        },
                    });
                    at
                }
            };
        }
        Some(&mut self.groups[*slot].bucket)
    }
}

impl Accumulator {
    pub fn new(levels: &GroupedLevels) -> Self {
        Self {
            ids: HashMap::new(),
            dimensions: Vec::new(),
            levels: levels
                .measures
                .widths
                .iter()
                .map(|&width| Level {
                    width,
                    phase: levels.measures.origin.rem_euclid(width),
                    bytes: 0,
                    groups: Vec::new(),
                    index: HashMap::new(),
                    latest: Vec::new(),
                })
                .collect(),
            remaining: BUDGET,
        }
    }

    /// On false the entire cache must be discarded. Recover from the raw
    /// suffix so fragment boundaries and floating-point order stay identical.
    pub fn push(&mut self, levels: &GroupedLevels, chunks: &[Arc<Chunk>], max_rows: usize) -> bool {
        let fields = &levels.measures.fields;
        let mut key = Vec::new();
        for chunk in chunks {
            for (i, &time) in chunk.times().iter().enumerate() {
                // One lookup across all resolutions. Lengths distinguish
                // adjacent variable-width cells, empty strings and nulls.
                key.clear();
                for &col in &levels.dimensions {
                    let cell = chunk.cell(col, i);
                    let size = cell.map_or(u32::MAX, |v| v.len() as u32);
                    let data = cell.unwrap_or_default();
                    if key.len() + 4 + data.len() >= 4 << 20 {
                        return false;
                    }
                    key.extend_from_slice(&size.to_ne_bytes());
                    key.extend_from_slice(data);
                }
                let id = if let Some(&id) = self.ids.get(&key) {
                    id
                } else {
                    let cost = 192 + 32 * levels.dimensions.len() + 2 * key.len();
                    if cost > self.remaining {
                        return false;
                    }
                    self.remaining -= cost;
                    let id = self.dimensions.len();
                    self.ids.insert(key.clone(), id);
                    self.dimensions.push(
                        levels
                            .dimensions
                            .iter()
                            .map(|&c| chunk.cell(c, i).map(<[u8]>::to_vec))
                            .collect(),
                    );
                    for level in &mut self.levels {
                        level.latest.push(usize::MAX);
                    }
                    id
                };

                let dimension_bytes = key.len() - 4 * levels.dimensions.len();
                for level in &mut self.levels {
                    let Some(b) = level.bucket(
                        id,
                        time,
                        levels,
                        dimension_bytes,
                        max_rows,
                        &mut self.remaining,
                    ) else {
                        return false;
                    };
                    b.rows += 1;
                    for (&(col, kind), state) in fields.iter().zip(&mut b.states) {
                        if let Some(cell) = chunk.cell(col, i) {
                            kind.push(state, time, cell);
                        }
                    }
                }
            }
        }
        true
    }

    pub fn finish(
        self,
        levels: &GroupedLevels,
        name: &str,
        mut emit: impl FnMut(&str, &[crate::Row], &Schema, &[u8]) -> Result<()>,
    ) -> Result<()> {
        drop(self.ids);
        for Level {
            width, mut groups, ..
        } in self.levels
        {
            if groups.is_empty() {
                continue;
            }
            groups.sort_unstable_by_key(|g| (g.tick, &self.dimensions[g.id]));
            let mut edges = Vec::new();
            let rows: Vec<_> = groups
                .into_iter()
                .map(|Group { tick, id, bucket }| {
                    let mut row = Vec::with_capacity(levels.schema.len());
                    row.push(Some(tick.to_be_bytes().to_vec()));
                    row.push(Some(bucket.rows.to_be_bytes().to_vec()));
                    row.extend(self.dimensions[id].iter().cloned());
                    row.extend(
                        bucket
                            .states
                            .into_iter()
                            .map(|s| Some(s.encode(&mut edges))),
                    );
                    row
                })
                .collect();
            emit(&format!("#{name}/{width}"), &rows, &levels.schema, &edges)?;
        }
        Ok(())
    }
}

#[test]
fn incremental_matches_streaming_for_nullable_keys_late_buckets_and_exact_sums() {
    use super::super::{Profile, buffer};
    use serde_json::json;
    let profile: Profile = serde_json::from_value(json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,
            "partition":"month","durable_writes":true},
        "tables":{"ports":[["time","timestamp_us",false],["device","text",true],
            ["mode","text",true],["watts","float64",true],["bytes","int64",false]]},
        "grouped_rollups":{"ports":{"dimensions":["device","mode"],
            "fields":["watts","bytes"],"intervals":[100,1200,2400],"origin":7}}
    }))
    .unwrap();
    let plans = profile.compile().unwrap();
    let plan = &plans["ports"];
    let grouped = plan.grouped.as_ref().unwrap();
    let keys = [
        (Some("ab"), Some("c")),
        (Some("a"), Some("bc")),
        (None, Some("")),
        (Some(""), None),
    ];
    let rows = (0..256)
        .map(|i| {
            let (device, mode) = keys[i % keys.len()];
            vec![
                json!([0, 1300, 7, 2407][i / 4 % 4]),
                json!(device),
                json!(mode),
                json!([Some(1e20), Some(-1e20), Some(1.), None][i / 16 % 4]),
                json!(i64::MAX - i as i64),
            ]
        })
        .collect();
    let mut chunks = vec![];
    buffer::append(&mut chunks, buffer::prepare(plan, rows, true).unwrap(), 9);
    let mut expected = Vec::new();
    grouped
        .write("ports", &chunks, 1024, |stream, rows, schema, edges| {
            expected.push((
                stream.to_owned(),
                rows.to_vec(),
                schema.clone(),
                edges.to_vec(),
            ));
            Ok(())
        })
        .unwrap();
    for split in [1, 3, chunks.len()] {
        let mut acc = Accumulator::new(grouped);
        for batch in chunks.chunks(split) {
            assert!(acc.push(grouped, batch, 1024));
        }
        let mut actual = Vec::new();
        acc.finish(grouped, "ports", |stream, rows, schema, edges| {
            actual.push((
                stream.to_owned(),
                rows.to_vec(),
                schema.clone(),
                edges.to_vec(),
            ));
            Ok(())
        })
        .unwrap();
        assert_eq!(actual, expected);
    }
    let limit = expected[0].1.len();
    assert!(!Accumulator::new(grouped).push(grouped, &chunks, limit));
    assert!(Accumulator::new(grouped).push(grouped, &chunks, limit + 1));
    let mut small = Accumulator::new(grouped);
    small.remaining = 1024;
    assert!(!small.push(grouped, &chunks, 1024));
}
