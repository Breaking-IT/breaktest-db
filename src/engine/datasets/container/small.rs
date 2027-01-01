//! Small direct commits often have only one raw block. Its grouped rollup
//! levels are independent work, even though all streams must publish together.
use super::super::rollup::{GroupedLevels, Levels};
use super::*;
use std::sync::LazyLock;

pub(super) fn enabled(buffer: &Buffer) -> bool {
    static SMALL: LazyLock<bool> = LazyLock::new(|| {
        std::env::var_os("BREAKTEST_DB_DIRECT_SMALL").as_deref() != Some("0".as_ref())
    });
    *SMALL && buffer.count <= 16_384 && buffer.bytes <= 4 << 20
}

struct Frame {
    key: String,
    lo: i64,
    hi: i64,
    data: Vec<u8>,
    endpoints: Vec<u8>,
    totals: Option<String>,
}

impl Transaction<'_> {
    pub(super) fn append_small(
        &mut self,
        name: &str,
        key: &str,
        plan: &Plan,
        chunks: &[Arc<Chunk>],
        max_rows: usize,
    ) -> Result<bool> {
        // Leave order-sensitive global continuation sums on the ordinary
        // path, along with fragmented and pre-encoded inputs. Bound the
        // number of cells staged for both summary levels, even with a
        // compact input whose groups are all unique.
        let Some(grouped) = &plan.grouped else {
            return Ok(false);
        };
        let rows: usize = chunks.iter().map(|c| c.len()).sum();
        if plan.summaries.is_some()
            || plan.rollup.is_some()
            || rows < 512
            || chunks.len() > 2
            || max_rows < 512
            || chunks.iter().any(|c| c.encoded.get().is_some())
            || rows * grouped.schema.len() > 196_608
            || grouped.measures.widths.len() > 2
        {
            return Ok(false);
        }
        let tasks = chunks.len() + grouped.measures.widths.len();
        let lanes = compression_workers().min(tasks);
        if lanes < 2 {
            return Ok(false);
        }
        // Keep all workers bounded by the existing process-wide permits.
        // Fall back to the streaming path if every permit is already in use.
        let parts = codec::parallel_chunks(lanes, 1, |begin, end| -> Result<Option<Vec<Frame>>> {
            if begin == 0 && end == lanes {
                return Ok(None);
            }
            let range = begin * tasks / lanes..end * tasks / lanes;
            encode(name, key, plan, chunks, max_rows, range, usize::MAX)
        });
        // Only the caller touches shard writers. Restore the exact raw then
        // rollup order before calculating offsets and immutable page carries.
        self.append_frames(chunks[0].period, parts)
    }

    fn append_frames(
        &mut self,
        period: u32,
        parts: Vec<Result<Option<Vec<Frame>>>>,
    ) -> Result<bool> {
        // Check the entire reduction before writing. A worker exceeding its
        // staging budget must not leave the other level partially published.
        let staged = parts.into_iter().collect::<Result<Vec<_>>>()?;
        if staged.iter().any(Option::is_none) {
            return Ok(false);
        }
        for frames in staged.into_iter().flatten() {
            for frame in frames {
                self.append_indexed(
                    period,
                    &frame.key,
                    frame.lo,
                    frame.hi,
                    &frame.data,
                    &frame.endpoints,
                    frame.totals,
                )?;
            }
        }
        Ok(true)
    }

    pub(super) fn append_consolidated(
        &mut self,
        d: &super::super::rollup::Deferred,
        plan: &Plan,
        max_rows: usize,
    ) -> Result<bool> {
        let grouped = plan.grouped.as_ref().unwrap();
        if d.rows < 1024
            || d.rows * grouped.schema.len() > 524_288
            || max_rows < 512
            || grouped.measures.widths.len() != 2
            || compression_workers() < 2
        {
            return Ok(false);
        }
        let parts = codec::parallel_chunks(2, 1, |begin, end| {
            if end - begin != 1 {
                // Both levels assigned to the caller. Stream them instead.
                return Ok(None);
            }
            let start = d.chunks.len() + begin;
            encode(
                &d.table,
                "",
                plan,
                &d.chunks,
                max_rows,
                start..start + 1,
                2 << 20,
            )
        });
        self.append_frames(d.period, parts)
    }
}

fn encode(
    name: &str,
    key: &str,
    plan: &Plan,
    chunks: &[Arc<Chunk>],
    max_rows: usize,
    range: std::ops::Range<usize>,
    mut remaining: usize,
) -> Result<Option<Vec<Frame>>> {
    let grouped = plan.grouped.as_ref().unwrap();
    let mut frames = Vec::new();
    for task in range {
        if let Some(chunk) = chunks.get(task) {
            let (data, totals) = compress(chunk, &plan.columns);
            frames.push(Frame {
                key: key.to_owned(),
                lo: chunk.min,
                hi: chunk.max,
                data,
                totals,
                endpoints: vec![],
            });
            continue;
        }
        let width = grouped.measures.widths[task - chunks.len()];
        let level = GroupedLevels {
            dimensions: grouped.dimensions.clone(),
            measures: Levels {
                fields: grouped.measures.fields.clone(),
                widths: vec![width],
                origin: grouped.measures.origin,
            },
            schema: grouped.schema.clone(),
        };
        let mut overflow = false;
        let result = level.write(name, chunks, max_rows, |stream, rows, columns, edges| {
            let (lo, hi, data) = Transaction::encode_block(rows, columns);
            let endpoints = endpoints::pack(edges)?;
            let Some(left) = remaining.checked_sub(data.len() + endpoints.len()) else {
                overflow = true;
                return Err("rollup staging limit".into());
            };
            remaining = left;
            frames.push(Frame {
                key: stream.into(),
                lo,
                hi,
                data,
                endpoints,
                totals: None,
            });
            Ok(())
        });
        if overflow {
            return Ok(None);
        }
        result?;
    }

    Ok(Some(frames))
}

#[test]
fn raw_blocks_and_grouped_levels_are_byte_identical_across_task_boundaries() {
    use super::super::buffer;
    let profile: super::super::Profile = serde_json::from_value(json!({
        "version":1,"lifecycle":"continuous",
        "settings":{"flush_ms":60000,"flush_rows":50000,"flush_bytes":8388608,
            "partition":"month","durable_writes":true},
        "tables":{"ports":[["time","timestamp_us",false],["device","text",true],
            ["watts","float64",true],["bytes","int64",false]]},
        "tags":{"ports":["device"]},
        "grouped_rollups":{"ports":{"dimensions":["device"],
            "fields":["watts","bytes"],"intervals":[100,1200],"origin":7}}
    }))
    .unwrap();
    let plans = profile.compile().unwrap();
    let plan = &plans["ports"];
    for n in [32, 513, 2048] {
        let rows = (0..n)
            .map(|i| {
                vec![
                    json!(i * 193 % 9000),
                    json!((i % 5 != 0).then(|| format!("ap-{}", i % 27))),
                    json!([None, Some(0.5), Some(-0.0)][i % 3]),
                    json!(i64::MAX - i as i64),
                ]
            })
            .collect();
        let data = buffer::prepare(plan, rows, true).unwrap();
        let mut chunks = vec![];
        buffer::append(&mut chunks, data, 1024);
        let mut expected = Vec::new();
        for c in &chunks {
            expected.push((
                "ports/0".to_owned(),
                c.min,
                c.max,
                compress(c, &plan.columns).0,
            ));
        }
        plan.grouped
            .as_ref()
            .unwrap()
            .write("ports", &chunks, 1024, |key, rows, columns, _| {
                let (lo, hi, data) = Transaction::encode_block(rows, columns);
                expected.push((key.to_owned(), lo, hi, data));
                Ok(())
            })
            .unwrap();
        let tasks = chunks.len() + 2;
        let level =
            |i: usize, budget| encode("ports", "", plan, &chunks, 1024, i..i + 1, budget).unwrap();
        let actual: Vec<_> = (chunks.len()..tasks)
            .flat_map(|i| level(i, 2 << 20).unwrap())
            .map(|frame| (frame.key, frame.lo, frame.hi, frame.data))
            .collect();
        assert_eq!(actual, expected[chunks.len()..]);
        assert!(level(tasks - 1, 1).is_none());
        for split in 1..tasks {
            let actual: Vec<_> = [0..split, split..tasks]
                .into_iter()
                .flat_map(|range| {
                    encode("ports", "ports/0", plan, &chunks, 1024, range, usize::MAX)
                        .unwrap()
                        .unwrap()
                })
                .map(|frame| (frame.key, frame.lo, frame.hi, frame.data))
                .collect();
            assert_eq!(actual, expected);
        }
    }
}
