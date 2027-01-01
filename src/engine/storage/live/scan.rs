//! Map indexed and legacy run blocks to one ordered stream. Keep manifest
//! filenames borrowed until a snapshot explicitly takes ownership.
use super::*;
use crate::engine::scan::{Flow, Order, Plan};
use std::convert::Infallible;
use std::sync::Arc;

pub(super) enum FileRef<'a> {
    Manifest(&'a str),
    Indexed(&'a Arc<str>),
}
impl FileRef<'_> {
    pub fn retain(&self) -> Arc<str> {
        match self {
            Self::Manifest(s) => Arc::from(*s),
            Self::Indexed(s) => Arc::clone(s),
        }
    }
}
impl std::ops::Deref for FileRef<'_> {
    type Target = str;
    fn deref(&self) -> &str {
        match self {
            Self::Manifest(s) => s,
            Self::Indexed(s) => s,
        }
    }
}
pub(super) struct Block<'a> {
    pub file: FileRef<'a>,
    pub offset: u64,
    pub length: u64,
    pub min: i64,
    pub max: i64,
}

impl LiveFiles {
    pub(super) fn visit_disk(
        &self,
        name: &str,
        start: i64,
        end: i64,
        series: Option<&dyn Fn(usize) -> bool>,
        mut visit: impl FnMut(Block<'_>) -> bool,
    ) -> bool {
        let mut plan = Plan::new(start, end, Order::Storage);
        let mut emit = |block: Block<'_>| {
            Ok::<_, Infallible>(if visit(block) { Flow::Next } else { Flow::Stop })
        };
        let mut scan = |blocks: &[Value]| {
            plan.execute(
                &mut blocks.iter(),
                Iterator::next,
                |b| {
                    (b["stream"] == name).then(|| {
                        (
                            b["min_time"].as_i64().unwrap_or(i64::MIN),
                            b["max_time"].as_i64().unwrap_or(i64::MAX),
                        )
                    })
                },
                |_, b, _, _| {
                    if series.is_some_and(|accept| !series_index::may_match(b, accept)) {
                        return Ok(Flow::Next);
                    }
                    emit(Block {
                        file: FileRef::Manifest(b["file"].as_str().unwrap()),
                        offset: b["offset"].as_u64().unwrap(),
                        length: b["length"].as_u64().unwrap(),
                        min: b["min_time"].as_i64().unwrap_or(i64::MIN),
                        max: b["max_time"].as_i64().unwrap_or(i64::MAX),
                    })
                },
            )
            .unwrap()
        };
        let manifest = self.read_index.needs_manifest(name);
        if manifest {
            for n in 0..self.next_delta {
                let d = read_inventory(&self.files.out, n);
                if !scan(d["blocks"].as_array().unwrap()) {
                    return false;
                }
            }
        }
        if !scan(&self.files.blocks) {
            return false;
        }
        if !manifest && let Some(blocks) = self.read_index.streams.get(name) {
            return plan
                .execute(
                    &mut blocks.blocks.iter().enumerate(),
                    Iterator::next,
                    |(_, b)| Some((b.min, b.max)),
                    |_, (i, b), _, _| {
                        if series
                            .is_some_and(|accept| !self.read_index.raw_series.may_match(i, accept))
                        {
                            return Ok(Flow::Next);
                        }
                        emit(Block {
                            file: FileRef::Indexed(&b.file),
                            offset: b.offset,
                            length: b.length,
                            min: b.min,
                            max: b.max,
                        })
                    },
                )
                .unwrap();
        }
        true
    }
}
