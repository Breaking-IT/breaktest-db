//! Independent reductions of immutable request blocks. Keep one partial per
//! worker and deliver them in storage order, including for scatter visitors.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::sync_channel;

static ACTIVE: AtomicUsize = AtomicUsize::new(0);
struct Workers(usize);

impl Workers {
    fn acquire() -> Self {
        let cap = std::thread::available_parallelism()
            .map_or(1, usize::from)
            .min(4);
        if cap < 2 {
            return Self(0);
        }
        // One large parallel scan per reader process. Other queries continue
        // through the original streaming path.
        if ACTIVE
            .compare_exchange(0, cap, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            Self(cap)
        } else {
            Self(0)
        }
    }
}
impl Drop for Workers {
    fn drop(&mut self) {
        if self.0 != 0 {
            ACTIVE.store(0, Ordering::Relaxed);
        }
    }
}

impl LiveFiles {
    /// Returns false without visiting any rows if the serial path is cheaper
    /// or the metadata would exceed the bounded plan. Only for sealed runs.
    pub(in crate::engine) fn parallel_requests<T: Send>(
        &self,
        window: std::ops::Range<i64>,
        cols: &[usize],
        ids: Option<&[u32]>,
        batch: usize,
        init: impl Fn() -> T + Sync,
        add: impl Fn(&mut T, &[Option<i64>]) + Sync,
        mut emit: impl FnMut(T),
    ) -> bool {
        const MAX_BLOCKS: usize = 16384;
        let mut blocks = Vec::new();
        self.visit_blocks(
            "requests_raw",
            window.start,
            window.end,
            ids,
            |file, offset, len| {
                if blocks.len() <= MAX_BLOCKS {
                    blocks.push((self.files.out.join(file), offset, len));
                }
            },
        );
        if !(24..=MAX_BLOCKS).contains(&blocks.len()) {
            return false;
        }
        let workers = Workers::acquire();
        if workers.0 == 0 {
            return false;
        }
        let _span = crate::engine::profile::span("parallel_request_blocks");
        let batch = batch.min(blocks.len() / workers.0);
        std::thread::scope(|scope| {
            let mut receivers = Vec::new();
            for lane in 0..workers.0 {
                let (tx, rx) = sync_channel(0);
                receivers.push(rx);
                let chunks = blocks.chunks(batch).skip(lane).step_by(workers.0);
                let (init, add, window) = (&init, &add, &window);
                scope.spawn(move || {
                    let mut files = codec::OpenSegments::default();
                    for chunk in chunks {
                        let mut result = init();
                        for (path, offset, len) in chunk {
                            crate::engine::memory::allocation(4 * 1024 * 1024);
                            files.numeric(path, *offset, offset + len, cols, |r| {
                                if window.contains(&r[0].unwrap()) {
                                    add(&mut result, r);
                                }
                            });
                        }
                        if tx.send(result).is_err() {
                            break;
                        }
                    }
                });
            }
            // Drop all receivers on unwind before scope joins the workers.
            for i in 0..blocks.len().div_ceil(batch) {
                emit(
                    receivers[i % workers.0]
                        .recv()
                        .expect("failed request scan"),
                );
            }
        });
        true
    }
}

#[test]
fn ordered_reduction_matches_streaming_with_late_blocks_and_clipped_edges() {
    let dir = std::env::temp_dir().join(format!(
        "bt-reduce-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&dir).unwrap();
    let mut store = LiveFiles::new(&dir, 10, usize::MAX);
    for block in (0..35).rev() {
        for n in 0..12 {
            store.raw(
                block * 12 + n,
                (n % 3) as u32,
                0,
                (n % 4 != 0).then_some(n as i32),
                Some(true),
            );
        }
        store.checkpoint(json!({}));
    }
    let mut expected = Vec::new();
    store.scan_numeric("requests_raw", 3, 419, &[0, 1, 6], |r| {
        expected.push(r.to_vec())
    });
    assert_eq!(expected.len(), 416);
    for batch in [1, 8] {
        let mut actual = Vec::new();
        let used = store.parallel_requests(
            3..419,
            &[0, 1, 6],
            None,
            batch,
            Vec::new,
            |part, r| part.push(r.to_vec()),
            |part| actual.extend(part),
        );
        if used {
            assert_eq!(actual, expected);
        } else {
            assert!(actual.is_empty());
        }
    }
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}
