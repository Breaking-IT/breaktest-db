//! Producer-side compression. Helpers are shared across datasets. A busy
//! helper has no queue, so concurrent producers naturally take over the work.
use super::{Arc, Chunk, Result, compress, compression_workers, mpsc, segments, thread};
use std::sync::OnceLock;

struct Job {
    chunk: Arc<Chunk>,
    columns: Arc<segments::Schema>,
    done: mpsc::Sender<()>,
}

fn helpers() -> &'static [mpsc::SyncSender<Job>] {
    static HELPERS: OnceLock<Vec<mpsc::SyncSender<Job>>> = OnceLock::new();
    HELPERS.get_or_init(|| {
        (1..compression_workers())
            .filter_map(|_| {
                let (tx, rx) = mpsc::sync_channel::<Job>(0);
                thread::Builder::new()
                    .name("dataset-encode".into())
                    .spawn(move || {
                        for job in rx {
                            // A codec panic drops the completion token. The producer
                            // rejects the batch and this helper can serve later calls.
                            if std::panic::catch_unwind(|| {
                                job.chunk
                                    .encoded
                                    .get_or_init(|| compress(&job.chunk, &job.columns));
                            })
                            .is_ok()
                            {
                                let _ = job.done.send(());
                            }
                        }
                    })
                    .ok()
                    .map(|_| tx)
            })
            .collect()
    })
}

pub(in crate::engine::datasets) fn prepare_blocks(
    chunks: &[Arc<Chunk>],
    columns: &segments::Schema,
) -> Result<()> {
    // A highly fragmented request can generate thousands of tiny frames.
    // Stream those through the ordinary commit path to bound staging overhead.
    if chunks.len() > 128 {
        return Ok(());
    }
    let lanes = if chunks.len() > 1 { helpers() } else { &[] };
    let schema = (!lanes.is_empty()).then(|| Arc::new(columns.clone()));
    let (done, completed) = mpsc::channel();
    let mut pending = 0;
    for (index, chunk) in chunks.iter().enumerate() {
        // Keep the final block local. A single block needs no context switch.
        if index + 1 < chunks.len()
            && lanes.iter().any(|lane| {
                lane.try_send(Job {
                    chunk: chunk.clone(),
                    columns: schema.as_ref().unwrap().clone(),
                    done: done.clone(),
                })
                .is_ok()
            })
        {
            pending += 1;
        } else {
            chunk.encoded.get_or_init(|| compress(chunk, columns));
        }
    }
    drop(done);
    for _ in 0..pending {
        completed
            .recv()
            .map_err(|_| "503 dataset block encoding failed")?;
    }
    Ok(())
}
