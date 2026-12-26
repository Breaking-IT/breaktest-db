//! Direct commits can sync independent shard files and the unpublished
//! catalog concurrently. Only the publisher writes data or renames files.
use super::{
    BufWriter, CATALOG, File, Index, PENDING, Path, PathBuf, Result, Transaction, mpsc, publish,
    storage, sync_directory, thread,
};
use std::io::{self, Write};
use std::sync::LazyLock;

const OPEN_WRITERS: usize = 4;
pub(super) type Writer = (PathBuf, BufWriter<File>);
type Job = (File, mpsc::Sender<io::Result<()>>);

// Shared, bounded and queue-free across datasets. If every worker is busy
// the publishing thread performs the sync itself.
static HELPERS: LazyLock<Vec<mpsc::SyncSender<Job>>> = LazyLock::new(|| {
    (0..OPEN_WRITERS)
        .filter_map(|_| {
            let (send, receive) = mpsc::sync_channel::<Job>(0);
            thread::Builder::new()
                .name("dataset-sync".into())
                .spawn(move || {
                    for (file, done) in receive {
                        let result = file.sync_all();
                        drop(file);
                        let _ = done.send(result);
                    }
                })
                .ok()
                .map(|_| send)
        })
        .collect()
});

pub(super) fn enabled() -> bool {
    static PARALLEL: LazyLock<bool> = LazyLock::new(|| {
        std::env::var_os("BREAKTEST_DB_DIRECT_SYNC").as_deref() == Some("parallel".as_ref())
    });
    *PARALLEL
}

struct Barrier {
    done: Option<mpsc::Sender<io::Result<()>>>,
    results: mpsc::Receiver<io::Result<()>>,
    remaining: usize,
}

impl Barrier {
    fn new() -> Self {
        let (done, results) = mpsc::channel();
        Self {
            done: Some(done),
            results,
            remaining: 0,
        }
    }

    fn sync(&mut self, file: File) -> Result<()> {
        let mut job = (file, self.done.as_ref().unwrap().clone());
        for worker in HELPERS.iter() {
            match worker.try_send(job) {
                Ok(()) => {
                    self.remaining += 1;
                    return Ok(());
                }
                Err(mpsc::TrySendError::Full(j) | mpsc::TrySendError::Disconnected(j)) => job = j,
            }
        }
        job.0.sync_all().map_err(storage)
    }

    fn wait(&mut self) -> Result<()> {
        self.done.take();
        // Drain even after a failure. A retry owns these same paths.
        let mut status = Ok(());
        for result in &self.results {
            self.remaining -= 1;
            status = status.and(result.map_err(storage));
        }
        if self.remaining != 0 {
            return Err(storage("dataset sync worker stopped"));
        }
        status
    }
}

impl Drop for Barrier {
    fn drop(&mut self) {
        if self.remaining != 0 {
            let _ = self.wait();
        }
    }
}

impl Transaction<'_> {
    // Interleaved backfills can revisit the same month many times. Keep the
    // last few buffered writers in this transaction, never across publications.
    pub(super) fn switch(&mut self, path: &Path) -> Result<()> {
        let Some(parked) = &mut self.parked else {
            return self.close();
        };
        let found = parked
            .iter()
            .position(|(p, _)| p == path)
            .map(|i| parked.remove(i));
        if let Some(active) = self.active.take() {
            if parked.len() == OPEN_WRITERS - 1 {
                let (_, mut old) = parked.remove(0);
                old.flush().map_err(storage)?;
                old.get_ref().sync_all().map_err(storage)?;
            }
            parked.push(active);
        }
        self.active = found;
        Ok(())
    }

    pub(super) fn finish(mut self, small: bool) -> Result<Index> {
        if let Some(writers) = self.parked.take() {
            // For short direct batches, make the pending catalog ready for
            // writeback before starting either sync. Both files still need
            // their own successful sync before the atomic catalog rename.
            let pending = small
                .then(|| self.next.write_pending(self.root))
                .transpose()?;
            let mut barrier = Barrier::new();
            for (_, mut writer) in writers.into_iter().chain(self.active.take()) {
                writer.flush().map_err(storage)?;
                barrier.sync(writer.into_inner().map_err(storage)?)?;
            }
            // Staging is private. A failure at either barrier leaves the
            // old catalog as the only published prefix.
            if let Some(file) = pending {
                file.sync_all().map_err(storage)?;
            } else {
                self.next.stage(self.root)?;
            }
            barrier.wait()?;
            if self.new_shard {
                sync_directory(self.root).map_err(storage)?;
            }
            publish(self.root.join(PENDING), self.root.join(CATALOG)).map_err(storage)?;
        } else {
            self.close()?;
            if self.new_shard {
                sync_directory(self.root).map_err(storage)?;
            }
            self.next.publish(self.root)?;
        }
        // The caller handles the final post-rename directory sync.
        Ok(self.next)
    }
}
