//! A background thread that keeps a [`SearchIndex`] in step with its database.

use crate::index::SearchIndex;
use driply_core::Db;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

struct Shared {
    stop: AtomicBool,
    passes: AtomicU64,
    last_error: Mutex<Option<String>>,
}

/// Calls [`SearchIndex::sync`] every `poll` until stopped or dropped, then saves the
/// index. An error does not end the worker: it is kept for [`Worker::last_error`] and
/// the next pass tries again, because a search index must never take the application
/// down with it.
pub struct Worker {
    shared: Arc<Shared>,
    handle: Option<JoinHandle<()>>,
}

impl Worker {
    pub fn spawn(db: Arc<Db>, index: Arc<SearchIndex>, poll: Duration) -> Worker {
        let shared =
            Arc::new(Shared { stop: AtomicBool::new(false), passes: AtomicU64::new(0), last_error: Mutex::new(None) });
        let theirs = shared.clone();
        let handle = std::thread::spawn(move || {
            let note = |result: driply_types::Result<()>| {
                if let Ok(mut slot) = theirs.last_error.lock() {
                    *slot = result.err().map(|e| e.to_string());
                }
            };
            while !theirs.stop.load(Ordering::Acquire) {
                note(index.sync(&db).map(|_| ()));
                theirs.passes.fetch_add(1, Ordering::Release);
                // Sleep in short steps so that stopping is prompt.
                let mut slept = Duration::ZERO;
                while slept < poll && !theirs.stop.load(Ordering::Acquire) {
                    let step = (poll - slept).min(Duration::from_millis(20));
                    std::thread::sleep(step);
                    slept += step;
                }
            }
            if let Err(e) = index.flush(&db) {
                note(Err(e));
            }
        });
        Worker { shared, handle: Some(handle) }
    }

    /// Completed sync passes, successful or not.
    pub fn passes(&self) -> u64 {
        self.shared.passes.load(Ordering::Acquire)
    }

    /// The error of the most recent pass, if it failed.
    pub fn last_error(&self) -> Option<String> {
        self.shared.last_error.lock().ok().and_then(|e| e.clone())
    }

    /// Stop the thread, wait for it, and save the index.
    pub fn stop(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        self.shared.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.shutdown();
    }
}
