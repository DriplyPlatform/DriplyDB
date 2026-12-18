//! A write transaction the caller keeps open across several calls.
//!
//! The engine's `WriteTxn` borrows the database and must stay on one thread. A host
//! language cannot promise either (Python, Dart and Kotlin move work between
//! threads), so each open transaction gets a worker thread that owns it. Calls send
//! the worker a job and wait for the answer. This costs a thread hand-over per call,
//! which is small next to a durable commit, and needs no `unsafe`.
//!
//! A transaction holds the database's single writer slot. If the host forgets it,
//! every other writer would wait forever, so the worker rolls the transaction back
//! after `timeout` without a call and later calls report `cancelled`.

use crate::error::{Fail, DRIPLY_CANCELLED};
use crate::registry::DbShared;
use driply_core::{Read, WriteTxn};
use driply_types::Result as EngineResult;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// What an operation hands back; each exported function reads the parts it needs.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Out {
    pub num: u64,
    pub flag: bool,
    pub data: Option<Vec<u8>>,
}

impl Out {
    pub fn num(num: u64) -> Out {
        Out { num, ..Out::default() }
    }
    pub fn flag(flag: bool) -> Out {
        Out { flag, ..Out::default() }
    }
    pub fn data(data: Vec<u8>) -> Out {
        Out { data: Some(data), flag: true, ..Out::default() }
    }
}

pub(crate) type ReadJob = Box<dyn FnOnce(&dyn Read) -> EngineResult<Out> + Send>;
pub(crate) type WriteJob = Box<dyn for<'a, 'b> FnOnce(&'a mut WriteTxn<'b>) -> EngineResult<Out> + Send>;

enum Cmd {
    Run(WriteJob, Sender<Result<Out, Fail>>),
    Commit(Sender<Result<(), Fail>>),
    Abort,
}

struct Live {
    jobs: Sender<Cmd>,
    worker: JoinHandle<()>,
}

pub(crate) struct Txn {
    /// `None` once committed or aborted. The lock also makes calls from several
    /// threads take turns.
    live: Mutex<Option<Live>>,
    /// Why the worker stopped on its own (idle timeout, caught panic).
    stopped: Arc<Mutex<Option<Fail>>>,
    /// The database this transaction belongs to (a search index must be of the same one).
    pub db: Arc<DbShared>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Tells the database the transaction is over when the worker thread ends, however it ends.
struct Closing(Arc<DbShared>);
impl Drop for Closing {
    fn drop(&mut self) {
        self.0.txn_closed();
    }
}

fn worker(
    shared: Arc<DbShared>,
    jobs: Receiver<Cmd>,
    ready: Sender<Result<(), Fail>>,
    timeout: Duration,
    stopped: Arc<Mutex<Option<Fail>>>,
) {
    // Declared first, so it runs last: after the transaction and the database lock are released.
    let _closing = Closing(shared.clone());
    let outcome = shared.with_db(|db| {
        let mut txn = match db.write() {
            Ok(txn) => txn,
            Err(e) => {
                let _ = ready.send(Err(e.into()));
                return Ok(());
            }
        };
        let _ = ready.send(Ok(()));
        loop {
            match jobs.recv_timeout(timeout) {
                Ok(Cmd::Run(job, reply)) => match catch_unwind(AssertUnwindSafe(|| job(&mut txn))) {
                    Ok(result) => {
                        let _ = reply.send(result.map_err(Fail::from));
                    }
                    Err(panic) => {
                        // The transaction may be half-changed; drop it (roll back).
                        let fail = Fail::from_panic(panic);
                        *lock(&stopped) = Some(fail.clone());
                        let _ = reply.send(Err(fail));
                        return Ok(());
                    }
                },
                Ok(Cmd::Commit(reply)) => {
                    let result = match catch_unwind(AssertUnwindSafe(|| txn.commit())) {
                        Ok(result) => result.map_err(Fail::from),
                        Err(panic) => Err(Fail::from_panic(panic)),
                    };
                    let _ = reply.send(result);
                    return Ok(());
                }
                // Dropping the transaction discards its changes.
                Ok(Cmd::Abort) | Err(RecvTimeoutError::Disconnected) => return Ok(()),
                Err(RecvTimeoutError::Timeout) => {
                    *lock(&stopped) = Some(Fail {
                        code: DRIPLY_CANCELLED,
                        message: format!(
                            "the transaction had no call for {} ms and was rolled back",
                            timeout.as_millis()
                        ),
                    });
                    return Ok(());
                }
            }
        }
    });
    if let Err(fail) = outcome {
        let _ = ready.send(Err(fail)); // the database was closed before the worker started
    }
}

impl Txn {
    /// Start a transaction. Blocks while another writer holds the database.
    pub fn begin(shared: Arc<DbShared>, timeout: Duration) -> Result<Txn, Fail> {
        shared.txn_opened()?;
        let (jobs, jobs_rx) = channel();
        let (ready, ready_rx) = channel();
        let stopped = Arc::new(Mutex::new(None));
        let spawned = {
            let (shared, stopped) = (shared.clone(), stopped.clone());
            std::thread::Builder::new()
                .name("driply-txn".into())
                .spawn(move || worker(shared, jobs_rx, ready, timeout, stopped))
        };
        let worker = match spawned {
            Ok(worker) => worker,
            Err(e) => {
                shared.txn_closed();
                return Err(driply_types::Error::Io(format!("could not start the transaction thread: {e}")).into());
            }
        };
        let started =
            ready_rx.recv().unwrap_or_else(|_| Err(Fail::internal("the transaction thread stopped before it started")));
        if let Err(fail) = started {
            let _ = worker.join();
            return Err(fail);
        }
        Ok(Txn { live: Mutex::new(Some(Live { jobs, worker })), stopped, db: shared })
    }

    fn finished() -> Fail {
        Fail::invalid("the transaction was already committed or aborted")
    }

    fn why_stopped(&self) -> Fail {
        lock(&self.stopped).clone().unwrap_or_else(|| Fail::internal("the transaction thread stopped unexpectedly"))
    }

    /// Run one job inside the transaction and wait for its result.
    pub fn run(&self, job: WriteJob) -> Result<Out, Fail> {
        let live = lock(&self.live);
        let Some(live) = live.as_ref() else { return Err(Self::finished()) };
        let (reply, answer) = channel();
        if live.jobs.send(Cmd::Run(job, reply)).is_err() {
            return Err(self.why_stopped());
        }
        answer.recv().unwrap_or_else(|_| Err(self.why_stopped()))
    }

    /// Commit or abort. Returns once the worker thread has ended, so the database's
    /// writer slot is free and the database may be closed.
    pub fn finish(&self, commit: bool) -> Result<(), Fail> {
        let Some(live) = lock(&self.live).take() else { return Err(Self::finished()) };
        let result = if commit {
            let (reply, answer) = channel();
            if live.jobs.send(Cmd::Commit(reply)).is_err() {
                Err(self.why_stopped())
            } else {
                answer.recv().unwrap_or_else(|_| Err(self.why_stopped()))
            }
        } else {
            let _ = live.jobs.send(Cmd::Abort);
            Ok(())
        };
        let _ = live.worker.join();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::DRIPLY_INTERNAL;
    use driply_core::{Db, KdfParams, Options, Value};

    fn temp_db(name: &str) -> (Arc<DbShared>, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!("driply-ffi-txn-{name}-{}.drip", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let db = Db::open(&path, Options::default()).unwrap();
        (Arc::new(DbShared::new(db, KdfParams::default(), None)), path)
    }

    #[test]
    fn a_panic_inside_a_job_is_caught_rolls_back_and_frees_the_writer() {
        let (shared, path) = temp_db("panic");
        let txn = Txn::begin(shared.clone(), Duration::from_secs(30)).unwrap();
        txn.run(Box::new(|t| t.put("c", "a", &Value::Int(1)).map(Out::num))).unwrap();
        let fail = txn.run(Box::new(|_| panic!("boom"))).unwrap_err();
        assert_eq!(fail.code, DRIPLY_INTERNAL);
        assert!(fail.message.contains("boom"), "{}", fail.message);
        // Later calls report the same failure instead of hanging.
        assert_eq!(txn.run(Box::new(|_| Ok(Out::default()))).unwrap_err().code, DRIPLY_INTERNAL);
        assert_eq!(txn.finish(true).unwrap_err().code, DRIPLY_INTERNAL);
        // Nothing was committed, and a new writer gets in.
        shared
            .with_db(|db| {
                assert!(db.get("c", "a").unwrap().is_none());
                db.put("c", "b", &Value::Int(2)).unwrap();
                Ok(())
            })
            .unwrap();
        shared.close().unwrap();
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn an_idle_transaction_is_rolled_back_and_reports_cancelled() {
        let (shared, path) = temp_db("idle");
        let txn = Txn::begin(shared.clone(), Duration::from_millis(50)).unwrap();
        txn.run(Box::new(|t| t.put("c", "a", &Value::Int(1)).map(Out::num))).unwrap();
        std::thread::sleep(Duration::from_millis(400));
        assert_eq!(txn.run(Box::new(|_| Ok(Out::default()))).unwrap_err().code, DRIPLY_CANCELLED);
        // The database can be closed even though the handle was never finished.
        shared
            .with_db(|db| {
                assert!(db.get("c", "a").unwrap().is_none());
                Ok(())
            })
            .unwrap();
        shared.close().unwrap();
        assert_eq!(txn.finish(true).unwrap_err().code, DRIPLY_CANCELLED);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn close_is_refused_while_a_transaction_is_open_and_begin_after_close() {
        let (shared, path) = temp_db("close");
        let txn = Txn::begin(shared.clone(), Duration::from_secs(30)).unwrap();
        assert_eq!(shared.close().unwrap_err().code, crate::error::DRIPLY_CONFLICT);
        txn.finish(false).unwrap();
        assert!(txn.finish(false).is_err(), "finishing twice is an error");
        shared.close().unwrap();
        assert!(Txn::begin(shared.clone(), Duration::from_secs(1)).is_err());
        assert!(shared.close().is_err(), "closing twice is an error");
        let _ = std::fs::remove_file(path);
    }
}
