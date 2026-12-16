//! A write transaction that JavaScript keeps open across several calls.
//!
//! The engine's `WriteTxn` borrows the database and must stay on one thread, so each
//! open transaction gets a worker thread that owns it (the same design as the C ABI,
//! docs/adr/0007-c-abi.md decision 6). Calls are queued to the worker and their
//! promises are settled by it; JavaScript never blocks.
//!
//! A transaction holds the database's single writer slot. If JavaScript forgets it
//! (an exception skipped the commit, a promise was never awaited), every other
//! writer would wait forever, so the worker rolls the transaction back after
//! `timeout` without a call, and later calls report `cancelled`. When the
//! JavaScript object is garbage-collected, the transaction is rolled back too.

use crate::args::{Fail, Result, CANCELLED};
use crate::runtime::{guarded, lock, DbShared};
use driply_core::WriteTxn;
use driply_types::Value;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub type TxnJob = Box<dyn for<'a, 'b> FnOnce(&'a mut WriteTxn<'b>) -> Result<Value> + Send>;
/// Receives a call's result; settles its promise.
pub type Done = Box<dyn FnOnce(Result<Value>) + Send>;

enum Cmd {
    Run(TxnJob, Done),
    /// `true` commits, `false` rolls back.
    Finish(bool, Done),
}

pub struct Txn {
    /// `None` once commit or abort was asked for.
    jobs: Mutex<Option<Sender<Cmd>>>,
    /// Why the worker stopped on its own (idle timeout, caught panic, finished).
    stopped: Arc<Mutex<Option<Fail>>>,
}

fn finished() -> Fail {
    Fail::invalid("the transaction was already committed or aborted")
}

impl Txn {
    /// Start a transaction. Returns at once; `ready` is called from the worker thread
    /// once the writer slot is held (or with the reason it could not be taken). The
    /// returned `Txn` is only usable after that.
    pub fn begin(shared: Arc<DbShared>, timeout: Duration, ready: Box<dyn FnOnce(Result<()>) + Send>) -> Arc<Txn> {
        let (tx, rx) = channel();
        let stopped = Arc::new(Mutex::new(None));
        let txn = Arc::new(Txn { jobs: Mutex::new(Some(tx)), stopped: stopped.clone() });
        if let Err(fail) = shared.txn_opened() {
            ready(Err(fail));
            return txn;
        }
        let spawned = {
            let shared = shared.clone();
            // `ready` moves into the thread. If spawning fails it is dropped unused;
            // the caller's promise is still settled (`Reply` settles on drop).
            std::thread::Builder::new()
                .name("driply-txn".into())
                .spawn(move || worker(shared, rx, ready, timeout, stopped))
        };
        if spawned.is_err() {
            shared.txn_closed();
        }
        txn
    }

    fn why_stopped(&self) -> Fail {
        lock(&self.stopped).clone().unwrap_or_else(finished)
    }

    /// Queue one call. `done` is called with its result, from the worker thread, or
    /// right away when the transaction is over.
    pub fn run(&self, job: TxnJob, done: Done) {
        let jobs = lock(&self.jobs);
        let Some(jobs) = jobs.as_ref() else { return done(Err(finished())) };
        if let Err(back) = jobs.send(Cmd::Run(job, done)) {
            if let Cmd::Run(_, done) = back.0 {
                done(Err(self.why_stopped()));
            }
        }
    }

    /// Commit (`true`) or roll back. `done` is called once the worker has released
    /// the writer slot, so the database may be closed as soon as it reports.
    pub fn finish(&self, commit: bool, done: Done) {
        let Some(jobs) = lock(&self.jobs).take() else { return done(Err(finished())) };
        if let Err(back) = jobs.send(Cmd::Finish(commit, done)) {
            if let Cmd::Finish(_, done) = back.0 {
                // The worker already stopped (idle timeout, panic). Rolling back is
                // then a success: nothing was committed.
                done(if commit { Err(self.why_stopped()) } else { Ok(Value::Null) });
            }
        }
    }
}

fn worker(
    shared: Arc<DbShared>,
    jobs: Receiver<Cmd>,
    ready: Box<dyn FnOnce(Result<()>) + Send>,
    timeout: Duration,
    stopped: Arc<Mutex<Option<Fail>>>,
) {
    let mut ready = Some(ready);
    // The commit or abort reply, sent last: after the transaction, the database lock
    // and the open-transaction count are released.
    let mut last: Option<(Done, Result<Value>)> = None;
    let outcome = shared.with_db(|db| {
        let mut txn = db.write().map_err(Fail::from)?;
        if let Some(ready) = ready.take() {
            ready(Ok(()));
        }
        loop {
            match jobs.recv_timeout(timeout) {
                Ok(Cmd::Run(job, done)) => match guarded(|| job(&mut txn)) {
                    Err(fail) if fail.code == crate::args::INTERNAL => {
                        // A panic: the transaction may be half-changed. Roll it back.
                        *lock(&stopped) = Some(fail.clone());
                        done(Err(fail));
                        return Ok(());
                    }
                    // After an ordinary failed call the transaction stays open; the
                    // caller decides whether to abort.
                    result => done(result),
                },
                Ok(Cmd::Finish(commit, done)) => {
                    let result = if commit { guarded(|| txn.commit().map_err(Fail::from)) } else { Ok(()) };
                    last = Some((done, result.map(|()| Value::Null)));
                    return Ok(());
                }
                // Every handle to the transaction is gone (garbage-collected): roll back.
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
                Err(RecvTimeoutError::Timeout) => {
                    *lock(&stopped) = Some(Fail {
                        code: CANCELLED,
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
    shared.txn_closed();
    match (outcome, ready.take()) {
        (Err(fail), Some(ready)) => ready(Err(fail)),
        (_, Some(ready)) => ready(Err(Fail::internal("the transaction thread stopped before it started"))),
        _ => {}
    }
    // Calls queued after the worker decided to stop.
    let why = lock(&stopped).get_or_insert_with(finished).clone();
    while let Ok(cmd) = jobs.try_recv() {
        match cmd {
            Cmd::Run(_, done) => done(Err(why.clone())),
            Cmd::Finish(commit, done) => done(if commit { Err(why.clone()) } else { Ok(Value::Null) }),
        }
    }
    drop(jobs);
    if let Some((done, result)) = last {
        done(result);
    }
}
