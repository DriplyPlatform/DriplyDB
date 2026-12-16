//! Where engine calls run, and how their results get back to JavaScript.
//!
//! Node runs JavaScript on one thread. A database call may wait for the disk (a
//! durable commit is an fsync) or for the single writer slot, so no engine call runs
//! on that thread: each call returns a promise at once, the work runs elsewhere, and
//! the promise is settled from there (napi-rs queues the settling back onto the
//! JavaScript thread).
//!
//! * Reads, `info` and `backup` run on a small pool of threads shared by every
//!   database in the process. Reads never wait for writers (the engine gives each
//!   read its own snapshot), so the pool cannot be blocked by a long transaction.
//! * Writes made directly on a database run, in the order they were called, on that
//!   database's own writer thread. The engine allows one writer at a time anyway; a
//!   dedicated thread means a waiting writer never occupies a pool thread.
//! * A write transaction runs on its own thread (`txn.rs`).
//!
//! Node's own thread pool (libuv, 4 threads by default, also used for file system
//! calls) is not used, so a busy database cannot slow down unrelated `fs` calls,
//! and a transaction waiting for JavaScript cannot starve it.

use crate::args::{Fail, Result};
use crate::wire;
use driply_core::{Db, KdfParams};
use driply_types::Value;
use napi::bindgen_prelude::{Buffer, Either, ToNapiValue};
use napi::{Env, JsDeferred};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};
use std::thread::JoinHandle;

pub type Job = Box<dyn FnOnce() + Send>;

pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock only means another thread panicked while holding it; the data
    // guarded here stays meaningful.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Run `f`, turning a panic into an `internal` failure carrying the panic message.
pub fn guarded<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|panic| Err(Fail::from_panic(panic)))
}

// --- settling promises --------------------------------------------------------

/// What a promise resolves with. A plain call resolves with a byte string: a status
/// byte (0 for success, else the error code) followed by the encoded result or the
/// error message. JavaScript (`sdk/node/src/native.ts`) turns a non-zero status into
/// the matching `DriplyError`. Calls that create an object (`open`, `begin`) resolve
/// with that object, or with the same byte string when they fail.
pub trait Outcome: ToNapiValue + Send + 'static {
    fn failed(fail: Fail) -> Self;
}

pub fn envelope(result: Result<Value>) -> Vec<u8> {
    match result {
        Ok(v) => {
            let mut out = vec![crate::args::OK];
            out.extend_from_slice(&wire::encode(&v));
            out
        }
        Err(fail) => {
            let mut out = vec![fail.code];
            out.extend_from_slice(fail.message.as_bytes());
            out
        }
    }
}

impl Outcome for Buffer {
    fn failed(fail: Fail) -> Self {
        Buffer::from(envelope(Err(fail)))
    }
}

impl<A: ToNapiValue + Send + 'static> Outcome for Either<A, Buffer> {
    fn failed(fail: Fail) -> Self {
        Either::B(Buffer::failed(fail))
    }
}

type Resolver<D> = Box<dyn FnOnce(Env) -> napi::Result<D> + Send>;
pub type Deferred<D> = JsDeferred<D, Resolver<D>>;

/// Settles one promise exactly once. If it is dropped without being used (a worker
/// stopped before running the call), the promise still settles, with an `internal`
/// error, so JavaScript never waits forever.
pub struct Reply<D: Outcome> {
    deferred: Option<Deferred<D>>,
}

impl<D: Outcome> Reply<D> {
    pub fn new(deferred: Deferred<D>) -> Reply<D> {
        Reply { deferred: Some(deferred) }
    }

    pub fn send(mut self, data: D) {
        if let Some(deferred) = self.deferred.take() {
            deferred.resolve(Box::new(move |_env| Ok(data)));
        }
    }

    pub fn fail(self, fail: Fail) {
        self.send(D::failed(fail));
    }
}

impl Reply<Buffer> {
    pub fn result(self, result: Result<Value>) {
        self.send(Buffer::from(envelope(result)));
    }
}

impl<D: Outcome> Drop for Reply<D> {
    fn drop(&mut self) {
        if let Some(deferred) = self.deferred.take() {
            let fail = Fail::internal("internal error: the call was dropped before it ran (a bug in DriplyDB)");
            deferred.resolve(Box::new(move |_env| Ok(D::failed(fail))));
        }
    }
}

// --- the read pool ------------------------------------------------------------

/// Hand a job to the shared read pool.
pub fn spawn_read(job: Job) {
    static POOL: OnceLock<Mutex<Sender<Job>>> = OnceLock::new();
    let pool = POOL.get_or_init(|| {
        let (tx, rx) = channel::<Job>();
        let rx = Arc::new(Mutex::new(rx));
        let threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).clamp(2, 8);
        for i in 0..threads {
            let rx = rx.clone();
            let _ = std::thread::Builder::new().name(format!("driply-read-{i}")).spawn(move || loop {
                let job = match lock(&rx).recv() {
                    Ok(job) => job,
                    Err(_) => return,
                };
                // A job settles its own promise; a panic that escapes it is caught here
                // so the thread survives, and the job's `Reply` settles on unwind.
                let _ = catch_unwind(AssertUnwindSafe(job));
            });
        }
        Mutex::new(tx)
    });
    let _ = lock(pool).send(job);
}

/// A database's writer thread: runs the jobs it is sent, in order, until every
/// sender is gone.
pub struct Writer {
    pub jobs: Sender<Job>,
    pub thread: JoinHandle<()>,
}

impl Writer {
    pub fn start() -> std::io::Result<Writer> {
        let (jobs, rx): (Sender<Job>, Receiver<Job>) = channel();
        let thread = std::thread::Builder::new().name("driply-write".into()).spawn(move || {
            while let Ok(job) = rx.recv() {
                let _ = catch_unwind(AssertUnwindSafe(job));
            }
        })?;
        Ok(Writer { jobs, thread })
    }
}

// --- one open database --------------------------------------------------------

/// An open database, shared by the JavaScript object, its writer thread, the read
/// jobs in flight and its transactions.
pub struct DbShared {
    /// `None` once closed. Calls hold the read side while they run; closing takes
    /// the write side, so it waits for calls in flight.
    db: RwLock<Option<Db>>,
    state: Mutex<DbState>,
    /// Signalled when the count of calls in flight drops to zero.
    idle: Condvar,
    /// Key-derivation cost this database was opened with; reused for backups.
    pub kdf: KdfParams,
}

#[derive(Default)]
struct DbState {
    closed: bool,
    open_txns: usize,
    /// Calls accepted and not yet finished (transactions are counted separately).
    in_flight: usize,
}

/// One accepted call. While any exists, closing waits.
pub struct Ticket(Arc<DbShared>);

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = lock(&self.0.state);
        state.in_flight -= 1;
        if state.in_flight == 0 {
            self.0.idle.notify_all();
        }
    }
}

impl DbShared {
    pub fn new(db: Db, kdf: KdfParams) -> DbShared {
        DbShared { db: RwLock::new(Some(db)), state: Mutex::new(DbState::default()), idle: Condvar::new(), kdf }
    }

    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    /// Accept a call: refused once closing has begun, and counted until the ticket
    /// is dropped, so `close` waits for every call made before it.
    pub fn enter(self: &Arc<Self>) -> Result<Ticket> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(Fail::closed());
        }
        state.in_flight += 1;
        Ok(Ticket(self.clone()))
    }

    /// Run `f` with the open database.
    pub fn with_db<R>(&self, f: impl FnOnce(&Db) -> Result<R>) -> Result<R> {
        let guard = self.db.read().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(db) => f(db),
            None => Err(Fail::closed()),
        }
    }

    /// Count a transaction that is about to start. Refused once closing has begun.
    pub fn txn_opened(&self) -> Result<()> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(Fail::closed());
        }
        state.open_txns += 1;
        Ok(())
    }

    pub fn txn_closed(&self) {
        let mut state = lock(&self.state);
        state.open_txns = state.open_txns.saturating_sub(1);
    }

    /// First half of closing: refuse new calls. Refused while a transaction is
    /// open, because that transaction holds the file.
    pub fn begin_close(&self) -> Result<()> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(Fail::closed());
        }
        if state.open_txns > 0 {
            return Err(Fail {
                code: crate::args::CONFLICT,
                message: format!(
                    "{} transaction(s) are still open on this database; commit or abort them before closing",
                    state.open_txns
                ),
            });
        }
        state.closed = true;
        Ok(())
    }

    /// Second half: wait for calls in flight, then close the file.
    pub fn finish_close(&self) {
        let mut state = lock(&self.state);
        while state.in_flight > 0 {
            state = self.idle.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        drop(state);
        let db = self.db.write().unwrap_or_else(|e| e.into_inner()).take();
        drop(db);
    }
}
