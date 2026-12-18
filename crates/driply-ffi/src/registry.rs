//! The handle table.
//!
//! A handle given to the caller is a number, not a pointer. Every call looks the
//! number up here, so a handle that was closed, never existed or names the wrong
//! kind of object is reported as `invalid_input` instead of touching freed memory.
//! Numbers are never reused within a process.

use crate::error::Fail;
use crate::search::SearchShared;
use crate::txn::Txn;
use driply_core::{Db, KdfParams};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};

/// An open database, shared by every call that names its handle.
pub(crate) struct DbShared {
    /// `None` once closed. Calls hold the read side while they run; closing takes
    /// the write side, so it waits for calls in flight and the file is really
    /// closed when `driply_close` returns.
    db: RwLock<Option<Db>>,
    state: Mutex<DbState>,
    /// Key-derivation cost this database was opened with; reused for backups.
    pub kdf: KdfParams,
    /// Storage quota this database was opened with; an import dry run checks against it.
    pub quota_bytes: Option<u64>,
}

#[derive(Default)]
struct DbState {
    closed: bool,
    open_txns: usize,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock only means another thread panicked while holding it. The data
    // guarded here stays meaningful, so keep going rather than panic again.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn closed() -> Fail {
    Fail::invalid("the database handle is closed")
}

impl DbShared {
    pub fn new(db: Db, kdf: KdfParams, quota_bytes: Option<u64>) -> DbShared {
        DbShared { db: RwLock::new(Some(db)), state: Mutex::new(DbState::default()), kdf, quota_bytes }
    }

    /// Run `f` with the open database.
    pub fn with_db<R>(&self, f: impl FnOnce(&Db) -> Result<R, Fail>) -> Result<R, Fail> {
        let guard = self.db.read().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(db) => f(db),
            None => Err(closed()),
        }
    }

    /// Count a transaction that is about to start. Refused once closing has begun.
    pub fn txn_opened(&self) -> Result<(), Fail> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(closed());
        }
        state.open_txns += 1;
        Ok(())
    }

    pub fn txn_closed(&self) {
        let mut state = lock(&self.state);
        state.open_txns = state.open_txns.saturating_sub(1);
    }

    /// Close the database file. Refused while a transaction is open, because that
    /// transaction holds the file.
    pub fn close(&self) -> Result<(), Fail> {
        {
            let mut state = lock(&self.state);
            if state.closed {
                return Err(closed());
            }
            if state.open_txns > 0 {
                return Err(Fail {
                    code: crate::error::DRIPLY_CONFLICT,
                    message: format!(
                        "{} transaction(s) are still open on this database; commit or abort them before closing",
                        state.open_txns
                    ),
                });
            }
            state.closed = true;
        }
        let db = self.db.write().unwrap_or_else(|e| e.into_inner()).take();
        drop(db);
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) enum Entry {
    Db(Arc<DbShared>),
    Txn(Arc<Txn>),
    /// A search index over one database (ABI minor version 2).
    Search(Arc<SearchShared>),
}

fn kind(entry: &Entry) -> &'static str {
    match entry {
        Entry::Db(_) => "a database",
        Entry::Txn(_) => "a transaction",
        Entry::Search(_) => "a search index",
    }
}

static NEXT: AtomicU64 = AtomicU64::new(1);

fn table() -> MutexGuard<'static, HashMap<u64, Entry>> {
    static TABLE: OnceLock<Mutex<HashMap<u64, Entry>>> = OnceLock::new();
    lock(TABLE.get_or_init(Default::default))
}

pub(crate) fn insert(entry: Entry) -> u64 {
    let handle = NEXT.fetch_add(1, Ordering::Relaxed);
    table().insert(handle, entry);
    handle
}

pub(crate) fn remove(handle: u64) {
    table().remove(&handle);
}

/// Look a handle up. `wanted` words the error ("a database handle").
pub(crate) fn get(handle: u64, wanted: &str) -> Result<Entry, Fail> {
    if handle == 0 {
        return Err(Fail::invalid(format!("handle is 0 (null); expected {wanted}")));
    }
    table().get(&handle).cloned().ok_or_else(|| {
        Fail::invalid(format!("handle {handle} is not open (already closed, or never valid); expected {wanted}"))
    })
}

pub(crate) fn db(handle: u64) -> Result<Arc<DbShared>, Fail> {
    match get(handle, "a database handle")? {
        Entry::Db(db) => Ok(db),
        other => Err(Fail::invalid(format!("handle {handle} is {}; expected a database handle", kind(&other)))),
    }
}

pub(crate) fn txn(handle: u64) -> Result<Arc<Txn>, Fail> {
    match get(handle, "a transaction handle")? {
        Entry::Txn(txn) => Ok(txn),
        other => Err(Fail::invalid(format!("handle {handle} is {}; expected a transaction handle", kind(&other)))),
    }
}

pub(crate) fn search(handle: u64) -> Result<Arc<SearchShared>, Fail> {
    match get(handle, "a search index handle")? {
        Entry::Search(s) => Ok(s),
        other => Err(Fail::invalid(format!("handle {handle} is {}; expected a search index handle", kind(&other)))),
    }
}
