//! Long-lived read snapshots and the register of open readers (ADR 0011, DRIP-003).
//!
//! A [`Snapshot`] is a point-in-time view that does not borrow the [`Db`]: it can be kept
//! between calls, cloned, and used from several threads (one read at a time per snapshot).
//! It has a deadline. After it, every read fails with `Cancelled`, and the engine's view is
//! released the next time anyone touches the snapshot or opens a transaction. Closing the
//! `Db` closes every snapshot too.
//!
//! Holding a snapshot open makes the database keep what it saw: redb keeps old pages,
//! SQLite cannot checkpoint its write-ahead log past it, LMDB cannot reuse freed pages. The
//! deadline and the limit on how many may be open bound that cost; ADR 0011 has numbers.
//!
//! Time here is the monotonic clock of the process. This is the one place core reads a
//! clock itself: a snapshot's deadline limits resources and never changes what is stored.

use crate::{Db, NameCache, Options, Read};
use driply_storage::{open_backend, BackendKind, KvRead, OwnedRead};
use driply_types::{Error, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

enum State {
    Open(OwnedRead),
    Closed(String),
}

pub(crate) struct Inner {
    id: u64,
    label: String,
    opened: Instant,
    deadline: Instant,
    ws: u64,
    names: Arc<NameCache>,
    codecs: Arc<crate::compress::CodecCache>,
    kind: BackendKind,
    encrypted: bool,
    options: Options,
    state: Mutex<State>,
}

impl Inner {
    fn with<T>(&self, f: impl FnOnce(&dyn KvRead) -> Result<T>) -> Result<T> {
        let mut state = self.state.lock().map_err(|_| Error::Io("snapshot lock poisoned by a panic".into()))?;
        if matches!(*state, State::Open(_)) && Instant::now() >= self.deadline {
            *state = State::Closed(format!("expired after {:?}", self.deadline - self.opened));
        }
        match &*state {
            State::Open(kv) => f(&**kv),
            State::Closed(why) => {
                Err(Error::Cancelled(format!("snapshot {} ({}) is closed: {why}. Open a new one", self.id, self.label)))
            }
        }
    }

    /// Release the engine's view. Waits for a read in progress on another thread.
    fn close(&self, why: &str) {
        if let Ok(mut state) = self.state.lock() {
            if matches!(*state, State::Open(_)) {
                *state = State::Closed(why.to_string());
            }
        }
    }

    fn is_open(&self) -> bool {
        self.state.lock().map(|s| matches!(*s, State::Open(_))).unwrap_or(false)
    }
}

impl KvRead for Inner {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.with(|kv| kv.get(key))
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.with(|kv| kv.scan(start, end, limit, reverse))
    }
}

/// A read view that outlives the call that opened it. Cheap to clone (clones share the
/// view); `Send` and `Sync`. Implements [`Read`], so every read operation (records, streams,
/// state, indexes, the change feed) works on it.
#[derive(Clone)]
pub struct Snapshot(Arc<Inner>);

impl Read for Snapshot {
    fn kv(&self) -> &dyn KvRead {
        &*self.0
    }
    fn workspace(&self) -> u64 {
        self.0.ws
    }
    fn name_cache(&self) -> Option<&NameCache> {
        Some(&self.0.names)
    }
    fn dict_lookup(&self, cid: u32, id: u32) -> Option<Arc<crate::compress::Dict>> {
        self.0.codecs.get((cid, id))
    }
    fn dict_remember(&self, cid: u32, id: u32, dict: Arc<crate::compress::Dict>) {
        self.0.codecs.remember((cid, id), dict)
    }
}

impl Snapshot {
    pub fn id(&self) -> u64 {
        self.0.id
    }
    pub fn label(&self) -> &str {
        &self.0.label
    }
    pub fn age(&self) -> Duration {
        self.0.opened.elapsed()
    }
    /// Time left before it expires; zero once expired.
    pub fn expires_in(&self) -> Duration {
        self.0.deadline.saturating_duration_since(Instant::now())
    }
    /// Whether reads still work (not closed, not past the deadline).
    pub fn is_open(&self) -> bool {
        self.0.is_open() && Instant::now() < self.0.deadline
    }
    /// Release it now. Every clone is closed too; later reads fail with `Cancelled`.
    pub fn close(&self) {
        self.0.close("closed by its owner");
    }

    /// Copy this snapshot into a new database file, under the same encryption as the
    /// database (core change C2 of the server design: a consistent copy while writers go
    /// on). Same rules as [`Db::backup`]. Returns the number of key-value pairs copied.
    pub fn backup(&self, dest: impl AsRef<Path>) -> Result<u64> {
        self.backup_with(dest, self.0.options.encryption.clone())
    }

    /// Like [`Snapshot::backup`] with another encryption; same rules as [`Db::backup_with`].
    pub fn backup_with(&self, dest: impl AsRef<Path>, encryption: Option<driply_storage::Encryption>) -> Result<u64> {
        let i = &*self.0;
        crate::backup_from(i, i.kind, i.encrypted, i.ws, &i.options, dest.as_ref(), encryption)
    }
}

/// One open reader, for [`Db::readers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderInfo {
    pub id: u64,
    /// `"read transaction"` for an ordinary [`crate::ReadTxn`], else the snapshot's label.
    pub label: String,
    pub snapshot: bool,
    pub age: Duration,
    /// Time left for a snapshot; `None` for a read transaction (it lives as long as its scope).
    pub expires_in: Option<Duration>,
}

/// Every reader of one `Db`. Dropping it (when the `Db` is dropped) closes every snapshot,
/// so the engine can close: LMDB waits for its readers, and Windows keeps a file in use.
#[derive(Default)]
pub(crate) struct Readers {
    next: AtomicU64,
    snapshots: Mutex<Vec<Weak<Inner>>>,
    txns: Mutex<HashMap<u64, Instant>>,
}

impl Drop for Readers {
    fn drop(&mut self) {
        if let Ok(list) = self.snapshots.get_mut() {
            for s in list.drain(..).filter_map(|w| w.upgrade()) {
                s.close("the database was closed");
            }
        }
    }
}

/// Registered while an ordinary read transaction is open.
pub(crate) struct TxnGuard<'a> {
    readers: &'a Readers,
    id: u64,
}

impl Drop for TxnGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut t) = self.readers.txns.lock() {
            t.remove(&self.id);
        }
    }
}

impl Readers {
    pub(crate) fn txn(&self) -> TxnGuard<'_> {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        if let Ok(mut t) = self.txns.lock() {
            t.insert(id, Instant::now());
        }
        TxnGuard { readers: self, id }
    }

    /// Close expired snapshots and forget dropped ones. Returns how many are still open.
    pub(crate) fn reap(&self) -> usize {
        let Ok(mut list) = self.snapshots.lock() else { return 0 };
        let now = Instant::now();
        list.retain(|w| match w.upgrade() {
            None => false,
            Some(s) => {
                if now >= s.deadline {
                    s.close(&format!("expired after {:?}", s.deadline - s.opened));
                }
                s.is_open()
            }
        });
        list.len()
    }
}

impl Db {
    /// Open a [`Snapshot`] that stays valid for `ttl` (at most `Options::max_snapshot_ttl`),
    /// or until closed, or until this `Db` is dropped. `label` names it in [`Db::readers`].
    /// At most `Options::max_snapshots` may be open at once (`QuotaExhausted` beyond).
    pub fn snapshot(&self, label: &str, ttl: Duration) -> Result<Snapshot> {
        if ttl > self.options.max_snapshot_ttl {
            return Err(Error::invalid(format!(
                "a snapshot may live at most {:?} (Options::max_snapshot_ttl); asked for {ttl:?}",
                self.options.max_snapshot_ttl
            )));
        }
        let open = self.readers.reap();
        if open >= self.options.max_snapshots {
            return Err(Error::QuotaExhausted(format!(
                "{open} snapshots are open (Options::max_snapshots); close one or wait for one to expire"
            )));
        }
        let kv = self.backend.snapshot()?;
        let opened = Instant::now();
        let inner = Arc::new(Inner {
            id: self.readers.next.fetch_add(1, Ordering::Relaxed) + 1,
            label: label.to_string(),
            opened,
            deadline: opened + ttl,
            ws: self.workspace,
            names: self.names.clone(),
            codecs: self.codecs.clone(),
            kind: self.backend.kind(),
            encrypted: self.backend.is_encrypted(),
            options: self.options.clone(),
            state: Mutex::new(State::Open(kv)),
        });
        self.readers
            .snapshots
            .lock()
            .map_err(|_| Error::Io("reader register poisoned by a panic".into()))?
            .push(Arc::downgrade(&inner));
        Ok(Snapshot(inner))
    }

    /// Every open reader, oldest first: snapshots and ordinary read transactions. Expired
    /// snapshots are closed first and not listed. Use it to find what holds old data back.
    pub fn readers(&self) -> Vec<ReaderInfo> {
        self.readers.reap();
        let now = Instant::now();
        let mut out = Vec::new();
        if let Ok(list) = self.readers.snapshots.lock() {
            for s in list.iter().filter_map(Weak::upgrade) {
                out.push(ReaderInfo {
                    id: s.id,
                    label: s.label.clone(),
                    snapshot: true,
                    age: now.saturating_duration_since(s.opened),
                    expires_in: Some(s.deadline.saturating_duration_since(now)),
                });
            }
        }
        if let Ok(txns) = self.readers.txns.lock() {
            for (&id, &opened) in txns.iter() {
                out.push(ReaderInfo {
                    id,
                    label: "read transaction".into(),
                    snapshot: false,
                    age: now.saturating_duration_since(opened),
                    expires_in: None,
                });
            }
        }
        out.sort_by(|a, b| b.age.cmp(&a.age).then(a.id.cmp(&b.id)));
        out
    }

    /// Close every snapshot past its deadline now. Returns how many remain open. Opening a
    /// snapshot or a write transaction does this too.
    pub fn close_expired_snapshots(&self) -> usize {
        self.readers.reap()
    }
}

/// Copy one snapshot into a new database file at `target_path`, closing it before returning.
pub(crate) fn copy_snapshot(
    snapshot: &dyn KvRead,
    kind: BackendKind,
    options: &Options,
    target_path: &Path,
) -> Result<u64> {
    let target = open_backend(kind, target_path, Db::backend_options(options, true))?;
    let mut out = target.write()?;
    let (mut start, end, mut copied) = (vec![0u8], vec![0xFFu8], 0u64);
    loop {
        let page = snapshot.scan(&start, &end, 1000, false)?;
        for (k, v) in &page {
            out.put(k, v)?;
        }
        copied += page.len() as u64;
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    out.commit()?;
    Ok(copied)
}

/// `dest` with `.partial` appended: where a backup is built before it is renamed.
pub(crate) fn partial_name(dest: &Path) -> PathBuf {
    let mut tmp_name = dest.as_os_str().to_owned();
    tmp_name.push(".partial");
    PathBuf::from(tmp_name)
}

#[cfg(test)]
#[test]
fn snapshots_can_be_shared_between_threads() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<Snapshot>();
}
