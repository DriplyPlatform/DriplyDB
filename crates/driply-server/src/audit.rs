//! A node's own audit chain: authentication failures and denials (design section 8,
//! decision Q5).
//!
//! These are kept per node, not replicated, because a stranger can cause them at will:
//! sending each through Raft would let unauthenticated traffic write to the replicated
//! log. Entries are hash-chained exactly like the replicated chain ([`crate::system`]).
//! Each node periodically hands the head of its chain (sequence number and hash) to the
//! replicated chain (`Op::AuditAnchor`), so an edit of a node's chain before that point
//! shows against a copy every node holds.
//!
//! Rate limit: at most [`PER_SOURCE_PER_MINUTE`] entries per source address per minute;
//! the rest are counted and the count is written into that source's next entry.
//!
//! Writing: the request's thread only decides and queues an entry; one writer thread
//! appends queued entries to the chain, many in one transaction, so a flood of refused
//! calls does not hold the server's request threads on disk writes. When the queue is
//! full an entry is dropped and counted, and the next entry written carries the count.
//! Reads ([`NodeAudit::entries`], [`NodeAudit::head`]) first wait for what was queued
//! before them to be written.
//!
//! Retention: the chain keeps its newest [`KEEP_ENTRIES`] entries; older ones are deleted
//! as new ones are written. What is left still verifies (it starts at a later entry), and
//! the anchors in the replicated chain still vouch for the heads it had.

use crate::system::{self, AuditEntry};
use crate::vfs::Vfs;
use driply_core::{Db, Options, Read as _, Value};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

const ENTRIES: &str = "audit";
const HEAD: &str = "audit_head";
pub const PER_SOURCE_PER_MINUTE: u32 = 30;
const MAX_SOURCES: usize = 10_000;
/// Entries waiting for the writer thread; past this they are dropped and counted.
const QUEUE: usize = 4096;
/// Entries the writer appends in one transaction at most.
const BATCH: usize = 256;
/// Entries a node's chain keeps. PILOT VALUE.
pub const KEEP_ENTRIES: u64 = 1_000_000;
/// Old entries deleted with one batch at most, so a long backlog is trimmed gradually.
const TRIM_BATCH: u64 = 1024;
/// How long a read waits for queued entries to be written.
const READ_WAIT: Duration = Duration::from_secs(5);

struct Window {
    start_ms: u64,
    written: u32,
    suppressed: u64,
}

struct Pending {
    now_ms: u64,
    principal: String,
    action: String,
    target: String,
    outcome: String,
}

/// How many entries were queued and written (or dropped by the writer), for reads to
/// wait on.
#[derive(Default)]
struct Progress {
    queued: Mutex<u64>,
    done: Mutex<u64>,
    changed: Condvar,
}

pub struct NodeAudit {
    db: Arc<Db>,
    windows: Mutex<BTreeMap<String, Window>>,
    queue: Option<SyncSender<Pending>>,
    writer: Option<std::thread::JoinHandle<()>>,
    progress: Arc<Progress>,
    dropped: Arc<AtomicU64>,
}

impl Drop for NodeAudit {
    fn drop(&mut self) {
        // Closing the queue lets the writer finish what is queued, then stop.
        self.queue.take();
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

fn err(e: driply_core::Error) -> io::Error {
    io::Error::other(e.to_string())
}

impl NodeAudit {
    /// Open (or create) the chain at `path` (e.g. `<data>/audit/node.drip`).
    pub fn open(vfs: &dyn Vfs, node: u64, path: &Path) -> io::Result<NodeAudit> {
        Self::open_keeping(vfs, node, path, KEEP_ENTRIES)
    }

    /// [`NodeAudit::open`], keeping the newest `keep` entries.
    pub fn open_keeping(vfs: &dyn Vfs, node: u64, path: &Path, keep: u64) -> io::Result<NodeAudit> {
        if let Some(dir) = path.parent() {
            if !vfs.exists(dir) {
                vfs.create_dir_all(dir)?;
                if let Some(parent) = dir.parent() {
                    vfs.sync_dir(parent)?;
                }
            }
        }
        let existed = vfs.exists(path);
        let db = vfs.open_db(path, Options::default()).map_err(err)?;
        if !existed {
            if let Some(dir) = path.parent() {
                vfs.sync_dir(dir)?;
            }
        }
        let db = Arc::new(db);
        let (queue, rx) = mpsc::sync_channel(QUEUE);
        let progress = Arc::new(Progress::default());
        let dropped = Arc::new(AtomicU64::new(0));
        let writer = {
            let (db, progress, dropped) = (db.clone(), progress.clone(), dropped.clone());
            std::thread::Builder::new()
                .name(format!("audit-{node}"))
                .spawn(move || write_queued(node, keep.max(1), &db, &rx, &progress, &dropped))?
        };
        Ok(NodeAudit {
            db,
            windows: Mutex::new(BTreeMap::new()),
            queue: Some(queue),
            writer: Some(writer),
            progress,
            dropped,
        })
    }

    /// Entries dropped because the writer could not keep up (also written, as a count,
    /// into the next entry).
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Wait until every entry queued before this call is written.
    fn settle(&self) -> io::Result<()> {
        let target = *self.progress.queued.lock().unwrap_or_else(|p| p.into_inner());
        let done = self.progress.done.lock().unwrap_or_else(|p| p.into_inner());
        let (done, timeout) = self
            .progress
            .changed
            .wait_timeout_while(done, READ_WAIT, |d| *d < target)
            .unwrap_or_else(|p| p.into_inner());
        if timeout.timed_out() && *done < target {
            return Err(io::Error::other("the audit writer is behind"));
        }
        Ok(())
    }

    /// Record one event from `source` (a network address, or `-`). Returns whether it
    /// was written (false when rate-limited).
    pub fn record(
        &self,
        now_ms: u64,
        source: &str,
        principal: &str,
        action: &str,
        target: &str,
        outcome: &str,
    ) -> io::Result<bool> {
        let suppressed = {
            let mut windows = self.windows.lock().unwrap_or_else(|p| p.into_inner());
            if windows.len() >= MAX_SOURCES && !windows.contains_key(source) {
                windows.retain(|_, w| now_ms.saturating_sub(w.start_ms) < 60_000);
            }
            // Past MAX_SOURCES sources at once, the new ones share one window: many
            // addresses get no more entries than one.
            let source = if windows.len() >= MAX_SOURCES && !windows.contains_key(source) { "(many)" } else { source };
            let w = windows.entry(source.to_string()).or_insert(Window { start_ms: now_ms, written: 0, suppressed: 0 });
            if now_ms.saturating_sub(w.start_ms) >= 60_000 {
                w.start_ms = now_ms;
                w.written = 0;
            }
            if w.written >= PER_SOURCE_PER_MINUTE {
                w.suppressed += 1;
                return Ok(false);
            }
            w.written += 1;
            std::mem::take(&mut w.suppressed)
        };
        let outcome =
            if suppressed > 0 { format!("{outcome} (+{suppressed} suppressed)") } else { outcome.to_string() };
        let entry = Pending {
            now_ms,
            principal: principal.to_string(),
            action: action.to_string(),
            target: format!("{target} from {source}"),
            outcome,
        };
        let Some(queue) = &self.queue else { return Ok(false) };
        // Counted as queued before it is sent, so a read that follows waits for it.
        let mut queued = self.progress.queued.lock().unwrap_or_else(|p| p.into_inner());
        match queue.try_send(entry) {
            Ok(()) => {
                *queued += 1;
                Ok(true)
            }
            Err(TrySendError::Full(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                Ok(false)
            }
            Err(TrySendError::Disconnected(_)) => Err(io::Error::other("the audit writer stopped")),
        }
    }

    /// Entries after sequence number `after`, at most `limit`.
    pub fn entries(&self, after: u64, limit: usize) -> io::Result<Vec<AuditEntry>> {
        self.settle()?;
        let tx = self.db.read().map_err(err)?;
        let start = if after == 0 { None } else { Some(system::audit_id(after)) };
        let mut out = Vec::new();
        for r in tx.scan(ENTRIES, start.as_deref(), limit).map_err(err)? {
            if let Value::Str(s) = &r.value {
                out.push(serde_json::from_str(s).map_err(io::Error::other)?);
            }
        }
        Ok(out)
    }

    /// The head of the chain: last sequence number and its hash.
    pub fn head(&self) -> io::Result<Option<(u64, String)>> {
        self.settle()?;
        let tx = self.db.read().map_err(err)?;
        read_head(&tx).map_err(err)
    }
}

fn read_head(tx: &impl driply_core::Read) -> driply_core::Result<Option<(u64, String)>> {
    Ok(match tx.get(HEAD, "head")? {
        Some(r) => match &r.value {
            Value::Str(s) => serde_json::from_str(s).ok(),
            _ => None,
        },
        None => None,
    })
}

/// The writer thread: append queued entries to the chain, up to [`BATCH`] a transaction,
/// until the queue closes.
fn write_queued(node: u64, keep: u64, db: &Db, rx: &Receiver<Pending>, progress: &Progress, dropped: &AtomicU64) {
    let mut written_drops = 0u64;
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        while batch.len() < BATCH {
            match rx.try_recv() {
                Ok(e) => batch.push(e),
                Err(_) => break,
            }
        }
        let drops = dropped.load(Ordering::Relaxed);
        let result = db.update(|tx| {
            let mut head = read_head(tx)?;
            for (i, p) in batch.iter().enumerate() {
                let outcome = if i == 0 && drops > written_drops {
                    format!("{} (+{} dropped: the audit writer was behind)", p.outcome, drops - written_drops)
                } else {
                    p.outcome.clone()
                };
                let e = system::next_entry(head, p.now_ms, node, &p.principal, &p.action, &p.target, &outcome);
                let json = serde_json::to_string(&e).map_err(|x| driply_core::Error::InvalidInput(x.to_string()))?;
                tx.put(ENTRIES, &system::audit_id(e.seq), &Value::Str(json))?;
                head = Some((e.seq, e.hash));
            }
            let last = head.as_ref().map_or(0, |h| h.0);
            let head = serde_json::to_string(&head).unwrap_or_default();
            tx.put(HEAD, "head", &Value::Str(head))?;
            // Retention: delete the oldest entries past `keep`, a bounded number at a time.
            let trimmed = match tx.get(HEAD, "trimmed")? {
                Some(r) => match r.value {
                    Value::Int(n) => n.max(0) as u64,
                    _ => 0,
                },
                None => 0,
            };
            let until = last.saturating_sub(keep).min(trimmed + TRIM_BATCH);
            if until > trimmed {
                for seq in trimmed + 1..=until {
                    tx.delete(ENTRIES, &system::audit_id(seq))?;
                }
                tx.put(HEAD, "trimmed", &Value::Int(until as i64))?;
            }
            Ok(())
        });
        match result {
            Ok(()) => written_drops = drops,
            // The chain is evidence, not a gate: entries that could not be written are counted.
            Err(_) => {
                dropped.fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
        }
        let mut done = progress.done.lock().unwrap_or_else(|p| p.into_inner());
        *done += batch.len() as u64;
        progress.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::OsFs;

    #[test]
    fn denials_are_chained_and_rate_limited_per_source() {
        let dir = std::env::temp_dir().join(format!("driply-server-unit-{}-nodeaudit", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let audit = NodeAudit::open(&OsFs, 2, &dir.join("audit").join("node.drip")).unwrap();
        let mut written = 0;
        for i in 0..40 {
            if audit.record(1_000 + i, "10.0.0.9", "-", "auth", "Execute", "denied: unknown token").unwrap() {
                written += 1;
            }
        }
        assert_eq!(written, PER_SOURCE_PER_MINUTE, "a flood from one source is capped");
        assert!(
            audit.record(1_050, "10.0.0.7", "tokX", "auth", "Get", "denied").unwrap(),
            "other sources still recorded"
        );
        // A minute later the first source is recorded again, with the count it missed.
        assert!(audit.record(61_000, "10.0.0.9", "-", "auth", "Execute", "denied").unwrap());
        let entries = audit.entries(0, 100).unwrap();
        system::verify_chain(&entries).unwrap();
        assert!(entries.last().unwrap().outcome.contains("+10 suppressed"), "{:?}", entries.last());
        assert_eq!(audit.head().unwrap().unwrap().0, entries.len() as u64);
        assert!(entries.iter().all(|e| e.node == 2));
        drop(audit);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_chain_keeps_its_newest_entries_and_still_verifies() {
        let dir = std::env::temp_dir().join(format!("driply-server-unit-{}-nodeaudit-keep", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("audit").join("node.drip");
        let audit = NodeAudit::open_keeping(&OsFs, 3, &path, 50).unwrap();
        // 200 sources, one entry each: no rate limit applies.
        for i in 0..200u64 {
            assert!(audit
                .record(1_000 + i, &format!("10.0.{}.{}", i / 250, i % 250), "-", "auth", "Get", "denied")
                .unwrap());
        }
        let entries = audit.entries(0, 1000).unwrap();
        assert_eq!(entries.len(), 50, "only the newest are kept");
        assert_eq!((entries[0].seq, entries.last().unwrap().seq), (151, 200));
        system::verify_chain(&entries).unwrap();
        assert_eq!(audit.head().unwrap().unwrap().0, 200);
        assert_eq!(audit.dropped(), 0);
        // Reopened, it carries on from its head.
        drop(audit);
        let audit = NodeAudit::open_keeping(&OsFs, 3, &path, 50).unwrap();
        assert!(audit.record(5_000, "10.9.9.9", "-", "auth", "Get", "denied").unwrap());
        let entries = audit.entries(0, 1000).unwrap();
        system::verify_chain(&entries).unwrap();
        assert_eq!((entries.len(), entries.last().unwrap().seq), (50, 201));
        drop(audit);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
