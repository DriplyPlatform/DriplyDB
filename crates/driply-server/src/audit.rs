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

use crate::system::{self, AuditEntry};
use crate::vfs::Vfs;
use driply_core::{Db, Options, Read as _, Value};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Mutex;

const ENTRIES: &str = "audit";
const HEAD: &str = "audit_head";
pub const PER_SOURCE_PER_MINUTE: u32 = 30;
const MAX_SOURCES: usize = 10_000;

struct Window {
    start_ms: u64,
    written: u32,
    suppressed: u64,
}

pub struct NodeAudit {
    node: u64,
    db: Db,
    windows: Mutex<BTreeMap<String, Window>>,
}

fn err(e: driply_core::Error) -> io::Error {
    io::Error::other(e.to_string())
}

impl NodeAudit {
    /// Open (or create) the chain at `path` (e.g. `<data>/audit/node.drip`).
    pub fn open(vfs: &dyn Vfs, node: u64, path: &Path) -> io::Result<NodeAudit> {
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
        Ok(NodeAudit { node, db, windows: Mutex::new(BTreeMap::new()) })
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
        let target = format!("{target} from {source}");
        self.db
            .update(|tx| {
                let head: Option<(u64, String)> = match tx.get(HEAD, "head")? {
                    Some(r) => match &r.value {
                        Value::Str(s) => serde_json::from_str(s).ok(),
                        _ => None,
                    },
                    None => None,
                };
                let e = system::next_entry(head, now_ms, self.node, principal, action, &target, &outcome);
                let json = serde_json::to_string(&e).map_err(|x| driply_core::Error::InvalidInput(x.to_string()))?;
                tx.put(ENTRIES, &system::audit_id(e.seq), &Value::Str(json))?;
                let head = serde_json::to_string(&(e.seq, e.hash)).unwrap_or_default();
                tx.put(HEAD, "head", &Value::Str(head))?;
                Ok(())
            })
            .map_err(err)?;
        Ok(true)
    }

    /// Entries after sequence number `after`, at most `limit`.
    pub fn entries(&self, after: u64, limit: usize) -> io::Result<Vec<AuditEntry>> {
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
        let tx = self.db.read().map_err(err)?;
        Ok(match tx.get(HEAD, "head").map_err(err)? {
            Some(r) => match &r.value {
                Value::Str(s) => serde_json::from_str(s).ok(),
                _ => None,
            },
            None => None,
        })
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
}
