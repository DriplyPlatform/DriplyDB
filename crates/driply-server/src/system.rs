//! The system state of a group, kept in [`SYSTEM_WORKSPACE`](crate::SYSTEM_WORKSPACE):
//! API token records and the replicated, hash-chained audit log.
//!
//! Both chains of the design (section 8) use the same entry and the same hash:
//! - the replicated chain lives here, and every system operation appends to it in the
//!   same write transaction as the change, so a change and its audit entry cannot be
//!   separated;
//! - each node's local chain (authentication failures and denials) lives in
//!   [`crate::audit::NodeAudit`].
//!
//! The hash is plain SHA-256, not keyed: anyone holding a later entry's hash can check
//! every earlier entry without the server key. It detects an edit or deletion inside a
//! chain; it does not stop someone with the server's account from rewriting a whole
//! chain unless a head was exported somewhere they cannot reach.

use crate::Role;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Collection of token records in the system workspace, by token ID.
pub const TOKENS: &str = "tokens";
/// Collection of replicated audit entries, by zero-padded sequence number.
pub const AUDIT: &str = "audit";

/// A token as stored and replicated. Never holds the secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenRecord {
    pub token_id: String,
    /// 0 for an operator token (server-wide).
    pub workspace: u64,
    pub role: Role,
    /// Non-empty: agent-scoped.
    pub agents: Vec<String>,
    pub expires_at_ms: u64,
    pub secret_hash: String,
    pub created_ms: u64,
    pub created_by: String,
    pub revoked: bool,
}

/// One audit entry. No payload values, no secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
    pub seq: u64,
    pub time_ms: u64,
    /// 0 for the replicated chain; the node ID for a node's local chain.
    pub node: u64,
    /// Token ID, `-` when no token was presented or it could not be parsed.
    pub principal: String,
    pub action: String,
    pub target: String,
    pub outcome: String,
    /// Hex SHA-256 of the previous entry (64 zeros for the first).
    pub prev_hash: String,
    /// Hex SHA-256 of this entry, over [`entry_hash`]'s encoding.
    pub hash: String,
}

/// The `prev_hash` of a chain's first entry.
pub const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Hash of one entry: SHA-256 over a domain tag, the previous hash and every field,
/// each length-prefixed, so no two different entries encode the same.
pub fn entry_hash(e: &AuditEntry) -> String {
    let mut h = Sha256::new();
    h.update(b"driply-audit-v1\0");
    let mut field = |bytes: &[u8]| {
        h.update((bytes.len() as u64).to_be_bytes());
        h.update(bytes);
    };
    field(e.prev_hash.as_bytes());
    field(&e.seq.to_be_bytes());
    field(&e.time_ms.to_be_bytes());
    field(&e.node.to_be_bytes());
    field(e.principal.as_bytes());
    field(e.action.as_bytes());
    field(e.target.as_bytes());
    field(e.outcome.as_bytes());
    hex(&h.finalize())
}

/// Make the next entry of a chain whose head is `(seq, hash)` (`None` for an empty chain).
pub fn next_entry(
    head: Option<(u64, String)>,
    time_ms: u64,
    node: u64,
    principal: &str,
    action: &str,
    target: &str,
    outcome: &str,
) -> AuditEntry {
    let (seq, prev_hash) = match head {
        Some((seq, hash)) => (seq + 1, hash),
        None => (1, GENESIS.to_string()),
    };
    let mut e = AuditEntry {
        seq,
        time_ms,
        node,
        principal: principal.to_string(),
        action: action.to_string(),
        target: target.to_string(),
        outcome: outcome.to_string(),
        prev_hash,
        hash: String::new(),
    };
    e.hash = entry_hash(&e);
    e
}

/// Check that `entries` form an unbroken chain: consecutive sequence numbers, each
/// `prev_hash` equal to the previous entry's hash, and each hash correct. When the
/// first entry is not number 1, its `prev_hash` is taken on trust (a partial export).
pub fn verify_chain(entries: &[AuditEntry]) -> Result<(), String> {
    for (i, e) in entries.iter().enumerate() {
        if entry_hash(e) != e.hash {
            return Err(format!("entry {} does not match its hash", e.seq));
        }
        if i == 0 {
            if e.seq == 1 && e.prev_hash != GENESIS {
                return Err("first entry does not start the chain".into());
            }
            continue;
        }
        let prev = &entries[i - 1];
        if e.seq != prev.seq + 1 {
            return Err(format!("entry {} follows entry {}", e.seq, prev.seq));
        }
        if e.prev_hash != prev.hash {
            return Err(format!("entry {} does not link to entry {}", e.seq, prev.seq));
        }
    }
    Ok(())
}

/// Record ID of an audit entry: zero-padded so IDs sort in sequence order.
pub fn audit_id(seq: u64) -> String {
    format!("{seq:020}")
}

pub fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chain(n: u64) -> Vec<AuditEntry> {
        let mut out: Vec<AuditEntry> = Vec::new();
        for i in 0..n {
            let head = out.last().map(|e| (e.seq, e.hash.clone()));
            out.push(next_entry(head, 1000 + i, 0, "tok1", "token.issue", "ws 7", "ok"));
        }
        out
    }

    #[test]
    fn an_edited_or_removed_entry_breaks_the_chain() {
        let good = chain(5);
        verify_chain(&good).unwrap();

        let mut edited = good.clone();
        edited[2].outcome = "denied".into();
        assert!(verify_chain(&edited).is_err(), "edited field");

        let mut rehashed = good.clone();
        rehashed[2].target = "ws 8".into();
        rehashed[2].hash = entry_hash(&rehashed[2]);
        assert!(verify_chain(&rehashed).is_err(), "an edit with its own hash recomputed still breaks the link");

        let mut removed = good.clone();
        removed.remove(3);
        assert!(verify_chain(&removed).is_err(), "removed entry");

        let mut reordered = good;
        reordered.swap(1, 2);
        assert!(verify_chain(&reordered).is_err(), "reordered entries");
    }

    #[test]
    fn fields_cannot_be_shifted_into_each_other() {
        let a = next_entry(None, 1, 0, "ab", "c", "t", "ok");
        let b = next_entry(None, 1, 0, "a", "bc", "t", "ok");
        assert_ne!(a.hash, b.hash);
    }
}
