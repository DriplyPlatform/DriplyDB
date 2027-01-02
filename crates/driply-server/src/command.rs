//! The replicated command: what a Raft log entry carries for one workspace.
//!
//! One command becomes one `driply_core::WriteTxn` on every replica. Everything that
//! could differ between replicas is inside the command: the target workspace, the time
//! (stamped once by the leader) and the values. Values travel in Driply's own encoding
//! (`Value::encode`), so there is one value format on disk, in the log and on the wire.
//!
//! Workspace [`SYSTEM_WORKSPACE`] (0) is the system state of the group: API tokens and
//! the replicated audit chain. Only system operations may target it, and system
//! operations may target nothing else. No client token can name it.
//!
//! PILOT NOTE: the log entry is serialized with serde_json here. The real format is a
//! versioned binary encoding with golden fixtures (docs/server-design.md, section 2).

use serde::{Deserialize, Serialize};
use std::fmt;

/// Version written into every command. Apply refuses versions it does not know.
pub const COMMAND_VERSION: u8 = 1;

/// The workspace that holds the group's system state (tokens, audit chain).
pub const SYSTEM_WORKSPACE: u64 = 0;

/// How long a command ID is remembered after its command was applied, and how long a
/// client may retry a command (decision Q7: 24 hours).
pub const COMMAND_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

/// How far into the future (by the leader's clock) a client may date its first attempt.
pub const MAX_CLIENT_CLOCK_AHEAD_MS: u64 = 5 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Command {
    /// Format version of this command.
    pub version: u8,
    /// Target workspace. Every command targets exactly one.
    pub workspace: u64,
    /// Ownership epoch the router used. Apply refuses a mismatch with `moved`.
    pub epoch: u64,
    /// Chosen by the client. A retry with the same ID returns the first result and
    /// changes nothing, for [`COMMAND_RETENTION_MS`].
    pub command_id: String,
    /// When the client first sent this command (its clock). A retry keeps the value of
    /// the first attempt. Apply refuses a command whose first attempt is older than the
    /// retention window, because its ID may already be forgotten: re-applying it could
    /// apply it twice.
    #[serde(default)]
    pub issued_ms: u64,
    /// Leader's clock when it proposed the command. Apply never lets time go backwards.
    pub now_ms: u64,
    /// Who asked: the token ID, never the secret. Authorization happened before the
    /// command was proposed; this is kept for the audit chain.
    #[serde(default)]
    pub principal: String,
    /// Read set of an interactive transaction: checked against current state before
    /// any operation runs. Empty for a one-shot batch.
    pub reads: Vec<ReadCheck>,
    /// Operations, run in order in one write transaction. All or nothing.
    pub ops: Vec<Op>,
}

impl Command {
    /// A one-shot batch with no read set, at epoch 1, first sent at `now_ms`.
    pub fn batch(workspace: u64, command_id: impl Into<String>, now_ms: u64, ops: Vec<Op>) -> Command {
        Command {
            version: COMMAND_VERSION,
            workspace,
            epoch: 1,
            command_id: command_id.into(),
            issued_ms: now_ms,
            now_ms,
            principal: String::new(),
            reads: Vec::new(),
            ops,
        }
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No values and no record IDs: this string reaches logs (threat model T19).
        write!(f, "Command(ws={}, reads={}, ops={})", self.workspace, self.reads.len(), self.ops.len())
    }
}

/// One entry of a transaction's read set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ReadCheck {
    /// The record was at `version` when the transaction read it (0 = it did not exist).
    Point { collection: String, id: String, version: u64 },
    /// A scan of `collection` strictly after `after`, up to `limit` rows, returned
    /// exactly these `(id, version)` pairs. `digest` is over that list.
    Range { collection: String, after: Option<String>, limit: u32, digest: u64 },
}

/// What a token may do in its workspace. `Operator` is server-wide and only ever used
/// on the private listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Role {
    Reader,
    Writer,
    Admin,
    Operator,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Reader => "reader",
            Role::Writer => "writer",
            Role::Admin => "admin",
            Role::Operator => "operator",
        }
    }
}

/// A logical operation. Values are `Value::encode` bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Op {
    Put {
        collection: String,
        id: String,
        value: Vec<u8>,
    },
    PutIf {
        collection: String,
        id: String,
        expected_version: u64,
        value: Vec<u8>,
    },
    Delete {
        collection: String,
        id: String,
    },
    Append {
        stream: String,
        event_id: String,
        payload: Vec<u8>,
    },
    Checkpoint {
        agent: String,
        expected_version: u64,
        payload: Vec<u8>,
    },
    TaskCreate {
        id: String,
        payload: Vec<u8>,
    },
    TaskLease {
        id: String,
        worker: String,
        ttl_ms: u64,
        intent: Vec<u8>,
    },
    /// Finish the lease `worker` holds with `fencing_token`. `status` is completed,
    /// failed or uncertain. Added after S1's first log entries; older entries never hold it.
    TaskFinish {
        id: String,
        worker: String,
        fencing_token: u64,
        status: String,
        outcome: Vec<u8>,
    },
    /// Resolve an uncertain task to pending, completed or failed.
    TaskReconcile {
        id: String,
        status: String,
        outcome: Vec<u8>,
    },
    /// Store or replace an agent memory with its embedding (driply-memory).
    Remember {
        memory_id: String,
        owner: String,
        scope: String,
        kind: String,
        content: String,
        model: String,
        embedding: Vec<f32>,
        source_refs: Vec<String>,
        confidence: f64,
        /// 0: never expires.
        expires_at_ms: u64,
    },
    Forget {
        memory_id: String,
    },
    /// Record a kind of search index the workspace uses (`crate::search::Kind` as JSON),
    /// so every replica keeps one warm. Proposed by the server itself, never by a client:
    /// the client protocol has no such operation.
    SearchKind {
        kind: String,
    },

    // --- system operations: only on SYSTEM_WORKSPACE ---
    /// Record a new API token. Carries the keyed hash of the secret, never the secret.
    TokenIssue {
        token_id: String,
        workspace: u64,
        role: Role,
        /// Non-empty: an agent-scoped token, limited to these agent IDs.
        agents: Vec<String>,
        expires_at_ms: u64,
        /// HMAC-SHA-256 of the secret under the token-hash key, lowercase hex.
        secret_hash: String,
    },
    TokenRevoke {
        token_id: String,
    },
    /// A node's local audit chain head, copied into the replicated chain.
    AuditAnchor {
        node: u64,
        seq: u64,
        hash: String,
    },
    /// An operator action that is not itself a command (a membership change, a backup),
    /// recorded in the replicated chain after it happened.
    AuditNote {
        action: String,
        target: String,
    },

    // --- added later: the binary log names a variant by its place, so new ones go last ---
    /// Stop recording a kind of search index in the workspace (by `Kind::id`): nodes
    /// then drop its index once it goes unused. Proposed by the server (DropSearch).
    SearchKindDrop {
        kind_id: String,
    },
}

impl Command {
    /// An upper bound of this command's size in the log ([`crate::codec`]), without
    /// encoding its values: a byte costs one byte, a string or byte list ten more for its
    /// length, an f32 four, and a number at most ten. Used to keep every entry small
    /// enough to replicate.
    pub fn logged_bytes_bound(&self) -> usize {
        let reads = crate::codec::encode(&self.reads).map_or(usize::MAX / 2, |v| v.len());
        let ops: usize = self.ops.iter().map(Op::logged_bytes_bound).fold(0, usize::saturating_add);
        (256 + self.command_id.len() + self.principal.len()).saturating_add(reads).saturating_add(ops)
    }
}

impl Op {
    /// Whether every number this op carries is finite. NaN and infinity mean nothing in
    /// an embedding or a confidence, and the JSON log of earlier builds could not hold
    /// them: they are refused before they are proposed.
    pub fn finite(&self) -> bool {
        match self {
            Op::Remember { embedding, confidence, .. } => {
                confidence.is_finite() && embedding.iter().all(|x| x.is_finite())
            }
            _ => true,
        }
    }

    fn logged_bytes_bound(&self) -> usize {
        let s = |x: &String| 10 + x.len();
        let b = |x: &Vec<u8>| 10 + x.len();
        // The op's tag and up to eight numbers.
        96 + match self {
            Op::Put { collection, id, value } | Op::PutIf { collection, id, value, .. } => {
                s(collection) + s(id) + b(value)
            }
            Op::Delete { collection, id } => s(collection) + s(id),
            Op::Append { stream, event_id, payload } => s(stream) + s(event_id) + b(payload),
            Op::Checkpoint { agent, payload, .. } => s(agent) + b(payload),
            Op::TaskCreate { id, payload } => s(id) + b(payload),
            Op::TaskLease { id, worker, intent, .. } => s(id) + s(worker) + b(intent),
            Op::TaskFinish { id, worker, status, outcome, .. } => s(id) + s(worker) + s(status) + b(outcome),
            Op::TaskReconcile { id, status, outcome } => s(id) + s(status) + b(outcome),
            Op::Remember { memory_id, owner, scope, kind, content, model, embedding, source_refs, .. } => {
                s(memory_id)
                    + s(owner)
                    + s(scope)
                    + s(kind)
                    + s(content)
                    + s(model)
                    + 10
                    + 4 * embedding.len()
                    + 10
                    + source_refs.iter().map(s).sum::<usize>()
            }
            Op::Forget { memory_id } => s(memory_id),
            Op::SearchKind { kind } => s(kind),
            Op::TokenIssue { token_id, agents, secret_hash, .. } => {
                s(token_id) + s(secret_hash) + 10 + agents.iter().map(s).sum::<usize>()
            }
            Op::TokenRevoke { token_id } => s(token_id),
            Op::AuditAnchor { hash, .. } => s(hash),
            Op::AuditNote { action, target } => s(action) + s(target),
            Op::SearchKindDrop { kind_id } => s(kind_id),
        }
    }

    /// Whether this operation belongs to the system workspace.
    pub fn is_system(&self) -> bool {
        matches!(self, Op::TokenIssue { .. } | Op::TokenRevoke { .. } | Op::AuditAnchor { .. } | Op::AuditNote { .. })
    }
}

/// What apply returns to the client that proposed the command.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CommandResult {
    /// A Raft entry that carries no command (leader change, membership change).
    NoCommand,
    /// Every operation ran; one result per operation, in order.
    Applied { results: Vec<OpResult> },
    /// Nothing was written. `code` is one of core's stable error codes, or `moved`.
    Rejected { code: String, message: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OpResult {
    /// New record or checkpoint version.
    Version(u64),
    Deleted(bool),
    Appended {
        seq: u64,
        duplicate: bool,
    },
    Task {
        version: u64,
        fencing_token: u64,
        lease_expires_ms: u64,
    },
    /// A system operation ran; its replicated audit entry has this sequence number.
    Audited {
        seq: u64,
    },
}

/// FNV-1a over a scan's `(id, version)` list. The leader computes it while the
/// transaction reads; every replica recomputes it at apply.
pub fn range_digest<'a>(rows: impl Iterator<Item = (&'a str, u64)>) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |bytes: &[u8]| {
        for b in bytes {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    for (id, version) in rows {
        eat(&(id.len() as u64).to_be_bytes());
        eat(id.as_bytes());
        eat(&version.to_be_bytes());
    }
    h
}
