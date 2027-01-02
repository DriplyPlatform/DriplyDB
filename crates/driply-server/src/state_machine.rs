//! The Raft state machine of one group: a bounded set of `driply-core` workspace
//! databases plus one small group database for membership.
//!
//! Directory layout of one node's replica of one group:
//!
//! ```text
//! <dir>/state/CURRENT              which generation is live (a number)
//! <dir>/state/gen-<n>/group.drip   membership and its log position
//! <dir>/state/gen-<n>/ws-<id>.drip one file per workspace (ws-0 is the system state)
//! <dir>/snapshot/snap-*.snap       the newest snapshot built or installed here (sealed)
//! ```
//!
//! How apply stays correct across restarts: each command runs in one write transaction
//! on its workspace, and that same transaction stores the log position of the command.
//! Apply is serial and every commit is synced, so the highest stored position across
//! all files is the last applied entry. A command at or below its workspace's stored
//! position is skipped, so replaying an entry is harmless. For that rule to hold after a
//! power cut, a new workspace file's directory entry is synced before its first commit
//! is reported: otherwise a crash could lose the whole file while a later workspace's
//! position says it was applied.
//!
//! How a snapshot is installed without a half-installed state: it is unpacked into a new
//! generation directory (every file synced, then the directory), and only then is
//! `CURRENT` switched by one atomic rename, followed by a sync of its directory.
//!
//! Every file operation goes through [`Vfs`], so `tests/crash.rs` can cut the power at
//! each one, and the simulation can run a whole cluster on simulated disks.

use crate::at_rest::{self, storage_err, AtRest, SealingWriter};
use crate::command::{range_digest, COMMAND_RETENTION_MS, MAX_CLIENT_CLOCK_AHEAD_MS};
use crate::system::{self, AuditEntry, TokenRecord, AUDIT, TOKENS};
use crate::vfs::{OsFs, Vfs, VfsWriter};
use crate::{
    io_err, Command, CommandResult, LogId, Op, OpResult, ReadCheck, Role, Types, COMMAND_VERSION, SYSTEM_WORKSPACE,
};
use driply_core::{
    Db, Error, FeedBatch, FeedCommit, FeedPosition, FeedRead as _, FeedRetention, Options, Read as _, Snapshot,
    StateRead as _, StreamRead as _, Value, WriteTxn,
};
use futures_util::{Stream, TryStreamExt};
use openraft::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{AsyncRuntime, EntryPayload, OptionalSend};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Reserved collection holding replication bookkeeping in every database of a group.
/// PILOT NOTE: a real collection that a client cannot name (names starting with `_` are
/// refused at apply), but still visible to core's own API. The server needs a keyspace
/// in core that the public API cannot reach (design doc, section 17, C3).
const RAFT: &str = "_raft";
/// Reserved collection: command ID -> stored result, for retries.
const CMD: &str = "_cmd";
/// Reserved collection: `<applied time, 20 digits>/<command ID>`, to forget IDs in order.
const CMD_EXPIRY: &str = "_cmdexp";
const APPLIED: &str = "applied";
const MEMBERSHIP: &str = "membership";
const CLOCK: &str = "clock";
const EPOCH: &str = "epoch";
const AUDIT_HEAD: &str = "audit_head";

/// Longest command ID accepted. The design asks clients for 16 to 64 bytes.
pub const MAX_COMMAND_ID_LEN: usize = 128;
/// Expired command IDs removed per applied command, so one apply never does unbounded work.
const EXPIRE_PER_APPLY: usize = 64;

const SNAPSHOT_MAGIC: &[u8; 10] = b"DRIPSNAP1\n";

type Membership = StoredMembershipOf<crate::TypeConfig>;
type SnapshotMeta = SnapshotMetaOf<crate::TypeConfig>;
type MembershipT = openraft::impls::Membership<u64, openraft::BasicNode>;

// ---------------------------------------------------------------------------
// One command, one write transaction
// ---------------------------------------------------------------------------

/// Why a command stopped before finishing.
enum Stop {
    /// A deterministic refusal: every replica reaches the same verdict from the same
    /// state. Nothing is written except the bookkeeping; the client gets the code.
    Reject { code: &'static str, message: String },
    /// A retry of a command already applied: hand back its first result.
    Retry(CommandResult),
    /// This replica cannot apply the entry (I/O failure, corruption, a command version it
    /// does not know). Apply stops; the node must not go on and diverge.
    Fatal(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Stop {
        match e {
            Error::Conflict(_) | Error::InvalidInput(_) | Error::Unauthorized(_) | Error::QuotaExhausted(_) => {
                Stop::Reject { code: e.code(), message: e.to_string() }
            }
            other => Stop::Fatal(other),
        }
    }
}

fn reject(code: &'static str, message: impl Into<String>) -> Stop {
    Stop::Reject { code, message: message.into() }
}

/// A value sent by a client. Undecodable bytes are the client's mistake, not corruption
/// of this replica, so they reject the command instead of stopping apply.
fn client_value(bytes: &[u8]) -> Result<Value, Stop> {
    Value::decode(bytes).map_err(|e| reject("invalid_input", format!("value in command does not decode: {e}")))
}

fn user_name(kind: &str, name: &str) -> Result<(), Stop> {
    if name.starts_with('_') {
        return Err(reject("invalid_input", format!("{kind} names starting with '_' are reserved")));
    }
    Ok(())
}

fn read_json_in<T: serde::de::DeserializeOwned>(
    tx: &impl driply_core::Read,
    collection: &str,
    id: &str,
) -> Result<Option<T>, Error> {
    match tx.get(collection, id)? {
        None => Ok(None),
        Some(record) => match &record.value {
            Value::Str(s) => serde_json::from_str(s).map(Some).map_err(|e| Error::Corruption(e.to_string())),
            _ => Err(Error::Corruption(format!("{collection}/{id} is not a string"))),
        },
    }
}

fn write_json_in<T: serde::Serialize>(
    tx: &mut WriteTxn<'_>,
    collection: &str,
    id: &str,
    value: &T,
) -> Result<(), Error> {
    let s = serde_json::to_string(value).map_err(|e| Error::InvalidInput(e.to_string()))?;
    tx.put(collection, id, &Value::Str(s)).map(|_| ())
}

fn read_json<T: serde::de::DeserializeOwned>(tx: &impl driply_core::Read, id: &str) -> Result<Option<T>, Error> {
    read_json_in(tx, RAFT, id)
}

fn write_json<T: serde::Serialize>(tx: &mut WriteTxn<'_>, id: &str, value: &T) -> Result<(), Error> {
    write_json_in(tx, RAFT, id, value)
}

fn read_u64(tx: &impl driply_core::Read, id: &str) -> Result<Option<u64>, Error> {
    Ok(tx.get(RAFT, id)?.and_then(|r| r.value.as_int()).map(|i| i as u64))
}

/// A remembered command: its result, when it was applied (the command's time) and the
/// token that sent it. Only that token is given the result again.
#[derive(Serialize, Deserialize)]
struct StoredResult {
    at_ms: u64,
    result: CommandResult,
    /// Empty in results stored before tokens were recorded: any token may see those.
    #[serde(default)]
    principal: String,
}

/// The stored result of `command_id`, and the token that sent it.
fn stored_result(tx: &impl driply_core::Read, command_id: &str) -> Result<Option<(CommandResult, String)>, Error> {
    Ok(read_json_in::<StoredResult>(tx, CMD, command_id)?.map(|s| (s.result, s.principal)))
}

fn expiry_id(at_ms: u64, command_id: &str) -> String {
    format!("{at_ms:020}/{command_id}")
}

/// Forget command IDs applied more than [`COMMAND_RETENTION_MS`] before `now`, oldest
/// first, at most [`EXPIRE_PER_APPLY`] per call. Deterministic: it depends only on the
/// replicated clock.
fn expire_command_ids(tx: &mut WriteTxn<'_>, now: u64) -> Result<(), Error> {
    let rows = tx.scan(CMD_EXPIRY, None, EXPIRE_PER_APPLY)?;
    for row in rows {
        let Some((at, command_id)) = row.id.split_once('/') else {
            return Err(Error::Corruption(format!("bad command expiry entry {}", row.id)));
        };
        let at: u64 = at.parse().map_err(|_| Error::Corruption(format!("bad command expiry entry {}", row.id)))?;
        if at.saturating_add(COMMAND_RETENTION_MS) > now {
            break;
        }
        tx.delete(CMD, command_id)?;
        tx.delete(CMD_EXPIRY, &row.id)?;
    }
    Ok(())
}

fn check_read(tx: &WriteTxn<'_>, read: &ReadCheck) -> Result<(), Stop> {
    match read {
        ReadCheck::Point { collection, id, version } => {
            let current = tx.get(collection, id)?.map_or(0, |r| r.version);
            if current != *version {
                return Err(reject("conflict", format!("{collection}/{id} changed since the transaction read it")));
            }
        }
        ReadCheck::Range { collection, after, limit, digest } => {
            let rows = tx.scan(collection, after.as_deref(), *limit as usize)?;
            if range_digest(rows.iter().map(|r| (r.id.as_str(), r.version))) != *digest {
                return Err(reject("conflict", format!("a scan of {collection} changed since the transaction ran it")));
            }
        }
    }
    Ok(())
}

/// The command's time as apply uses it: never earlier than any time already applied to
/// this workspace, whatever clock the current leader has.
fn effective_now(tx: &WriteTxn<'_>, cmd: &Command) -> Result<u64, Error> {
    Ok(cmd.now_ms.max(read_u64(tx, CLOCK)?.unwrap_or(0)))
}

fn run(tx: &mut WriteTxn<'_>, cmd: &Command, now: u64) -> Result<Vec<OpResult>, Stop> {
    if cmd.version != COMMAND_VERSION {
        // Rejecting would let an old binary skip what a new binary applies. Stop instead;
        // the cluster version gate exists so this never happens (design doc, section 2).
        return Err(Stop::Fatal(Error::InvalidInput(format!("command version {} is not known", cmd.version))));
    }
    if cmd.command_id.is_empty() || cmd.command_id.len() > MAX_COMMAND_ID_LEN {
        return Err(reject("invalid_input", format!("a command ID must be 1 to {MAX_COMMAND_ID_LEN} bytes")));
    }
    // Retries are honoured for 24 hours from the first attempt, and only that long: after
    // that the ID may be forgotten, and applying the command again could apply it twice.
    let issued = if cmd.issued_ms == 0 { now } else { cmd.issued_ms };
    if issued.saturating_add(COMMAND_RETENTION_MS) <= now {
        return Err(reject(
            "invalid_input",
            "this command was first sent more than 24 hours ago; its outcome can no longer be checked by retrying",
        ));
    }
    if issued > now.saturating_add(MAX_CLIENT_CLOCK_AHEAD_MS) {
        return Err(reject("invalid_input", "the command's first-attempt time is in the future"));
    }
    if let Some((previous, sender)) = stored_result(tx, &cmd.command_id)? {
        if !sender.is_empty() && sender != cmd.principal {
            // Another token's command: its result is not this token's to see.
            return Err(reject("conflict", "this command ID was used by another token; choose a new one"));
        }
        return Err(Stop::Retry(previous));
    }
    let epoch = read_u64(tx, EPOCH)?.unwrap_or(1);
    if cmd.epoch != epoch {
        return Err(reject("moved", format!("workspace is at ownership epoch {epoch}")));
    }
    let system = cmd.workspace == SYSTEM_WORKSPACE;
    if let Some(op) = cmd.ops.iter().find(|op| op.is_system() != system) {
        let _ = op;
        return Err(reject(
            "unauthorized",
            if system {
                "only system operations may target the system workspace"
            } else {
                "system operations may only target the system workspace"
            },
        ));
    }
    // Validate the whole read set against the state this command applies to, before
    // any write. This is what makes committed transactions serializable.
    for read in &cmd.reads {
        check_read(tx, read)?;
    }
    if now != read_u64(tx, CLOCK)?.unwrap_or(0) {
        tx.put(RAFT, CLOCK, &Value::Int(now as i64))?;
    }
    let mut results = Vec::with_capacity(cmd.ops.len());
    for op in &cmd.ops {
        results.push(match op {
            Op::Put { collection, id, value } => {
                user_name("collection", collection)?;
                OpResult::Version(tx.put(collection, id, &client_value(value)?)?)
            }
            Op::PutIf { collection, id, expected_version, value } => {
                user_name("collection", collection)?;
                OpResult::Version(tx.put_if(collection, id, *expected_version, &client_value(value)?)?)
            }
            Op::Delete { collection, id } => {
                user_name("collection", collection)?;
                OpResult::Deleted(tx.delete(collection, id)?)
            }
            Op::Append { stream, event_id, payload } => {
                user_name("stream", stream)?;
                let a = tx.append(stream, event_id, &client_value(payload)?)?;
                OpResult::Appended { seq: a.seq, duplicate: a.duplicate }
            }
            Op::Checkpoint { agent, expected_version, payload } => {
                OpResult::Version(tx.checkpoint(agent, *expected_version, &client_value(payload)?)?)
            }
            Op::TaskCreate { id, payload } => task_result(tx.task_create(id, &client_value(payload)?)?),
            Op::TaskLease { id, worker, ttl_ms, intent } => {
                task_result(tx.task_lease(id, worker, *ttl_ms, now, &client_value(intent)?)?)
            }
            Op::TaskFinish { id, worker, fencing_token, status, outcome } => {
                // Core checks the token; the server also checks who holds the lease, so an
                // agent-scoped token cannot finish another agent's lease by its number.
                if let Some(task) = tx.task(id)? {
                    if task.owner.as_deref() != Some(worker.as_str()) {
                        return Err(reject("conflict", "this worker does not hold the task's lease"));
                    }
                }
                let status = driply_core::TaskStatus::parse(status)?;
                task_result(tx.task_finish(id, *fencing_token, status, &client_value(outcome)?)?)
            }
            Op::TaskReconcile { id, status, outcome } => {
                let status = driply_core::TaskStatus::parse(status)?;
                task_result(tx.task_reconcile(id, status, &client_value(outcome)?)?)
            }
            Op::Remember {
                memory_id,
                owner,
                scope,
                kind,
                content,
                model,
                embedding,
                source_refs,
                confidence,
                expires_at_ms,
            } => {
                let kind = driply_memory::Kind::parse(kind)?;
                // A memory belongs to its owner: another agent may not replace it.
                if let Some(existing) = driply_memory::get(tx, memory_id)? {
                    if existing.owner_id != *owner {
                        return Err(reject("conflict", format!("memory {memory_id} belongs to another owner")));
                    }
                }
                let mut record = driply_memory::MemoryRecord::new(memory_id, owner, scope, kind, content, now);
                record.embedding_model_id = Some(model.clone());
                record.source_refs = source_refs.clone();
                record.confidence = *confidence;
                record.expires_at = (*expires_at_ms > 0).then_some(*expires_at_ms);
                OpResult::Version(driply_memory::remember_embedded(tx, &record, embedding, now)?)
            }
            Op::Forget { memory_id } => OpResult::Deleted(driply_memory::forget(tx, memory_id)?),
            Op::SearchKind { kind } => {
                let parsed: crate::search::Kind = serde_json::from_str(kind)
                    .ok()
                    .filter(crate::search::Kind::valid)
                    .ok_or_else(|| reject("invalid_input", "not a search kind"))?;
                let id = parsed.id();
                let known = tx.scan(crate::search::KINDS, None, crate::search::MAX_KINDS + 1)?;
                if known.iter().any(|r| r.id == id) {
                    OpResult::Version(0)
                } else if known.len() >= crate::search::MAX_KINDS {
                    return Err(reject("quota_exhausted", "this workspace records the most search kinds it may"));
                } else {
                    OpResult::Version(tx.put(crate::search::KINDS, &id, &Value::Str(kind.clone()))?)
                }
            }
            Op::SearchKindDrop { kind_id } => OpResult::Deleted(tx.delete(crate::search::KINDS, kind_id)?),
            Op::TokenIssue { token_id, workspace, role, agents, expires_at_ms, secret_hash } => {
                if *role == Role::Operator && *workspace != SYSTEM_WORKSPACE {
                    return Err(reject("invalid_input", "an operator token is server-wide; give workspace 0"));
                }
                if *role != Role::Operator && *workspace == SYSTEM_WORKSPACE {
                    return Err(reject("invalid_input", "no client token may name the system workspace"));
                }
                if !agents.is_empty() && *role != Role::Writer {
                    return Err(reject("invalid_input", "an agent-scoped token is a narrowed writer token"));
                }
                if *expires_at_ms <= now {
                    return Err(reject("invalid_input", "the token would already be expired"));
                }
                if tx.get(TOKENS, token_id)?.is_some() {
                    return Err(reject("conflict", "a token with this ID exists"));
                }
                let record = TokenRecord {
                    token_id: token_id.clone(),
                    workspace: *workspace,
                    role: *role,
                    agents: agents.clone(),
                    expires_at_ms: *expires_at_ms,
                    secret_hash: secret_hash.clone(),
                    created_ms: now,
                    created_by: cmd.principal.clone(),
                    revoked: false,
                };
                write_json_in(tx, TOKENS, token_id, &record)?;
                let target = format!("token {token_id} ws {workspace} role {}", role.as_str());
                audit(tx, now, &cmd.principal, "token.issue", &target)?
            }
            Op::TokenRevoke { token_id } => {
                let Some(mut record) = read_json_in::<TokenRecord>(tx, TOKENS, token_id)? else {
                    return Err(reject("invalid_input", "no such token"));
                };
                record.revoked = true;
                write_json_in(tx, TOKENS, token_id, &record)?;
                audit(tx, now, &cmd.principal, "token.revoke", &format!("token {token_id}"))?
            }
            Op::AuditAnchor { node, seq, hash } => {
                audit(tx, now, &cmd.principal, "audit.anchor", &format!("node {node} seq {seq} hash {hash}"))?
            }
            Op::AuditNote { action, target } => {
                if !matches!(action.as_str(), "membership.add" | "membership.remove" | "backup") {
                    return Err(reject("invalid_input", "unknown audit note"));
                }
                audit(tx, now, &cmd.principal, action, target)?
            }
        });
    }
    Ok(results)
}

/// Append one entry to the replicated audit chain, in the caller's transaction.
fn audit(tx: &mut WriteTxn<'_>, now: u64, principal: &str, action: &str, target: &str) -> Result<OpResult, Stop> {
    let head: Option<(u64, String)> = read_json(tx, AUDIT_HEAD)?;
    let principal = if principal.is_empty() { "-" } else { principal };
    let entry = system::next_entry(head, now, 0, principal, action, target, "ok");
    write_json_in(tx, AUDIT, &system::audit_id(entry.seq), &entry)?;
    write_json(tx, AUDIT_HEAD, &(entry.seq, entry.hash.clone()))?;
    Ok(OpResult::Audited { seq: entry.seq })
}

fn task_result(t: driply_core::Task) -> OpResult {
    OpResult::Task { version: t.version, fencing_token: t.fencing_token, lease_expires_ms: t.lease_expires_ms }
}

/// What [`apply_command`] did, for counters and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// The command ran (or was rejected) now.
    Now,
    /// The entry was already reflected in this database; nothing was written.
    SkippedReplay,
}

/// Apply one command to its workspace database in one write transaction, together with
/// the entry's log position and the stored result for retries.
///
/// `Err` means this replica cannot continue (I/O, corruption, unknown version).
pub fn apply_command(db: &Db, log_id: &LogId, cmd: &Command) -> Result<(CommandResult, Applied), Error> {
    let mut tx = db.write()?;
    if let Some(done) = read_json::<LogId>(&tx, APPLIED)? {
        if done.index() >= log_id.index() {
            let stored = stored_result(&tx, &cmd.command_id).ok().flatten().map(|(r, _)| r);
            return Ok((stored.unwrap_or(CommandResult::NoCommand), Applied::SkippedReplay));
        }
    }
    let now = effective_now(&tx, cmd)?;
    let result = match run(&mut tx, cmd, now) {
        Ok(results) => CommandResult::Applied { results },
        Err(Stop::Fatal(e)) => return Err(e),
        Err(Stop::Retry(previous)) => {
            // Same command ID as an earlier entry: hand back the first result.
            drop(tx);
            tx = db.write()?;
            write_json(&mut tx, APPLIED, log_id)?;
            tx.commit()?;
            return Ok((previous, Applied::Now));
        }
        Err(Stop::Reject { code, message }) => {
            // Drop whatever the failed command wrote; keep only the bookkeeping.
            drop(tx);
            tx = db.write()?;
            CommandResult::Rejected { code: code.to_string(), message }
        }
    };
    let valid_id = !cmd.command_id.is_empty() && cmd.command_id.len() <= MAX_COMMAND_ID_LEN;
    // The first result of a command ID stays: another token's refused reuse of the ID
    // must not replace it.
    if valid_id && stored_result(&tx, &cmd.command_id).ok().flatten().is_none() {
        let stored = StoredResult { at_ms: now, result: result.clone(), principal: cmd.principal.clone() };
        match write_json_in(&mut tx, CMD, &cmd.command_id, &stored) {
            Ok(()) => {
                tx.put(CMD_EXPIRY, &expiry_id(now, &cmd.command_id), &Value::Null)?;
            }
            // A command ID that is not a valid record ID cannot be remembered; its command
            // was rejected above for the same reason, so there is nothing to protect.
            Err(Error::InvalidInput(_)) => {}
            Err(e) => return Err(e),
        }
    }
    expire_command_ids(&mut tx, now)?;
    write_json(&mut tx, APPLIED, log_id)?;
    tx.commit()?;
    Ok((result, Applied::Now))
}

// ---------------------------------------------------------------------------
// The group
// ---------------------------------------------------------------------------

/// A snapshot as OpenRaft hands it around: one file on this node's disk.
#[derive(Debug, Clone)]
pub struct SnapshotFile {
    pub path: PathBuf,
}

#[derive(Debug, Default)]
pub struct Counters {
    pub commands_applied: AtomicU64,
    pub replays_skipped: AtomicU64,
    pub snapshots_built: AtomicU64,
    pub snapshots_installed: AtomicU64,
    pub backups_written: AtomicU64,
}

/// Longest a snapshot build or a backup may hold its read snapshots open. Holding one
/// keeps old pages alive in redb (ADR 0011); a build that takes longer fails and is
/// retried by OpenRaft.
pub const SNAPSHOT_TTL: Duration = Duration::from_secs(60 * 60);

/// Change feed retention of every workspace database: the newest commits a local
/// follower can catch up from without rebuilding ([`GroupStateMachine::follow`]).
pub const FEED_RETENTION: FeedRetention = FeedRetention { keep_commits: 1_000, max_commits: Some(100_000) };

/// Purpose bound into every frame of a sealed snapshot or backup file.
const SNAPSHOT_PURPOSE: &str = "group-snapshot";

struct Inner {
    vfs: Arc<dyn Vfs>,
    dir: PathBuf,
    at_rest: AtRest,
    generation: u64,
    /// Shared with snapshot builds still copying from them, so an install that replaces
    /// the generation does not close a database under a build (the build finishes from
    /// its own read snapshot; the old files are removed afterwards).
    group: Arc<Db>,
    workspaces: BTreeMap<u64, Arc<Db>>,
    last_applied: Option<LogId>,
    last_membership: Membership,
    snapshot_seq: u64,
}

#[derive(Clone)]
pub struct GroupStateMachine {
    inner: Arc<Mutex<Inner>>,
    counters: Arc<Counters>,
}

fn later(a: Option<LogId>, b: Option<LogId>) -> Option<LogId> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if y.index() > x.index() { y } else { x }),
        (x, None) => x,
        (None, y) => y,
    }
}

fn ws_file(id: u64) -> String {
    format!("ws-{id}.drip")
}

fn parse_ws_file(name: &str) -> Option<u64> {
    name.strip_prefix("ws-")?.strip_suffix(".drip")?.parse().ok()
}

/// How every database of a group is opened: encrypted with the node's database key,
/// and allowed read snapshots long enough for a snapshot build.
fn db_options(at_rest: &AtRest, workspace: Option<u64>) -> Options {
    Options { workspace, encryption: at_rest.databases(), max_snapshot_ttl: SNAPSHOT_TTL, ..Options::default() }
}

fn write_synced(vfs: &dyn Vfs, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = vfs.create(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

/// Create `dir` if it is missing and make its entry durable in its parent.
fn ensure_dir(vfs: &dyn Vfs, dir: &Path) -> io::Result<()> {
    if !vfs.exists(dir) {
        vfs.create_dir_all(dir)?;
        if let Some(parent) = dir.parent() {
            vfs.sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Keep only the newest snapshot file in `dir` (highest log index, then the latest
/// made). Best effort: a file still being sent to a follower stays until the next call.
fn keep_newest_snapshot(vfs: &dyn Vfs, dir: &Path) {
    let Ok(entries) = vfs.list(dir) else { return };
    let mut snaps: Vec<((u64, u64), String)> =
        entries.into_iter().filter_map(|(name, _)| snapshot_name_parse(&name).map(|k| (k, name))).collect();
    snaps.sort();
    snaps.pop();
    for (_, name) in snaps {
        let _ = vfs.remove_file(&dir.join(name));
    }
}

impl Inner {
    fn state_dir(&self) -> PathBuf {
        self.dir.join("state")
    }
    fn gen_dir(&self, generation: u64) -> PathBuf {
        self.state_dir().join(format!("gen-{generation}"))
    }
    fn snapshot_dir(&self) -> PathBuf {
        self.dir.join("snapshot")
    }

    fn open(vfs: Arc<dyn Vfs>, dir: &Path, at_rest: AtRest) -> io::Result<Inner> {
        let state = dir.join("state");
        let snapshots = dir.join("snapshot");
        ensure_dir(&*vfs, dir)?;
        ensure_dir(&*vfs, &state)?;
        ensure_dir(&*vfs, &snapshots)?;
        let generation: u64 = match vfs.read_file(&state.join("CURRENT")) {
            Ok(bytes) => String::from_utf8_lossy(&bytes).trim().parse().map_err(io_err)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        // Leftovers of an interrupted install or snapshot build are not state: remove them.
        for (name, _) in vfs.list(&state)? {
            if name.starts_with("gen-") && name != format!("gen-{generation}") {
                let _ = vfs.remove_dir_all(&state.join(&name));
            } else if name == "CURRENT.tmp" {
                let _ = vfs.remove_file(&state.join(&name));
            }
        }
        let mut snapshot_seq = 0;
        for (name, is_dir) in vfs.list(&snapshots)? {
            let path = snapshots.join(&name);
            match snapshot_name_parse(&name) {
                Some((_, seq)) => snapshot_seq = snapshot_seq.max(seq),
                None if is_dir => {
                    let _ = vfs.remove_dir_all(&path);
                }
                None => {
                    let _ = vfs.remove_file(&path);
                }
            }
        }
        let gen_dir = state.join(format!("gen-{generation}"));
        ensure_dir(&*vfs, &gen_dir)?;
        for (name, _) in vfs.list(&gen_dir)? {
            if name.ends_with(".new") {
                let _ = vfs.remove_file(&gen_dir.join(&name));
            }
        }
        if !vfs.exists(&gen_dir.join("group.drip")) {
            drop(create_db(&*vfs, &gen_dir.join("group.drip"), db_options(&at_rest, None), false)?);
        }
        let (group, workspaces) = open_generation(&*vfs, &gen_dir, &at_rest)?;
        let mut inner = Inner {
            vfs,
            dir: dir.to_path_buf(),
            at_rest,
            generation,
            group,
            workspaces,
            last_applied: None,
            last_membership: Membership::default(),
            snapshot_seq,
        };
        inner.load_positions()?;
        Ok(inner)
    }

    /// Recover the last applied position and the membership from what is on disk.
    fn load_positions(&mut self) -> io::Result<()> {
        let group = self.group.read().map_err(io_err)?;
        let mut last = read_json::<LogId>(&group, APPLIED).map_err(io_err)?;
        self.last_membership = read_json::<Membership>(&group, MEMBERSHIP).map_err(io_err)?.unwrap_or_default();
        drop(group);
        for db in self.workspaces.values() {
            let tx = db.read().map_err(io_err)?;
            last = later(last, read_json::<LogId>(&tx, APPLIED).map_err(io_err)?);
        }
        self.last_applied = last;
        Ok(())
    }

    fn workspace(&mut self, id: u64) -> io::Result<&Db> {
        if !self.workspaces.contains_key(&id) {
            // PILOT NOTE: a workspace appears with its first command. The design has an
            // explicit, authorized `create_workspace` group command (section 4).
            let dir = self.gen_dir(self.generation);
            let path = dir.join(ws_file(id));
            // Created under a temporary name and renamed into place once redb has
            // initialized it (and its change feed is on), so a power cut can never leave a
            // half-made file under the real name (found by tests/crash.rs). The rename is
            // synced before any of the workspace's commits is reported.
            let db = create_db(&*self.vfs, &path, db_options(&self.at_rest, Some(id)), true)?;
            self.workspaces.insert(id, Arc::new(db));
        }
        Ok(&self.workspaces[&id])
    }

    fn save_membership(&mut self, log_id: &LogId, membership: &Membership) -> io::Result<()> {
        self.group
            .update(|tx| {
                write_json(tx, MEMBERSHIP, membership)?;
                write_json(tx, APPLIED, log_id)
            })
            .map_err(io_err)
    }

    /// Pin a read snapshot of every database of the group, all at the last applied
    /// position. Cheap: no data is copied here, and the caller releases the group lock
    /// right after, so apply goes on while the copy is made.
    fn cut(&self, label: &str) -> io::Result<GroupCut> {
        let snap = |db: &Db| db.snapshot(label, SNAPSHOT_TTL).map_err(storage_err);
        let mut pieces = vec![("group.drip".to_string(), snap(&self.group)?, db_options(&self.at_rest, None))];
        for (id, db) in &self.workspaces {
            pieces.push((ws_file(*id), snap(db)?, db_options(&self.at_rest, Some(*id))));
        }
        Ok(GroupCut {
            vfs: self.vfs.clone(),
            at_rest: self.at_rest.clone(),
            meta: SnapshotMeta { last_log_id: self.last_applied, last_membership: self.last_membership.clone() },
            pieces,
        })
    }

    /// The newest snapshot file whose contents read back whole. A file a power cut
    /// damaged is removed rather than offered to OpenRaft.
    fn current_snapshot(&self) -> io::Result<Option<(SnapshotMeta, PathBuf)>> {
        let mut names: Vec<((u64, u64), String)> = self
            .vfs
            .list(&self.snapshot_dir())?
            .into_iter()
            .filter_map(|(n, _)| snapshot_name_parse(&n).map(|k| (k, n)))
            .collect();
        names.sort();
        while let Some((_, name)) = names.pop() {
            let path = self.snapshot_dir().join(&name);
            match walk_snapshot(&*self.vfs, &self.at_rest, &path, None) {
                Ok(meta) => return Ok(Some((meta, path))),
                Err(_) => {
                    let _ = self.vfs.remove_file(&path);
                }
            }
        }
        Ok(None)
    }

    /// Replace the whole group state with a snapshot. The switch is the rename of
    /// `CURRENT`: before it the old state is intact, after it the new one is complete.
    /// With `keep_file`, the file becomes this node's current snapshot; otherwise it is
    /// left where it is (a restore keeps its backup file).
    fn install(&mut self, meta: &SnapshotMeta, file: &Path, keep_file: bool) -> io::Result<()> {
        let vfs = self.vfs.clone();
        let next = self.generation + 1;
        let target = self.gen_dir(next);
        let _ = vfs.remove_dir_all(&target);
        vfs.create_dir_all(&target)?;
        // Check the whole file before writing anything: a damaged transfer must not reach disk.
        walk_snapshot(&*vfs, &self.at_rest, file, None)?;
        walk_snapshot(&*vfs, &self.at_rest, file, Some(&target))?;
        {
            // Record the snapshot's own position and membership in the new group
            // database, so a restart right after the switch reports them.
            let group = vfs.open_db(&target.join("group.drip"), db_options(&self.at_rest, None)).map_err(io_err)?;
            group
                .update(|tx| {
                    write_json(tx, MEMBERSHIP, &meta.last_membership)?;
                    match &meta.last_log_id {
                        Some(id) => write_json(tx, APPLIED, id),
                        None => Ok(()),
                    }
                })
                .map_err(io_err)?;
        }
        // Every file of the new generation and the directory itself must be durable
        // before CURRENT may point at it.
        vfs.sync_dir(&target)?;
        vfs.sync_dir(&self.state_dir())?;
        let current_tmp = self.state_dir().join("CURRENT.tmp");
        write_synced(&*vfs, &current_tmp, next.to_string().as_bytes())?;
        vfs.rename(&current_tmp, &self.state_dir().join("CURRENT"))?;
        vfs.sync_dir(&self.state_dir())?;

        // From here the new generation is the state. Let go of the old files (a snapshot
        // build may still hold them; they close when it is done), open the new.
        self.workspaces.clear();
        let (group, workspaces) = open_generation(&*vfs, &target, &self.at_rest)?;
        self.group = group;
        self.workspaces = workspaces;
        self.generation = next;
        self.load_positions()?;
        // Best effort: on Windows a directory whose files a build still holds stays
        // until the next install or restart removes it.
        if let Ok(entries) = vfs.list(&self.state_dir()) {
            for (name, _) in entries {
                if name.starts_with("gen-") && name != format!("gen-{next}") {
                    let _ = vfs.remove_dir_all(&self.state_dir().join(name));
                }
            }
        }

        if keep_file {
            // Keep the received file as this node's current snapshot. Its bytes were
            // synced by whoever received it (the transport), so only the name needs syncing.
            self.snapshot_seq += 1;
            let name = snapshot_name(meta.last_log_id.map_or(0, |id| id.index()), self.snapshot_seq);
            vfs.rename(file, &self.snapshot_dir().join(&name))?;
            vfs.sync_dir(&self.snapshot_dir())?;
            keep_newest_snapshot(&*vfs, &self.snapshot_dir());
        }
        Ok(())
    }
}

/// Create a new database at `path` without ever exposing a half-made file there: it is
/// made as `<path>.new` (with its change feed turned on when `feed`), closed, renamed,
/// and the rename synced.
fn create_db(vfs: &dyn Vfs, path: &Path, options: Options, feed: bool) -> io::Result<Db> {
    let mut tmp_name = path.as_os_str().to_owned();
    tmp_name.push(".new");
    let tmp = PathBuf::from(tmp_name);
    if vfs.exists(&tmp) {
        vfs.remove_file(&tmp)?;
    }
    {
        let db = vfs.open_db(&tmp, options.clone()).map_err(io_err)?;
        if feed {
            db.enable_change_feed(FEED_RETENTION).map_err(io_err)?;
        }
    }
    vfs.rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        vfs.sync_dir(dir)?;
    }
    vfs.open_db(path, Options { create: false, ..options }).map_err(io_err)
}

type Generation = (Arc<Db>, BTreeMap<u64, Arc<Db>>);

fn open_generation(vfs: &dyn Vfs, gen_dir: &Path, at_rest: &AtRest) -> io::Result<Generation> {
    let group = vfs.open_db(&gen_dir.join("group.drip"), db_options(at_rest, None)).map_err(io_err)?;
    let mut workspaces = BTreeMap::new();
    for (name, _) in vfs.list(gen_dir)? {
        if let Some(id) = parse_ws_file(&name) {
            let options = Options { create: false, ..db_options(at_rest, Some(id)) };
            workspaces.insert(id, Arc::new(vfs.open_db(&gen_dir.join(&name), options).map_err(io_err)?));
        }
    }
    Ok((Arc::new(group), workspaces))
}

// ---------------------------------------------------------------------------
// A consistent cut of the group, and what is made from one
// ---------------------------------------------------------------------------

/// Read snapshots of every database of a group, all at one applied position, with the
/// Raft metadata of that position. Taken between two applies by [`Inner::cut`]; copying
/// from it needs no lock. Dropping it releases the read snapshots.
pub struct GroupCut {
    vfs: Arc<dyn Vfs>,
    at_rest: AtRest,
    meta: SnapshotMeta,
    pieces: Vec<(String, Snapshot, Options)>,
}

impl GroupCut {
    /// The log position and membership the cut reflects.
    pub fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }

    /// Copy every database into the fresh directory `work`, pack the copies into `tmp`
    /// (sealed when the node has keys) and sync it. `work` is removed afterwards.
    fn write_packed(&self, work: &Path, tmp: &Path) -> io::Result<()> {
        let vfs = &*self.vfs;
        let _ = vfs.remove_dir_all(work);
        vfs.create_dir_all(work)?;
        let mut files = Vec::with_capacity(self.pieces.len());
        for (name, snap, options) in &self.pieces {
            vfs.backup_snapshot(snap, &work.join(name), options)?;
            files.push(name.clone());
        }
        pack_snapshot(vfs, &self.at_rest, work, &files, &self.meta, tmp)?;
        let _ = vfs.remove_dir_all(work);
        Ok(())
    }
}

impl Drop for GroupCut {
    fn drop(&mut self) {
        for (_, snap, _) in &self.pieces {
            snap.close();
        }
    }
}

/// A snapshot build: the cut taken between two applies, and where its file goes.
struct SnapshotJob {
    cut: GroupCut,
    dir: PathBuf,
    seq: u64,
}

impl SnapshotJob {
    fn run(self) -> io::Result<(SnapshotMeta, PathBuf)> {
        let vfs = self.cut.vfs.clone();
        let name = snapshot_name(self.cut.meta.last_log_id.map_or(0, |id| id.index()), self.seq);
        let tmp = self.dir.join(format!("{name}.tmp"));
        let dest = self.dir.join(&name);
        self.cut.write_packed(&self.dir.join(format!("build-{}", self.seq)), &tmp)?;
        vfs.rename(&tmp, &dest)?;
        vfs.sync_dir(&self.dir)?;
        keep_newest_snapshot(&*vfs, &self.dir);
        Ok((self.cut.meta.clone(), dest))
    }
}

// --- snapshot file: magic, meta (JSON), the database files one after another, then a
// --- SHA-256 of everything before it, so a torn or altered file is refused whole. With
// --- keys, that whole byte stream is sealed in frames (`crate::at_rest`).

const SNAPSHOT_NAME_PREFIX: &str = "snap-";

fn snapshot_name(index: u64, seq: u64) -> String {
    format!("{SNAPSHOT_NAME_PREFIX}{index:020}-{seq:010}.snap")
}

/// (log index, sequence) of a snapshot file name this code writes.
fn snapshot_name_parse(name: &str) -> Option<(u64, u64)> {
    let rest = name.strip_prefix(SNAPSHOT_NAME_PREFIX)?.strip_suffix(".snap")?;
    let (index, seq) = rest.split_once('-')?;
    Some((index.parse().ok()?, seq.parse().ok()?))
}

/// Writes through to `inner` while hashing everything written.
struct HashingWriter<W> {
    inner: W,
    hash: sha2::Sha256,
}

impl<W: io::Write> io::Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        sha2::Digest::update(&mut self.hash, &buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Reads from `inner` while hashing everything read.
struct HashingReader<R> {
    inner: R,
    hash: sha2::Sha256,
}

impl<R: io::Read> io::Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        sha2::Digest::update(&mut self.hash, &buf[..n]);
        Ok(n)
    }
}

/// Where a snapshot's bytes go: straight to the file, or through the sealing layer.
enum Sink {
    Plain(Box<dyn VfsWriter>),
    Sealed(SealingWriter<Box<dyn VfsWriter>>),
}

impl io::Write for Sink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Sink::Plain(w) => w.write(buf),
            Sink::Sealed(w) => w.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Sink::Plain(w) => w.flush(),
            Sink::Sealed(w) => w.flush(),
        }
    }
}

impl Sink {
    fn finish_and_sync(self) -> io::Result<()> {
        let mut file = match self {
            Sink::Plain(w) => w,
            Sink::Sealed(w) => w.finish()?,
        };
        file.sync_all()
    }
}

fn pack_snapshot(
    vfs: &dyn Vfs,
    at_rest: &AtRest,
    work: &Path,
    files: &[String],
    meta: &SnapshotMeta,
    dest: &Path,
) -> io::Result<()> {
    let file = vfs.create(dest)?;
    let sink = match at_rest.snapshots() {
        Some(kek) => Sink::Sealed(SealingWriter::new(file, kek, SNAPSHOT_PURPOSE)?),
        None => Sink::Plain(file),
    };
    let mut out = HashingWriter { inner: sink, hash: <sha2::Sha256 as sha2::Digest>::new() };
    let meta_bytes = crate::codec::encode(meta).map_err(io_err)?;
    out.write_all(SNAPSHOT_MAGIC)?;
    out.write_all(&(meta_bytes.len() as u32).to_be_bytes())?;
    out.write_all(&meta_bytes)?;
    out.write_all(&(files.len() as u32).to_be_bytes())?;
    for name in files {
        let path = work.join(name);
        let len = vfs.len(&path)?;
        let mut src = vfs.open_read(&path)?;
        out.write_all(&(name.len() as u16).to_be_bytes())?;
        out.write_all(name.as_bytes())?;
        out.write_all(&len.to_be_bytes())?;
        if io::copy(&mut (&mut src).take(len), &mut out)? != len {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "database file shrank while packing"));
        }
    }
    let digest = sha2::Digest::finalize(out.hash);
    let mut sink = out.inner;
    sink.write_all(&digest)?;
    sink.finish_and_sync()
}

fn read_exact_vec(input: &mut impl io::Read, len: usize, limit: usize) -> io::Result<Vec<u8>> {
    if len > limit {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot header field is too large"));
    }
    let mut buf = vec![0u8; len];
    input.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_u32(input: &mut impl io::Read) -> io::Result<u32> {
    let mut b = [0u8; 4];
    input.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b))
}

fn read_snapshot_meta(input: &mut impl io::Read) -> io::Result<SnapshotMeta> {
    let mut magic = [0u8; 10];
    input.read_exact(&mut magic)?;
    if &magic != SNAPSHOT_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a Driply group snapshot"));
    }
    let len = read_u32(input)? as usize;
    crate::codec::decode(&read_exact_vec(input, len, 1 << 20)?).map_err(io_err)
}

/// Walk a whole snapshot file, decrypting it if sealed and checking its structure and its
/// closing hash. With `target`, also write the database files into that directory (each
/// synced). Nothing in it is trusted before the hash at its end has been checked, which
/// is why an install walks the file twice.
fn walk_snapshot(vfs: &dyn Vfs, at_rest: &AtRest, file: &Path, target: Option<&Path>) -> io::Result<SnapshotMeta> {
    let input = at_rest::open_stream(vfs.open_read(file)?, at_rest.snapshots(), SNAPSHOT_PURPOSE, SNAPSHOT_MAGIC)?;
    let mut input = HashingReader { inner: input, hash: <sha2::Sha256 as sha2::Digest>::new() };
    let meta = read_snapshot_meta(&mut input)?;
    let count = read_u32(&mut input)?;
    if count > 100_000 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot lists too many files"));
    }
    let mut saw_group = false;
    for _ in 0..count {
        let mut len2 = [0u8; 2];
        input.read_exact(&mut len2)?;
        let name = String::from_utf8(read_exact_vec(&mut input, u16::from_be_bytes(len2) as usize, 64)?)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "snapshot file name is not UTF-8"))?;
        // The file comes from another node: accept only the names this code writes.
        if name == "group.drip" {
            saw_group = true;
        } else if parse_ws_file(&name).is_none_or(|id| ws_file(id) != name) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected file name in snapshot"));
        }
        let mut len8 = [0u8; 8];
        input.read_exact(&mut len8)?;
        let len = u64::from_be_bytes(len8);
        let copied = match target {
            Some(dir) => {
                let mut out = vfs.create(&dir.join(&name))?;
                let n = io::copy(&mut (&mut input).take(len), &mut out)?;
                out.sync_all()?;
                n
            }
            None => io::copy(&mut (&mut input).take(len), &mut io::sink())?,
        };
        if copied != len {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "snapshot is truncated"));
        }
    }
    if !saw_group {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot has no group database"));
    }
    let computed = sha2::Digest::finalize(input.hash);
    let mut stored = [0u8; 32];
    input.inner.read_exact(&mut stored)?;
    if computed.as_slice() != stored {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot does not match its hash"));
    }
    // Nothing may follow the hash.
    if input.inner.read(&mut [0u8; 1])? != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bytes follow the snapshot's hash"));
    }
    Ok(meta)
}

// ---------------------------------------------------------------------------
// Following one workspace's change feed on this replica
// ---------------------------------------------------------------------------

/// What a local follower of one workspace (a search index, a subscription, a cache)
/// reads next from [`GroupStateMachine::follow`]. Values are read from `snapshot`, the
/// same cut the commits were read from.
pub enum Follow {
    /// The commits after the follower's position (possibly none). Process them, reading
    /// values from `snapshot`, then store `last` as the new position.
    Changes { commits: Vec<FeedCommit>, last: FeedPosition, snapshot: Snapshot },
    /// The follower's position is not usable here: none was given, it is from another
    /// history (this replica installed a snapshot from another node, or was restored
    /// from a backup), or the commits after it were trimmed. Rebuild from `snapshot` and
    /// continue from `at`.
    Rebuild { at: FeedPosition, why: String, snapshot: Snapshot },
}

impl GroupStateMachine {
    /// Open (or create) this node's replica of a group under `dir`, on the real
    /// filesystem, encrypted with `at_rest`.
    pub fn open(dir: impl AsRef<Path>, at_rest: AtRest) -> io::Result<GroupStateMachine> {
        GroupStateMachine::open_on(Arc::new(OsFs), dir.as_ref(), at_rest)
    }

    /// Open (or create) this node's replica of a group under `dir`, through `vfs`.
    pub fn open_on(vfs: Arc<dyn Vfs>, dir: &Path, at_rest: AtRest) -> io::Result<GroupStateMachine> {
        let inner = Inner::open(vfs, dir, at_rest)?;
        Ok(GroupStateMachine { inner: Arc::new(Mutex::new(inner)), counters: Arc::new(Counters::default()) })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock leaves files as the last commit left them, which
        // is a state apply can continue from; do not turn it into a second panic.
        self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    pub fn last_applied(&self) -> Option<LogId> {
        self.lock().last_applied
    }

    /// The membership as of the last applied membership entry or installed snapshot.
    pub fn membership(&self) -> Membership {
        self.lock().last_membership.clone()
    }

    pub fn workspace_ids(&self) -> Vec<u64> {
        self.lock().workspaces.keys().copied().collect()
    }

    /// Whether this replica's files are encrypted.
    pub fn is_encrypted(&self) -> bool {
        self.lock().at_rest.is_encrypted()
    }

    /// Read from one workspace of this replica. This is a local read: it is not
    /// linearizable unless the caller first confirmed leadership through Raft.
    pub fn view<T>(
        &self,
        workspace: u64,
        f: impl FnOnce(&driply_core::ReadTxn<'_>) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let inner = self.lock();
        match inner.workspaces.get(&workspace) {
            None => Ok(None),
            Some(db) => db.view(f).map(Some),
        }
    }

    /// This replica's database of one workspace, for a local follower that only reads it
    /// (a search index). `None` if the workspace does not exist here. The handle stays
    /// valid after a snapshot install replaces the workspace; it then names the old one.
    pub fn workspace_db(&self, workspace: u64) -> Option<Arc<Db>> {
        self.lock().workspaces.get(&workspace).cloned()
    }

    /// Every client workspace on this replica, with its database (the system workspace
    /// left out).
    pub fn client_workspaces(&self) -> Vec<(u64, Arc<Db>)> {
        self.lock().workspaces.iter().filter(|(w, _)| **w != SYSTEM_WORKSPACE).map(|(w, db)| (*w, db.clone())).collect()
    }

    /// A long-lived read snapshot of one workspace (`None` if it does not exist here).
    /// Like [`GroupStateMachine::view`], a local read.
    pub fn snapshot_of(&self, workspace: u64, label: &str, ttl: Duration) -> Result<Option<Snapshot>, Error> {
        let inner = self.lock();
        inner.workspaces.get(&workspace).map(|db| db.snapshot(label, ttl)).transpose()
    }

    /// Catch a local follower of `workspace` up from the workspace's change feed (core
    /// change C7). `after` is the position the follower stored last time, `None` the first
    /// time. Reads from one read snapshot, returned with the answer, so the values the
    /// follower reads match the commits it is given. `None` if the workspace does not
    /// exist on this replica.
    ///
    /// Raft replicas do not use this to catch each other up: each replica's feed has its
    /// own database ID and commit tokens (they are random), and a feed names changes
    /// without carrying values, so it cannot rebuild a replica byte for byte. Replicas
    /// catch up from the Raft log, or from a snapshot (docs/server-design.md, section 15).
    pub fn follow(
        &self,
        workspace: u64,
        after: Option<&FeedPosition>,
        max_changes: usize,
    ) -> Result<Option<Follow>, Error> {
        let Some(snapshot) = self.snapshot_of(workspace, "feed follower", Duration::from_secs(60))? else {
            return Ok(None);
        };
        let rebuild = |snapshot: Snapshot, why: String| -> Result<Option<Follow>, Error> {
            let at = snapshot.feed_head()?;
            Ok(Some(Follow::Rebuild { at, why, snapshot }))
        };
        let Some(after) = after else {
            return rebuild(snapshot, "no position yet".into());
        };
        match snapshot.feed_read(after, max_changes)? {
            FeedBatch::Changes { commits, last, .. } => Ok(Some(Follow::Changes { commits, last, snapshot })),
            FeedBatch::FellBehind { oldest_available } => {
                rebuild(snapshot, format!("the changes after it were trimmed (oldest kept: {oldest_available})"))
            }
            FeedBatch::Diverged { reason } => rebuild(snapshot, reason),
        }
    }

    /// Everything a client could read from one workspace, as text lines, for comparing
    /// replicas in tests. Includes the replication bookkeeping collections.
    pub fn dump(&self, workspace: u64) -> Result<Vec<String>, Error> {
        let out = self.view(workspace, |tx| {
            let mut lines = Vec::new();
            for collection in tx.collections()? {
                let mut after: Option<String> = None;
                loop {
                    let page = tx.scan(&collection, after.as_deref(), 1000)?;
                    for r in &page {
                        lines.push(format!("record {collection}/{} v{} {:?}", r.id, r.version, r.value));
                    }
                    match page.last() {
                        Some(last) if page.len() == 1000 => after = Some(last.id.clone()),
                        _ => break,
                    }
                }
            }
            for stream in tx.streams()? {
                let head = tx.stream_head(&stream)?;
                lines.push(format!("stream {stream} head {head}"));
                let mut after = 0;
                loop {
                    let page = tx.events(&stream, after, 1000)?;
                    for e in &page {
                        lines.push(format!("event {stream}/{} {} {:?}", e.seq, e.event_id, e.payload));
                    }
                    match page.last() {
                        Some(last) if page.len() == 1000 => after = last.seq,
                        _ => break,
                    }
                }
            }
            Ok(lines)
        })?;
        Ok(out.unwrap_or_default())
    }

    /// Task state, for tests of leases and fencing tokens.
    pub fn task(&self, workspace: u64, id: &str) -> Result<Option<driply_core::Task>, Error> {
        Ok(self.view(workspace, |tx| tx.task(id))?.flatten())
    }

    /// A token record from this replica's system state.
    pub fn token(&self, token_id: &str) -> Result<Option<TokenRecord>, Error> {
        Ok(self.view(SYSTEM_WORKSPACE, |tx| read_json_in::<TokenRecord>(tx, TOKENS, token_id))?.flatten())
    }

    /// Every token record, in token ID order.
    pub fn tokens(&self) -> Result<Vec<TokenRecord>, Error> {
        let out = self.view(SYSTEM_WORKSPACE, |tx| {
            let mut out = Vec::new();
            let mut after: Option<String> = None;
            loop {
                let page = tx.scan(TOKENS, after.as_deref(), 500)?;
                for r in &page {
                    if let Value::Str(s) = &r.value {
                        out.push(serde_json::from_str(s).map_err(|e| Error::Corruption(e.to_string()))?);
                    }
                }
                match page.last() {
                    Some(last) if page.len() == 500 => after = Some(last.id.clone()),
                    _ => break,
                }
            }
            Ok(out)
        })?;
        Ok(out.unwrap_or_default())
    }

    /// Replicated audit entries after sequence number `after`, at most `limit`.
    pub fn audit_entries(&self, after: u64, limit: usize) -> Result<Vec<AuditEntry>, Error> {
        let out = self.view(SYSTEM_WORKSPACE, |tx| {
            let start = if after == 0 { None } else { Some(system::audit_id(after)) };
            let mut out = Vec::new();
            for r in tx.scan(AUDIT, start.as_deref(), limit)? {
                if let Value::Str(s) = &r.value {
                    out.push(serde_json::from_str(s).map_err(|e| Error::Corruption(e.to_string()))?);
                }
            }
            Ok(out)
        })?;
        Ok(out.unwrap_or_default())
    }

    /// Whether this replica still remembers `command_id` in `workspace`, sent by the token
    /// `principal` (or by a token not recorded).
    pub fn remembers_command(
        &self,
        workspace: u64,
        command_id: &str,
        principal: &str,
    ) -> Result<Option<CommandResult>, Error> {
        let found = self.view(workspace, |tx| stored_result(tx, command_id))?.flatten();
        Ok(found.filter(|(_, sender)| sender.is_empty() || sender == principal).map(|(r, _)| r))
    }
}

/// OpenRaft asks for a builder between two applies and runs it on another task. The
/// builder is handed a cut taken right then (read snapshots of every database, which
/// costs no copying), and makes the file from it while apply goes on.
pub struct SnapshotBuilder {
    job: Option<io::Result<SnapshotJob>>,
    counters: Arc<Counters>,
}

impl<RT: AsyncRuntime> RaftSnapshotBuilder<Types<RT>> for SnapshotBuilder {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<Types<RT>, SnapshotFile>, io::Error> {
        let job = self.job.take().ok_or_else(|| io_err("snapshot builder used twice"))??;
        let (meta, path) = job.run()?;
        self.counters.snapshots_built.fetch_add(1, Ordering::Relaxed);
        Ok(SnapshotOf::<Types<RT>, SnapshotFile> { meta, snapshot: SnapshotFile { path } })
    }
}

impl GroupStateMachine {
    /// Apply one log entry's payload. Shared by OpenRaft's `apply` and the crash tests.
    pub fn apply_entry(
        &self,
        log_id: LogId,
        payload: &EntryPayload<Command, MembershipT>,
    ) -> io::Result<CommandResult> {
        let mut inner = self.lock();
        let response = match payload {
            // Not stored: if this is the last entry before a restart, OpenRaft
            // applies the blank again, which does nothing.
            EntryPayload::Blank => CommandResult::NoCommand,
            EntryPayload::Membership(m) => {
                let membership = Membership::new(Some(log_id), m.clone());
                inner.save_membership(&log_id, &membership)?;
                inner.last_membership = membership;
                CommandResult::NoCommand
            }
            EntryPayload::Normal(cmd) => {
                let db = inner.workspace(cmd.workspace)?;
                let (result, how) = apply_command(db, &log_id, cmd).map_err(io_err)?;
                let counter = match how {
                    Applied::Now => &self.counters.commands_applied,
                    Applied::SkippedReplay => &self.counters.replays_skipped,
                };
                counter.fetch_add(1, Ordering::Relaxed);
                result
            }
        };
        inner.last_applied = later(inner.last_applied, Some(log_id));
        Ok(response)
    }

    /// Take the cut for a snapshot build (under the lock, cheap) and allocate its name.
    fn snapshot_job(&self) -> io::Result<SnapshotJob> {
        let mut inner = self.lock();
        let cut = inner.cut("raft snapshot")?;
        inner.snapshot_seq += 1;
        Ok(SnapshotJob { cut, dir: inner.snapshot_dir(), seq: inner.snapshot_seq })
    }

    /// Build a snapshot now, start to finish. Shared by the crash tests; OpenRaft goes
    /// through [`SnapshotBuilder`], which does the same in two steps.
    pub fn build_snapshot_now(&self) -> io::Result<(SnapshotMeta, PathBuf)> {
        let built = self.snapshot_job()?.run();
        if built.is_ok() {
            self.counters.snapshots_built.fetch_add(1, Ordering::Relaxed);
        }
        built
    }

    /// A cut of the whole group at the last applied position: read snapshots of every
    /// database, released when it is dropped. The lock is held only while they are opened.
    pub fn cut(&self, label: &str) -> io::Result<GroupCut> {
        self.lock().cut(label)
    }

    /// Write a backup of this replica's whole group, at its last applied position, to the
    /// new file `dest`, while apply goes on. The file has the snapshot format (sealed with
    /// the cluster's snapshot key when the node has keys) and is restored with
    /// [`restore_backup`]. It is built under `<dest>.partial`, synced, and only then
    /// renamed to `dest` (and the directory synced): an interrupted backup never leaves
    /// a file under `dest`, and a leftover `.partial` is replaced by the next attempt.
    ///
    /// Consistency across the cluster is the caller's part: on the leader, after
    /// confirming leadership and waiting for apply (`NodeCore::backup`), the backup holds
    /// every write acknowledged before the call.
    pub fn backup_to(&self, dest: &Path) -> io::Result<SnapshotMeta> {
        let (cut, work) = {
            let mut inner = self.lock();
            inner.snapshot_seq += 1;
            (inner.cut("backup")?, inner.snapshot_dir().join(format!("backup-{}", inner.snapshot_seq)))
        };
        let vfs = cut.vfs.clone();
        if vfs.exists(dest) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "the backup file exists already"));
        }
        let mut partial = dest.as_os_str().to_owned();
        partial.push(".partial");
        let partial = PathBuf::from(partial);
        if vfs.exists(&partial) {
            vfs.remove_file(&partial)?;
        }
        let written = cut.write_packed(&work, &partial).and_then(|()| {
            vfs.rename(&partial, dest)?;
            match dest.parent() {
                Some(dir) if !dir.as_os_str().is_empty() => vfs.sync_dir(dir),
                _ => vfs.sync_dir(Path::new("")),
            }
        });
        if let Err(e) = written {
            let _ = vfs.remove_dir_all(&work);
            let _ = vfs.remove_file(&partial);
            return Err(e);
        }
        self.counters.backups_written.fetch_add(1, Ordering::Relaxed);
        Ok(cut.meta.clone())
    }

    /// Install a snapshot file. Shared by OpenRaft and the crash tests.
    pub fn install_snapshot_file(&self, meta: &SnapshotMeta, file: &Path) -> io::Result<()> {
        self.lock().install(meta, file, true)?;
        self.counters.snapshots_installed.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The newest valid snapshot on this node.
    pub fn current_snapshot_file(&self) -> io::Result<Option<(SnapshotMeta, PathBuf)>> {
        self.lock().current_snapshot()
    }

    /// Where a snapshot received from a peer should be written: beside this node's
    /// own, so the final rename stays on one volume.
    pub fn incoming_snapshot_path(&self, tag: &str) -> PathBuf {
        let inner = self.lock();
        inner.snapshot_dir().join(format!("incoming-{tag}.part"))
    }

    /// The filesystem this state machine writes through.
    pub fn vfs(&self) -> Arc<dyn Vfs> {
        self.lock().vfs.clone()
    }
}

/// The log position and membership a backup file holds, after checking the whole file
/// (decrypting it with `at_rest`).
pub fn read_backup(vfs: &dyn Vfs, at_rest: &AtRest, backup: &Path) -> io::Result<SnapshotMeta> {
    walk_snapshot(vfs, at_rest, backup, None)
}

/// Prepare a NEW node's data from a backup, before the node is first started: `dir` is
/// the node's state directory (as for [`GroupStateMachine::open_on`]) and `log` its Raft
/// log path. Refuses a directory that already holds state or a log.
///
/// The restored state is the backup's, at the backup's log position L, but with the
/// membership `members` (the new cluster) instead of the old cluster's. The log is
/// created empty with a vote in L's term, so new terms start above every term in the
/// backed-up history; OpenRaft then treats everything up to L as applied and purged.
/// Restore every node of the new cluster from the same file and start them: they agree
/// from the first moment, and elect a leader. (A new node restored from nothing is
/// caught up by a snapshot from them, like any lagging node.)
pub fn restore_backup(
    vfs: Arc<dyn Vfs>,
    at_rest: &AtRest,
    backup: &Path,
    dir: &Path,
    log: &Path,
    me: u64,
    members: BTreeMap<u64, openraft::BasicNode>,
) -> io::Result<LogId> {
    if vfs.exists(log) || vfs.exists(&dir.join("state").join("CURRENT")) {
        return Err(io::Error::new(io::ErrorKind::AlreadyExists, "restore needs a new, empty data directory"));
    }
    if !members.contains_key(&me) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "this node is not in the new membership"));
    }
    let meta = read_backup(&*vfs, at_rest, backup)?;
    let last = meta.last_log_id.ok_or_else(|| io_err("the backup holds no applied entry"))?;
    let voters: std::collections::BTreeSet<u64> = members.keys().copied().collect();
    let membership = openraft::impls::Membership::new(vec![voters], members).map_err(io_err)?;
    let new_meta = SnapshotMeta { last_log_id: Some(last), last_membership: Membership::new(Some(last), membership) };
    let sm = GroupStateMachine::open_on(vfs.clone(), dir, at_rest.clone())?;
    if !sm.workspace_ids().is_empty() || sm.last_applied().is_some() {
        return Err(io::Error::new(io::ErrorKind::AlreadyExists, "restore needs a new, empty data directory"));
    }
    sm.lock().install(&new_meta, backup, false)?;
    drop(sm);
    let store = crate::RedbLogStore::open_on(&*vfs, log, at_rest)?;
    store.store_vote(&openraft::impls::Vote::new(last.leader_id.term, me))?;
    Ok(last)
}

impl<RT: AsyncRuntime> RaftStateMachine<Types<RT>> for GroupStateMachine {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, Membership), io::Error> {
        let inner = self.lock();
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<Types<RT>>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let response = self.apply_entry(entry.log_id, &entry.payload)?;
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> SnapshotBuilder {
        SnapshotBuilder { job: Some(self.snapshot_job()), counters: self.counters.clone() }
    }

    async fn install_snapshot(&mut self, meta: &SnapshotMeta, snapshot: SnapshotFile) -> Result<(), io::Error> {
        self.install_snapshot_file(meta, &snapshot.path)
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<SnapshotOf<Types<RT>, SnapshotFile>>, io::Error> {
        Ok(self
            .current_snapshot_file()?
            .map(|(meta, path)| SnapshotOf::<Types<RT>, SnapshotFile> { meta, snapshot: SnapshotFile { path } }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log_id(index: u64) -> LogId {
        serde_json::from_str(&format!(r#"{{"leader_id":{{"term":1,"node_id":1}},"index":{index}}}"#)).unwrap()
    }

    fn temp_db(name: &str) -> (PathBuf, Db) {
        let path = std::env::temp_dir().join(format!("driply-server-unit-{}-{name}.drip", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let db = Db::open(&path, Options { workspace: Some(7), ..Options::default() }).unwrap();
        (path, db)
    }

    fn put(id: &str, n: i64) -> Op {
        Op::Put { collection: "k".into(), id: id.into(), value: Value::Int(n).encode().unwrap() }
    }

    #[test]
    fn search_kinds_are_checked_recorded_once_and_capped() {
        let (path, db) = temp_db("kinds");
        let kind = |c: &str| crate::search::Kind {
            memories: false,
            collections: vec![c.to_string()],
            words: true,
            model: String::new(),
            dims: 0,
        };
        let op = |k: &crate::search::Kind| Op::SearchKind { kind: serde_json::to_string(k).unwrap() };
        let run = |n: u64, ops: Vec<Op>| {
            apply_command(&db, &log_id(n), &Command::batch(7, format!("c{n}"), 10, ops)).unwrap().0
        };
        let rejected = |r: &CommandResult| matches!(r, CommandResult::Rejected { .. });

        assert!(!rejected(&run(1, vec![op(&kind("docs"))])));
        assert!(!rejected(&run(2, vec![op(&kind("docs"))])), "the same kind again changes nothing");
        assert_eq!(crate::search::recorded_kinds(&db).unwrap(), [kind("docs")]);
        // Not a kind, or not a valid one (reserved collections, no words and no vectors).
        assert!(rejected(&run(3, vec![Op::SearchKind { kind: "{}".into() }])));
        assert!(rejected(&run(4, vec![op(&kind("_memory"))])));
        assert!(rejected(&run(5, vec![op(&crate::search::Kind { words: false, ..kind("docs") })])));
        // At most MAX_KINDS per workspace.
        for i in 1..crate::search::MAX_KINDS {
            assert!(!rejected(&run(10 + i as u64, vec![op(&kind(&format!("c{i:02}")))])));
        }
        assert!(rejected(&run(100, vec![op(&kind("one-too-many"))])));
        assert_eq!(crate::search::recorded_kinds(&db).unwrap().len(), crate::search::MAX_KINDS);
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn applying_the_same_entry_twice_changes_nothing_the_second_time() {
        let (path, db) = temp_db("replay");
        let cmd = Command::batch(7, "c1", 10, vec![put("a", 1)]);
        let (first, how) = apply_command(&db, &log_id(5), &cmd).unwrap();
        assert_eq!(how, Applied::Now);
        // The same entry again, as after a restart that lost track of it.
        let (second, how) = apply_command(&db, &log_id(5), &cmd).unwrap();
        assert_eq!(how, Applied::SkippedReplay);
        assert_eq!(first, second);
        assert_eq!(db.get("k", "a").unwrap().unwrap().version, 1, "the put ran once");
        // An older entry is skipped too, even with a command ID never seen.
        let older = Command::batch(7, "c0", 10, vec![put("a", 2)]);
        assert_eq!(apply_command(&db, &log_id(4), &older).unwrap().1, Applied::SkippedReplay);
        assert_eq!(db.get("k", "a").unwrap().unwrap().value, Value::Int(1));
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn lease_time_never_moves_backwards_when_a_later_command_carries_an_earlier_clock() {
        let (path, db) = temp_db("clock");
        let create = Op::TaskCreate { id: "t".into(), payload: Value::Null.encode().unwrap() };
        apply_command(&db, &log_id(1), &Command::batch(7, "c1", 10_000, vec![create])).unwrap();
        // A new leader whose clock is 9 seconds behind proposes the lease.
        let lease =
            Op::TaskLease { id: "t".into(), worker: "w".into(), ttl_ms: 100, intent: Value::Null.encode().unwrap() };
        let (r, _) = apply_command(&db, &log_id(2), &Command::batch(7, "c2", 1_000, vec![lease])).unwrap();
        let CommandResult::Applied { results } = r else { panic!("{r:?}") };
        let OpResult::Task { lease_expires_ms, .. } = results[0] else { panic!("{results:?}") };
        assert_eq!(lease_expires_ms, 10_100, "the lease was timed from the latest time already applied");
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn an_unknown_command_version_stops_apply_instead_of_being_skipped() {
        let (path, db) = temp_db("version");
        let mut cmd = Command::batch(7, "c1", 10, vec![put("a", 1)]);
        cmd.version = COMMAND_VERSION + 1;
        assert!(apply_command(&db, &log_id(1), &cmd).is_err());
        assert!(db.get("k", "a").unwrap().is_none());
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn a_scan_in_the_read_set_conflicts_when_a_row_appears_in_its_range() {
        let (path, db) = temp_db("range");
        apply_command(&db, &log_id(1), &Command::batch(7, "c1", 10, vec![put("a", 1), put("c", 3)])).unwrap();
        // A transaction scanned the collection and saw a and c.
        let digest = range_digest([("a", 1u64), ("c", 1u64)].into_iter());
        let read = ReadCheck::Range { collection: "k".into(), after: None, limit: 100, digest };
        // Meanwhile another command inserts b (a phantom for that scan).
        apply_command(&db, &log_id(2), &Command::batch(7, "c2", 10, vec![put("b", 2)])).unwrap();
        let mut commit = Command::batch(7, "c3", 10, vec![put("sum", 4)]);
        commit.reads = vec![read];
        let (r, _) = apply_command(&db, &log_id(3), &commit).unwrap();
        assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "conflict"), "{r:?}");
        assert!(db.get("k", "sum").unwrap().is_none());
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    const HOUR: u64 = 60 * 60 * 1000;

    #[test]
    fn a_command_id_is_remembered_for_24_hours_and_then_forgotten() {
        let (path, db) = temp_db("retention");
        let t0 = 1_000 * HOUR;
        let first = Command::batch(7, "once", t0, vec![put("a", 1)]);
        let (r1, _) = apply_command(&db, &log_id(1), &first).unwrap();
        // A retry 23 hours later (same first-attempt time) returns the first result and
        // writes nothing.
        let mut retry = first.clone();
        retry.now_ms = t0 + 23 * HOUR;
        let (r2, _) = apply_command(&db, &log_id(2), &retry).unwrap();
        assert_eq!(r1, r2);
        assert_eq!(db.get("k", "a").unwrap().unwrap().version, 1);
        // Any command applied 24 hours after the first forgets its ID.
        let later = Command::batch(7, "other", t0 + 24 * HOUR, vec![put("b", 1)]);
        apply_command(&db, &log_id(3), &later).unwrap();
        assert!(stored_result(&db.read().unwrap(), "once").unwrap().is_none(), "the ID was forgotten");
        assert!(stored_result(&db.read().unwrap(), "other").unwrap().is_some());
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn a_retry_older_than_24_hours_is_refused_not_applied_again() {
        let (path, db) = temp_db("retention-refuse");
        let t0 = 1_000 * HOUR;
        let first = Command::batch(7, "once", t0, vec![put("a", 1)]);
        apply_command(&db, &log_id(1), &first).unwrap();
        // Time passes; the ID is forgotten.
        apply_command(&db, &log_id(2), &Command::batch(7, "tick", t0 + 25 * HOUR, vec![])).unwrap();
        // The client retries its first command, honestly dated.
        let mut retry = first.clone();
        retry.now_ms = t0 + 25 * HOUR;
        let (r, _) = apply_command(&db, &log_id(3), &retry).unwrap();
        assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "invalid_input"), "{r:?}");
        assert_eq!(db.get("k", "a").unwrap().unwrap().version, 1, "not applied twice");
        // A first attempt dated far in the future is refused too (it would outlive its ID).
        let mut future = Command::batch(7, "future", t0 + 25 * HOUR, vec![put("c", 1)]);
        future.issued_ms = t0 + 26 * HOUR;
        let (r, _) = apply_command(&db, &log_id(4), &future).unwrap();
        assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "invalid_input"), "{r:?}");
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn system_operations_write_tokens_and_a_verifiable_audit_chain() {
        let path = std::env::temp_dir().join(format!("driply-server-unit-{}-system.drip", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let db = Db::open(&path, Options { workspace: Some(0), ..Options::default() }).unwrap();
        let issue = |id: &str, ws: u64, role: Role| Op::TokenIssue {
            token_id: id.into(),
            workspace: ws,
            role,
            agents: vec![],
            expires_at_ms: 10_000,
            secret_hash: "ab".into(),
        };
        let mut c1 = Command::batch(0, "s1", 100, vec![issue("tokA", 7, Role::Writer), issue("tokB", 7, Role::Reader)]);
        c1.principal = "op1".into();
        let (r, _) = apply_command(&db, &log_id(1), &c1).unwrap();
        assert!(matches!(r, CommandResult::Applied { .. }), "{r:?}");
        let c2 = Command::batch(0, "s2", 200, vec![Op::TokenRevoke { token_id: "tokA".into() }]);
        apply_command(&db, &log_id(2), &c2).unwrap();
        // Refusals: a client token for the system workspace, data ops on it, system ops elsewhere.
        let bad = Command::batch(0, "s3", 300, vec![issue("tokC", 0, Role::Writer)]);
        assert!(matches!(apply_command(&db, &log_id(3), &bad).unwrap().0, CommandResult::Rejected { .. }));
        let bad = Command::batch(0, "s4", 300, vec![put("a", 1)]);
        assert!(matches!(apply_command(&db, &log_id(4), &bad).unwrap().0, CommandResult::Rejected { .. }));

        let tx = db.read().unwrap();
        let a: TokenRecord = read_json_in(&tx, TOKENS, "tokA").unwrap().unwrap();
        assert!(a.revoked);
        assert_eq!(a.created_by, "op1");
        let mut entries: Vec<AuditEntry> = Vec::new();
        for r in tx.scan(AUDIT, None, 100).unwrap() {
            let Value::Str(s) = &r.value else { panic!() };
            entries.push(serde_json::from_str(s).unwrap());
        }
        assert_eq!(entries.len(), 3, "two issues and one revoke, refusals leave no entry");
        system::verify_chain(&entries).unwrap();
        assert_eq!(entries[2].action, "token.revoke");
        drop(tx);
        drop(db);
        let _ = std::fs::remove_file(path);

        let (path, db) = temp_db("system-elsewhere");
        let bad = Command::batch(7, "s5", 300, vec![issue("tokD", 7, Role::Writer)]);
        assert!(matches!(apply_command(&db, &log_id(1), &bad).unwrap().0, CommandResult::Rejected { .. }));
        drop(db);
        let _ = std::fs::remove_file(path);
    }
}
