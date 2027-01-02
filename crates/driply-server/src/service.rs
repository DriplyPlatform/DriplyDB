//! The client API (public listener) and the operator API (private listener).
//!
//! Every call authenticates its bearer token against this node's replica of the system
//! state, then checks the role and scope ([`crate::auth::authorize`]) before touching
//! anything. A refusal is written to this node's audit chain and the caller is told
//! `unauthorized`, with no detail about why.
//!
//! **Interactive transactions, as far as today's core allows.** `Begin` confirms
//! leadership and waits until everything committed is applied, then opens a session in
//! the leader's memory. Reads inside the session are served from the leader's current
//! state and recorded (point reads with the version seen, scans with a digest of what
//! they returned). `Commit` proposes one command: the read set plus the writes; every
//! replica validates the read set at apply and refuses the whole command with
//! `conflict` if anything read has changed. Committed transactions are therefore
//! serializable. What is missing until core adds owned read snapshots (C1) and a read
//! overlay (C4): reads inside one transaction may come from different points in time
//! (an inconsistent view that commit then refuses), a transaction does not see its own
//! buffered writes, and a read-only transaction is validated at its end by re-checking
//! its reads after a leadership confirmation instead of reading one snapshot.

use crate::audit::NodeAudit;
use crate::auth::{self, authorize, Need, Principal, ServerKey};
use crate::command::{range_digest, MAX_CLIENT_CLOCK_AHEAD_MS};
use crate::proto::driply as pb;
use crate::proto::driply::admin_server::Admin;
use crate::proto::driply::driply_server::Driply;
use crate::system::AuditEntry;
use crate::transport::{peer_addr, AnchorSink, GrpcNetwork};
use crate::{Command, CommandResult, DriplyRaft, GroupStateMachine, Op, OpResult, ReadCheck, Role, COMMAND_VERSION};
use driply_core::{Read as _, StateRead as _};
use openraft::async_runtime::watch::WatchReceiver as _;
use openraft::raft::ReadPolicy;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tonic::metadata::MetadataValue;
use tonic::{Code, Request, Response, Status};

/// Text every build of this milestone reports (decision N5).
pub const BUILD: &str = concat!("driply-server ", env!("CARGO_PKG_VERSION"), " (unsupported pilot build)");

/// Limits enforced on the leader before anything is proposed. Starting values from the
/// design (section 5), to be replaced by measured ones.
#[derive(Debug, Clone)]
pub struct Limits {
    pub txn_lifetime: Duration,
    pub txn_idle: Duration,
    pub read_set_entries: usize,
    /// Rows the scans of one transaction may cover, summed: commit checks them all again.
    pub read_set_rows: u64,
    /// Bytes of records one Scan or Search response holds; more go to the next page.
    pub response_bytes: usize,
    pub ops_per_command: usize,
    pub open_txns_per_token: usize,
    pub open_txns_per_node: usize,
    pub scan_rows: u32,
    pub token_max_lifetime_ms: u64,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            txn_lifetime: Duration::from_secs(30),
            txn_idle: Duration::from_secs(10),
            read_set_entries: 10_000,
            read_set_rows: 100_000,
            response_bytes: 6 * 1024 * 1024,
            ops_per_command: 1_000,
            open_txns_per_token: 16,
            open_txns_per_node: 4_096,
            scan_rows: 1_000,
            token_max_lifetime_ms: 400 * 24 * 60 * 60 * 1000,
        }
    }
}

#[derive(Default)]
pub struct Metrics {
    pub requests: AtomicU64,
    pub auth_failures: AtomicU64,
    pub denials: AtomicU64,
    pub commands_proposed: AtomicU64,
    pub conflicts: AtomicU64,
    pub txns_begun: AtomicU64,
    pub txns_expired: AtomicU64,
    pub limit_hits: AtomicU64,
}

struct Session {
    token_id: String,
    workspace: u64,
    read_only: bool,
    started: Instant,
    last_used: Instant,
    reads: Vec<ReadCheck>,
}

/// Everything the services of one node share.
pub struct NodeCore {
    pub id: u64,
    pub raft: DriplyRaft,
    pub sm: GroupStateMachine,
    pub key: ServerKey,
    pub audit: NodeAudit,
    pub limits: Limits,
    pub metrics: Metrics,
    pub network: GrpcNetwork,
    /// Where `Admin.Backup` writes. `None`: backups are refused.
    pub backup_dir: Option<std::path::PathBuf>,
    /// This node's search indexes (crate::search).
    pub search: crate::search::Indexes,
    sessions: Mutex<BTreeMap<String, Session>>,
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// A status carrying one stable code, as the API promises.
pub fn status(code: &str, message: impl std::fmt::Display) -> Status {
    let grpc = match code {
        "conflict" => Code::Aborted,
        "invalid_input" => Code::InvalidArgument,
        "unauthorized" => Code::PermissionDenied,
        "quota_exhausted" => Code::ResourceExhausted,
        "corruption" => Code::DataLoss,
        "io" => Code::Internal,
        "cancelled" => Code::Cancelled,
        "unavailable" | "not_leader" => Code::Unavailable,
        "moved" => Code::FailedPrecondition,
        _ => Code::Internal,
    };
    let mut s = Status::new(grpc, format!("{code}: {message}"));
    if let Ok(v) = MetadataValue::try_from(code) {
        s.metadata_mut().insert("driply-code", v);
    }
    s
}

fn not_leader(leader: Option<u64>) -> Status {
    let mut s = status("not_leader", "this node does not lead; retry at the leader");
    if let Some(l) = leader {
        if let Ok(v) = MetadataValue::try_from(l.to_string()) {
            s.metadata_mut().insert("driply-leader", v);
        }
    }
    s
}

fn core_err(e: driply_core::Error) -> Status {
    status(e.code(), e)
}

fn random_hex(n: usize) -> String {
    let mut buf = vec![0u8; n];
    // An entropy failure leaves zeros; a handle collision is then refused, not misused.
    let _ = auth::random_bytes(&mut buf);
    crate::system::hex(&buf)
}

fn to_op(op: pb::Op) -> Result<Op, Status> {
    use pb::op::Op as P;
    Ok(match op.op.ok_or_else(|| status("invalid_input", "empty operation"))? {
        P::Put(p) => Op::Put { collection: p.collection, id: p.id, value: p.value },
        P::PutIf(p) => {
            Op::PutIf { collection: p.collection, id: p.id, expected_version: p.expected_version, value: p.value }
        }
        P::Delete(p) => Op::Delete { collection: p.collection, id: p.id },
        P::Append(p) => Op::Append { stream: p.stream, event_id: p.event_id, payload: p.payload },
        P::Checkpoint(p) => Op::Checkpoint { agent: p.agent, expected_version: p.expected_version, payload: p.payload },
        P::TaskCreate(p) => Op::TaskCreate { id: p.id, payload: p.payload },
        P::TaskLease(p) => Op::TaskLease { id: p.id, worker: p.worker, ttl_ms: p.ttl_ms, intent: p.intent },
        P::TaskFinish(p) => Op::TaskFinish {
            id: p.id,
            worker: p.worker,
            fencing_token: p.fencing_token,
            status: p.status,
            outcome: p.outcome,
        },
        P::TaskReconcile(p) => Op::TaskReconcile { id: p.id, status: p.status, outcome: p.outcome },
        P::Remember(p)
            if p.embedding.len() > crate::search::MAX_DIMENSIONS
                || !p.embedding.iter().all(|x| x.is_finite())
                || !(0.0..=1.0).contains(&p.confidence) =>
        {
            return Err(status(
                "invalid_input",
                format!(
                    "a memory's embedding is at most {} finite numbers and its confidence 0 to 1",
                    crate::search::MAX_DIMENSIONS
                ),
            ))
        }
        P::Remember(p) => Op::Remember {
            memory_id: p.memory_id,
            owner: p.owner,
            scope: p.scope,
            kind: p.kind,
            content: p.content,
            model: p.model,
            embedding: p.embedding,
            source_refs: p.source_refs,
            confidence: p.confidence,
            expires_at_ms: p.expires_at_ms,
        },
        P::Forget(p) => Op::Forget { memory_id: p.memory_id },
    })
}

fn to_pb_result(r: OpResult) -> pb::OpResult {
    use pb::op_result::Result as R;
    pb::OpResult {
        result: Some(match r {
            OpResult::Version(v) => R::Version(v),
            OpResult::Deleted(b) => R::Existed(b),
            OpResult::Appended { seq, duplicate } => R::Appended(pb::Appended { seq, duplicate }),
            OpResult::Task { version, fencing_token, lease_expires_ms } => {
                R::Task(pb::LeasedTask { version, fencing_token, lease_expires_ms })
            }
            OpResult::Audited { seq } => R::Version(seq),
        }),
    }
}

/// A refused or failed membership change, as one of the API's codes.
fn membership_err(
    e: openraft::errors::RaftError<crate::TypeConfig, openraft::errors::ClientWriteError<crate::TypeConfig>>,
) -> Status {
    if let Some(f) = e.forward_to_leader() {
        return not_leader(f.leader_id);
    }
    match e {
        openraft::errors::RaftError::APIError(openraft::errors::ClientWriteError::ChangeMembershipError(c)) => {
            status("conflict", format!("membership change refused: {c}"))
        }
        _ => status("unavailable", "the membership change could not be confirmed; check ClusterStatus"),
    }
}

fn results(r: CommandResult) -> Result<Vec<pb::OpResult>, Status> {
    match r {
        CommandResult::Applied { results } => Ok(results.into_iter().map(to_pb_result).collect()),
        CommandResult::Rejected { code, message } => Err(status(&code, message)),
        CommandResult::NoCommand => Err(status("io", "no result")),
    }
}

fn record(r: driply_core::Record) -> Result<pb::Record, Status> {
    Ok(pb::Record { id: r.id, version: r.version, value: r.value.encode().map_err(core_err)? })
}

fn bearer<T>(request: &Request<T>) -> Option<String> {
    let v = request.metadata().get("authorization")?.to_str().ok()?;
    v.strip_prefix("Bearer ").map(str::to_string)
}

/// Where a request came from, for the audit rate limit: an IPv4 address, or an IPv6
/// /64 network (one host usually holds a whole /64).
fn source<T>(request: &Request<T>) -> String {
    match peer_addr(request).map(|a| a.ip()) {
        None => "-".to_string(),
        Some(std::net::IpAddr::V6(v6)) if v6.to_ipv4_mapped().is_none() => {
            let s = v6.segments();
            format!("{:x}:{:x}:{:x}:{:x}::/64", s[0], s[1], s[2], s[3])
        }
        Some(ip) => ip.to_canonical().to_string(),
    }
}

/// Reserved names (starting with '_') hold the server's own records: no client reads them.
fn client_name(kind: &str, name: &str) -> Result<(), Status> {
    if name.starts_with('_') {
        return Err(status("invalid_input", format!("{kind} names starting with '_' are reserved")));
    }
    Ok(())
}

impl NodeCore {
    pub fn new(
        id: u64,
        raft: DriplyRaft,
        sm: GroupStateMachine,
        key: ServerKey,
        audit: NodeAudit,
        limits: Limits,
        network: GrpcNetwork,
    ) -> NodeCore {
        NodeCore {
            id,
            raft,
            sm,
            key,
            audit,
            limits,
            metrics: Metrics::default(),
            network,
            backup_dir: None,
            search: crate::search::Indexes::default(),
            sessions: Mutex::new(BTreeMap::new()),
        }
    }

    fn sessions(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Session>> {
        self.sessions.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn audit_denial(&self, src: &str, principal: &str, call: &str, why: &str) {
        // The chain is evidence, not a gate: a failure to write it is counted, not fatal to
        // the refusal (the caller is refused either way).
        let _ = self.audit.record(now_ms(), src, principal, "deny", call, why);
    }

    /// Authenticate and authorize one call. Refusals are audited.
    pub fn check<T>(&self, request: &Request<T>, call: &str, need: Need<'_>) -> Result<Principal, Status> {
        self.metrics.requests.fetch_add(1, Ordering::Relaxed);
        let src = source(request);
        let token = bearer(request);
        let principal = match auth::authenticate(&self.key, &self.sm, token.as_deref(), now_ms()) {
            Ok(p) => p,
            Err((id, why)) => {
                self.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
                let _ = self.audit.record(now_ms(), &src, &id, "auth", call, &format!("denied: {}", why.as_str()));
                return Err(Status::unauthenticated("unauthorized: invalid or missing token"));
            }
        };
        if let Err(why) = authorize(&principal, need) {
            self.metrics.denials.fetch_add(1, Ordering::Relaxed);
            self.audit_denial(&src, &principal.token_id, call, why);
            return Err(status("unauthorized", "this token may not do that"));
        }
        Ok(principal)
    }

    /// Propose a command and wait for its result.
    pub async fn propose(&self, cmd: Command) -> Result<CommandResult, Status> {
        // Every log entry must fit in one replication message (transport::fit_append
        // splits batches, not entries), so this is checked on a bound of the logged size.
        if !cmd.ops.iter().all(Op::finite) {
            return Err(status("invalid_input", "numbers must be finite"));
        }
        let size = cmd.logged_bytes_bound();
        if size > crate::transport::MAX_ENTRY_BYTES {
            self.metrics.limit_hits.fetch_add(1, Ordering::Relaxed);
            return Err(status(
                "quota_exhausted",
                format!(
                    "the command is too large to replicate (up to {size} bytes as logged, at most {}); split it into smaller commands",
                    crate::transport::MAX_ENTRY_BYTES
                ),
            ));
        }
        self.metrics.commands_proposed.fetch_add(1, Ordering::Relaxed);
        match self.raft.client_write(cmd).await {
            Ok(resp) => {
                if matches!(&resp.data, CommandResult::Rejected { code, .. } if code == "conflict") {
                    self.metrics.conflicts.fetch_add(1, Ordering::Relaxed);
                }
                Ok(resp.data)
            }
            Err(e) => match e.forward_to_leader() {
                Some(f) => Err(not_leader(f.leader_id)),
                None => Err(status("unavailable", "the write could not be confirmed; retry with the same command ID")),
            },
        }
    }

    /// Confirm leadership and wait until everything committed is applied here.
    pub async fn linearize(&self) -> Result<(), Status> {
        match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
            Ok(_) => Ok(()),
            Err(e) => match e.forward_to_leader() {
                Some(f) => Err(not_leader(f.leader_id)),
                None => Err(status("unavailable", "leadership could not be confirmed")),
            },
        }
    }

    fn client_command(
        &self,
        p: &Principal,
        command_id: String,
        first_attempt_ms: u64,
        reads: Vec<ReadCheck>,
        ops: Vec<Op>,
    ) -> Result<Command, Status> {
        if !(16..=64).contains(&command_id.len()) {
            return Err(status("invalid_input", "a command ID must be 16 to 64 bytes"));
        }
        if command_id.starts_with('_') {
            return Err(status("invalid_input", "command IDs starting with '_' are the server's own"));
        }
        let now = now_ms();
        if first_attempt_ms == 0 || first_attempt_ms > now + MAX_CLIENT_CLOCK_AHEAD_MS {
            return Err(status("invalid_input", "first_attempt_ms must be the client's clock at its first attempt"));
        }
        if ops.len() > self.limits.ops_per_command {
            self.metrics.limit_hits.fetch_add(1, Ordering::Relaxed);
            return Err(status("quota_exhausted", "too many operations in one command"));
        }
        Ok(Command {
            version: COMMAND_VERSION,
            workspace: p.workspace,
            epoch: 1,
            command_id,
            issued_ms: first_attempt_ms,
            now_ms: now,
            principal: p.token_id.clone(),
            reads,
            ops,
        })
    }

    /// Record an operator action in the replicated audit chain. A failure here does not
    /// undo the action; it is reported to the caller.
    async fn audit_note(&self, principal: &str, action: &str, target: String) -> Result<(), Status> {
        results(self.propose_system(principal, vec![Op::AuditNote { action: action.into(), target }]).await?)
            .map(|_| ())
    }

    /// Add node `id`, listening for cluster traffic at `addr`: first as a learner, waiting
    /// until it has caught up (log or snapshot), then as a voter. OpenRaft moves the
    /// membership through a joint configuration, so at no point can two majorities decide
    /// independently. Leader only.
    pub async fn add_node(&self, principal: &str, id: u64, addr: std::net::SocketAddr) -> Result<(), Status> {
        if id == 0 {
            return Err(status("invalid_input", "node IDs start at 1"));
        }
        self.network.learn(id, addr);
        let node = openraft::BasicNode { addr: addr.to_string() };
        self.raft.add_learner(id, node, true).await.map_err(membership_err)?;
        let change = openraft::impls::ChangeMembers::AddVoterIds(std::collections::BTreeSet::from([id]));
        self.raft.change_membership(change, false).await.map_err(membership_err)?;
        self.audit_note(principal, "membership.add", format!("node {id} at {addr}")).await
    }

    /// Remove voter `id` from the group (and forget its address). Joint consensus as for
    /// [`NodeCore::add_node`]. A leader that removes itself steps down once the change is
    /// committed. Leader only.
    pub async fn remove_node(&self, principal: &str, id: u64) -> Result<(), Status> {
        let change = openraft::impls::ChangeMembers::RemoveVoters(std::collections::BTreeSet::from([id]));
        self.raft.change_membership(change, false).await.map_err(membership_err)?;
        // Best effort: if this node just removed itself it may no longer lead.
        let _ = self.audit_note(principal, "membership.remove", format!("node {id}")).await;
        Ok(())
    }

    /// Write a consistent backup of the whole group to `name` in the backup directory.
    /// Leader only: leadership is confirmed and everything committed is applied first,
    /// so the backup holds every write acknowledged before this call.
    pub async fn backup(&self, principal: &str, name: &str) -> Result<pb::BackupResponse, Status> {
        let Some(dir) = self.backup_dir.clone() else {
            return Err(status("invalid_input", "this node has no backup directory configured"));
        };
        let valid = !name.is_empty()
            && name.len() <= 100
            && !name.starts_with('.')
            && !name.ends_with(".partial")
            && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
        if !valid {
            return Err(status("invalid_input", "a backup name is 1 to 100 letters, digits, '-', '_' or '.'"));
        }
        self.linearize().await?;
        let path = dir.join(name);
        let sm = self.sm.clone();
        let p = path.clone();
        let meta =
            tokio::task::spawn_blocking(move || sm.backup_to(&p)).await.map_err(|e| status("io", e))?.map_err(|e| {
                match e.kind() {
                    std::io::ErrorKind::AlreadyExists => status("conflict", "a backup with this name exists"),
                    _ => status("io", "the backup could not be written"),
                }
            })?;
        let (log_index, log_term) = meta.last_log_id.map_or((0, 0), |l| (l.index, l.leader_id.term));
        let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        self.audit_note(principal, "backup", format!("{name} at index {log_index}")).await?;
        Ok(pb::BackupResponse { name: name.into(), log_index, log_term, bytes })
    }

    /// Propose a system command (workspace 0) on behalf of `principal`.
    pub async fn propose_system(&self, principal: &str, ops: Vec<Op>) -> Result<CommandResult, Status> {
        let mut cmd = Command::batch(crate::SYSTEM_WORKSPACE, format!("sys-{}", random_hex(16)), now_ms(), ops);
        cmd.principal = principal.to_string();
        self.propose(cmd).await
    }

    /// Hand the head of this node's audit chain to the replicated chain.
    /// Record a search kind in `workspace` (an internal command, see [`crate::search`]).
    pub async fn record_search_kind(&self, workspace: u64, kind: &crate::search::Kind) -> Result<(), Status> {
        let json = serde_json::to_string(kind).map_err(|_| status("internal", "a search kind did not encode"))?;
        self.propose_search(workspace, "kind", &kind.id(), Op::SearchKind { kind: json }).await.map(|_| ())
    }

    /// Stop recording `kind` in `workspace`; whether it was recorded.
    pub async fn drop_search_kind(&self, workspace: u64, kind: &crate::search::Kind) -> Result<bool, Status> {
        let id = kind.id();
        let result = self.propose_search(workspace, "drop", &id, Op::SearchKindDrop { kind_id: id.clone() }).await?;
        Ok(matches!(result, CommandResult::Applied { results } if results == [OpResult::Deleted(true)]))
    }

    /// An internal search command. Its ID is new each time (applying it is idempotent),
    /// so a kind dropped and later recorded again is not taken for a retry.
    async fn propose_search(&self, workspace: u64, what: &str, id: &str, op: Op) -> Result<CommandResult, Status> {
        let now = now_ms();
        let cmd = Command {
            version: COMMAND_VERSION,
            workspace,
            epoch: 1,
            command_id: format!("_search-{what}-{id}-{}", random_hex(8)),
            issued_ms: now,
            now_ms: now,
            principal: "search".to_string(),
            reads: Vec::new(),
            ops: vec![op],
        };
        match self.propose(cmd).await? {
            CommandResult::Rejected { code, message } => Err(status(&code, message)),
            result => Ok(result),
        }
    }

    /// Build and catch up this node's indexes of every search kind its workspaces
    /// record. Blocking; run about once a second on every node, followers included.
    pub fn warm_search(&self) -> usize {
        self.sm.client_workspaces().iter().map(|(w, db)| self.search.warm(*w, db).unwrap_or(0)).sum()
    }

    pub async fn anchor_now(&self) -> Result<(), Status> {
        let Some((seq, hash)) = self.audit.head().map_err(|e| status("io", e))? else { return Ok(()) };
        match self
            .propose_system(
                &format!("node-{}", self.id),
                vec![Op::AuditAnchor { node: self.id, seq, hash: hash.clone() }],
            )
            .await
        {
            Ok(r) => results(r).map(|_| ()),
            Err(s) if s.metadata().get("driply-leader").is_some() => {
                let leader: u64 =
                    s.metadata().get("driply-leader").and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0);
                let mut client = self.network.client(leader).ok_or_else(|| status("unavailable", "leader unknown"))?;
                let json = crate::codec::encode(&(self.id, seq, hash)).map_err(|e| status("io", e))?;
                client.propose_anchor(crate::proto::cluster::RaftMessage { from: self.id, json }).await.map(|_| ())
            }
            Err(s) => Err(s),
        }
    }

    /// Issue a token without a caller (bootstrap of the first operator token). Only the
    /// server process itself can call this; it is not on any listener.
    pub async fn issue_token_internal(
        &self,
        created_by: &str,
        workspace: u64,
        role: Role,
        agents: Vec<String>,
        expires_at_ms: u64,
    ) -> Result<auth::NewToken, Status> {
        let t = auth::mint_token().map_err(|e| status("io", e))?;
        let op = Op::TokenIssue {
            token_id: t.token_id.clone(),
            workspace,
            role,
            agents,
            expires_at_ms,
            secret_hash: self.key.hash_secret(&t.secret),
        };
        results(self.propose_system(created_by, vec![op]).await?)?;
        Ok(t)
    }

    fn sweep_sessions(&self) {
        let now = Instant::now();
        let mut sessions = self.sessions();
        let before = sessions.len();
        sessions.retain(|_, s| {
            now.duration_since(s.started) < self.limits.txn_lifetime
                && now.duration_since(s.last_used) < self.limits.txn_idle
        });
        self.metrics.txns_expired.fetch_add((before - sessions.len()) as u64, Ordering::Relaxed);
    }

    /// Run `f` on the live session `handle` owned by `p`, recording its reads.
    fn with_session<T>(
        &self,
        handle: &[u8],
        p: &Principal,
        f: impl FnOnce(&mut Session) -> Result<T, Status>,
    ) -> Result<T, Status> {
        self.sweep_sessions();
        let key = crate::system::hex(handle);
        let mut sessions = self.sessions();
        let s = sessions
            .get_mut(&key)
            .ok_or_else(|| status("unavailable", "no such transaction on this node; re-run it"))?;
        if s.token_id != p.token_id || s.workspace != p.workspace {
            return Err(status("unauthorized", "this transaction belongs to another token"));
        }
        s.last_used = Instant::now();
        let out = f(s)?;
        let rows: u64 =
            s.reads.iter().map(|r| if let ReadCheck::Range { limit, .. } = r { u64::from(*limit) } else { 1 }).sum();
        if s.reads.len() > self.limits.read_set_entries || rows > self.limits.read_set_rows {
            sessions.remove(&key);
            self.metrics.limit_hits.fetch_add(1, Ordering::Relaxed);
            return Err(status("quota_exhausted", "the transaction read too much; it was aborted"));
        }
        Ok(out)
    }

    /// Whether every read still sees what it saw (read-only commit).
    fn reads_hold(&self, workspace: u64, reads: &[ReadCheck]) -> Result<bool, Status> {
        let held = self
            .sm
            .view(workspace, |tx| {
                for r in reads {
                    match r {
                        ReadCheck::Point { collection, id, version } => {
                            if tx.get(collection, id)?.map_or(0, |r| r.version) != *version {
                                return Ok(false);
                            }
                        }
                        ReadCheck::Range { collection, after, limit, digest } => {
                            let rows = tx.scan(collection, after.as_deref(), *limit as usize)?;
                            if range_digest(rows.iter().map(|r| (r.id.as_str(), r.version))) != *digest {
                                return Ok(false);
                            }
                        }
                    }
                }
                Ok(true)
            })
            .map_err(core_err)?;
        // A workspace that does not exist yet: only reads of "absent" can hold.
        Ok(held.unwrap_or_else(|| reads.iter().all(|r| matches!(r, ReadCheck::Point { version: 0, .. }))))
    }

    pub fn metrics_text(&self) -> String {
        let m = &self.metrics;
        let rm = self.raft.metrics().borrow_watched().clone();
        let line = |name: &str, v: u64| format!("driply_{name} {v}\n");
        let mut out = String::new();
        out += &line("requests_total", m.requests.load(Ordering::Relaxed));
        out += &line("auth_failures_total", m.auth_failures.load(Ordering::Relaxed));
        out += &line("denials_total", m.denials.load(Ordering::Relaxed));
        out += &line("commands_proposed_total", m.commands_proposed.load(Ordering::Relaxed));
        out += &line("conflicts_total", m.conflicts.load(Ordering::Relaxed));
        out += &line("txns_begun_total", m.txns_begun.load(Ordering::Relaxed));
        out += &line("txns_expired_total", m.txns_expired.load(Ordering::Relaxed));
        out += &line("limit_hits_total", m.limit_hits.load(Ordering::Relaxed));
        out += &line("txns_open", self.sessions().len() as u64);
        out += &line("search_indexes", self.search.len() as u64);
        out += &line("raft_term", rm.current_term);
        out += &line("raft_applied_index", rm.last_applied.map_or(0, |l| l.index));
        out += &line("raft_is_leader", u64::from(rm.current_leader == Some(self.id)));
        out
    }
}

impl AnchorSink for NodeCore {
    fn propose_anchor(
        &self,
        node: u64,
        seq: u64,
        hash: String,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Status>> + Send + '_>> {
        Box::pin(async move {
            results(self.propose_system(&format!("node-{node}"), vec![Op::AuditAnchor { node, seq, hash }]).await?)
                .map(|_| ())
        })
    }
}

// ---------------------------------------------------------------------------
// Client API
// ---------------------------------------------------------------------------

pub struct ClientService(pub Arc<NodeCore>);

#[tonic::async_trait]
impl Driply for ClientService {
    async fn execute(&self, request: Request<pb::ExecuteRequest>) -> Result<Response<pb::ExecuteResponse>, Status> {
        let core = &self.0;
        let ops: Vec<Op> = request.get_ref().ops.iter().cloned().map(to_op).collect::<Result<_, _>>()?;
        let p = core.check(&request, "Execute", Need::Write(&ops))?;
        let req = request.into_inner();
        let cmd = core.client_command(&p, req.command_id, req.first_attempt_ms, Vec::new(), ops)?;
        Ok(Response::new(pb::ExecuteResponse { results: results(core.propose(cmd).await?)? }))
    }

    async fn begin(&self, request: Request<pb::BeginRequest>) -> Result<Response<pb::BeginResponse>, Status> {
        let core = &self.0;
        let read_only = request.get_ref().read_only;
        let need = if read_only { Need::Read } else { Need::Write(&[]) };
        let p = core.check(&request, "Begin", need)?;
        if p.agent_scoped() {
            core.audit_denial(&source(&request), &p.token_id, "Begin", "agent-scoped tokens have no transactions");
            return Err(status("unauthorized", "this token may not do that"));
        }
        core.linearize().await?;
        core.sweep_sessions();
        let handle = random_hex(16);
        {
            let mut sessions = core.sessions();
            if sessions.len() >= core.limits.open_txns_per_node
                || sessions.values().filter(|s| s.token_id == p.token_id).count() >= core.limits.open_txns_per_token
            {
                core.metrics.limit_hits.fetch_add(1, Ordering::Relaxed);
                return Err(status("quota_exhausted", "too many open transactions"));
            }
            let now = Instant::now();
            sessions.insert(
                handle.clone(),
                Session {
                    token_id: p.token_id.clone(),
                    workspace: p.workspace,
                    read_only,
                    started: now,
                    last_used: now,
                    reads: Vec::new(),
                },
            );
        }
        core.metrics.txns_begun.fetch_add(1, Ordering::Relaxed);
        let txn =
            (0..handle.len()).step_by(2).map(|i| u8::from_str_radix(&handle[i..i + 2], 16).unwrap_or(0)).collect();
        Ok(Response::new(pb::BeginResponse { txn, expires_in_ms: core.limits.txn_lifetime.as_millis() as u64 }))
    }

    async fn commit(&self, request: Request<pb::CommitRequest>) -> Result<Response<pb::CommitResponse>, Status> {
        let core = &self.0;
        let ops: Vec<Op> = request.get_ref().ops.iter().cloned().map(to_op).collect::<Result<_, _>>()?;
        // A commit without writes (a read-only transaction) needs only read access.
        let need = if ops.is_empty() { Need::Read } else { Need::Write(&ops) };
        let p = core.check(&request, "Commit", need)?;
        if p.agent_scoped() {
            core.audit_denial(&source(&request), &p.token_id, "Commit", "agent-scoped tokens have no transactions");
            return Err(status("unauthorized", "this token may not do that"));
        }
        let req = request.into_inner();
        let key = crate::system::hex(&req.txn);
        core.sweep_sessions();
        let session = {
            let mut sessions = core.sessions();
            match sessions.get(&key) {
                Some(s) if s.token_id != p.token_id || s.workspace != p.workspace => {
                    return Err(status("unauthorized", "this transaction belongs to another token"))
                }
                Some(_) => sessions.remove(&key),
                None => None,
            }
        };
        let Some(session) = session else {
            // No session here: a retry after the leader changed, or an expired transaction.
            // Once leadership is confirmed, the command table says whether it committed.
            core.linearize().await?;
            return match core.sm.remembers_command(p.workspace, &req.command_id, &p.token_id).map_err(core_err)? {
                Some(r) => Ok(Response::new(pb::CommitResponse { results: results(r)? })),
                None => Err(status("unavailable", "the transaction is unknown here and did not commit; re-run it")),
            };
        };
        if !session.read_only && ops.is_empty() && p.role == Role::Reader {
            return Err(status("unauthorized", "this token may not do that"));
        }
        if session.read_only {
            if !ops.is_empty() {
                return Err(status("invalid_input", "a read-only transaction cannot write"));
            }
            core.linearize().await?;
            return if core.reads_hold(p.workspace, &session.reads)? {
                Ok(Response::new(pb::CommitResponse { results: Vec::new() }))
            } else {
                core.metrics.conflicts.fetch_add(1, Ordering::Relaxed);
                Err(status("conflict", "something this transaction read has changed"))
            };
        }
        let cmd = core.client_command(&p, req.command_id, req.first_attempt_ms, session.reads, ops)?;
        Ok(Response::new(pb::CommitResponse { results: results(core.propose(cmd).await?)? }))
    }

    async fn rollback(&self, request: Request<pb::RollbackRequest>) -> Result<Response<pb::RollbackResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "Rollback", Need::Read)?;
        let key = crate::system::hex(&request.get_ref().txn);
        let mut sessions = core.sessions();
        if sessions.get(&key).is_some_and(|s| s.token_id == p.token_id) {
            sessions.remove(&key);
        }
        Ok(Response::new(pb::RollbackResponse {}))
    }

    async fn get(&self, request: Request<pb::GetRequest>) -> Result<Response<pb::GetResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "Get", Need::Read)?;
        let req = request.into_inner();
        client_name("collection", &req.collection)?;
        if req.txn.is_empty() {
            core.linearize().await?;
        }
        let found = core.sm.view(p.workspace, |tx| tx.get(&req.collection, &req.id)).map_err(core_err)?.flatten();
        if !req.txn.is_empty() {
            let version = found.as_ref().map_or(0, |r| r.version);
            core.with_session(&req.txn, &p, |s| {
                s.reads.push(ReadCheck::Point { collection: req.collection.clone(), id: req.id.clone(), version });
                Ok(())
            })?;
        }
        Ok(Response::new(match found {
            Some(r) => pb::GetResponse { record: Some(record(r)?), found: true },
            None => pb::GetResponse { record: None, found: false },
        }))
    }

    async fn scan(&self, request: Request<pb::ScanRequest>) -> Result<Response<pb::ScanResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "Scan", Need::Read)?;
        let req = request.into_inner();
        client_name("collection", &req.collection)?;
        if req.txn.is_empty() {
            core.linearize().await?;
        }
        let limit = req.limit.clamp(1, core.limits.scan_rows);
        let after = (!req.after.is_empty()).then_some(req.after.clone());
        // Read in small pages, up to one row more than asked (to tell whether there is
        // more), and stop early once the records returned hold `response_bytes`.
        let budget = core.limits.response_bytes;
        let want = limit as usize;
        let (records, read) = core
            .sm
            .view(p.workspace, |tx| {
                let mut records: Vec<pb::Record> = Vec::new();
                let mut read: Vec<(String, u64)> = Vec::new();
                let mut bytes = 0usize;
                let mut cursor = after.clone();
                'pages: while read.len() <= want {
                    let page = tx.scan(&req.collection, cursor.as_deref(), (want + 1 - read.len()).min(32))?;
                    let done = page.len() < (want + 1 - read.len()).min(32);
                    for r in page {
                        cursor = Some(r.id.clone());
                        read.push((r.id.clone(), r.version));
                        if records.len() == want || (!records.is_empty() && bytes >= budget) {
                            // The row after the last returned: only to tell there is more.
                            break 'pages;
                        }
                        let value = r.value.encode()?;
                        bytes += r.id.len() + value.len();
                        records.push(pb::Record { id: r.id, version: r.version, value });
                    }
                    if done {
                        break;
                    }
                }
                Ok((records, read))
            })
            .map_err(core_err)?
            .unwrap_or_default();
        let more = read.len() > records.len();
        if !req.txn.is_empty() {
            // The commit check re-reads what was returned and the row after it.
            let digest = range_digest(read.iter().map(|(id, v)| (id.as_str(), *v)));
            core.with_session(&req.txn, &p, |s| {
                s.reads.push(ReadCheck::Range {
                    collection: req.collection.clone(),
                    after: after.clone(),
                    limit: records.len() as u32 + 1,
                    digest,
                });
                Ok(())
            })?;
        }
        Ok(Response::new(pb::ScanResponse { records, more }))
    }

    async fn checkpoint_get(
        &self,
        request: Request<pb::CheckpointGetRequest>,
    ) -> Result<Response<pb::Checkpoint>, Status> {
        let core = &self.0;
        let agent = request.get_ref().agent.clone();
        let p = core.check(&request, "CheckpointGet", Need::CheckpointRead(&agent))?;
        core.linearize().await?;
        let c = core.sm.view(p.workspace, |tx| tx.checkpoint_get(&agent)).map_err(core_err)?.flatten();
        Ok(Response::new(match c {
            Some(c) => pb::Checkpoint {
                agent,
                version: c.version,
                payload: c.payload.encode().map_err(core_err)?,
                found: true,
            },
            None => pb::Checkpoint { agent, version: 0, payload: Vec::new(), found: false },
        }))
    }

    async fn search(&self, request: Request<pb::SearchRequest>) -> Result<Response<pb::SearchResponse>, Status> {
        let core = self.0.clone();
        let p = core.check(&request, "Search", Need::Read)?;
        let r = request.into_inner();
        for c in &r.collections {
            client_name("collection", c)?;
        }
        let query = crate::search::Query::new(
            r.collections,
            r.text,
            r.vector,
            r.model,
            r.limit,
            r.principals,
            r.memories,
            r.offset,
        )
        .map_err(core_err)?;
        core.linearize().await?;
        let Some(db) = core.sm.workspace_db(p.workspace) else {
            return Ok(Response::new(pb::SearchResponse { hits: Vec::new(), more: false }));
        };
        let now = now_ms();
        let searcher = core.clone();
        let check = db.clone();
        let (found, more, built) =
            tokio::task::spawn_blocking(move || searcher.search.search(p.workspace, db, &query, now))
                .await
                .map_err(|_| status("io", "the search stopped unexpectedly"))?
                .map_err(core_err)?;
        if let Some(kind) = built {
            // A kind this node had to build: record it, so every replica keeps it warm.
            // In the background; a failure is retried by the next search that builds it.
            if !crate::search::is_recorded(&check, &kind).unwrap_or(true) {
                let workspace = p.workspace;
                tokio::spawn(async move {
                    let _ = core.record_search_kind(workspace, &kind).await;
                });
            }
        }
        // Hits up to `response_bytes` of records; the rest is the next page.
        let budget = self.0.limits.response_bytes;
        let total = found.len();
        let mut bytes = 0usize;
        let found: Vec<_> = found
            .into_iter()
            .enumerate()
            .take_while(|(i, f)| {
                bytes += f.record.id.len() + f.record.value.encode().map_or(0, |v| v.len());
                *i == 0 || bytes <= budget
            })
            .map(|(_, f)| f)
            .collect();
        let more = more || found.len() < total;
        let hits = found
            .into_iter()
            .map(|f| {
                Ok(pb::SearchHit {
                    collection: f.collection,
                    id: f.record.id.clone(),
                    score: f.score,
                    keyword_rank: f.keyword_rank.map_or(0, |r| r as u32),
                    vector_rank: f.vector_rank.map_or(0, |r| r as u32),
                    has_chunk: f.chunk.is_some(),
                    chunk_index: f.chunk.map_or(0, |c| c.index),
                    chunk_start: f.chunk.map_or(0, |c| c.start),
                    chunk_end: f.chunk.map_or(0, |c| c.end),
                    record: Some(record(f.record)?),
                })
            })
            .collect::<Result<_, Status>>()?;
        Ok(Response::new(pb::SearchResponse { hits, more }))
    }

    async fn prepare_search(
        &self,
        request: Request<pb::PrepareSearchRequest>,
    ) -> Result<Response<pb::PrepareSearchResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "PrepareSearch", Need::PrepareSearch)?;
        let r = request.into_inner();
        for c in &r.collections {
            client_name("collection", c)?;
        }
        let kind =
            crate::search::Kind::new(r.collections, r.words, r.model, r.dims as usize, r.memories).map_err(core_err)?;
        let kind_id = kind.id();
        core.linearize().await?;
        let known = match core.sm.workspace_db(p.workspace) {
            Some(db) => crate::search::is_recorded(&db, &kind).map_err(core_err)?,
            None => false,
        };
        if !known {
            core.record_search_kind(p.workspace, &kind).await?;
        }
        Ok(Response::new(pb::PrepareSearchResponse { kind_id, recorded: !known }))
    }

    async fn drop_search(
        &self,
        request: Request<pb::PrepareSearchRequest>,
    ) -> Result<Response<pb::DropSearchResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "DropSearch", Need::PrepareSearch)?;
        let r = request.into_inner();
        for c in &r.collections {
            client_name("collection", c)?;
        }
        let kind =
            crate::search::Kind::new(r.collections, r.words, r.model, r.dims as usize, r.memories).map_err(core_err)?;
        let dropped = core.drop_search_kind(p.workspace, &kind).await?;
        Ok(Response::new(pb::DropSearchResponse { kind_id: kind.id(), dropped }))
    }

    async fn task_get(&self, request: Request<pb::TaskGetRequest>) -> Result<Response<pb::TaskState>, Status> {
        let core = &self.0;
        let p = core.check(&request, "TaskGet", Need::Read)?;
        let id = request.into_inner().id;
        core.linearize().await?;
        let task = core.sm.view(p.workspace, |tx| tx.task(&id)).map_err(core_err)?.flatten();
        let Some(t) = task else {
            return Ok(Response::new(pb::TaskState { id, ..Default::default() }));
        };
        Ok(Response::new(pb::TaskState {
            id: t.id,
            found: true,
            version: t.version,
            status: t.status.as_str().to_string(),
            fencing_token: t.fencing_token,
            owner: t.owner.unwrap_or_default(),
            lease_expires_ms: t.lease_expires_ms,
            payload: t.payload.encode().map_err(core_err)?,
            intent: t.intent.encode().map_err(core_err)?,
            outcome: t.outcome.encode().map_err(core_err)?,
        }))
    }

    async fn info(&self, request: Request<pb::InfoRequest>) -> Result<Response<pb::InfoResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "Info", Need::AnyClient)?;
        Ok(Response::new(pb::InfoResponse {
            workspace: p.workspace,
            node: core.id,
            build: BUILD.to_string(),
            role: p.role.as_str().to_string(),
            agents: p.agents,
        }))
    }
}

// ---------------------------------------------------------------------------
// Operator API
// ---------------------------------------------------------------------------

pub struct AdminService(pub Arc<NodeCore>);

fn role_from_pb(r: i32) -> Result<Role, Status> {
    match pb::Role::try_from(r) {
        Ok(pb::Role::Reader) => Ok(Role::Reader),
        Ok(pb::Role::Writer) => Ok(Role::Writer),
        Ok(pb::Role::Admin) => Ok(Role::Admin),
        Ok(pb::Role::Operator) => Ok(Role::Operator),
        _ => Err(status("invalid_input", "a role is required")),
    }
}

fn role_to_pb(r: Role) -> i32 {
    match r {
        Role::Reader => pb::Role::Reader as i32,
        Role::Writer => pb::Role::Writer as i32,
        Role::Admin => pb::Role::Admin as i32,
        Role::Operator => pb::Role::Operator as i32,
    }
}

fn audit_pb(e: AuditEntry) -> pb::AuditEntry {
    pb::AuditEntry {
        seq: e.seq,
        time_ms: e.time_ms,
        node: e.node,
        principal: e.principal,
        action: e.action,
        target: e.target,
        outcome: e.outcome,
        prev_hash: e.prev_hash,
        hash: e.hash,
    }
}

fn status_of(core: &NodeCore) -> pb::ClusterStatusResponse {
    let m = core.raft.metrics().borrow_watched().clone();
    pb::ClusterStatusResponse {
        node: core.id,
        term: m.current_term,
        leader: m.current_leader.unwrap_or(0),
        last_log_index: m.last_log_index.unwrap_or(0),
        applied_index: m.last_applied.map_or(0, |l| l.index),
        voters: m.membership_config.membership().voter_ids().collect(),
        learners: m.membership_config.membership().non_write_voter_ids().collect(),
    }
}

#[tonic::async_trait]
impl Admin for AdminService {
    async fn issue_token(
        &self,
        request: Request<pb::IssueTokenRequest>,
    ) -> Result<Response<pb::IssueTokenResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "IssueToken", Need::Operator)?;
        let req = request.into_inner();
        let role = role_from_pb(req.role)?;
        let now = now_ms();
        if req.expires_at_ms <= now || req.expires_at_ms > now + core.limits.token_max_lifetime_ms {
            return Err(status("invalid_input", "expires_at_ms must be in the future and within the maximum lifetime"));
        }
        let t = core.issue_token_internal(&p.token_id, req.workspace, role, req.agent_ids, req.expires_at_ms).await?;
        Ok(Response::new(pb::IssueTokenResponse { token: t.token, token_id: t.token_id }))
    }

    async fn revoke_token(&self, request: Request<pb::TokenRef>) -> Result<Response<pb::Empty>, Status> {
        let core = &self.0;
        let p = core.check(&request, "RevokeToken", Need::Operator)?;
        let op = Op::TokenRevoke { token_id: request.into_inner().token_id };
        results(core.propose_system(&p.token_id, vec![op]).await?)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn list_tokens(&self, request: Request<pb::Empty>) -> Result<Response<pb::ListTokensResponse>, Status> {
        let core = &self.0;
        core.check(&request, "ListTokens", Need::Operator)?;
        core.linearize().await?;
        let tokens = core
            .sm
            .tokens()
            .map_err(core_err)?
            .into_iter()
            .map(|t| pb::TokenClaims {
                token_id: t.token_id,
                workspace: t.workspace,
                role: role_to_pb(t.role),
                agent_ids: t.agents,
                expires_at_ms: t.expires_at_ms,
                revoked: t.revoked,
            })
            .collect();
        Ok(Response::new(pb::ListTokensResponse { tokens }))
    }

    async fn cluster_status(&self, request: Request<pb::Empty>) -> Result<Response<pb::ClusterStatusResponse>, Status> {
        let core = &self.0;
        core.check(&request, "ClusterStatus", Need::Operator)?;
        Ok(Response::new(status_of(core)))
    }

    async fn add_node(
        &self,
        request: Request<pb::AddNodeRequest>,
    ) -> Result<Response<pb::ClusterStatusResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "AddNode", Need::Operator)?;
        let req = request.into_inner();
        let addr = req.cluster_addr.parse().map_err(|_| status("invalid_input", "cluster_addr must be host:port"))?;
        core.add_node(&p.token_id, req.node, addr).await?;
        Ok(Response::new(status_of(core)))
    }

    async fn remove_node(
        &self,
        request: Request<pb::RemoveNodeRequest>,
    ) -> Result<Response<pb::ClusterStatusResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "RemoveNode", Need::Operator)?;
        core.remove_node(&p.token_id, request.into_inner().node).await?;
        Ok(Response::new(status_of(core)))
    }

    async fn backup(&self, request: Request<pb::BackupRequest>) -> Result<Response<pb::BackupResponse>, Status> {
        let core = &self.0;
        let p = core.check(&request, "Backup", Need::Operator)?;
        Ok(Response::new(core.backup(&p.token_id, &request.into_inner().name).await?))
    }

    async fn export_audit(
        &self,
        request: Request<pb::ExportAuditRequest>,
    ) -> Result<Response<pb::ExportAuditResponse>, Status> {
        let core = &self.0;
        core.check(&request, "ExportAudit", Need::Operator)?;
        let req = request.into_inner();
        let limit = req.limit.clamp(1, 10_000) as usize;
        let entries = if req.node == 0 {
            core.linearize().await?;
            core.sm.audit_entries(req.after_seq, limit).map_err(core_err)?
        } else if req.node == core.id {
            core.audit.entries(req.after_seq, limit).map_err(|e| status("io", e))?
        } else {
            return Err(status("invalid_input", "a node's own chain is exported by that node"));
        };
        Ok(Response::new(pb::ExportAuditResponse { entries: entries.into_iter().map(audit_pb).collect() }))
    }

    async fn metrics(&self, request: Request<pb::Empty>) -> Result<Response<pb::MetricsResponse>, Status> {
        let core = &self.0;
        core.check(&request, "Metrics", Need::Operator)?;
        Ok(Response::new(pb::MetricsResponse { text: core.metrics_text() }))
    }
}
