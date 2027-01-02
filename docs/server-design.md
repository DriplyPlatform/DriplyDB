# DriplyDB server design (milestones S0 and S1)

Status: draft for S1, written 14–15 December 2026. Decisions it rests on: ADR 0005 (twelve decisions of
13 December, answers N1–N5 of 14 December). Plan and milestones: `docs/server-plan.html`. Wire draft:
`docs/server-api-draft.proto`. Spike code: `crates/driply-server`.

How to read this: sections 1–11 are the design. Section 12 is the OpenRaft fit check, with what the spike
proved and what it did not. Section 13 is the verdict and what changes for S1. Section 14 lists the open
questions for the owner. Where something was tried in the spike it says **(spike)**; everything else is
design on paper.

---

## 1. Shape of a node

One server process per machine. It holds replicas of several Raft groups. Each group holds a bounded set of
workspaces; each workspace is still one `driply_core::Db` file.

```text
data/
  server.key                      owner-only key file (section 9)
  groups/<g>/raft.redb            the group's Raft log, vote, purge marker
  groups/<g>/state/CURRENT        which generation of the state is live
  groups/<g>/state/gen-<n>/group.drip      membership and group bookkeeping
  groups/<g>/state/gen-<n>/ws-<id>.drip    one file per workspace
  groups/<g>/snapshot/snap-*.snap          newest snapshot built or installed here
  audit/node.drip                 this node's local audit chain (section 8)
```

Group 0 is the **system group**. Same code, different state: the routing table (workspace → group,
ownership epoch), tokens and roles, the cluster version, and the replicated audit chain. It replaces the
plan's separate "routing group" and "system.drip": tokens and roles must be the same on every node, so
they have to be replicated, and one small group is cheaper than two.

The server is async at its edge (tokio, tonic). All database work runs on blocking threads: one apply
thread per group, a bounded pool for reads.

## 2. The replicated command

Every write reaches a group's log as one **command**. A command targets exactly one workspace and becomes
exactly one `WriteTxn` on every replica.

| Field | Why it is there |
|---|---|
| `version` (u8) | Format version. A replica that meets a version it does not know **stops applying**; it must not skip the entry, or it would diverge from replicas that understand it. The cluster version gate (section 10) keeps new versions out of the log until every node can read them. |
| `workspace` (u64) | Target. One command, one workspace. |
| `epoch` (u64) | Ownership epoch the router used. Apply refuses a mismatch with `moved`. |
| `command_id` (16–64 bytes, client-chosen) | Retries take effect once: the ID and the result are stored in the same transaction as the effects. |
| `now_ms` (u64) | Stamped once by the leader. Apply uses `max(now_ms, last applied time)`, so a new leader with a slow clock cannot shorten a lease. |
| `principal` (token ID) | Who asked. Not used to decide anything at apply (authorization happens before proposing); kept for audit and for agent-scope checks that must be the same on every replica. |
| `reads` | Read set of an interactive transaction (section 5). Empty for a one-shot batch. |
| `ops` | Logical operations, run in order. All or nothing. |

Operations and what they call in `driply-core` and `driply-memory`:

| Operation | Core call | Result returned |
|---|---|---|
| `put`, `put_if` | `WriteTxn::put`, `put_if` | new record version |
| `delete` | `WriteTxn::delete` | whether it existed |
| `append` | `WriteTxn::append` | sequence number, duplicate flag |
| `ack`, `reset_consumer`, `trim` | `WriteTxn::ack`, `reset_consumer`, `trim` | offset or count |
| `checkpoint` | `WriteTxn::checkpoint` | new checkpoint version |
| `task_create`, `task_lease`, `task_finish`, `task_reconcile` | same names; `task_lease` gets the command's time | task version, fencing token, lease deadline |
| `remember`, `forget` | `driply_memory::remember`, `forget` | version or flag |

Group-level commands (not tied to a client request): `create_workspace`, `drop_workspace`, `fence`,
`install`, `own` (the three steps of a move, ADR 0005 decision 8), `set_quota`, `migrate` (ADR 0004,
applied at one log index on every replica).

**Encoding.** A versioned binary format of our own, with values in Driply's existing encoding
(`Value::encode`), golden fixtures and a fuzzed decoder, like the file format. The spike serializes log
entries with serde_json; that is a shortcut and must not ship.

**What apply does with errors** (spike, `state_machine::apply_command`):

- *Deterministic refusals* — `conflict`, `invalid_input`, `unauthorized`, storage quota, a stale read
  set, a wrong epoch, a value that does not decode. Every replica reaches the same verdict from the same
  state. Nothing the command wrote is kept; the result (`Rejected` with the code) and the log position are
  stored; the client gets the code.
- *This replica cannot continue* — I/O failure, corruption, unknown command version. Apply returns an
  error, OpenRaft marks the node failed (`Fatal`), and it stops serving. The other replicas carry on.

Consequence: anything that could make replicas disagree must be in the command or in replicated state.
The storage quota of a workspace is therefore replicated configuration (`set_quota`), not a per-node
setting. Writer admission (`max_pending_writers`) cannot fire at apply, because the apply thread is the
only writer.

## 3. State machine and snapshots

**Applied position (spike).** Each command's transaction also stores the entry's log position in the
workspace's own database. Apply is serial per group and every commit is synced, so after a restart the
highest position found across the group's files is the last applied entry. A command at or below its
workspace's stored position is skipped, so replaying an entry is harmless (`replays_skipped` counter,
unit test `applying_the_same_entry_twice_changes_nothing_the_second_time`).

Membership entries are stored in `group.drip`. Blank entries (written at every leader change) store
nothing; re-applying one does nothing.

**Snapshots (spike).** A snapshot is one file: a header with OpenRaft's metadata, then a logical copy
(`Db::backup`) of `group.drip` and of every workspace file. Install unpacks it into a new generation
directory, writes the snapshot's position and membership into the new `group.drip`, and then switches
`CURRENT` by one rename. Before the rename the old state is intact; after it the new state is complete.
File names inside a received snapshot are checked against the two patterns this code writes.

What the spike shortcut, and what S1 must do instead:

| Spike | S1 |
|---|---|
| The copy is made while the group is locked, so apply waits for it. | Open a read snapshot on every workspace between two applies (cheap), release the lock, copy from those snapshots. Needs core change C1 and C2 below. |
| Every snapshot copies every workspace in full. | Skip workspaces whose applied position has not changed since the last snapshot; send per-workspace pieces. Otherwise snapshot cost grows with the whole group, not with what changed. |
| The file is "sent" by a local file copy. | Streamed over the cluster port in bounded chunks, with a content hash, resume, a size limit and a timeout. OpenRaft 0.10 hands the transport the whole snapshot object and does no chunking itself, so this is our code. |
| No directory sync after renames. | Sync the directory after each rename on Linux (plan, "OS differences" row). |
| Bookkeeping lives in collections named `_raft` and `_cmd`. | A reserved keyspace the public API cannot reach (C3). |

**Changes needed in `driply-core` / `driply-storage`** (none made in S0; `driply-storage` is being
changed by another session):

- **C1. Owned read snapshots.** `Db::read()` returns a `ReadTxn<'_>` that borrows the `Db`. A transaction
  session and a snapshot build both need a snapshot that outlives one function call and can move between
  threads. redb's own read transaction can do this; the `Backend` trait hides it behind a borrow.
- **C2. Backup from an existing snapshot**, so a group snapshot is consistent without stopping apply.
- **C3. A reserved keyspace** for the applied position, the command-ID table, the clock and the epoch.
- **C4. A read overlay** (snapshot + buffered writes) that implements `Read`, so DriplyQL and recall see
  the transaction's own writes, and that records what was read (section 5).
- **C5. Stream and task reads that report versions**, so they can enter a read set.

## 4. Several workspaces per group

- A group has a fixed upper bound on workspaces (a configuration value, replicated; start with 64 and set
  it from memory measurements: every open redb handle has its own cache).
- A workspace is created by `create_workspace` in its group, proposed by the system group's placement
  decision. (The spike creates a workspace on its first command.)
- Every entry targets one workspace, so apply only needs to be ordered per workspace. S1 applies serially
  per group; parallel apply across workspaces stays in S3. When it comes, "last applied" becomes the
  lowest position still in flight, not the highest stored.
- Head-of-line blocking is real: one slow commit delays the group. The limits in section 5 bound it.
- OpenRaft has no notion of several groups: each group is its own `Raft` instance with its own timers and
  heartbeats. Sharing one connection per peer between groups is our transport's job.

## 5. Interactive transactions (serializable only, N2)

A transaction cannot hold a workspace's single writer across network round trips, and cannot be a log
entry until it is finished. So it runs on a snapshot, and only its commit enters the log.

**Begin** (leader only).
1. Confirm leadership with a quorum (`Raft::ensure_linearizable`, read-index policy) and wait until the
   state machine has applied everything committed so far.
2. Pin an owned read snapshot of the workspace (C1).
3. Create a session: random 128-bit handle, bound to the token and the workspace, with a deadline.

**Reads** go through the overlay (C4): buffered writes first, then the snapshot. The session records:

| Read | Recorded |
|---|---|
| `get` | (collection, id, version seen; 0 = absent) |
| `scan` page | (collection, after, limit, digest of the `(id, version)` list returned) |
| DriplyQL, recall, context | the gets and scans they perform, through the same recording layer |
| stream read | (stream, after, limit, digest of `(seq, event_id)`) |
| checkpoint, task | (kind, id, version seen) |

A read answered entirely from the transaction's own buffered write records nothing. Internal counters
(next sequence number, next fencing token) are never recorded, so two transactions that append to the same
stream or lease different tasks do not conflict through the counter.

**Writes** are buffered in the session as logical operations. Nothing touches storage.

**Commit** proposes one command: read set + operations + command ID. At apply, on every replica, inside
the command's write transaction and before any operation: each point read is re-read and each range is
re-scanned against **current** state. Any difference rejects the command with `conflict`; nothing is
written. Otherwise the operations run exactly as a batch would. (Spike: point and range checks, unit and
cluster tests, including a phantom row appearing inside a scanned range.)

**Why this is serializable.** Commits are applied one at a time in log order. A commit is accepted only if
everything it read is still exactly what it read. So each accepted transaction would have read the same
values had it run entirely at its commit position, and the committed history equals running them one by one
in log order. Snapshot isolation is not offered (N2): there is no way to skip read validation.

*Strict* serializability (a transaction that begins after another's commit was acknowledged always sees
it) rests on step 1 of Begin. It is the target and is claimed only once the history checker shows it.

**Read-only transactions** never commit: all reads come from one snapshot taken after a leadership check.

**Aborts and retries.**

| Outcome | Meaning | What the client SDK does |
|---|---|---|
| `conflict` | Read set was stale. Nothing written. | Re-run the whole transaction function, new command ID, jittered backoff, at most 5 attempts by default. |
| `unavailable` | Leader changed or session expired. Sessions live in leader memory only. | Re-run from Begin on the new leader. |
| Commit sent, no answer | Outcome unknown. | Call `Commit` again with the **same** command ID on the current leader. |

The last row needs care, because the new leader has no session and the client never held the command. A
leader that receives `Commit` for a session it does not know does a leadership check and then looks the
command ID up in the workspace's command table. Found: return the stored result. Not found: the commit
never happened and never will (an entry the old leader proposed is either in the new leader's log, and
then applied by the time the check returns, or it is gone), so answer `unavailable` and the client re-runs.
This requires the command table to keep IDs longer than any client keeps retrying; after the retention
window a retry is refused, not re-applied.

**Limits.** All enforced on the leader before proposing; starting values, to be replaced by measured ones:

| Limit | Start value |
|---|---|
| Transaction lifetime / idle time | 30 s / 10 s |
| Read-set entries / encoded size | 10,000 / 1 MiB |
| Rows a single read may scan | the existing `max_scan_rows` |
| Buffered operations / encoded size | 1,000 / 4 MiB |
| Open transactions per token / per workspace / per node | 16 / 256 / 4,096 |
| Command-ID retention | 24 h |

Hitting a limit aborts the transaction with `quota_exhausted` and is counted in metrics. A pinned snapshot
keeps old pages alive in redb, which is why lifetime is short and not configurable upward without bound.

**Costs, stated once:** aborts under contention; validation work proportional to rows read, done on every
replica; read sets carried in the log; leader memory per session; no long transactions.

## 6. gRPC surface

Draft: `docs/server-api-draft.proto`. Three services on three listeners (section 10):

- `driply.v1.Driply` — client API on the public listener: `Execute`, `Begin`/`Commit`/`Rollback`, `Get`,
  `Scan`, `Query`, `Explain`, `Recall`, `Context`, `ReadStream`, `Subscribe`, `Info`, `TaskGet`,
  `CheckpointGet`.
- `driply.v1.Admin` — operator API on the private listener only (N1): workspaces, tokens, roles, moves,
  backups, rekey, membership, audit export.
- `driply.cluster.v1.Raft` — node-to-node on the cluster listener: append, vote, pre-vote, leader
  transfer, snapshot stream. Not drafted yet; its messages wrap OpenRaft's, and OpenRaft says the
  application owns their encoding.

Rules for every call: the workspace comes from the token, never from the request; every request has a
deadline, capped by the server; values are `Value::encode` bytes; errors carry one of core's seven stable
codes or `unavailable`, `not_leader`, `moved`, and never a file path or a value (T19); every message has
a size limit; reflection and compression are off.

## 7. Tokens, roles and TLS

**Tokens.** Shape: `drp_<id>_<secret>` — `id` is 12 public characters used for lookup and in logs,
`secret` is 32 random bytes in base62. Shown once at creation. The server stores a keyed hash of the
secret (key derived from the server key, section 9) and compares in constant time. A token record holds:
workspace, role, optional list of agent IDs, expiry, creator, revoked flag. Records live in the system
group, so issuing and revoking are replicated commands and take effect on every node at one log index.
Each node caches token records and re-validates against the system group's applied index.

**Roles.** `reader`, `writer`, `admin` per workspace; `operator` server-wide; an **agent-scoped** token is
a `writer` narrowed to named agent IDs: it may lease and finish tasks as those workers, write those agents'
checkpoints, and read what its scope lists. Default deny. The role needed by each call is in the plan's
API table and becomes a generated test matrix (call × role × scope × own/foreign workspace × token state).

**TLS.** rustls, TLS 1.3 only, ALPN `h2`. No plaintext listener except loopback in development. The
cluster listener uses mutual TLS under a cluster CA; a peer's certificate names its node ID and the
transport checks it reached the node it meant to (OpenRaft's production checklist asks for exactly this).

## 8. Hash-chained audit log

Two chains, because they have different volumes and different trust:

| Chain | Where | What | Why separate |
|---|---|---|---|
| Replicated | system group | token and role changes, workspace create/drop, moves, backups, rekeys, membership changes, quota changes | Written in the same command as the change, so the change and its audit entry cannot be separated. |
| Per node | `audit/node.drip` | authentication results, every denial, limit hits | A stranger can cause these at will. Sending each through Raft would let unauthenticated traffic write to the replicated log. Rate-limited and aggregated per source. |

Entry: sequence number, time, node, principal (token ID), action, target, outcome, hash of the previous
entry, hash of this entry over a canonical encoding of all of that. No payload values. Each node
periodically writes the head of its local chain into the replicated chain, and `Admin.ExportAudit` returns
entries with their hashes so an outside system can keep the head.

What this gives: an edit or deletion inside a chain is detectable by anyone holding a later hash. What it
does not give: protection against someone with the server's account rewriting a whole chain, unless a head
was exported somewhere they cannot reach.

## 9. Server key file

- One file, 32 random bytes, path given in configuration, never inline. Created by `driply-server
  keygen` with owner-only permissions (the code from T31).
- At start the server checks the file's permissions and **refuses to start** if anyone but the owner can
  read it. On a filesystem with no permissions (FAT, exFAT) this check cannot be made; see question Q1.
- From it the server derives separate keys by purpose: the key that wraps each workspace's data key
  (ADR 0003), the key for the Raft log files, the token-hash key, a key for audit hashes.
- **Every node of a cluster holds the same key file** in the first release, distributed by the operator.
  That lets a snapshot file be installed on another node as it is. The alternative (a key per node,
  snapshots re-encrypted on receipt) is possible later.
- The Raft log holds values, so it must be encrypted and owner-only like a workspace file. The spike opens
  `raft.redb` with redb directly, unencrypted; S1 puts it behind the same encrypting layer.
- Rotation: `Admin.Rekey` re-wraps data keys; as ADR 0003 says, that is not revocation.
- Losing the key file loses the data (T22). The operations guide must say so on its first page.

## 10. Listeners, versions, pilot builds

| Listener | Carries | Protection | Default bind |
|---|---|---|---|
| Public | `Driply` client API | TLS 1.3, token, all exposure limits | none; must be configured |
| Cluster | Raft RPCs, snapshot streams | mutual TLS, cluster CA | none; must be configured |
| Private | `Admin`, health, metrics | TLS + operator token (plaintext allowed on loopback only) | `127.0.0.1` |

N1 says operator calls and metrics live on a private interface only. The server enforces what it can: the
private listener refuses a wildcard address (`0.0.0.0`, `::`), refuses the public listener's address, and
the public listener does not serve `Admin`, health or metrics at all. Whether a given address is actually
private is the operator's network; the server cannot know.

**Cluster version.** A number in the system group. A new binary keeps writing old command versions until
every node reports the new binary and an operator raises the version. OpenRaft's own upgrade notes say it
does not test clusters with mixed OpenRaft versions; treat an OpenRaft upgrade as its own drill.

**Pilot builds (N5).** S1 and S2 builds print "unsupported pilot build" at start and in `Info`, write a
pilot marker into every data directory, and need an explicit configuration line acknowledging that data
may not be readable by later versions. A release build refuses a directory with the pilot marker. The way
across is a logical export and import, and it is not promised to work.

## 11. What S1 includes and what it does not

**S1 includes:** the binary command format with fixtures; core changes C1–C5; groups with several
workspaces; the redb log store behind encryption; the state machine with consistent, non-blocking
snapshots; interactive transactions with the full read set and limits; the system group (routing, epochs);
offline moves; membership change; a cluster transport (plain tonic between nodes, mutual TLS can wait for
S2 because S1 is not exposed); a Rust client; the model, serializability and simulated-replication tests
of the plan; first latency and abort-rate numbers; Linux and Windows.

**S1 does not include:** the public API surface beyond what the Rust client needs; tokens, roles, TLS on
the public side, exposure limits, the audit chains, the private listener; backups and restore drills;
services; rolling upgrades; real-process and Jepsen-style runs; the mesh prototype; Python. All of that is
S2. Online moves and parallel apply are S3.

Update: the first part of S1 (section 15) has already built several of the S2 items above because the
owner decisions asked for them from the first networked build: tokens, roles, TLS 1.3 on every listener,
mutual TLS between nodes, both audit chains and the private listener.

---

## 12. OpenRaft fit check

### What was built

`crates/driply-server` (about 1,250 lines plus tests), on **OpenRaft 0.10.2**, the current release on
crates.io on 14 December 2026, pinned exactly. I read its storage and network traits, getting-started
guide, upgrade guide (0.9 → 0.10) and its in-memory reference store from the published source rather than
from memory; the API differs substantially from 0.9.

- `RedbLogStore` — OpenRaft's log, vote and purge marker in one redb file.
- `GroupStateMachine` — several `driply_core::Db` files (redb backend) behind one group; snapshots as
  described in section 3.
- `inproc` — three nodes in one process calling each other's Raft handle directly.

### What the tests prove

All run on Windows 11, redb backend, real files, real fsync. Test names are in
`crates/driply-server/tests/`.

| Claim | Test | Result |
|---|---|---|
| A write committed through the leader is readable on all three nodes, across two workspaces in one group, for records, events, checkpoints and task leases; the lease deadline is identical on every node. | `a_write_committed_through_the_leader_is_readable_on_every_node` | pass |
| A node that is stopped, misses 20 writes and restarts catches up from the log (no snapshot used). | `a_node_that_restarts_catches_up_from_the_log` | pass |
| Stopping the leader elects a new one; all 10 acknowledged writes are on both survivors; the old leader rejoins and converges. | `losing_the_leader_elects_a_new_one_and_no_committed_write_is_lost` | pass |
| A node that lags past a purged log is caught up by installing a snapshot (it applies zero commands from the log), replication continues from there, and the installed state survives another restart. | `a_lagging_node_is_caught_up_by_installing_a_snapshot` | pass |
| A leader cut off from the others cannot acknowledge a write; the majority elects a new leader; after healing, the unacknowledged write is gone everywhere. | `an_isolated_leader_cannot_commit_and_its_unacknowledged_write_disappears` | pass |
| Stale read sets, half-failed batches, wrong epochs and undecodable values are refused identically on every node; a retry with the same command ID returns the first result. | `rejections_and_retries_are_decided_the_same_way_on_every_node` | pass |
| The log store and state machine satisfy OpenRaft's own storage conformance suite. | `the_redb_log_store_and_driply_state_machine_pass_openrafts_storage_suite` | pass |
| Replay is idempotent; time never moves backwards; an unknown command version stops apply; a phantom row in a scanned range is a conflict. | four unit tests in `state_machine.rs` | pass |

Injected bugs (the project's rule that a check must catch one before it counts). Each was applied, the
tests run, and the change reverted:

| Injected bug | Caught by |
|---|---|
| Read set not validated | range-conflict unit test |
| `truncate_after` does nothing | OpenRaft storage suite |
| Replay skip removed | replay unit test |
| Snapshot install does not switch `CURRENT` | snapshot cluster test |
| Leader's clock used as it is | clock unit test |
| A rejected batch keeps its partial writes | rejections cluster test |

The six cluster tests were run seven times on a quiet machine without a failure. On 15 December, with four other
build sessions loading the same machine, the snapshot test failed once: the lagging node had caught up without
installing a snapshot. The likely cause, inferred and not reproduced, is that leadership moved to the other
running node, which still had its whole log and so sent log entries. The test now builds a snapshot and purges
the log on both running nodes, and passed five more runs. It was a wrong assumption in the test, not a wrong
result from the cluster; but it shows that timing-based cluster tests are fragile under load, which is one more
reason S1 needs the simulated runtime.

One rough reading, **not a benchmark** (debug build, three nodes sharing one disk, 300 single-record
writes of 200 bytes): acknowledged write p50 about 17 ms, p95 about 22 ms. Each write is one synced log
append on each node and one synced workspace commit on each node. A snapshot of that data (three
workspaces) took about 0.2 s and was 275 KB against 725 KB of live state files.

### What the spike did not test

- **A real network.** No serialization of Raft messages, no TLS, no timeouts, delays, loss, duplication
  or reordering. Partitions were only "node unreachable".
- **Power loss and crashes.** Nodes were stopped in an orderly way. No kill in the middle of an append,
  an apply or a snapshot install; the existing torn-write disk was not used.
- **Linux and macOS.** Nothing in this branch has run in CI (not pushed). Everything above is one Windows
  workstation on NTFS.
- **Deterministic simulation.** See below.
- **Membership change** (adding and removing nodes), leader transfer, pre-vote, linearizable reads
  through OpenRaft's read-index. The calls exist; none was exercised.
- **Encryption.** Workspace files were plaintext; the log file is not encrypted at all.
- **Interactive transaction sessions.** Only the commit half (a command with a read set) exists.
- **Large data.** Largest group state was under 1 MB. Snapshot time and size for gigabytes are unknown.
- **Load.** No concurrent clients, no measurement of abort rates.

### Findings about OpenRaft 0.10.2

1. **It fits our storage model.** The storage traits map directly: log, vote, truncate and purge onto a
   key-value file; the state machine reports its last applied position and we keep that in the same
   transaction as the data. Snapshots are an application-defined type handed whole to our transport, which
   suits "a file per workspace". Passing its conformance suite needed no workaround.
2. **API instability is real.** It is pre-1.0. Version 0.10 changed the storage, state machine and
   network traits (apply takes a stream of entries with responders; snapshot data moved from the type
   configuration to the state machine; a new network trait; `Raft` has a second type parameter). Signatures
   changed again inside 0.10 patch releases (for example `Raft::new`'s error type in 0.10.2). Pin the exact
   version; budget time for each bump; read the upgrade guide each time.
3. **Upgrades between OpenRaft versions are on us.** The guide states there is no end-to-end test of
   0.9 and 0.10 nodes in one cluster, and that the application owns the storage format and message
   encoding. The RocksDB store crate was not released for 0.10; we own our log store in any case.
4. **Deterministic simulation: likely yes, not shown by us.** The project publishes `openraft-rt-sim`
   0.10.2, "a deterministic, simulated AsyncRuntime for testing Openraft" (one thread, virtual time,
   seeded), and its reference store has a feature to run on it. The runtime is a type parameter, so no patch
   to OpenRaft is needed. I did not run our stores on it. Our stores do real, blocking disk I/O, which a
   single-threaded simulator tolerates, but simulated disk faults need our own layer (the torn-write disk
   from the power-loss tests) under redb. This answers ADR 0005's first unknown only halfway.
5. **Async traits over blocking storage.** OpenRaft's storage methods are async; redb and core are
   blocking. The spike blocks inside them, which is fine for a test and wrong for a server. S1 needs a
   dedicated thread per group for log and apply work.
6. **Two synced writes per command per node**, as the ADR expected: the log append and the workspace
   commit. A third (saving the vote) happens only at elections. OpenRaft allows the log callback to fire
   later than the call returns, so group commit of several appends into one sync is possible, and `apply`
   receives a stream, so several entries for one workspace can share one write transaction. Neither was
   done.
7. **Log file size.** redb does not hand space back to the operating system when entries are purged.
   After a purge the log file stays at its high-water mark until compacted. Not measured after purge; needs
   a compaction step or a segmented log in S1.
8. **No multi-group support built in** (as far as the 0.10.2 crate and guide show; I did not search for
   third-party helpers). Each group is a full Raft instance. Heartbeat and timer cost per group per node
   is unmeasured and is what bounds groups per node together with memory.
9. **Windows.** No OpenRaft-specific problem appeared. Three things in our own code are Windows-shaped:
   a database file can only be reopened after every handle is closed, so shutdown must be complete before a
   restart or an install; snapshot files get unique names so nothing is ever renamed over a file that a
   transfer has open; and `rename` over `CURRENT` relies on NTFS replace semantics, which must be re-tested
   on every filesystem N3 now includes.
10. **MSRV.** OpenRaft 0.10 needs Rust 1.88 and tokio 1.39. The workspace builds with 1.100; the new
    crate declares `rust-version = "1.88"`.
11. **Dependency weight.** The spike adds 40-odd crates to the lock file (tokio, futures, tracing,
    serde, OpenRaft's own helper crates). Default features were turned off to avoid pulling in `clap`. Each
    is supply-chain surface (T18) and `cargo audit` should cover them from S1.

## 13. Verdict

**OpenRaft fits.** A real three-node group drives `driply-core` databases on redb, keeps its log in redb,
passes OpenRaft's own storage suite, and survives restart, leader loss, partition of the leader and
snapshot catch-up in orderly tests on Windows. Nothing found argues for reopening decision 2.

**Risks, in order of how much they worry me:**

1. **Crash safety is unproven.** Orderly stop is not power loss. The snapshot install (several files and
   a pointer), the purge, and the "highest stored position" rule each need a crash test at every step,
   on each OS and now on each filesystem.
2. **Snapshot cost with several workspaces per group.** A full logical copy of every workspace per
   snapshot will not scale; the per-workspace design in section 3 is required, not optional.
3. **Core changes are on the critical path.** C1 (owned snapshots) blocks both transactions and
   non-blocking snapshots. They touch `driply-storage`, which another session is changing now.
4. **OpenRaft version churn.** Every upgrade is a small project and a cluster drill.
5. **Simulation not yet demonstrated with our storage.** If it turns out not to work with a faulty disk
   underneath, the plan's main test bet weakens and more weight moves to real-process runs.
6. **Write latency.** Two synced writes per node per command; roughly 17 ms observed in a crude setup.
   Group commit can reduce it; by how much is unknown.

**What changes in the S1 estimate.** The plan gives no durations, so this is relative:

| Item | Change | Size |
|---|---|---|
| Raft glue (log store, state machine, snapshot install) | Smaller than feared: the spike code passes the conformance suite and can be the starting point. | was large, now medium |
| Core changes C1–C5 | New on the list. The plan named C2 and C4; C1, C3 and C5 were found here. | medium, and first |
| Snapshot streaming and per-workspace snapshots | New: OpenRaft does not chunk; full copies do not scale. | medium |
| Blocking-thread model per group | New. | small |
| Binary command codec with fixtures and fuzzing | As planned. | medium |
| Log compaction or segmented log | New. | small to medium |
| Simulation harness on `openraft-rt-sim` with our disk layer | Cheaper than a patch or a third-party simulator, if it works; unproven. | medium, do first |
| Crash tests of install, purge and apply on each OS | As planned, now with more filesystems (N3). | large |
| Windows "any edition and filesystem" matrix (N3) | New scope from the owner's answer. | large; see plan |

Net: the consensus integration itself looks cheaper than the plan assumed; the work moved into core
changes, snapshots at scale, and crash and platform testing. I would start S1 with C1 and a simulation
trial, because both can still change the design.

**S0 items in the plan that this branch does not close:** the threat model rewrite for the network (not
in this task), and a demonstrated simulation run.

## 14. Open questions for the owner

**Owner decision, 15 December 2026:** the defaults in this section are accepted: Q1 (a) for the key file and (c) for data; Q2 network shares unsupported for data directories; Q3 one server key per cluster; Q4 the system group; Q5 per-node chains for authentication failures and denials; Q6 acceptable for the prototype; Q7 24 hours.

- **Q1. Filesystems without permissions (follows from N3).** On FAT32 and exFAT, files cannot be made
  owner-only, so decision 7 (owner-only key file) and T31 cannot be met. Options: (a) refuse to start with
  the key file or data on such a filesystem; (b) start with a loud warning and a line in `Info`; (c) allow
  it only with an explicit configuration line. Recommendation: (a) for the key file, (c) for data.
- **Q2. Network filesystems under N3.** "Any filesystem" read literally includes SMB shares. Durability of
  a sync there depends on the file server. Recommendation: document as unsupported for data directories
  even under N3, or tell me it must be tested.
- **Q3. One server key for the whole cluster, or one per node?** Section 9 assumes one, distributed by the
  operator. Per-node keys cost a re-encryption on every snapshot install.
- **Q4. Is the system group design acceptable** (routing, tokens, roles and the replicated audit chain in
  one small Raft group, instead of a routing group plus a separate system database)?
- **Q5. Authentication failures and denials in a per-node audit chain** (not replicated), to keep
  strangers from writing to the Raft log. Acceptable, or must every audit entry be replicated?
- **Q6. Mesh device ↔ device (N4): who vouches for a device while the server is unreachable?** The
  design needs device certificates issued by the server in advance, and a revoked device can keep syncing
  with peers that have not heard of the revocation. Is that acceptable for the prototype?
- **Q7. Command-ID retention of 24 hours** bounds how long a client may retry an unknown commit. Long
  enough for PromptX and Spike?

## 15. S1, first part: what is built (branch `claude/server-s1-ef3528`)

This branch builds the parts of S1 that do not wait for core changes, plus some S2 items the owner
decisions pulled forward (tokens, roles, TLS on every listener, the audit chains, the private listener).
Everything is in `crates/driply-server`; no other crate was changed. Every build says
"unsupported pilot build".

**What exists now**

| Piece | Where | In one sentence |
|---|---|---|
| Runtime-generic Raft types | `src/types.rs` | The same log store and state machine run on tokio and on OpenRaft's simulated runtime. |
| File layer | `src/vfs.rs` | Every file operation of the log, state, snapshots and audit goes through one trait, so tests can cut the power at any of them. |
| Crash-safe file creation | `state_machine.rs`, `log_store.rs` | A new database file is made under `<name>.new`, then renamed and its folder synced; leftovers are removed at open. (The crash test found the bug this fixes: a power cut while creating a workspace left a half-made file under the real name, and the node could not restart.) |
| Snapshot files with a checksum | `state_machine.rs` | A snapshot ends with SHA-256 over everything before it; it is checked before anything is unpacked, and install switches a whole directory at once. |
| Command IDs for 24 hours | `state_machine.rs`, `command.rs` | A retry with the same ID returns the first result; IDs expire after 24 hours, and a retry whose first attempt is older than that is refused, never applied twice. |
| System operations | `command.rs`, `system.rs` | Token issue and revoke and audit anchors are replicated commands in workspace 0, each written with its audit entry in one transaction. |
| gRPC API | `proto/driply.proto`, `src/service.rs` | `Execute`, `Begin`/`Commit`/`Rollback` with read-set validation, `Get`, `Scan`, `CheckpointGet`, `Info`; `Admin` for tokens, cluster status, audit export and metrics. |
| Node-to-node transport | `proto/raft.proto`, `src/transport.rs` | Raft messages and streamed snapshots over gRPC with mutual TLS; each request is checked against the sender's certificate. |
| TLS | `src/tls.rs` | rustls on ring, TLS 1.3 only, no OpenSSL anywhere in the build. |
| Tokens and roles | `src/auth.rs` | Server-issued tokens stored as keyed hashes; reader, writer, admin, operator; agent-scoped tokens; default deny on every call. |
| Audit | `src/audit.rs`, `src/system.rs` | A replicated chain for changes and a per-node chain for login failures and denials, linked by anchors. |
| Node startup | `src/node.rs` | Three listeners, each serving one service; refuses an open key file, a missing pilot acknowledgement and a wildcard private address. |

**Tests and what they showed** (Windows 11, debug build)

| Test | Result |
|---|---|
| `tests/simulation.rs` — 3 nodes on the simulated runtime, simulated network (drops, lost replies, delays, duplicates, partitions) and simulated disks (crashes lose unsynced data), clients retrying with the same command ID; checker: every acknowledged write present at its reported position on every replica, replicas identical, nothing invented or applied twice. | 500 seeds, 0 failures. Default run, seeds 0-11 (3 clients x 15 commands, 30 fault rounds): 540 acknowledged writes, 44 crashes, 116 partitions, 14 snapshot transfers, about 50 s. Seeds 12-299, same shape: 12,960 acknowledged writes, 1,024 crashes, 2,456 partitions, 4,756 dropped messages, 1,530 lost replies, 246 snapshot transfers (23 min). Long run, seeds 1000-1199 (4 clients x 40 commands, 120 fault rounds, `#[ignore]`): 32,000 acknowledged writes, 2,852 crashes, 6,829 partitions, 11,179 dropped messages, 3,050 lost replies, 3,098 duplicates, 544 snapshot transfers (58 min). Every client write was eventually acknowledged through retries with the same command ID. Seed 7 twice gives identical runs. A checker test shows a removed acknowledged write is caught. Other seeds: `DRIPLY_SIM_SEEDS=a..b`. |
| `tests/crash.rs` — power cut before every file operation of the log store, of apply (new workspaces included), of snapshot build and of snapshot install, each with up to six different surviving disks. | Full run: log store 129 cuts / 774 disks, apply 195 / 1,170, install 127 / 762, build 18 / 108, all correct (261 s). Before the `.new` fix, apply failed with 18 violations. Default run is a lighter version (every third cut, three disks). |
| `tests/network.rs` — a real 3-node cluster over localhost with throwaway certificates. | 6 tests pass: data and transactions (including a conflict and a stale read-only transaction), follower answers `not_leader` naming the leader, idempotent retry, token/role/scope refusals (no token, bad secret, reader write, other workspace, agent scope, operator on public, client on private, revoked, expired), listener split, cluster listener refuses wrong node/CA/no certificate, both audit chains verify. |
| Unit tests | retention window, system ops and chain, token round trip, role matrix, audit rate limit, listener split. |

**What this part does not cover** (honestly):

- Everything that needs core changes (section 17): consistent reads within a transaction, a transaction
  seeing its own writes, non-blocking snapshots, the encrypted Raft log, a reserved keyspace. (The second
  part, below, adds non-blocking snapshots and the encrypted log.)
- Membership changes, routing between several groups, the system group as a separate group (workspace 0
  of the one group plays that role here), moves, backups, rolling upgrades. Membership is fixed at start.
  (The second part adds membership changes and backups.)
- The simulation runs one group of three with OpenRaft's own simulated runtime; it does not simulate
  gRPC, TLS or real sockets (those are covered only by the localhost tests), clock skew between nodes, or
  a disk that lies about sync. The crash tests model a journaling filesystem (directory changes kept in
  order). Windows has no directory sync, so the `.new`-then-rename step relies on NTFS journaling there.
- Real processes, real network failures, load, latency numbers, Linux runs on this branch.
- A client library, `Query`/`Recall`/`Subscribe` and the other calls of the draft API.
- Raft messages were JSON inside protobuf (pilot choice: OpenRaft types are serde, not protobuf). Since 2026-12-27 they and the log use a binary encoding, `src/codec.rs` (bincode 1 with a two-byte header); JSON is still read.
- Static membership means a node's address and ID come from configuration (`openraft::Node` is `()`).

**Decisions the owner may want to revisit**

1. **ring instead of aws-lc-rs for TLS.** ring has no post-quantum key exchange; aws-lc-rs has it but needs
   CMake (and NASM on Windows) to build. rustls marks ring's default provider deprecated for this reason.
   Switching is a one-line feature change once the build tooling is acceptable.
2. **Agent-scoped tokens are narrow:** checkpoints and task leases of their agents, reading their own
   checkpoints, `Info`. No records and no transactions. Wider scopes would be a list per token.
3. **A workspace is created by its first write** (any writer token for a workspace number). An operator-only
   "create workspace" call would be stricter.
4. **Clients must send `first_attempt_ms`** with every write, so the server can refuse a retry older than
   24 hours instead of applying it twice. A client whose clock runs more than 5 minutes ahead is refused.
5. **The audit chains use plain SHA-256**, not a keyed hash: anyone can verify an export, and anyone with
   write access to the files could rebuild a whole chain (section 8 already says so).

### S1, second part: what is added (branch `claude/server-s1-part2-d0d35a`)

This part uses the core pieces that have now landed (owned snapshots, backup from a snapshot, the change
feed: C1, C2, C7) and adds encryption at rest, membership changes and backups. Again only
`crates/driply-server` changed; the on-disk format of `.drip` files is untouched.

**What exists now**

| Piece | Where | In one sentence |
|---|---|---|
| Group snapshots from `db.snapshot` | `state_machine.rs` (`GroupCut`, `SnapshotJob`) | A Raft snapshot takes an owned `Db::snapshot` of the group database and of every workspace under the lock (a moment), then copies them with `Snapshot::backup_with` while apply carries on; the files are packed to `<name>.tmp`, synced, renamed. The lock is no longer held while copying (C2 met). |
| Encrypted Raft log | `log_store.rs`, `at_rest.rs` | Every entry, the vote and the purge mark in `raft.redb` are sealed with an ADR 0003 data key (XChaCha20-Poly1305, the storage key as associated data, so a value moved to another key does not open). The data key is wrapped by a key derived from the server key file. |
| Encrypted workspaces and snapshots | `at_rest.rs`, `state_machine.rs` | Workspace and group databases are ADR 0003 encrypted databases (key derived from the server key file). Snapshot and backup files are additionally sealed as a stream: 1 MiB frames, each sealed with its frame number and a last-frame flag, so cutting, extending, reordering or mixing frames is refused. Three purpose keys (databases, Raft log, snapshots) are derived from the one server key; no new primitive. |
| Local change-feed followers | `GroupStateMachine::follow` | A reader on a node (an index, a subscription) follows one workspace's change feed (`FeedRead::feed_read`) and reads values from the same snapshot; after a snapshot install replaced the workspace it is told to rebuild from a snapshot (`Follow::Rebuild`), never handed a gap. |
| Membership changes | `service.rs` `add_node`/`remove_node`, `Admin.AddNode`/`RemoveNode` | Add: the new node becomes a learner and catches up (log or snapshot), then a voter; remove: the voter leaves. OpenRaft moves through a joint configuration both times. Node addresses travel in the membership (`openraft::BasicNode`), so a node learns a new peer's address from the log; the cluster listener checks a sender against the current membership. Each change is written to the replicated audit chain. |
| Backups of a running group | `GroupStateMachine::backup_to`, `Admin.Backup` | On the leader, after confirming leadership and applying everything committed: one consistent cut of the group and every workspace, written as a sealed snapshot file to `<name>.partial`, synced, renamed to `<name>` and the folder synced. An existing name is never overwritten. Only a plain file name is accepted, inside the node's configured backup directory. |
| Restore into a new cluster | `state_machine::restore_backup`, `read_backup` | Each node of the new cluster is prepared from the same backup file with the new membership; the log starts empty, in the backed-up term, so the new cluster's terms start above everything in the backup. Command IDs in the backup are still remembered (a retry is not applied twice). |

**Tests and what they showed** (Windows 11, debug build)

| Test | Result |
|---|---|
| `tests/simulation.rs` with membership changes: five possible nodes, the group starts with 1-3; spares are started on an empty disk and added (learner, then voter), voters are removed and their disk wiped, while clients write and the network and disks fail as before. The checker also checks that the final voter set is one the acknowledged changes allow, and compares the final voters. | Default run, seeds 0-11: 540 acknowledged writes, 36 crashes, 144 partitions, 11 nodes added, 3 removed, 0 failures (about 80 s). Seeds 0-499, same shape (3 clients x 15 commands, 30 fault rounds): **500 seeds, 0 failures**; 22,500 acknowledged writes, 1,411 crashes, 5,135 partitions, 11,000 dropped messages, 4,181 lost replies, 4,086 duplicates, 801 snapshot transfers, 397 nodes added, 199 removed, 56 changes with an unknown outcome (seeds 12-499 in two processes, about 107 min each on a shared machine). One seed (128) failed on the way, from a harness bug, not a server bug: a node removed by a change whose outcome the test did not see, then restarted, keeps saying "I lead, term 2", because nobody talks to a removed node; the test took that stale claim for the leader and could not settle. A leader now counts only if it is a voter in its own membership, the highest term wins, and no node that any running node's membership still lists is treated as a spare (and wiped). `a_removed_node_that_still_claims_to_lead_is_not_taken_for_the_leader` pins seed 128 and checks it still removes and restarts node 1; with the two guards removed it fails. The long run (seeds 1000-1199, `#[ignore]`) was not rerun with membership changes. |
| `tests/crash.rs` `membership_entries_are_applied_exactly_once_and_survive_*` | A power cut before every file operation while data and membership entries are applied: 152 cuts, 456 disks (`_full`; the default run takes every third cut with three disks, 51 cuts / 153 disks); after every one, state and membership are exactly entries 1..L for the reopened node's applied position L (never below what was acknowledged), and replaying the rest reaches the final state and membership. |
| `tests/crash.rs` `an_interrupted_backup_leaves_no_file_or_a_whole_one_and_never_touches_the_state*` | A power cut before every file operation of a backup: 119 cuts, 714 disks (`_full`; default 40 cuts / 120 disks); afterwards the backup name is absent (never after the backup was acknowledged) or holds a whole, checkable backup at the right position, the node's state is unchanged, and a second attempt succeeds whatever was left behind. With the `.partial` step removed the test fails (checked once by hand). |
| `tests/cluster.rs` (in-process cluster, real files) | `no_file_of_a_node_holds_a_written_value_in_the_clear`: a marker value is found in the clear in `raft.redb`, a snapshot and a backup of a cluster without keys (control), and in none of the files of an encrypted cluster; wrong key or no key is refused. Also: a local follower follows the feed and is told to rebuild after a snapshot install; a backup taken during concurrent writes restores into a new cluster (nodes 4-6) with every acknowledged write and old command IDs remembered; nodes added and removed while the data stays. |
| `tests/network.rs` `the_operator_adds_and_removes_a_node_and_takes_a_backup` | Over TLS on the private listener: writer token refused, the calls do not exist on the public listener, node 4 added and catches up, backup written and readable, same name refused (`conflict`), path-like names refused, node 4 removed, each action in the audit chain. |
| `at_rest.rs` unit tests | Sealed streams round-trip around frame boundaries; a flipped bit, a cut, an extension, a wrong key, a wrong purpose or frames from another stream are refused; plaintext files are refused by a node with keys and the other way round. |

**What this part does not cover**

- Raft replicas do not catch up from the change feed. Each replica's databases have their own random
  database ID and per-commit tokens, and the feed carries keys, not values, so a feed position from one
  replica means nothing on another; a lagging replica still gets log entries or a whole snapshot. The feed is
  used for followers on the same node (`follow`) and is the base for `Subscribe` later. (Open decision 6.)
- Snapshot transfer is still a whole file; a snapshot of a large group is copied whole per lagging node.
- No command-line tool for restore yet: `restore_backup` is a library call, used by the tests.
- Backups go to the leader's local backup directory only; copying them off the machine is the operator's job.
- A removed node that is still running keeps the term and leader it last knew (nobody talks to it any more), so its `ClusterStatus` can claim it leads. Stop a removed node; a status call that checks membership is a follow-up.
- Membership: one change at a time; no automatic removal of a dead node; a removed node's files are not
  deleted (the operator does that); the simulation removes only when four voters are present.
- Key rotation of the server key file is not possible yet (ADR 0003 rotation of the wrapped data keys would
  apply, but there is no operator call).

**Open owner decisions from this part** (each has a recommended default, which the code follows)

6. **Followers catch up by log and snapshot, not by the change feed.** Recommended: keep it so. Making the
   feed portable across replicas would need replicated database IDs and values in the feed, a format change.
7. **A backup can only be restored with the same server key file.** Recommended: keep it so for the pilot (a
   backup is as protected as the cluster). The alternative is a separate backup key, so backups can be
   handed to someone who cannot read the live cluster.
8. **Data written by the first pilot (plaintext Raft log) is refused**, not migrated. Recommended: keep (pilot
   data may be dropped, decision N5).
9. **Snapshot and backup files are encrypted twice**: the databases inside are ADR 0003 encrypted, and the
   stream around them is sealed again. Recommended: keep; it costs one more pass and hides file names, sizes
   of each workspace and the membership in the header.
10. **The backup directory is per node configuration**, and the operator names only a file inside it.
    Recommended: keep; an operator token must not be able to write anywhere on the server.
11. **The server uses `DataKey` from `driply-storage`, which is `#[doc(hidden)]`.** Recommended: make it a
    supported (but still internal-to-Driply) API, or move the sealing helpers into `driply-storage`.

## 16. Threat model: the network service (S1 pilot)

**Status: not to be exposed to the internet.** Decision: internet-facing only after an independent
security review. Until then the public listener belongs on a private network or behind a VPN, and every
build says "unsupported pilot build". This section lists what an attacker on each side can try, what the
code does about it today, and which test shows it. Numbers N1–N5 refer to the owner decisions.

| # | Who | Threat | What the S1 code does | Shown by |
|---|---|---|---|---|
| S1 | Anyone who can reach the public port | Read or change data without a token | Every client call authenticates a bearer token before anything else; no token, a malformed one, an unknown ID or a wrong secret all get the same `unauthorized` answer (no hint which). | `network.rs` `every_call_checks_the_token_its_role_and_its_scope` |
| S2 | Same | Guess token IDs, or learn which exist from timing | IDs are 12 random base62 characters; secrets 32 random bytes. An unknown ID costs the same HMAC check as a known one. Comparison is constant time. | `auth.rs` unit tests (code reading for the timing claim; not measured) |
| S3 | Same | Flood the replicated log with failed logins | Failures go to the per-node chain, never through Raft, rate-limited to 30 entries per source per minute with a count of what was dropped; at most 10,000 sources tracked. | `audit.rs` unit test |
| S4 | Holder of a stolen database file or backup | Use the token hashes | Only HMAC-SHA256 of each secret is stored, keyed by a key derived from the server key file. Without the key file the hashes are useless for login; with it, still not reversible. | `auth.rs` unit tests |
| S5 | Holder of a valid token | Act outside its workspace or role | The workspace comes from the token, never the request. Readers cannot write; operator tokens are refused on client calls; client tokens are refused on operator calls; system operations (token issue/revoke, audit anchors) can never be sent by a client. Default deny. | `network.rs` auth test; `auth.rs` role matrix |
| S6 | Holder of an agent-scoped token | Touch other agents or ordinary data | Only checkpoints and task leases of the named agents, reading those agents' checkpoints, and `Info`. No records, no transactions. | `network.rs` auth test |
| S7 | Holder of a revoked or expired token | Keep using it | Revocation is a replicated command; once applied, the next call fails on every node. Expiry is checked against the node's clock on every call. | `network.rs` auth test |
| S8 | Anyone on the path | Read or alter traffic | TLS 1.3 only (rustls on ring, no OpenSSL), ALPN h2. The rustls build has no TLS 1.2 code compiled in. | `network.rs` (all calls run over TLS); TLS 1.2 refusal is not tested (no TLS 1.2 client can be built here) |
| S9 | Anyone who can reach the cluster port | Pretend to be a node: vote, append entries, install a snapshot | Mutual TLS under the cluster CA. A request saying "from node 2" must arrive on a connection whose client certificate names `node-2.driply-cluster`, node 2 must be in the current membership (voter or learner, as the receiving node last applied it) and not the receiving node, and the vote or append must be by that node. A dialing node checks the server certificate names the node it meant to reach. | `network.rs` `the_cluster_listener_talks_only_to_the_nodes_its_certificates_name` |
| S10 | A member node gone bad (its key stolen) | Send a huge or malformed snapshot | Snapshots are capped at 16 GiB, checked end to end with SHA-256 before anything is unpacked, unpacked only to a fresh directory, and switched in atomically. A bad node can still send a well-formed snapshot of false data: mutual TLS proves who, not honesty. | `crash.rs` (install), code reading |
| S11 | Anyone on the public network | Reach operator calls or metrics | Operator calls and metrics are served on the private listener only; on the public listener they do not exist (`unimplemented`). The private listener refuses a wildcard address and the public address. Whether the private address is really private is the operator's network. | `network.rs` `each_listener_serves_only_its_own_service`; `node.rs` unit test |
| S12 | Local user on the server machine | Read the server key file | The server refuses to start if the key file is readable by anyone but its owner (Windows: DACL; Unix: mode bits). | `network.rs` `a_node_refuses_to_start_...` |
| S13 | Local user on the server machine, or holder of a copied disk or backup | Read data or the Raft log | Every file is owner-only, and none holds a value in the clear: workspace and group databases are ADR 0003 encrypted; every Raft log entry, the vote and the purge mark are sealed with a data key; snapshot and backup files are sealed streams (frame number and last-frame flag bound in, so cut, extended or mixed files are refused). All keys derive from the server key file (purpose keys for databases, log, snapshots). Metadata stays visible (file sizes, the number of log entries, redb's key layout in `raft.redb`). Someone who can read the server key file reads everything (S12). | `cluster.rs` `no_file_of_a_node_holds_a_written_value_in_the_clear` (with a plaintext control); `at_rest.rs` unit tests |
| S14 | Client with a valid token | Exhaust memory with transactions or huge requests | Limits: 8 MiB per message, 1,000 ops per command and at most 6 MiB per command as logged (so every log entry replicates in one message; replication batches are cut to fit), 16 open transactions per token and 4,096 per node, 30 s lifetime and 10 s idle, 10,000 read-set entries, 1,000 rows per scan. Pilot values, not measured. | code reading; not load-tested |
| S15 | Anyone | Slow TLS handshakes to hold connections | A handshake that takes more than 10 s is dropped. There is no per-source connection limit yet. | code reading |
| S16 | Someone with the server's account | Rewrite an audit chain | Both chains are hash chains (SHA-256 over a canonical, length-prefixed encoding). Editing, removing or reordering an entry is detectable by anyone holding a later head. Each node writes its chain's head into the replicated chain every few seconds. Rewriting a whole chain is not detectable unless a head was exported elsewhere. | `system.rs` unit tests; `network.rs` `both_audit_chains_record_and_verify` |
| S17 | Client | Replay a write | Command IDs are kept 24 hours; a retry returns the first result. A retry whose first attempt is older than 24 hours is refused, not applied again; a first-attempt time more than 5 minutes in the future is refused. | `state_machine.rs` unit tests; `network.rs` data test |
| S18 | Holder of an operator token | Take over the group by adding a node of their own, or shrink it below a majority | Membership calls are operator-only and exist only on the private listener. A node added still needs a certificate from the cluster CA naming it (S9), so an operator token alone cannot add a machine the CA did not certify. Every change goes through joint consensus and is written to the replicated audit chain. Removing nodes until the group is too small is not prevented (an operator can do it). | `network.rs` `the_operator_adds_and_removes_a_node_and_takes_a_backup`; `simulation.rs` (membership changes under faults) |
| S19 | Holder of an operator token | Use `Backup` to write files elsewhere, overwrite files or fill the disk | The call takes a file name only (letters, digits, `-`, `_`, `.`; no leading dot, no `.partial`), inside the node's configured backup directory; an existing name is refused, never overwritten. A backup is written to `<name>.partial`, synced and renamed, so a crash leaves no half file under the real name. Disk space is not limited. | `network.rs` (bad names, `conflict`); `crash.rs` `an_interrupted_backup_...` |

**Not covered at all yet:** per-source connection and request rate limits on the public listener; denial of
service in general; certificate revocation (a stolen node certificate stays valid until the CA is
replaced); certificate rotation without restart; client certificates for clients; a fuzzed wire format
(Raft messages are bincode inside protobuf); rotation of the server key file (one stolen key file reads every file and every backup of the node); limits on backup size or count; an independent review by a person (the code review below was done by Claude, reading the code).

### Code review, 2026-12-26 (read by Claude, then fixed)

A review that read the server's code found one high, four medium and three low issues. All
are fixed and tested (`the_server_refuses_what_could_break_it_or_reach_another_tokens_data`
in `tests/network.rs`), except where noted.

| # | Severity | Issue | Fix |
|---|---|---|---|
| 1 | High | A memory with NaN or infinity in its embedding or confidence was accepted into the log. JSON has no NaN, so the entry was written as `null` and could never be read back: the node stopped, and would not start again. Any writer could do this to each leader in turn. | Refused before proposing: embeddings of at most 8,192 finite numbers, confidence 0 to 1, and every number of a command finite. |
| 2 | Medium | An agent-scoped token could replace another agent's memory (same memory ID). | At apply, a memory owned by someone else is refused (`conflict`). |
| 3 | Medium | A reader could make every node build and keep up to 32 indexes for its workspace, and push other workspaces' indexes out every second. | At most 8 recorded kinds and 8 indexes per workspace on a node, which makes room among its own; keeping indexes warm never pushes one out. 64 indexes per node. Since 2027-01-02 a writer can drop a recorded kind (DropSearch); a node lets go of an index whose kind is not recorded after a minute unused. |
| 4 | Medium | A Scan could load and encode 1,001 records of up to 1.5 MB each before the message limit refused the answer. | Scans read 32 rows at a time and stop at 6 MiB of records (`more` is set); Search pages too. A search page still loads its 100 hits first. |
| 5 | Medium | One commit could make every replica re-read up to 10 million rows (10,000 scans of 1,000 rows). | The scans of one transaction may cover 100,000 rows in all, counting the rows they read. |
| 6 | Low-medium | The per-node audit chain's cap on sources was not enforced, and each IPv6 address counted alone. | Sources past 10,000 share one window; IPv6 sources count per /64. Since 2027-01-02 the request thread only queues an entry; one writer thread appends queued entries in batches (a full queue drops and counts them, and the next entry carries the count), and the chain keeps its newest 1,000,000 entries. |
| 7 | Low | The accept loop spun when out of file descriptors. | It waits 50 ms after an accept error. Since 2027-01-02 each listener keeps at most 64 connections (handshakes included) per source, an IPv4 address or an IPv6 /64, and 4,096 in all; past that a connection is closed before its handshake. |
| 8 | Low | Command IDs were shared by all tokens of a workspace: a sessionless Commit returned any command's result, and a client could take the ID of the server's own internal command. | A stored result records its token and is given only to it; another token's reuse of the ID is refused; agent-scoped tokens have no Commit; IDs starting with `_` are the server's. |
| - | Low | Readers could Get and Scan reserved collections (`_cmd`, `_memory`, ...), seeing expired memories that Search hides. | Reads of names starting with `_` are refused. |
| - | Bug | A reader could not commit a read-only transaction. | A commit without writes needs read access only. |

**Search indexes before the first search (2027-01-02).** A node builds an index for a
kind of search the first time it is asked one, from every record: 2 to 3 s for 13,000
chunks in the pilot. `PrepareSearch` records a kind before any search, so every node
builds it at once and keeps it up (every second) as records arrive; the first search then
finds it ready. DocPipe's adapter prepares words and vectors for each collection it
ensures. `DropSearch` stops recording exactly one kind. Both need a writer token, as a
kind costs memory on every node. The record and drop commands get a new ID each time, so a
kind dropped and recorded again is not taken for a retry.

What the review found sound: token parsing and constant-time checks, workspace binding, the
access check of every call, that no client path reaches internal or system operations, agent
scoping of tasks and checkpoints, search input limits, the cluster listener's mutual TLS and
sender checks, snapshot limits and paths, TLS settings, backup names, value nesting depth, and
that secrets never reach logs.

## 17. What `driply-core` must add

The server is written against today's core API. These are the exact pieces it waits for. The
`core-change-feed` work (ADR 0011, now merged) provides C1 and C2 as `Db::snapshot` and
`Snapshot::backup`, and the change feed (C7). The last column says where each stands after S1 part 2.

| # | What | Why the server needs it | Where the server uses a stand-in today |
|---|---|---|---|
| C1 | Owned read snapshots: a read view that does not borrow the `Db`, is `Send`, and lives across `await`s with a deadline. | `Begin` should pin one snapshot so every read in a transaction sees one point in time, and a read-only transaction can commit without re-checking. | Available and used for group snapshots and backups (S1 part 2). Not yet used by `Begin`: `service.rs`: reads come from the current state and are re-validated at commit; a transaction may see an inconsistent mix, which commit then refuses. |
| C2 | Backup from an existing snapshot, while writers continue. | A group snapshot must not stop apply while it copies. | **Met (S1 part 2):** a Raft snapshot and an operator backup take `Db::snapshot` of every database under the lock, then copy with `Snapshot::backup_with` while apply continues. |
| C3 | A reserved keyspace the public API cannot reach. | The applied position, command-ID table (`_cmd`, `_cmdexp`), clock, epoch, tokens and audit chain live in ordinary collections named with a leading underscore. | The server refuses client writes to those names, but core does not. |
| C4 | A read overlay: snapshot plus a transaction's buffered writes, implementing `Read`. | A transaction should see its own writes, and DriplyQL/recall inside a transaction need one `Read`. | Not available: writes are buffered on the client side and sent at `Commit`. |
| C5 | Stream and task reads that report versions. | So they can enter a read set and be validated at commit. | Only record point reads and record scans are validated. |
| C6 | Encryption of the Raft log and of snapshot files: either an encrypting layer the server can put under its own redb file (the `driply-storage` encrypted backend opened on an arbitrary path through a public `Backend`), or core helpers to seal and open a byte stream with the workspace key. | The log and snapshots hold every value written (S13). | **Met in the server (S1 part 2) without a core change:** the server seals log values and snapshot streams with `driply_storage::DataKey` (ADR 0003), which is `#[doc(hidden)]`; making that a supported API, or moving the sealing helpers into `driply-storage`, is open decision 11. |
| C7 | The change feed, one commit sequence per applied entry. | Subscribe/ReadStream for clients, and a cheap way for a lagging follower or an outside index to catch up. | Used for local followers (`GroupStateMachine::follow`) on each workspace; not for Raft replica catch-up, because feed positions are per replica (random database ID and commit tokens) and the feed carries no values (open decision 6). |
| C8 | A backup that writes through a caller-supplied file layer (or returns the bytes), and a public way to open a database on a custom `StorageBackend` for every engine. | The crash tests and the simulation run the server on a simulated disk; today that works for redb only (`RedbBackend::from_database` + `Db::with_backend`), and backup goes to a real path. | Still open: `Snapshot::backup_with` writes to a real path, so on the simulated disk `tests/common/simfs.rs` copies the snapshot's raw key-values into a new encrypted database itself. |
