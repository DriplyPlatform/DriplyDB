# ADR 0005: Server architecture

Status: **Accepted on 13 December 2026.** The owner answered the twelve decisions of the server plan; they are listed
below and this record is written to match them. **Updated 15 December 2026** with the owner's answers to the five
follow-up questions (N1–N5, given 14 December) and the report of the S0 OpenRaft spike. The only server code is that
spike (`crates/driply-server`). Milestones, test strategy and risks are in `docs/server-plan.html`; the S0 design is in
`docs/server-design.md`.
Spec: DRIP-007 (distribution), DRIP-001 (`driply-server` is optional; core never imports it), DRIP-003 (transactions,
agent state protocol, fencing), DRIP-008 and DRIP-016 (authenticated workspace identity, TLS, audit), DRIP-012
(protocols), DRIP-013 (sync), DRIP-010 (P5)
Related: ADR 0001 (redb), ADR 0003 (encryption at rest), ADR 0004 (format migrations), `docs/threat-model.md`

## Question

How should DriplyDB become a replicated, authenticated network service without changing the embedded engine's
guarantees or making core depend on networking or consensus?

## Owner decisions (13 December 2026)

| # | Question | Decided |
|---|---|---|
| 1 | Single-node first release, or replicated? | **Replicated from the first release.** |
| 2 | Raft library | **OpenRaft**, chosen now. A short S0 spike confirms it fits our storage traits and whether it runs under deterministic simulation; it does not reopen the choice. |
| 3 | Network transaction model | **Interactive transactions over the network**, as well as one-shot command batches. |
| 4 | Wire protocol | **gRPC via tonic.** |
| 5 | Client authentication | **Server-issued API tokens, TLS 1.3.** |
| 6 | Authorization granularity | **Workspace roles plus an agent-scoped token.** |
| 7 | Server encryption key | **A key file with owner-only permissions.** |
| 8 | Supported server OS | **Linux and Windows, both in production.** |
| 9 | Exposure | **Internet-facing from the first release.** |
| 10 | Audit log | **Hash-chained.** |
| 11 | Offline mesh | **Prototyped alongside the replication milestone**, kept apart from replication safety work. |
| 12 | Workspaces per Raft group | **Several per group (bounded), from the start.** |

## Follow-up answers (14 December 2026)

| # | Question | Answered | Against the plan's recommendation? |
|---|---|---|---|
| N1 | Is the security review a release blocker; are operator calls and metrics reachable from the internet? | **An independent security review of authentication, TLS and limits is a release blocker for any public endpoint. Operator calls and metrics live on a private interface only.** | No |
| N2 | Isolation for interactive transactions | **Serializable only.** | No |
| N3 | What "Windows in production" covers | **Any Windows edition and any filesystem.** Mixed Linux and Windows groups were not chosen: clusters are same-OS. | Yes (recommended: Windows Server on NTFS) |
| N4 | What the mesh prototype syncs | **Device ↔ server and device ↔ device; immutable events and memory records only.** Tasks, leases, checkpoints and permissions stay server-authoritative. | Yes (recommended: device ↔ server only) |
| N5 | Pilots before the release gate | **Yes: S1 or S2 builds on a private network, labelled unsupported, data not guaranteed across versions.** | No |

Cost of the two answers that differ, stated once:

- **N3.** Hosted CI offers one cell of the matrix (Windows Server on NTFS). Every other edition and filesystem needs
  machines or virtual disks we provide, and every disk-touching test runs once per cell. FAT32 and exFAT have no file
  permissions, so the owner-only rule (decision 7, threat T31) cannot be enforced there; FAT32 cannot hold a file over
  4 GiB. Some cells will end as "supported with a stated limit" or "refused at start". Durability has to be shown and
  published per filesystem.
- **N4.** Device ↔ device needs peers to authenticate each other without the server, per-peer cursors in place of one
  server order, tombstones kept until every peer has converged, and it cannot stop a revoked device from syncing with
  peers that have not heard of the revocation. Roughly twice the prototype, beside S2.

## Decision

1. **One workspace is one embedded database.** Each workspace is a `driply_core::Db` in its own `.drip` file, opened
   exclusively by the server. The workspace is taken from the authenticated token, never from the request alone.
2. **A new optional crate, `driply-server`, on top of core.** Core stays synchronous and network-free (DRIP-001). The
   server is async at its boundary (tokio, tonic) and does database work on blocking threads.
3. **A Raft group holds several workspaces.** Each group has one OpenRaft log (its own redb file) and a bounded set of
   workspace databases. Every log entry targets exactly one workspace. Each workspace database stores the last log
   index applied to it in the same transaction as the entry, so apply is idempotent across restarts and a workspace
   can be replayed on its own. A small separate Raft group (same code) holds routing: workspace to group, with an
   ownership epoch.
4. **Every write reaches the log as a deterministic command.** A command is a list of logical operations (`put`,
   `put_if`, `delete`, `checkpoint`, `append`, `ack`, `task_*`, `remember`, `forget`) plus, for a transaction, the
   read set to validate. Apply runs it in one `WriteTxn` on every replica. Time is stamped once by the leader (core
   already takes `now_ms` as an argument) and never moves backwards. A client-chosen command ID stored in the same
   transaction makes retries take effect once.
5. **Interactive transactions are optimistic, validated at commit, and become one command.**
   - `Begin` on the leader confirms leadership (read index), pins a read snapshot of the workspace at applied index
     R, and opens a session on the leader.
   - Reads (get, scan, DriplyQL, recall) run on that snapshot through an overlay of the transaction's own buffered
     writes, so the transaction reads its own writes. The session records the read set: point keys with the record
     version seen (or "absent"), and scanned key ranges with a digest of the `(key, version)` list returned.
   - Writes are buffered on the leader as logical operations; nothing is written to storage.
   - `Commit` proposes one command: read set + operations + command ID. On apply, every replica re-reads each point
     key and re-scans each range against current state; any difference aborts with `conflict` and changes nothing.
     Otherwise the operations run exactly as a command batch would.
   - Values assigned at apply (event sequence numbers, fencing tokens, record versions) are returned by `Commit`; they
     are not visible inside the transaction. Internal counters are not part of the read set, so concurrent leases or
     appends do not conflict through them.
   - **Isolation: serializable for committed transactions within one workspace**, because every commit validates its
     reads against the state it applies to, in log order. It is the only isolation level offered (N2): no transaction
     can skip read validation. All reads inside a transaction, including one that later
     aborts, come from one snapshot. Strict serializability is the target, resting on the read-index check at `Begin`;
     the history checker must show it before it is claimed.
   - **Costs:** aborts under contention (the client retries the whole transaction); validation work proportional to
     the rows read, repeated on every replica; read sets carried in the log; leader memory per open session; pinned
     snapshots keep old pages alive. All are bounded by limits (lifetime, read-set size, buffered writes, open
     transactions per token and workspace). A leader change aborts open transactions with `unavailable`; a commit whose
     outcome is unknown is retried with the same command ID.
   - Cross-workspace transactions are not supported (DRIP-007), even inside one group.
6. **Replication follows DRIP-007.** Acknowledge after quorum persistence and leader apply. Snapshots carry the applied
   index and catalog version: between two applies the group opens a read snapshot on each of its workspaces, then
   copies them with the existing snapshot-consistent backup code (core needs a `backup` that takes an existing read
   snapshot). Linearizable reads use OpenRaft's leadership check; follower reads only when the client asks for stale
   reads.
7. **Two kinds of fencing.** Task fencing tokens (DRIP-003) are data and replicate unchanged. Each workspace carries an
   ownership epoch in its catalog; every command names the epoch the router used and apply refuses a mismatch with a
   redirect.
8. **Moving a workspace between groups.** First release: an offline move (fence the source, copy, install on the
   target through its log, switch routing; writes to that workspace pause meanwhile). Later (S3): an online move that
   catches up by replaying the source's commands before the fence. Details in the plan.
9. **Security baseline for internet exposure.** TLS 1.3 only; mutual TLS on the cluster port, which is never public;
   server-issued tokens stored as keyed hashes; workspace roles plus agent-scoped tokens; rate, size, concurrency and
   lifetime limits on every request, connection and transaction; hash-chained audit stream; server key from an
   owner-only key file. Operator calls, health and metrics are served on a third, private listener only and never on
   the public one (N1). An independent security review of authentication, TLS and limits, with its findings fixed or
   accepted by the owner in writing, is a release blocker for any public endpoint (N1). The plan lists what else must
   be true before the first public endpoint.
10. **Linux and Windows are both production platforms.** Every test layer runs on both in CI. Windows means any
    edition and any filesystem (N3), tested as a matrix whose cells end as supported, supported with a stated limit, or
    refused at start. A cluster is all-Linux or all-Windows.
11. **The offline mesh prototype is a separate crate** (`driply-mesh`, not in release builds). It talks to the server
    only through the public API with its own tokens, so nothing it does enters the Raft apply path except ordinary
    commands. It syncs device ↔ server and device ↔ device, immutable events and memory records only (N4).
12. **Pilot builds.** S1 and S2 builds may be used by pilots on a private network. They are labelled unsupported, mark
    their data directories, and carry no promise that a later version reads their data (N5). No pilot endpoint is
    public.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| raft-rs | Mature and deterministic by construction, but much more consensus glue code of our own. Owner chose OpenRaft. |
| Our own Raft; primary/backup with an external coordinator; file or page shipping | Correctness risk, an extra system to operate, or no fencing and possible loss of acknowledged writes on failover. |
| Pessimistic interactive transactions (hold the workspace's writer across round trips) | Blocks every other writer of the workspace for network round trips and cannot be replicated as one log entry. |
| Client-side buffering of transactions | Read sets would come from the client and read-your-writes for DriplyQL would have to be reimplemented in every SDK. Buffering on the leader keeps both on the server. |
| One workspace per Raft group | Simpler, but heartbeats and logs multiply with workspaces. Owner chose several per group. |

## Consequences

- The embedded API is unchanged. Core needs additions (found or confirmed by the S0 spike): read snapshots that are
  owned values and can outlive a call, a backup from an existing read snapshot, a reserved keyspace for replication
  bookkeeping, a read overlay usable by DriplyQL and memory recall that records what was read, and stream and task
  reads that report versions.
- The first release carries the whole consensus risk: there is no single-node release before it.
- One large transaction or slow apply in a group delays every workspace in that group (head-of-line blocking); group
  size and transaction size are bounded for that reason.
- Commands are a persistent, versioned format from the first release (they live in the Raft log). Rolling upgrades
  need a cluster version gate, alongside ADR 0004 file migrations.
- The threat model must be rewritten around the network boundary before any public endpoint exists.
- Two durable writes per command (log and workspace database) until power-loss tests show one can be relaxed.

## What is unknown

- Whether our storage runs under deterministic simulation. OpenRaft publishes its own simulated runtime
  (`openraft-rt-sim`), so no patch to OpenRaft is expected; the S0 spike did not run it.
- Write latency and throughput of a group; abort rates of interactive transactions under contention; memory per open
  workspace and per open transaction. One durable local commit is about 3 ms p50 on the development machine (ADR
  0001); nothing replicated is measured.
- Windows-specific behaviour of a server: fsync and rename semantics, antivirus effects on reopen (about 30 ms per
  redb reopen measured on the development machine, ADR 0001 caveat 7), service management.
- Linux behaviour at all: every measurement so far is from one Windows workstation.

## S0 spike report (15 December 2026)

Full text, tests and verdict: `docs/server-design.md`, sections 12 and 13.

- **Fit confirmed.** OpenRaft 0.10.2 (the current release, pinned exactly). `crates/driply-server` runs a real group of
  three in-process nodes. The Raft log, vote and purge marker live in one redb file; the state machine is a set of
  `driply_core::Db` files on redb, with each command applied in one `WriteTxn` that also stores the entry's log
  position. The pair passes OpenRaft's own storage conformance suite.
- **Shown by tests, on Windows only, with orderly stops:** a committed write is readable on every node; a restarted
  node catches up from the log; losing the leader elects a new one and loses no acknowledged write; a node that lags
  past a purged log is caught up by installing a snapshot; an isolated leader cannot acknowledge a write; rejections
  and retries are decided identically on every node. Six deliberately injected bugs were each caught.
- **Not shown:** crashes and power loss; a real network; Linux; membership change; deterministic simulation;
  encryption of the log; load.
- **Simulation approach named:** OpenRaft's `openraft-rt-sim` runtime with our torn-write disk under redb. Unproven.
- **Mismatches with our storage model:** core's read snapshots borrow the database handle and cannot be held by a
  session or a snapshot build; OpenRaft does not chunk snapshots, so streaming is ours; a full logical copy of every
  workspace per snapshot does not scale; redb does not shrink the log file after a purge; OpenRaft's storage
  interface is async and ours is blocking.
- **OpenRaft itself:** pre-1.0; version 0.10 changed the storage, state machine and network interfaces and patch
  releases still change signatures; its upgrade guide says mixed-version clusters are not tested end to end.

## Open questions

N1–N5 are answered above. The questions the S0 design raised in turn are listed with recommendations in
`docs/server-design.md`, section 14: filesystems without permissions and network shares under N3; one server key per
cluster or per node; the system group; where authentication failures are audited; device credentials for the mesh;
how long command IDs are kept.
