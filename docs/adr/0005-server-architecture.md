# ADR 0005: Server architecture

Status: **Accepted on 13 December 2026.** The owner answered the twelve decisions of the server plan; they are listed
below and this record is written to match them. Nothing is built yet. Milestones, test strategy, risks and the new
open questions are in `docs/server-plan.html`.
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
     reads against the state it applies to, in log order. All reads inside a transaction, including one that later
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
   owner-only key file. The plan lists what must be true before the first public endpoint.
10. **Linux and Windows are both production platforms.** Every test layer runs on both in CI.
11. **The offline mesh prototype is a separate crate** (`driply-mesh`, not in release builds). It talks to the server
    only through the public API with its own tokens, so nothing it does enters the Raft apply path except ordinary
    commands.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| raft-rs | Mature and deterministic by construction, but much more consensus glue code of our own. Owner chose OpenRaft. |
| Our own Raft; primary/backup with an external coordinator; file or page shipping | Correctness risk, an extra system to operate, or no fencing and possible loss of acknowledged writes on failover. |
| Pessimistic interactive transactions (hold the workspace's writer across round trips) | Blocks every other writer of the workspace for network round trips and cannot be replicated as one log entry. |
| Client-side buffering of transactions | Read sets would come from the client and read-your-writes for DriplyQL would have to be reimplemented in every SDK. Buffering on the leader keeps both on the server. |
| One workspace per Raft group | Simpler, but heartbeats and logs multiply with workspaces. Owner chose several per group. |

## Consequences

- The embedded API is unchanged. Core needs two additions: a read overlay usable by DriplyQL and memory recall, and a
  backup from an existing read snapshot.
- The first release carries the whole consensus risk: there is no single-node release before it.
- One large transaction or slow apply in a group delays every workspace in that group (head-of-line blocking); group
  size and transaction size are bounded for that reason.
- Commands are a persistent, versioned format from the first release (they live in the Raft log). Rolling upgrades
  need a cluster version gate, alongside ADR 0004 file migrations.
- The threat model must be rewritten around the network boundary before any public endpoint exists.
- Two durable writes per command (log and workspace database) until power-loss tests show one can be relaxed.

## What is unknown

- Whether OpenRaft runs under deterministic simulation without patches (S0 spike).
- Write latency and throughput of a group; abort rates of interactive transactions under contention; memory per open
  workspace and per open transaction. One durable local commit is about 3 ms p50 on the development machine (ADR
  0001); nothing replicated is measured.
- Windows-specific behaviour of a server: fsync and rename semantics, antivirus effects on reopen (about 30 ms per
  redb reopen measured on the development machine, ADR 0001 caveat 7), service management.
- Linux behaviour at all: every measurement so far is from one Windows workstation.

## Open questions

New questions created by these decisions are listed with options and recommendations in `docs/server-plan.html`,
section "Decisions made".
