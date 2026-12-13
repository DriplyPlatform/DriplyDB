# ADR 0005: Server architecture

Status: **Proposed** (13 December 2026). Nothing here is built. The plan that goes with it, with milestones, test
strategy and the questions for the owner, is `docs/server-plan.html`.
Spec: DRIP-007 (distribution), DRIP-001 (`driply-server` is optional; core never imports it), DRIP-003 (agent state
protocol, fencing), DRIP-008 and DRIP-016 (authenticated workspace identity, TLS, audit), DRIP-012 (protocols),
DRIP-013 (sync), DRIP-010 (P5: server, replication prototype)
Related: ADR 0001 (redb), ADR 0003 (encryption at rest), ADR 0004 (format migrations), `docs/threat-model.md`

## Question

How should DriplyDB become a network service, and later a replicated one, without changing the embedded engine's
guarantees or making core depend on networking or consensus?

## Decision (proposed)

1. **One workspace is one embedded database.** The server holds one `driply_core::Db` per workspace, each in its own
   `.drip` file, opened exclusively by the server process. The workspace ID already lives in the file and a mismatch is
   `unauthorized`; the server adds real authentication on top. No new storage format, no shared file between tenants.
2. **A new optional crate, `driply-server`, on top of core.** Core stays synchronous and network-free (DRIP-001). The
   server is async at its boundary (tokio) and runs each workspace's writes on a dedicated blocking writer, so core's
   one-writer-per-database rule is kept as it is.
3. **Writes are deterministic commands, from the first release.** A client never holds an open transaction across the
   network. It sends a *command*: a batch of operations with preconditions (`put_if`, `checkpoint` with an expected
   version, `task_lease`, `task_finish` with a fencing token, `append` with an event ID), executed atomically in one
   `WriteTxn`, all or nothing. Anything time-dependent carries a timestamp chosen once by the node that accepts the
   command (core already takes `now_ms` as an argument and never reads the clock). The same command can therefore be
   applied on a single node now and replayed from a replicated log later with the same result.
4. **Single-node first, replication second.** The first server release (S1 in the plan) has no replication. Durability
   is the embedded engine's: acknowledged after the local durable commit. Availability after a machine loss comes from
   backups, and RPO/RTO are whatever the backup schedule gives; nothing better is claimed.
5. **Replication, when it comes, is Raft per shard over those commands.** A shard is a set of workspaces with one Raft
   log; the state machine is the shard's workspace databases; each database records the last applied log index in the
   same transaction as the command, so apply is idempotent across restarts. Writes are acknowledged after the entry is
   persisted on a quorum and applied on the leader (DRIP-007). Snapshots are `Db::backup` copies, which are already
   snapshot-consistent, plus the applied index and catalog version. Linearizable reads are confirmed with the quorum
   (read index or leader lease, to be chosen with the library); follower reads are allowed only when the client asks
   for stale reads.
6. **Raft library: OpenRaft is the first candidate, `raft-rs` the alternative, decided by a spike.** Neither is chosen
   by this ADR. Both are run on a toy key-value store through the same simulated-network harness before any product
   code depends on one. A hand-written Raft is rejected. See the alternatives below.
7. **Two kinds of fencing, kept apart.** Task fencing tokens (DRIP-003) stay as they are: data in the workspace,
   replicated with it. Ownership of a workspace gets an **ownership epoch** stored in the workspace's own catalog; every
   command carries the epoch the router believed in, and apply refuses a mismatch. Moving a workspace is: snapshot,
   catch up, write a fence (new epoch) into the old owner's log, switch routing, then the new owner accepts writes.
   A Raft term protects against two leaders in one group; the epoch protects against two groups both believing they
   own a workspace.
8. **Routing metadata is itself replicated and consistent** (DRIP-007). In S1 it is a local file. Once there is more
   than one node it is a small Raft group of its own, using the same code.
9. **Offline mesh is out of scope for the server releases planned here.** The server keeps per-workspace change order
   (event sequences, record versions) that DRIP-013 sync will need, and nothing in this design prevents it, but no mesh
   is designed or built.

## Alternatives considered

| Option | For | Against | Verdict |
|---|---|---|---|
| **Raft via OpenRaft** | Named by DRIP-007. Async, fits a tokio server. Provides membership change, snapshot transfer and a linearizable-read check, so less of our own consensus code. Storage and network are traits we implement over Driply's own files and our transport. | Pre-1.0; its API has changed between minor releases, so we must pin a version and budget for upgrades. Driven by its own async tasks, so running it under a fully deterministic simulation needs a simulated runtime (to evaluate) rather than coming for free. Its correctness depends on how we implement its storage traits, which is where bugs would be. | First candidate, subject to the spike. |
| **Raft via `raft-rs`** (the etcd Raft design ported to Rust) | Long production use in TiKV. A plain state machine with no I/O of its own ("ready" loop): deterministic by construction and easy to put under simulation, and it fits core's synchronous style. Multi-Raft patterns are documented by its users. | We write much more: log storage, message transport, snapshot sending, timers and the driving loop. More of our own code on the safety-critical path. Pre-1.0 as well. | Alternative, decided by the same spike. |
| **Our own Raft** | Full control; could share the simulation harness from day one. | Consensus is easy to get subtly wrong and DRIP-016 says not to invent security-critical machinery; the same reasoning applies here. Large effort with no product gain. | Rejected. |
| **Primary/backup with an external coordinator** (etcd or similar holds leases; primary ships its command log) | Simple data path; the coordinator does the hard part. | Adds another system to deploy and operate, against "embedded first, small". Correctness rests on lease timing and clocks. Still needs fencing everywhere. | Rejected for the product; acceptable as a test oracle idea only. |
| **File- or page-level replication** (ship the database file or its pages) | No consensus. Fine for disaster recovery copies. | redb has no page log to ship; asynchronous by nature, so acknowledged writes can be lost on failover (RPO above zero); no fencing. | Rejected for replication. Backup shipping stays as the S1 disaster-recovery story. |
| **Interactive network transactions** (client opens a write transaction, reads, decides, commits) | Same programming model as the embedded `Db::update`. | Holds the single per-workspace writer across network round trips; cannot be replayed from a log without recording every read; makes replication far harder. | Rejected for v1. Commands with preconditions cover the DRIP-003 protocol. |
| **One process per workspace** | Strongest tenant isolation (OS process boundary). | Memory per tenant (each redb handle has its own cache, 32 MiB by default) and process management; does not help against a compromised server binary. | Not for v1; revisit if a deployment needs hostile-tenant isolation. |

## Consequences

- The embedded API is unchanged. The server needs a command layer in front of `WriteTxn`; it can live in
  `driply-server` at first and move into core only if the embedded API wants it too.
- Every acknowledged write in S1 costs one local durable commit, as today (measured about 3 ms p50 per single-record
  commit on the development machine, ADR 0001). Replication adds at least a quorum log write and a network round trip
  per batch; not measured, and not to be promised until the S2 prototype measures it.
- An open workspace costs a file handle and a redb cache. The server must bound open workspaces (close idle ones) and
  account for redb's reopen cost (about 30 ms on the Windows development machine, ADR 0001 caveat 7; Linux not
  measured).
- The threat model must be rewritten around the network boundary before S1 ships (DRIP-008). Assumption 1 ("the host
  process is fully trusted") becomes "the server process is trusted; clients are not".
- Commands become a persistent, versioned format once replication exists (they live in the Raft log). Rolling upgrades
  then need command versioning and a cluster-wide version gate, alongside ADR 0004 file migrations.

## What is unknown

- Which Raft library survives the spike, and whether either can run under deterministic simulation without patching.
- Write latency and throughput of a replicated shard; the cost of two durable writes per command (log and state
  machine) and whether the state machine may skip its own sync because the log can replay it. Default until measured:
  both durable.
- How many open workspaces one process can hold within a memory budget.
- Server behaviour on Linux at all: every measurement so far is from one Windows workstation.

## Open decisions for the owner

Listed with options and a recommendation in `docs/server-plan.html`, section "Decisions for you". The ones that change
this ADR: single-node first or replicated from the start; command batches versus interactive transactions; the wire
protocol; whether the Raft spike result needs the owner's sign-off before S2 starts.
