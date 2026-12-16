# Project records

| Where | What |
|---|---|
| `spec/` | Engineering baseline v1.2, DRIP-001 to DRIP-018 (as supplied). |
| `review/` | Briefs for independent reviews. |
| `adr/` | Architecture decision records. Each states its status, the evidence and the follow-ups. |
| `bench/` | Raw benchmark output: `.json` (every run, all backends) and `.txt` (summary table). `.progress` files are the harness's run log. |
| `threat-model.md` | What is protected, trust assumptions, and each threat with its status and the test that checks it. First draft, with open questions for the owner. |
| `plan.html` | The build plan: phases, spec-by-spec status, targets versus measured, proposed order, decisions, risks. Open it in a browser. |
| `server-plan.html` | The server plan (DRIP-007): architecture, transactions under Raft, security for internet exposure, tests on Linux and Windows, milestones S0 to S3, the twelve decisions and the answers to N1–N5. Open it in a browser. |
| `server-design.md` | The S0 server design: replicated command format, state machine and snapshots, interactive transactions, gRPC surface, tokens, audit, key file, listeners, what S1 includes; then the OpenRaft fit check (what the spike proved and did not), the verdict, and open questions for the owner. |
| `server-api-draft.proto` | Draft gRPC schema for the client and operator APIs. Not compiled, not implemented. |

## Decisions so far

| ADR | Decision | Status |
|---|---|---|
| [0001](adr/0001-storage-backend.md) | redb is the default storage backend; SQLite is the DriplyQL test oracle; LMDB is the performance comparison | Accepted 12 Dec 2026 |
| [0002](adr/0002-build-toolchain.md) | MSVC toolchain with Build Tools; SQLite and LMDB are optional features | Accepted 12 Dec 2026 |
| [0003](adr/0003-encryption-at-rest.md) | Values are encrypted at rest in v1, as a layer over every backend (XChaCha20-Poly1305, wrapped data key) | Requirement accepted 12 Dec 2026; design awaiting review |
| [0004](adr/0004-format-migrations.md) | Format changes ship as ordered one-transaction steps; newer files refused, older ones migrate only on opt-in (experimental API) | Proposed 13 Dec 2026 |
| [0008](adr/0008-search.md) | Search is an optional crate: documents are ordinary records, the index is rebuildable derived data fed by an outbox stream, every result is re-checked against the database, and the index of an encrypted database is sealed | Proposed 15 Dec 2026 |
| [0005](adr/0005-server-architecture.md) | Server: replicated from the first release on OpenRaft, several workspaces per group, interactive optimistic transactions, gRPC, tokens and TLS 1.3, internet-facing, Linux and Windows | Accepted 13 Dec 2026 |
| [0006](adr/0006-secondary-indexes.md) | Secondary indexes: one entry per record written in the record's transaction, gated by a feature flag (format stays v1), used by the planner only when the answer is certain to equal the scan's; refused on encrypted databases unless accepted | Proposed 15 Dec 2026, owner to confirm two points |
| [0007](adr/0007-c-abi.md) | C ABI for other languages: numeric handles, JSON values, per-thread error message, transactions on a worker thread, generated header; Python SDK over ctypes. 1.1 (16 Dec): indexes, explain, import; package `driply` with wheels that bundle the library | Proposed 15 Dec 2026, extended 16 Dec 2026 (0006 is taken by the secondary-indexes branch) |
| [0007](adr/0007-c-abi.md) | C ABI for other languages: numeric handles, JSON values, per-thread error message, transactions on a worker thread, generated header; Python SDK over ctypes | Proposed 15 Dec 2026 (0006 is taken by the secondary-indexes branch) |
| [0011](adr/0011-node-sdk.md) | Node.js/TypeScript SDK: napi-rs addon directly over the engine crates (not the C ABI), promises with the work on the addon's own threads, a small byte format that keeps 64-bit integers and bytes exact, same error codes as the C ABI, napi-rs npm layout, nothing published | Proposed 16 Dec 2026 |
| [0010](adr/0010-mcp-server.md) | Read-only MCP server over stdio (`driply-mcp`, rmcp 3.14.0, MCP 2026-07-28 and 2025-11-25): redb opened read-only, closed-by-default allow-list, operator-supplied keys, bounded answers | Proposed 15 Dec 2026 |
| [0009](adr/0009-vault-keys-rotation-identities.md) | Vault: database keys from the OS keystore, key files or passphrases behind one trait (built); data-key rotation with a key ID per value, agent identities, audited key access (designed) | Part 1 built 15 Dec 2026; rest proposed, awaiting review |
| [0011](adr/0011-change-feed-and-snapshots.md) | Change feed in `driply-core`: commit sequence numbers and a bounded log written in the same transaction (feature flag bit 1, format stays v1), values referenced not copied; positions carry a random token per commit so a restored or rolled-back database is detected; long-lived read snapshots with a deadline, a limit and a list of open readers | Proposed 16 Dec 2026 |

## Reproducing the benchmark files

```
cargo build --release -p driply-bench
target/release/driply-bench --records 1000000 --value-bytes 128 --reps 5 --out docs/bench/1m-128b.json
target/release/driply-bench --records 200000 --value-bytes 4096 --reps 3 --commits 100 --out docs/bench/200k-4kib.json
target/release/driply-bench --backends redb --records 1000000 --value-bytes 128 --reps 5 --cache-mib 512 --out docs/bench/1m-128b-redb-cache512.json
```

Environment of the committed runs: Windows 11 x86_64, 12 logical CPUs, release
build, durable commits, one uncontrolled workstation. The environment is also
recorded inside each JSON file.
