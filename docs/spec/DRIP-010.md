# DRIP-010 — Implementation roadmap

Proposed team: 4–6 engineers; storage/transactions, query/SDK, search/memory, reliability/performance, with shared product ownership. Estimates are planning assumptions.

| Stage | Timing | Exit gate |
|---|---|---|
| P0 | Weeks 1–2 | Benchmark harness, backend ADR, threat model |
| P1 | Weeks 3–6 | Durable embedded KV, catalog, snapshot, recovery |
| P2 | Weeks 7–10 | State CAS, event log, memory API, Rust SDK |
| P3 | Weeks 11–16 | Optional search, Grephi adapter, DriplyQL subset |
| P4 | Weeks 17–24 | Context, subscriptions, Python SDK, public benchmark beta |
| P5 | Months 7–12 | Server, replication prototype, versioning and branching research |

First two-week backlog: create Cargo workspace and CI; pin backend versions; implement equivalent adapters; generate datasets; run durability and size baselines; document results; choose backend; define stable error types and transaction contract. Assign owners at kickoff.

MVP excludes custom page engine, full SQL, distributed transactions, built-in inference, global mesh and arbitrary WASM. Branching and historical retention require explicit versioning design; do not confuse MVCC snapshots with durable history.

Definition of done: reviewed code, tests, benchmark results, API documentation, migration/rollback plan, license audit and no release blockers. Reference pilots: PromptX state recovery, Spike embedded footprint, Grephi search. Production release requires separate operational readiness review.

Open decisions: backend, supported OS/filesystems, exact isolation semantics, encryption approach, licensing review, benchmark hardware, SLA and team capacity. Record ADRs before implementation commitments.

## Mobile workstream (DRIP-011)
P0 cross-compilation and device matrix; P1 FFI and offline recovery; P2 Flutter SDK; P3 optional search; P4 real-device release gates; P5 optional sync. Assign SDK and reliability owners at kickoff. Re-estimate schedule after P0; no additional staffing assumed.

## v1.2 sequencing
Freeze scope. Alpha: local KV, memory, state, events, basic queries and benchmark harness. After core gates: migration JSON/CSV, security baseline, SDK and Studio read-only. Later: sync, compression, adaptive tuning and protocol adapters. Mobile compilation and device tests remain mandatory before mobile release.
