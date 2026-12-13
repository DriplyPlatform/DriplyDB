# DRIP-016 — Agentic Security & Vault

Status: proposed; post-core roadmap.

## Design
Default deny at service boundary; scoped agent identities, tenant isolation, key rotation, OS keystore integration, audited access and retention. Use vetted cryptography; never invent encryption. Embedded host process is trusted; no isolation from malicious host code.

## Acceptance gates
Cross-tenant denial tests, key rotation, backup restore, audit integrity and deletion tests.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
