# DRIP-008 — Security and reliability

Threat model: untrusted query clients, malicious documents, compromised agent credentials, tenant leakage, malformed files, resource exhaustion, disk failures. Embedded process is a trust boundary: a host with direct file access can bypass application policies. Server enforces authenticated workspace identity and least privilege on every operation.

Use audited crypto libraries; TLS for remote transport; encrypted volume or validated backend encryption for initial at-rest protection. Key rotation, backup encryption and secret references documented. Do not claim transparent encrypted zero-copy mapping without validating tradeoffs. Audit access, policy changes and action intent; redact sensitive payloads. Enforce limits on queries, vectors, streams and concurrent transactions.

Testing: property tests against reference model; fuzz parser and file decoding; inject failures at commit and index boundaries; subprocess kill tests plus actual power-loss validation where feasible. Restore backups routinely. Dependency audit, SBOM, signed release artifacts and vulnerability reporting process. No unsafe Rust without review and documented invariants.

Release blockers: known corruption, tenant isolation failure, acknowledged durable write loss within supported failure model, failed restore, critical unmitigated vulnerabilities. Publish supported platforms and durability assumptions.
