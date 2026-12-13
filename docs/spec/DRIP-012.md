# DRIP-012 — Compatibility & Protocol

Status: proposed; post-core roadmap.

## Design
Optional adapters; native API is canonical. Start with SQL subset and MCP read-only tools. Redis RESP and PostgreSQL wire support require explicit command/type compatibility matrices. Reject unsupported operations rather than emulate incorrectly.

## Acceptance gates
Golden protocol fixtures, malformed input fuzzing, transaction semantics comparison; no claim of full compatibility.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
