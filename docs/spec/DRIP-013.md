# DRIP-013 — Cross-device Synchronization

Status: proposed; post-core roadmap.

## Design
Per-workspace change log with stable operation IDs, device identity, cursors and tombstones. Use authenticated encrypted transport; apply batches atomically and deduplicate. CRDTs only for declared mergeable fields; critical records use a single authority. Revocation blocks future access but cannot erase previously exported data.

## Acceptance gates
Replay, duplicate delivery, offline conflicts, interrupted sync, tombstone retention and revoked device tests.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
