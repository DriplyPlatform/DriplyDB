# DRIP-018 — Migration & Interoperability

Status: proposed; post-core roadmap.

## Design
Start JSON/CSV and SQLite import; later PostgreSQL, Redis, MongoDB, Qdrant and Parquet. Map types explicitly; preserve IDs, nulls and timestamps. Stage imports, checkpoint progress, report rejected rows and verify counts/checksums before cutover.

## Acceptance gates
Round-trip fixtures, interrupted import, duplicate handling and schema mismatch reports.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
