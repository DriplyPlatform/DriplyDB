# DRIP-017 — Studio & Developer Experience

Status: proposed; post-core roadmap.

## Design
Separate optional UI using SDK; collection browser, query editor, memory provenance, event viewer, metrics and branch inspection. Read-only by default for remote databases; explicit confirmation for mutations.

## Acceptance gates
Query cancellation, pagination, authorization, accessibility and large result tests.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
