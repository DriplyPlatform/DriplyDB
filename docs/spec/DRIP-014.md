# DRIP-014 — Intelligence Compression

Status: proposed; post-core roadmap.

## Design
Content hashes scoped to authorization domains; verify bytes on hash match. Lossless compression and delta chains with bounded depth. Quantized vectors optional; semantic summaries are derived records linked to originals, never automatic destructive replacements.

## Acceptance gates
Measure bytes, CPU, recall@k, recovery and access isolation; compare with uncompressed baseline.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
