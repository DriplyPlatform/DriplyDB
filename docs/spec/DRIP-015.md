# DRIP-015 — Adaptive Optimization

Status: proposed; post-core roadmap.

## Design
Collect bounded local statistics; recommend indexes and cache changes before enabling automation. Apply changes under resource budgets, with versioned plans and rollback. No mandatory LLM.

## Acceptance gates
Replay representative workloads; reject regressions in p99, memory or write amplification.

## Dependencies
Stable core transaction API, authorization model and benchmark baseline. Keep optional modules outside minimal core.
