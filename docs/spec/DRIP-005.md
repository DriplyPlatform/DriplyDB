# DRIP-005 — Agent memory and context

Memory record: workspace_id, memory_id, owner_id, scope, kind, content_ref, created_at, observed_at, expires_at, source_refs, confidence, verification_status, version, embedding_model_id. Kinds: working, episodic, semantic, procedural, shared, prospective. Confidence is metadata, not proof.

State record: agent_id, run_id, task_id, checkpoint_version, opaque state, event_offset, policy_version. Store secrets as references, not prompt content. Atomic checkpoint and event append via DRIP-003.

Context pipeline: authorize scope → retrieve lexical/vector/recent candidates → deduplicate → rank → allocate token budget → return content with provenance and truncation flags. Tokenizer is optional and model-specific; estimated token counts clearly labeled. Retrieval must not execute instructions embedded in stored content. Summarization runs outside core and preserves evidence links. Expiry, deletion and backup retention documented separately.

Proposed API: `remember(record)`, `recall(query, scope, limit)`, `context(request, budget)`, `checkpoint(expected_version, state)`. Index lag surfaced in response; strict reads can wait with deadline or use authoritative fallback.

Acceptance: cross-workspace isolation, deterministic ranking with fixed inputs, token budget tests, stale index deletion tests, crash-safe checkpoint recovery, provenance retained after consolidation.
