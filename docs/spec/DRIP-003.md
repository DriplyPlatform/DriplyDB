# DRIP-003 — Transactions and concurrency

Initial model: concurrent snapshot readers and one writer per workspace database. Serialize write transactions through bounded admission; batch independent writes only when atomicity semantics are explicit. Read-your-writes inside write transaction. No network or model calls inside transactions. Snapshot isolation is not a blanket serializability guarantee; validate cross-record invariants inside the serialized write transaction.

## Agent state protocol
1. Read task and state version.
2. In write transaction compare expected version, acquire lease with monotonically increasing fencing token, persist action intent and checkpoint.
3. Commit durably before dispatching authorized external action.
4. Dispatch using stable idempotency key where supported.
5. Persist outcome and next checkpoint atomically. On uncertain outcome reconcile rather than blindly retry.

Task states: pending, leased, completed, failed, uncertain. Lease expiry permits reassignment; stale fencing tokens cannot commit. External services must enforce fencing or idempotency where possible. Exactly-once external effects are not guaranteed.

Event stream sequence assigned in commit order; durable consumers store offsets. At-least-once delivery, deduplication by event ID, bounded retry and dead-letter policy. Retention cannot delete required replay data without explicit reset.

## Acceptance
Concurrent CAS tests have exactly one winner; no acknowledged commit lost under supported crash model; replay preserves ordering per stream; stale workers rejected; long readers bounded or surfaced; disk-full and interrupted commits tested.
