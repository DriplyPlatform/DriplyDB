# DRIP-007 — Distributed architecture

P1 embedded; P2 server with workspace routing; P3 replicated shards; P4 horizontal scale and selective edge sync. No consensus dependency in embedded builds.

Partition by workspace initially. Each shard has a single authoritative leader and replicated ordered commands; evaluate OpenRaft. Acknowledge durable writes after quorum persistence under documented failure assumptions. Apply deterministic commands; no clock or random decisions during replay. Snapshot includes applied log index and catalog version. Use fencing epochs for ownership changes. Linearizable reads require leader/quorum validation; follower reads explicitly stale.

Cross-shard queries scatter/gather with bounded fan-out and deadlines; no global snapshot guarantee in MVP. Cross-workspace atomic writes unsupported initially. Rebalance by snapshot, catch-up, fenced ownership transfer. Tenant routing metadata must be consistent.

Offline mesh: replicate selected immutable events and explicitly mergeable fields. Critical tasks, permissions and financial records remain authoritative; conflicting offline edits become proposals. Deletion tombstones retained until safe convergence. Encrypt transport and authenticate peers.

Acceptance: partition and leader-loss tests; no split-brain commits; snapshot catch-up; bounded replication backlog; failover and restore drills. RPO/RTO defined per deployment after testing, not promised in advance.
