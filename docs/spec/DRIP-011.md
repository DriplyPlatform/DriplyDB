# DRIP-011 — Mobile & Edge Architecture

Status: proposed; no implementation or device benchmark yet.

## Scope and platform matrix
One Rust core, embedded in the host process. Android ARM64 and iOS ARM64 are first-class targets; Android x86_64 and iOS simulator ARM64 support testing. Desktop ARM64/x86_64 and Linux edge share the native backend where supported. Flutter is the first cross-platform SDK; Kotlin/JNI and Swift/C ABI follow. React Native is later. Browser WASM/OPFS and bare-metal/no_std Nano are research tracks, not equivalent native builds.

## Architecture and API
Host app → Dart FFI / Kotlin JNI / Swift C ABI → driply-ffi → driply-core → platform storage adapter. Optional search and sync modules sit above core. Build Android shared libraries and iOS static XCFramework; package per ABI. No network, GPU or model required for local database operations. Use app-private persistent directories, not temporary caches. Expose opaque handles, versioned ABI, explicit buffer ownership/free, stable error codes, cancellation and close. Never unwind Rust panics across FFI. Run blocking operations off UI threads; serialize writes as required by backend. Bound queues and transaction lifetimes.

Illustrative API: open(path, options), get/put, transaction, checkpoint, recall(query, limit), subscribe(cursor), close; sync is optional. Text recall uses local keyword search or caller-provided embeddings; embedding generation is not mandatory. Persist task state before acknowledging checkpoints.

## Storage, lifecycle and battery
Use native mmap only where backend/filesystem semantics are validated; provide buffered I/O alternative if needed. Durable commits must survive process termination subject to documented filesystem guarantees. On low memory, shrink owned caches and release idle snapshots; OS page cache is not a hard RSS limit. Batch nonurgent writes without weakening acknowledged durability. Handle disk full, interrupted migrations, app upgrade, suspend/resume and abrupt termination. Avoid periodic polling; schedule indexing and sync opportunistically using platform-approved background APIs. iOS/Android may suspend or terminate execution; no guarantee of always-running agents. Resume from durable cursors/checkpoints.

## Security and privacy
Use OS app sandbox and authenticated encryption for sensitive data; wrap database keys using Android Keystore or iOS Keychain, with explicit key rotation and recovery policy. Key storage alone does not encrypt database pages. Validate encrypted backend design, including WAL, indexes, temporary files and backups. Do not log private payloads. Explicit opt-in for synchronization and sharing; enforce workspace authorization, encrypted transport, device revocation and deletion propagation. Offline revocation cannot immediately erase disconnected copies. Define backup/restore behavior and key-loss handling.

## Optional mesh
Local transactions remain available offline. Sync committed change records with stable IDs, durable cursors, retries, deduplication and tombstones. Use explicit conflict policies per collection; do not silently merge financial or permission records. Server-authoritative or coordinated ownership for strongly consistent data. Spike Mobile, Spike Desktop and Spike Box are reference clients. Heavy inference may run on an authorized external device; local database remains independent.

## Resource budgets (provisional)
| Metric | Target |
|---|---|
| Nano stripped artifact | 250–500 KB, research |
| Embedded native artifact | 1–3 MB per ABI |
| AI-enabled native artifact | 3–8 MB per ABI |
| Incremental idle RSS | <5 MB core |
| Owned cache | configurable 8–128 MB |
| Warm open | <5 ms on reference device |

Measure release artifacts excluding host runtime/models, incremental RSS and peak RSS, cold/warm open, p50/p95/p99 read and durable commit latency, energy per fixed workload, write amplification, index accuracy and thermal behavior. Compare SQLite under matched durability and workload. Use real low/mid/high-tier Android and iOS hardware; simulator is not a performance proxy. No targets are measured guarantees.

## Delivery and acceptance
P0: cross-compile Android/iOS ARM64, establish CI, choose reference devices and backend portability ADR. P1: native FFI smoke test, offline CRUD, durable reopen and process-kill tests. P2: Flutter SDK, checkpoints, memory pressure and lifecycle tests. P3: optional search and Grephi/Spike pilot. P4: SDK packaging, migration, encryption review, battery and device benchmark report. P5: optional mesh prototype. Release gate: real-device tests, no acknowledged commit loss under supported fault model, bounded owned caches, no blocking UI operations, documented platform limits, ABI/version compatibility and security review. iOS signing/toolchain and physical devices are prerequisites for full validation.
