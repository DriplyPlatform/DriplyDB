# ADR 0001: Storage backend

Status: **Accepted on 12 December 2026: redb is the default release backend.** SQLite stays as the DriplyQL test oracle and LMDB as the performance comparison. The follow-ups at the end remain open.
Date: 12 December 2026
Spec: DRIP-002 (choose one backend for release), DRIP-009 (benchmark protocol)

## Question

Which embedded engine should hold Driply's data in the first release: redb, SQLite or LMDB?

## What was measured

All three sit behind the same `Backend` trait and run the same tests: 7 storage contract tests, 14 core acceptance tests per backend, and a kill-the-process recovery test per backend (acknowledged commits survive, commits are all-or-nothing). All pass on all three.

Benchmarks: `driply-bench`, one fresh process per run, backends interleaved within each repetition, fixed seeds, durable commits (every commit synced to disk), release build. Machine: Windows 11 x86_64, 12 logical CPUs, one uncontrolled developer workstation. Raw results: `docs/bench/1m-128b.json` and `docs/bench/200k-4kib.json`.

- **Run A:** 1,000,000 records, 128 B values, 16 B keys, 5 repetitions.
- **Run B:** 200,000 records, 4096 B values, 16 B keys, 3 repetitions.

Medians shown. Ranges are in the JSON files and are wide for some metrics.

| Metric | redb | SQLite | LMDB |
|---|---:|---:|---:|
| **Run A, 128 B values** | | | |
| Warm reopen, ms | 30.5 | 1.8 | 1.9 |
| Point read p50, µs (new snapshot per lookup) | 7.7 | 14.3 | 3.3 |
| Point read p50, µs (inside an open snapshot) | 7.5 | 9.2 | 1.65 |
| Single-record durable commit p50, ms | 3.10 | 2.73 | 3.12 |
| Batch of 1000, commit p50, ms | 101 | 124 | 38 |
| Batch of 1000, records/s | 9,900 | 8,100 | 22,300 |
| Disk size / logical bytes | 1.66 | 1.27 | 1.71 |
| Bytes written / logical bytes (batch of 1000) | 57 | 89 | 47 |
| Private memory at end, MiB | 55 | 765 | 142 |
| **Run B, 4096 B values** | | | |
| Point read p50, µs (new snapshot per lookup) | 13.2 | 139 | 5.7 |
| Single-record durable commit p50, ms | 3.46 | 0.79 | 2.80 |
| Batch of 1000, records/s | 8,600 | 3,900 | 5,100 |
| Disk size / logical bytes | 2.76 | 1.15 | 2.01 |
| Private memory at end, MiB | 58 | 915 | 140 |
| **Build** | | | |
| CLI binary with only this backend, stripped | 1.2 MB | 2.9 MB | 1.5 MB |

## Against the DRIP-009 targets

| Target | Result |
|---|---|
| Warm open under 5 ms | SQLite and LMDB meet it. redb takes about 30 ms in every run on this machine, mostly an operating-system cost after redb's file writes (caveat 7). |
| Cached lookup under 1 µs | No backend meets it. Best is LMDB at 1.65 µs, and that figure includes Driply's own catalog lookup and value decode. |
| Batched writes 1M records/s | No backend is close. Best median is 22,000 records/s (LMDB, 128 B values, durable). |
| Added memory at open under 5 MB | All meet it (0.3 to 1.2 MB). |
| Core binary under 1 MB | None meets it. The smallest CLI build is 1.2 MB, and it also contains the parser, memory and JSON code. |

The spec says never to weaken durability to meet targets, so the gaps stand.

## Re-run: redb with a cache that fits the data (12 December)

Run A repeated for redb alone with a 512 MiB page cache (`--cache-mib 512`; `docs/bench/1m-128b-redb-cache512.json`), same machine, 5 repetitions. SQLite and LMDB were not re-run: SQLite's cache is per reader connection, so 512 MiB would multiply memory, and LMDB has no cache setting. This run was not interleaved with the others, so differences of 10 to 20% are within what machine drift can explain.

| Run A metric, 1M records, 128 B values | redb, 32 MiB cache | redb, 512 MiB cache | SQLite | LMDB |
|---|---:|---:|---:|---:|
| Point read p50 inside an open snapshot, µs | 7.5 | 2.3 | 9.2 | 1.65 |
| Point read p50, new snapshot per lookup, µs | 7.7 | 6.3 | 14.3 | 3.3 |
| Point reads, 1 thread, per s | 109k | 136k | 60k | 300k |
| Point reads, 8 threads, total per s | 89k | 1.08M | 111k | 144k |
| Point reads, 32 threads, total per s | 82k | 1.17M | 132k | 155k |
| Range scan, p50 per record, µs | 0.69 | 0.30 | 0.77 | 0.36 |
| Batch of 1000 records, per s | 9.9k | 11.2k | 8.1k | 22.3k |
| Single-record durable commit p50, ms | 3.10 | 3.34 | 2.73 | 3.12 |
| Warm reopen p50, ms | 30.5 | 31.2 | 1.8 | 1.9 |
| Private memory at end, MiB | 55 | 371 | 765 | 142 |

What this shows:

- A cache that fits the data removes redb's read-scaling problem: 12 times more total reads at 8 threads, and the best multi-thread figure of the three engines by a wide margin (LMDB's is limited by the adapter, see caveat 6).
- A cached lookup inside an open snapshot (2.3 µs) is now within 1.4 times LMDB's (1.65 µs), against 4.5 times before. Still above the 1 µs target.
- A lookup that opens its own snapshot improved only from 7.7 to 6.3 µs. About 4 µs of that is redb's cost of starting a read transaction, which a cache does not remove. I did not investigate it further. Applications that do many reads should hold one snapshot (`Db::view`).
- The price is memory: 371 MiB private at the end, against 55 MiB, for a 285 MB database. redb fills the cache as pages are read, so this is a ceiling it grows into, not memory taken at open (added memory at open stayed under 1 MiB).
- Writes, commits and reopen time did not change in any meaningful way. The 30 ms reopen is the operating-system effect from caveat 7.

The cache size is a deployment choice (a phone and a server want different values), so the default stays at 32 MiB.

**Decision (12 December 2026): cache size stays a manual setting.** No per-profile defaults (phone, desktop, server) will be built. The default stays 32 MiB and applications set `Options::cache_bytes` themselves. The benchmark harness exposes it as `--cache-mib`; the `driply` CLI exposes it as `--cache-mib` (redb and SQLite; LMDB maps its file and ignores it). A reasonable rule from these runs is a cache of about the size of the hot data, up to the memory budget.

## Run C: 10 million records (16 December 2026)

10,000,000 records with 128 B values, durable commits, the default 32 MiB cache, median of 3 runs, nothing else running on the machine (`docs/bench/10m-128b.txt`; about 3.4 hours). Same harness and settings as the 1M run, so the two compare directly.

| 1M → 10M | redb | SQLite | LMDB |
|---|---|---|---|
| Point read, 1 thread (reads/s) | 109,405 → 7,153 | 59,674 → 6,197 | 299,707 → 116,565 |
| Point read p50 (µs) | 7.7 → 119 | 14.3 → 134 | 3.3 → 8.0 |
| Point read, 32 threads (reads/s total) | 82,247 → 14,809 | 132,191 → 47,639 | 155,358 → 117,214 |
| Bulk load, batch 1000 (records/s) | 10,114 → 6,580 | 8,095 → 5,609 | 24,526 → 12,090 |
| One-record commit p50 (ms) | 3.1 → 4.1 | 2.7 → 3.2 | 3.1 → 3.6 |
| Agent step p50 (ms) | 1.14 | 2.76 | 0.83 |
| Disk per record (bytes) | 285 → 430 | 218 → 211 | 294 → 283 |
| Peak working set (MiB) | 82 → 83 | 752 → 1,116 | 289 → 2,604 |

What this shows:

- **With a 32 MiB cache, redb and SQLite reads fall by 15 and 10 times at 10M.** The database (4.3 GB for redb) is far larger than the cache, so almost every read misses it. LMDB maps the file and lets the operating system cache it, so it lost only 2.6 times. This is caveat 6 at a larger scale: these are cache-miss figures, not engine limits. A redb run at 10M with a larger cache has not been done yet.
- **redb's file grew to 2.5 times the logical data** (430 bytes per record, against 285 at 1M). SQLite stayed at 1.2 and LMDB at 1.6. Not investigated; compaction may recover it.
- **Writes held up.** A one-record commit is 3 to 4 ms on all three, and the agent step (checkpoint, event and record in one commit) stays near 1 ms on redb. Bulk load slowed by about half on every engine.
- **Memory stayed flat for redb** (83 MiB peak). SQLite's peak rose to 1.1 GB through its per-connection caches; LMDB's 2.6 GB working set is mapped file pages the OS can reclaim (private bytes at the end: 143 MiB).
- The decision below is unchanged: redb stays the default. Applications with large data sets should set `Options::cache_bytes` near the size of their hot data.

### Run C2: redb at 10 million records with a 1 GiB cache

Same settings, redb only, `--cache-mib 1024` (`docs/bench/10m-128b-redb-cache1024.txt`; about 65 minutes). The cache holds about a quarter of the 4.3 GB file. One of the 3 runs read at the 32 MiB speed (the low end of each range below); the medians come from the other two, so treat them as likely rather than settled.

| redb, 10M records | 32 MiB cache | 1 GiB cache |
|---|---|---|
| Point read, 1 thread (reads/s) | 7,153 | 47,234 [6,507 – 52,821] |
| Point read p50 (µs) | 119 | 14.5 |
| Point read inside an open snapshot p50 (µs) | 81 | 13.6 |
| Point read, 8 threads (reads/s total) | 9,633 | 66,289 |
| Point read, 32 threads (reads/s total) | 14,809 | 89,451 |
| Range scan, per record p50 (µs) | 4.0 | 1.2 |
| One-record commit p50 (ms) | 4.1 | 1.2 |
| Bulk load, batch 1000 (records/s) | 6,580 | 8,073 |
| Private memory at end (MiB) | 56 | 1,350 |

- **A cache a quarter the size of the data recovers most of the read speed:** 6.6 times more reads on one thread, 6 times more with 32 threads, at 1 GiB of memory. redb is still 2.5 times behind LMDB on one thread (117k) but ahead of SQLite with 32 threads (48k).
- **Commits got faster too** (4.1 → 1.2 ms for one record), probably because a commit re-reads tree pages that now stay in the cache. Not investigated.
- **Memory is the price**: the cache fills up to its limit, so private memory went from 56 MiB to 1.35 GB.
- **One run did not benefit**, and I don't know why. Something outside the benchmark may have competed for memory or disk during it. Repeating the run would settle it.

## Caveats that affect how far to trust the table

1. **One machine, uncontrolled.** Other work ran on the machine and some ranges are wide (LMDB bulk load ranged from 10k to 29k records/s). Nothing was run on Linux, ARM or a phone.
2. **Spec protocol gaps.** Not run: 10M records with a larger cache (the default-cache 10M run is Run C), cold-cache runs (needs administrator rights to drop the OS cache), and reader counts above 32.
3. **The SQLite adapter is untuned.** It uses the default 4 KiB page size, so 4 KiB values spill into overflow pages, which probably explains the 139 µs reads. Each pooled reader connection also gets its own 32 MiB cache, which inflates its memory figure. Both are adapter choices, not SQLite limits. Treat SQLite's read and memory numbers as a floor of what tuning can recover, not a verdict.
4. **LMDB needed a fix for a fair comparison.** On Windows its durable commits never call `FlushFileBuffers`. Before I added the flush, its single-record commit looked 8 times faster (0.3 ms) than it should have. The table includes the flush. LMDB also needs its maximum database size fixed up front (64 GiB here), and on Windows the memory it commits grows with that size: 11 MiB at 1 GiB, 137 MiB at 64 GiB.
5. **Memory figures differ in meaning.** "Private memory" is the closest comparable number. A memory-mapped engine such as LMDB also shows touched file pages in its working set (1.5 GB peak in Run B), which the OS can reclaim.
6. **Multi-threaded reads: investigated on 12 December; the cause is in the engines' settings, not Driply's read path.** `Db::get` takes no lock of its own. Thread sweeps (1 to 12 threads, 300,000 records) found:
   - **redb:** its 32 MiB default page cache is smaller than the data (about 85 MB). Reads that miss the cache do not run in parallel, so 8 threads were no faster than 1 (about 140k reads/s). With a cache larger than the data, one thread rose from 147k to 230k reads/s, p50 fell from 7.0 to 2.6 µs, and 8 threads reached about 1.0 to 1.1M reads/s (4.7 times one thread). A 128 MiB cache did as well as 512 MiB. The cost is memory: private bytes at the end went from 54 to 113 MiB. Writes and commit latency did not change. The table above therefore shows redb with a cache smaller than the 1M-record data set; its read figures are cache-miss figures. Cache size is already `Options::cache_bytes`; the default is unchanged.
   - **LMDB:** total throughput peaks at 1 thread (410k reads/s) and falls to 140k to 170k with 4 or more threads, at any data size. The adapter opens LMDB so a thread may hold several snapshots, which makes each snapshot claim a reader slot under a global lock. An experiment with thread-local slots gave 3.9M reads/s at 12 threads (28 times more) and 530k with one, but LMDB then allows only one open snapshot per thread, and 3 of our acceptance tests (which hold two) failed. I reverted it. Getting both would need reusing read transactions through LMDB's reset and renew calls, which heed does not expose safely.
   - **SQLite:** scaled to about 2.5 times one thread; not examined further.
   The gap between redb and LMDB on reads is therefore smaller than the table suggests once redb is given a cache that fits, and LMDB's multi-thread number is a limit of the adapter's choice, not of LMDB.
7. **redb's 30 ms reopen is mostly an operating-system cost on this machine, not our adapter.** Investigated on 12 December: raw `redb::Database::open` takes the same 20 to 30 ms with any cache size, from a 1,000-record file to a 1,000,000-record one, with or without redb's quick-repair commits, so it is neither file size nor allocator rebuild. A plain `File::open` with no redb involved also takes about 20 ms on this machine right after a write-and-close (0.2 ms otherwise), with or without fsync. redb changes its file on every open and usually on close, so every redb reopen pays that. SQLite and LMDB do not rewrite the file on a reopen. The likely cause is real-time antivirus scanning of recently modified files; I could not confirm that without administrator rights. It may not appear on Linux or on a machine with the folder excluded. Treat the 30 ms as a Windows-on-this-machine figure until measured elsewhere.
8. **Durability was tested against process kill only,** not power loss. Per each project's documentation, redb checksums its pages, while LMDB and SQLite do not checksum data pages by default. I did not verify that here.

## Comparison for the decision

| | redb | SQLite | LMDB |
|---|---|---|---|
| Language | Pure Rust, no `unsafe` in the adapter | C, bundled | C, `unsafe` needed to open |
| Needs a C compiler | No | Yes | Yes |
| Reads | Middle with the default 32 MiB cache; about 2.6 µs and 8 times better threaded scaling when the cache fits the data (caveat 6) | Slowest as configured | Fastest single-threaded; does not scale across threads as the adapter is written |
| Open time | Slow on this machine (30 ms, OS cost after its own writes) | Fast | Fast |
| Disk size | Larger than SQLite | Smallest | Close to redb |
| Memory | Lowest private memory | Highest as configured | Fixed map size must be chosen |
| Binary size added | Baseline | About +1.7 MB | About +0.3 MB |
| Bonus | None | SQL, differential-test oracle for DriplyQL (DRIP-004) | None |

## Decision

Make **redb** the default release backend, keep **SQLite** as the reference oracle for DriplyQL differential tests (DRIP-004 asks for it), and keep **LMDB** as the performance comparison.

Reasons: redb is the only engine that is pure Rust with a safe adapter, needs no map-size decision, and has no C code of its own to cross-compile for Android and iOS (DRIP-011 requires mobile from the start; untested). It is not the fastest at anything in these runs, so this recommendation trades some read speed for safety and portability. Much of the read gap in the table is redb's small default cache, which is a setting, not a limit.

Choose LMDB instead if read latency matters more than those two. Choose SQLite only after the adapter has been tuned and re-measured.

## Follow-ups

1. ~~Find why redb takes 30 ms to reopen.~~ Done, see caveat 7. Remaining: repeat the reopen measurement on Linux and on this machine with the folder excluded from antivirus scanning.
2. Tune SQLite (page size, reader cache) and re-run.
3. ~~Look at the shared cost in `Db::get`.~~ Done, see caveat 6. ~~Re-run the 1M-record matrix with a fitting redb cache.~~ Done, see the re-run section. Cache size stays manual (decided, see the re-run section). Remaining: look at redb's roughly 4 µs cost of starting a read transaction.
4. Repeat on Linux and on an Android or iOS device, once those builds exist.
5. Run the power-loss test on hardware that can be power-cycled.

Items 1 to 3 are cheap. Items 4 and 5 can follow without changing the decision unless they overturn it.
