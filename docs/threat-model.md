# Threat model (alpha, embedded library)

Status: first draft, updated 12 December 2026 for encryption at rest (ADR 0003). Covers what
exists today: the embedded library and the `driply` CLI. It does not cover the server,
replication or sync, none of which are built. DRIP-008 and DRIP-016 define the target
security design; this file records where the code stands against it.

Every "mitigated" row below names the test that checks it. Rows marked **not
mitigated** are real gaps, not omissions.

## What is protected

| Asset | Where it lives |
|---|---|
| Application data: records, events, agent state, memory | The database file (and its sidecar files: SQLite `-wal`, `-shm`; LMDB `-lock`) |
| Integrity of acknowledged commits | The file, as written by the backend |
| Availability of the host process | Memory and CPU of the process that embeds Driply |

## Trust boundaries and assumptions

1. **The host process is fully trusted.** Driply runs inside the application. Code
   in that process can read and write any database it can open. There is no
   authentication and no per-collection permission inside a handle. This is the
   alpha's central assumption, and it is not a defence against a hostile host.
2. **Encrypted databases protect stored values; the file system still decides who
   can read the file's structure.** With a key supplied, every stored value is
   encrypted (ADR 0003). Record IDs, collection and stream names, value sizes and
   record counts remain readable by anyone who can read the file. A database created
   without a key is plaintext. Driply does not set or check file permissions.
3. **One process per file.** Concurrent access from several processes is not
   supported, and nothing in Driply coordinates it (writer admission, quota
   accounting and sequence numbers are per process). What happens differs by
   backend. Tried on 12 December with another process writing continuously: redb
   refused the second process (file locked), SQLite answered "database is locked",
   and LMDB let the second process in and read. Treat the LMDB behaviour as
   accidental, not as support.
4. **Files and queries from outside the process are untrusted input.** A database
   file received from elsewhere, a backup, and DriplyQL text typed by an end user
   must not be able to crash the host, hang it, or make it allocate without bound.
   This boundary is what the rest of this document is about.
5. **The workspace id is not a security boundary.** A handle opened with a workspace
   id different from the file's gets `unauthorized`, but anyone who can open the
   file can pass the right id (it is stored in the file).

## Threats

| # | Threat | Status | Evidence and notes |
|---|---|---|---|
| T1 | A malformed or truncated stored value crashes the reader | Mitigated, with a gap | `Value::decode` returns `corruption`, never panics. Bounds are checked before any allocation, so a 4 GiB length prefix in a 5-byte input costs nothing (`hostile_input` tests, 200,000 mutated inputs). **Gap:** deterministic mutation only. No coverage-guided fuzzing yet. |
| T2 | A file with an unknown format or future schema version is misread | Mitigated | Catalog and envelope reject unknown versions and flags as `corruption` or `invalid_input` (`envelope_rejects_unknown_schema_and_short_input`, acceptance tests). |
| T3 | A garbage or truncated file is opened as a database | Mitigated | A non-empty non-database file returns `corruption` and is left unchanged (`garbage` acceptance test per backend). A flipped header byte in a real fixture is rejected (`a_fixture_with_a_flipped_header_byte_is_rejected_not_misread`). |
| T4 | Silent change of the on-disk format | Mitigated | Hand-written byte-exact format tests (`golden_format`) and committed database files per backend that every build must still open (`golden.rs`). CI refuses a pull request that modifies an existing fixture. |
| T5 | Data loss on a crash after an acknowledged commit | Partly tested | Process kill: acknowledged commits survive on all three backends (CLI kill tests, 4 rounds each). **redb only, simulated power loss** (`driply-storage/tests/power_loss.rs`): power is cut before every file operation of a fixed workload, and the surviving file is the last synced state plus any subset of later writes, whole, dropped or torn at 512-byte sectors. After every such file, redb reopens to exactly some whole number of commits, never fewer than were acknowledged (durable mode) and never a mixture. Same with encryption on. The test is shown to fail on a disk whose sync does nothing. **SQLite, simulated power loss** (`tests/power_loss_sqlite.rs`): a recording SQLite file layer logs every write, sync and delete of the database and its WAL during a real run; for every point in the log the files a power failure could leave are rebuilt (last synced state plus any subset of later writes, whole, dropped or torn at sectors) and SQLite reopens them. In durable mode (`synchronous=FULL`), 770 file sets from 154 failure points (108 inside a commit): always a whole number of commits, never fewer than acknowledged, still writable after recovery. The check fails on a disk that ignores sync and when Driply is switched to `synchronous=NORMAL` (404 violations). **LMDB, weaker check** (`tests/power_loss_lmdb.rs`): its own file calls cannot be intercepted, so the write ORDER is not observed; from a snapshot after each commit, the files left by any subset of a commit's new data pages with the old meta page (must be the previous commit) and by the complete commit are rebuilt and reopened: 99 images, all correct, and a control (new meta page without its data) is detected as damaged in 8 of 9 cases. It checks LMDB's recovery given its ordering, not that LMDB syncs data before the meta page. **Not tested:** LMDB's write ordering, torn meta pages, `NoSync` on LMDB, a real disk, a disk that lies about fsync in a way the model does not describe, a second power loss during recovery. |
| T6 | A failed or half-finished transaction changes visible state | Mitigated | Fault injection at commit, mid-transaction and after durability on all three backends (`fault_injection.rs`): no partial writes, no leaked sequence numbers, quota or writer slots. The tests were checked against a deliberately broken wrapper. |
| T7 | A caller cannot tell whether a commit landed (lost acknowledgement) | Mitigated by design | Appends are idempotent by event id, and compare-and-set returns `conflict` on retry (`lost_acknowledgement_is_safe_to_retry_with_idempotent_operations`). Plain `put` is not idempotent in version numbers; callers needing exactly-once use `put_if`. |
| T8 | Unbounded writers exhaust memory or threads | Mitigated | Bounded admission: excess writers fail fast with `quota_exhausted` (default 64). Slots are released after failures. |
| T9 | Unbounded storage growth | Partly mitigated | Optional logical quota that preserves committed state when hit. It counts keys and stored values, not file overhead, and not the LMDB map size or free-list growth. |
| T10 | A query reads the whole database or runs forever | Partly mitigated | `max_scan_rows` (default 100,000) turns an over-large scan into `quota_exhausted`; point lookups and `limit` push down; an optional deadline is checked; a collection allow-list exists. **Gap:** the deadline is checked between scan pages, not inside a single engine call, and a sort over 100,000 rows still uses memory proportional to the rows. |
| T11 | Hostile DriplyQL text crashes the parser | Mitigated, with a gap | Parser returns `invalid_input` for any text (100,000 mutated queries). Same fuzzing gap as T1. Queries use parameters (`$name`); there is no string-built execution path to inject into. |
| T12 | Deeply nested values exhaust the stack | Mitigated | Depth limit 64 on encode and decode (`nesting_beyond_the_limit_is_rejected_on_decode`). |
| T13 | Oversized identifiers and names | Mitigated | IDs limited to 512 bytes, names to 64 and to `[A-Za-z_][A-Za-z0-9_]*`. |
| T14 | `backup` overwrites an existing file | Mitigated | Refuses an existing destination (`invalid_input`). |
| T15 | Another user or process reads or modifies the database file | Partly mitigated | **Values** are encrypted and authenticated when a key is used: no secret appears in any file (searched on every backend, with a plaintext control), and a changed, moved or truncated value is rejected as `corruption` (`encryption.rs`, `encrypted_backend.rs`). **Not mitigated:** names and IDs stay visible (T21); plaintext databases get no protection; no file permissions are set. |
| T16 | A hostile host process reads or alters any data | **Out of scope** | See assumption 1. |
| T17 | Data pages corrupted on disk are served as valid | Mitigated for encrypted databases only | Every value of an encrypted database is authenticated: every bit flip and truncation is detected (tested exhaustively on sealed values). redb also checksums pages. For plaintext SQLite and LMDB databases, a flipped bit inside a payload is still not detected. |
| T18 | Supply chain: a compromised dependency | **Not mitigated** | No `cargo audit` or `cargo deny` in CI yet, and no lock-file review process. SQLite and LMDB add C code compiled at build time. |
| T19 | Secrets in memory, logs, or error messages | Not assessed | Errors contain collection and task identifiers and file paths. Values are not included, but this was not systematically reviewed. |
| T20 | Memory held by caches (LMDB map, redb cache) is observable after close | Not assessed | |
| T21 | Metadata leaks from an encrypted database: record IDs, collection and stream names, value sizes, counts, change patterns | **Not mitigated, by design** | These are the storage keys and engine structure; ordered scans need them. Asserted by a test so it cannot change silently. Applications must not put sensitive data in IDs or names. ADR 0003 lists what is visible. |
| T22 | A lost key or passphrase | **Not mitigated** | By design nothing can recover the data. There is no key escrow, recovery code or second key slot. |
| T23 | Rollback or deletion by someone who can write the file | **Not mitigated** | A value can be replaced by an older valid ciphertext for the same key, and entries can be deleted, without detection. Authentication binds a value to its key, not to a file version. |
| T24 | A leaked old key after `rekey` | **Not mitigated by rekey** | `rekey` re-wraps the data key; it does not change it, so an old key plus an old copy of the header still reads current data. Rotating the data key means `backup_with` into a new file and destroying the old one. |
| T25 | Offline guessing of a passphrase | Partly mitigated | Argon2id, 64 MiB and 3 iterations by default, with a per-file random salt; parameters are recorded in the file and a header demanding absurd costs is refused. Strength depends on the passphrase. A raw key from the application has no such protection. |
| T26 | Keys and plaintext left in memory, swap or crash dumps | Partly mitigated | Keys are zeroized on drop and never printed. Plaintext values, allocator copies and OS caches are not controlled. |
| T27 | Cryptographic design or implementation error | **Not assessed** | No independent review. The cipher is checked against a published test vector. The composition (key wrapping, per-value sealing, key binding) is the author's own design. |
| T28 | A damaged database file (bit rot, bad sector, bad copy) crashes the process | **Mitigated, opt-in** | Without verification, redb 5.0.1 can panic on a damaged file, and one case aborted the whole process (`catch_unwind` cannot stop that); see `damaged_redb_files_are_refused_not_panicked` (run by hand). **`verify_on_open` / CLI `--verify`** makes redb check the checksum of every page when opening. On the same 3,000 damaged files: 1,842 refused with `corruption`, 1,158 opened with exactly the original contents (damage in unused space), 0 wrong data, 0 panics (`verified_open_refuses_every_damaged_file`); the first byte of every page of a real file, one page at a time: all refused or intact, none panicked (`damage_to_the_first_byte_of_any_page_is_refused_when_verified`). **Debug and release builds behave the same when verifying** (checked 13 December 2026; this replaces an earlier note that debug builds were refused far less often, 1 of 40 against 21 of 40, for a reason not understood). redb 5.0.1 has one debug-only step at open, `mark_allocated_page_for_debug`, which walks every page and panics on a bad page-type byte (`StorageError::unreachable` is a `debug_assert!`). It runs only when redb loads the allocator state recorded in the file, and an integrity check at open skips that state (`Database::new`) and checks every page checksum first, so the step never runs when verifying. Measured on the same files in both profiles: the 40 damaged files of `a_damaged_redb_file_is_refused_not_panicked_when_verified` give the same outcome at every offset (21 refused, 19 open), and the 136 page-type flips give 113 refused, 23 open, 0 panics. Every file that opened returned all 1,000 records unchanged, in both profiles. With verification off, both profiles refuse 1 of 40. On the page-type flips with verification off, a debug build panics on 112 of 136 (108 in that walk) and a release build on 11. So the earlier debug figures match an open without verification, and that is most likely what was measured: it does not reproduce with verification on at the commit that recorded it (f0d8bf1) or now. The damage tests now run in both profiles. **A release-build user who verifies is covered for damage present at open.** In these tests, 0 panics and 0 wrong data, within the limits below. The files that open are harmless here: a verified open checks every page the committed trees reach, so damage that passes can only be in pages they do not reach (free or superseded space). That last step is from reading redb's code, not measured; the measured part is that all records come back intact. **Limits:** (1) the library leaves it off by default and the CLI turns it on for existing files under 256 MiB (`--no-verify` to skip, `--verify` for larger files), because it reads the whole file at open: about 1.3 s per GiB with the file in the OS cache (10 / 100 / 500 MiB: roughly 0.05 / 0.1 / 0.7 s; a plain open is about 15-30 ms), disk speed when cold; (2) without verification a debug build panics on damage more often than a release build (above), and both can panic; (3) it checks the file at open, not damage that happens while it is open; (4) redb only, SQLite and LMDB ignore it; (5) it detects, it does not repair. |
| T29 | SQLite `NoSync` mode could leave a malformed database after power loss, not only an old one | Mitigated | Found by this test with `synchronous=OFF`: commits were never torn, but when the WAL is checkpointed into the main file SQLite wrote the main file without syncing and then deleted the WAL, and a power loss in that window left 32 of 705 simulated file sets malformed. `Durability::NoSync` on SQLite now uses `synchronous=NORMAL`, which skips the sync on every commit (recent commits may still be lost on power loss) but syncs checkpoints: 0 violations in 720 file sets from 144 failure points, 99 of them inside a commit (`unsynced_commits_may_be_lost_but_never_corrupt`). A control that ignores every sync, which is what `OFF` does, still finds 82 violations (`synchronous_off_is_still_seen_to_corrupt`). **Speed cost of `NORMAL` against `OFF`** (driply-bench, SQLite, 20,000 x 128 B records, release, 3 rounds x 3 reps interleaved, Windows, local disk, 13 Dec 2026; the machine was also running other builds, so the numbers are noisy): single-record commits show no cost (median commit about 0.05 ms in both); batches of 100 to 1,000 records write about 20 to 40% faster with `OFF` in two rounds and about 2x in the third, and the p95 commit at batch 100 is about 30 ms with `NORMAL` against about 14 ms with `OFF`; these are the commits that trigger a checkpoint, which `NORMAL` syncs. For comparison, durable mode (`FULL`) costs about 10x on single-record commits (about 0.5 ms median). Simulated disk only. |

## What would change this picture

- An independent review of the encryption design (T27), and OS keystore integration and a recovery story for lost keys (T22).
- An authenticated server (DRIP-007, DRIP-016): introduces a new boundary, a network
  one, and needs this document rewritten around it.
- Coverage-guided fuzzing of `Value::decode`, the envelope, the parser and
  whole-file open: closes the gap in T1 and T11.
- A power-loss test on real hardware, and one that observes LMDB's write ordering: closes the rest of T5.
- `cargo audit` and `cargo deny` in CI: starts on T18.

## Open questions for the owner

1. ~~Must v1 encrypt at rest?~~ **Decided 12 December 2026: yes.** Still open: is the visible metadata (T21) acceptable
   for the intended customers, and who reviews the design (T27)?
2. Should Driply set restrictive file permissions on files it creates (owner only)?
   It would help T15 on Unix and is a small change; it needs a decision on
   whether it may surprise applications that share the file on purpose.
