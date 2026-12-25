# ADR 0014: Compression

Status: **Proposed, implemented** (17 December 2026). Implementer's proposal; not reviewed.
Spec: DRIP-014 (intelligence compression), DRIP-002 ("no mandatory compression for small hot records"; "large blobs
use optional content-addressed storage"), DRIP-006 ("quantization optional; measure quality and memory")
Related: ADR 0001 (storage backend, Run C), ADR 0003 (encryption at rest), ADR 0004 (formats), ADR 0006 and 0011
(feature flags), ADR 0008 (search), threat model T80 to T82

## Why

At 10 million records of 128 bytes, a redb file is 2.5 times the logical data (430 bytes per record) against 1.2 for
SQLite (`docs/bench/10m-128b.txt`). Agent memory is mostly text, which compresses, and much of it repeats (the same
tool output, the same document attached to many records). DRIP-014 asks for lossless compression, content hashes
scoped to authorization domains with the bytes verified on a hash match, delta chains with bounded depth, and
optional quantized vectors, each measured against the uncompressed baseline.

Before deciding anything, the first question was **where redb's space goes**. Compression only shrinks the values;
if the overhead is elsewhere, it is the wrong tool.

## Findings: where a redb file's space goes

Measured with `crates/driply-bench/examples/redb_footprint.rs`, which loads records exactly as `driply-bench` does
(1,000 per durable commit, 16-byte keys), closes the database, opens the file with redb directly, prints redb's own
accounting (`WriteTransaction::stats`), then compacts it. One run each, Windows 11, 17 December 2026. "Logical" is
what the storage quota counts: keys plus stored values, 172 bytes per record for 128-byte values.

| Load | File / logical | Bytes in keys and values | Branch and other metadata | Free space inside allocated pages | Never allocated (end of file) | Leaf fill | After `compact(Maximum)` |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1M x 128 B, keys spread | 1.66 | 60% | 4% | 30% | 6% | 65% | **1.12** |
| 1M x 128 B, keys in order | 1.66 | 60% | 4% | 3% | 33% | 92% | 1.11 |
| 3M x 128 B, keys spread | 2.21 | 45% | 3% | 23% | 29% | 64% | **1.11** |
| 1M x 512 B text, keys spread | 2.05 | 49% | 2% | 21% | 28% | 69% | 1.08 |
| 100k x 4 KiB, keys spread | 2.76 | 36% | 1% | 36% | 27% | (one value per page) | **2.00** |

(Percentages are of the file. redb's "fragmented bytes" covers free space inside pages and free pages; the table
splits it into the part inside allocated pages and the unallocated tail.)

What this says:

1. **The value envelope is not the problem.** Of the 172 logical bytes, 13 are envelope and value header (schema 2
   bytes, record version 8, value tag and length 3) and 29 are the key (tag 1, workspace 8, collection id 4, record
   id 16). redb's own per-entry and branch overhead is 2 to 4% of the file.
2. **Random key order leaves leaves two-thirds full.** A B-tree that splits a full page in two settles around 65 to
   70% fill when keys arrive in random order, as they do in the benchmark (and as ids from hashes or UUIDs do).
   Inserting in key order fills leaves to 92%.
3. **The file grows in large steps.** redb extends the file by whole regions, so right after growing, much of the
   file has never been used: 29% at 3M records. The 1M and 3M files are both exactly 1,140,854,784 bytes after a
   512-byte load; the 10M benchmark caught the file shortly after such a step. This explains why the ratio jumps
   from 1.66 at 1M to 2.5 at 10M instead of staying flat.
4. **Values just over a page double.** A 4,096-byte value plus envelope and header is about 4,120 bytes, more than
   one 4 KiB page, so each gets an 8 KiB page. Compaction cannot fix this (2.00 after compaction); compression
   can, for values that compress below the page.
5. **Compaction fixes 2 and 3.** redb's `compact(Maximum)` packs partly filled pages and truncates the file: 1.11 to
   1.12 times the logical bytes for 128-byte records, **better than SQLite's 1.22**. It needs no open reader or
   writer and leaves pages full, so the next random inserts split pages again until the tree settles.

So the answer to "why 2.5x" is mostly page fill and file growth, not encoding overhead. Two things follow: offer
compaction (decision 7), and compress values (decisions 1 to 4), which is what helps text and values near a page.

## Decision

### 1. Value compression in the record envelope, per collection, opt-in

- **Where:** in `driply-core`, in the stored form of a **record** value. The stored form gets a second envelope
  schema next to the existing one:

  ```text
  schema 1 (unchanged):  [0001][record version u64][Value bytes]
  schema 2, inline:      [0002][record version u64][01][dictionary id u32][length u32][zstd frame]
  schema 2, shared:      [0002][record version u64][02][content hash, 32 bytes]
  ```

  Keys do not change, so ordering, scans, indexes and the change feed are untouched. The record version stays
  readable from the header without decompressing (compare-and-set needs only that).
- **Per collection, off by default** (`WriteTxn::set_compression(collection, Some(Compression { .. }))`), as
  DRIP-002 asks ("no mandatory compression for small hot records"). Settings: zstd level (1 to 19, default 3),
  `min_bytes` (values whose encoding is shorter are stored as they are; default 64), an optional dictionary, and
  an optional sharing threshold (decision 3). A value is stored compressed only if that is smaller; otherwise
  schema 1. Values larger than 64 MiB (`MAX_UNPACKED_BYTES`) are stored as they are.
- **Existing records keep their form** until written again or rewritten by `Db::recompress(collection, batch)`, which
  rewrites one batch per commit, does not change versions, index entries or the change feed, and can be
  interrupted. Turning compression off for a collection (`None`) only stops compressing new writes.
- **Records only.** Events, checkpoints, tasks, index entries and the change feed are not compressed: events are
  append-only and usually small, and an index entry's value is part of its key. Owner question 8.
- **Codec: zstd** (the C library through the `zstd` crate), behind the `compression` cargo feature of
  `driply-core`, **off by default** so the default build stays pure Rust (ADR 0002). `driply-bench` turns it on.
  Pure-Rust alternatives were considered: `lz4_flex` (in the lock file already) compresses less and has no
  trained dictionaries; `ruzstd` decodes only. Owner question 2.
- **Dictionaries** (`Db::train_dictionary(collection, samples, max_bytes)`): zstd trains on records of the
  collection and the dictionary is stored as a value under its collection (`tag 0x51 | workspace | collection id |
  dictionary id`). A dictionary is never changed and its id never reused (a counter only grows), so the decoded
  forms are cached per database handle. A dictionary keeps verbatim pieces of the records it was trained on,
  after those records are deleted (threat model T81); `Db::drop_unused_dictionaries` removes the ones no setting
  or stored value uses. Small records gain most from a dictionary; measured below.

### 2. Compress, then encrypt

Compression runs in core, before the storage layer seals the stored form (ADR 0003). The other order would be
useless: ciphertext does not compress.

**The trade-off** (threat model T80): the length of a sealed value is visible in the file (T21: value sizes are
accepted metadata). Without compression it shows the value's length. With compression it shows how well the value
compresses, which depends on its content. Someone who can read the file **and** get their own text written into the
same value as a secret (a record that mixes their input with a secret, as in the CRIME and BREACH attacks on
TLS and HTTP) can guess the secret piece by piece by watching the stored length change. Across records, a trained
dictionary carries the same signal: how well an attacker's record compresses depends on what the dictionary learned
from other records. Sharing (decision 3) tells whoever can write a value and watch the file or the quota whether the
same value already exists in that collection.

What limits it: compression is off unless turned on per collection; the dictionary and the sharing are per
collection, so the signal stays inside one authorization domain; the hashes in storage keys are keyed with a secret
that is itself sealed (decision 3), so the file alone does not confirm guesses offline. What does not: a collection
that mixes attacker-controlled text and secrets in one record should not be compressed, and this cannot be checked
by the database. Owner question 4 (allow on encrypted databases with documentation, or require an explicit
acknowledgement as indexes do).

### 3. Shared values: content hashes scoped to a collection

- With `share_min_bytes: Some(n)` (at least 256), a value of at least `n` encoded bytes is stored **once per
  collection** under `tag 0x52 | workspace | collection id | hash`, with a reference count, and each record holding
  it stores only the 32-byte hash. The shared value itself is compressed (or stored as is if that is smaller).
- **The hash** is HMAC-SHA-256 keyed with a random 32-byte key kept in the catalog (`meta/dedup_key`, a value, so
  sealed in an encrypted database), over the collection id and the value bytes. Without the key, the storage keys
  do not reveal which content they are; with a plain SHA-256 anyone could confirm a guess from the file alone.
- **Bytes are verified on a hash match** (DRIP-014): before a record points at an existing shared value, the stored
  value is decompressed and compared with the new one. A mismatch (which would need an HMAC-SHA-256 collision) stores
  the new value inline instead.
- **Scope is the collection**, the unit Driply's allow-lists work on (MCP, Studio). Two collections never share
  storage, so deleting everything in one never depends on the other, and the existence signal (T80) does not cross
  collections. Sharing across a whole workspace would save more; owner question 5.
- **References are transactional.** The count changes in the same transaction as the record, and a shared value goes
  away in the same commit as its last reference. DRIP-002's "deferred garbage collection" is not needed. The quota
  counts the shared value once and each reference as its small stored form.

### 4. Delta chains for revisions: designed, not built

The core keeps only the **current** version of a record; there is no revision history to store as deltas
(DRIP-010: "historical retention requires an explicit versioning design; do not confuse MVCC snapshots with durable
history"). Building history only to compress it is out of scope here. When history is designed, the proposal is:

- revision n stored as a zstd frame compressed against revision n-1 as a raw dictionary ("reference prefix"), schema 2
  kind 3, `[base revision u64][length u32][frame]`;
- **a full copy every 8 revisions** (bounded chain: reading any revision decompresses at most 8 frames);
- deleting a base revision rewrites the next one as a full copy in the same transaction;
- the same compress-then-encrypt order and the same per-collection scope.

Owner question 6.

### 5. Quantized vectors in `driply-search`, opt-in

Two exact engines next to `Exact` (32-bit floats), chosen by `VectorConfig::engine`:

- `ExactInt8`: each vector scaled to length 1, then to signed bytes with one scale per vector (1,028 bytes per
  1,024-dimension vector instead of 4,096). The query stays in floats.
- `ExactBinary`: one bit per dimension (128 bytes), compared by Hamming distance.

Both compare the query with every vector, like `Exact`, are pure Rust, and use the same snapshot, revision, ACL and
recheck machinery (the shared search tests run on both). The default stays `Exact`. Recall measured below; the
two-level "binary first, re-rank with int8" variant is measured but not built as an engine (owner question 7).

Semantic summaries (DRIP-014: "derived records linked to originals, never automatic destructive replacements") are
not part of this: they need a model, which core does not have. Nothing here replaces or deletes a record.

### 6. Format: feature flag bit 3, not format version 2

As for indexes (ADR 0006) and the change feed (ADR 0011): turning compression on, or training a dictionary, sets
**feature flag bit 3** (`FEATURE_COMPRESSION`). Every build that does not know the bit refuses the file ("database
uses unknown feature flags 0x8"), which is what every 0.2.0-alpha build so far does. A build of this version
**without** the `compression` cargo feature also refuses it, with a message that names the feature. New key tags:
`0x50` settings, `0x51` dictionary, `0x52` shared value; meta keys `dedup_key`, `next_dictionary_id`.

- A file that never turns compression on stays byte-for-byte a v1 file; the golden fixtures are untouched, open, take
  compression and give it back (`golden_fixtures_take_compression_and_give_it_back`).
- `Db::remove_compression(batch)` turns it off everywhere, rewrites every packed record in its plain form, deletes
  settings, dictionaries, shared values and the key, and clears the bit, so older builds read the file again.
  Interruptible; refused if someone turns compression on again meanwhile.

### 7. Compaction: `Db::compact`

`Db::compact(&mut self)` runs redb's `compact(Maximum)` until it has nothing left to do and returns the file size
before and after; `None` on SQLite and LMDB (`Backend::compact`, default "not supported", forwarded by the
encryption layer). It fails, rather than waits, while a snapshot of the handle is open. It is an explicit call, not
automatic (owner question 9).

## Measurements

See `docs/bench/compression-1m.md`. 1M x 1 KiB text documents on redb (25 December 2026, one run each): zstd 3 stores 39% fewer bytes per record and zstd with a trained dictionary 63% fewer; the file stays at 2.28 GB with zstd alone (it does not cross a redb growth step) and halves to 1.14 GB with the dictionary. Load rate is unchanged by compression, reads and scans are faster, and encryption costs about a quarter of the load rate. SQLite, LMDB, repetitions and the footprint after compaction are still to do. int8 vectors keep 97.6 to 97.8% recall@10 at a quarter of the memory; binary alone 37 to 44%; binary with int8 re-ranking of 10 x k matches int8 (synthetic vectors only).

## Tests

`crates/driply-core/tests/compression.rs`, every backend (redb, SQLite, LMDB), plaintext and encrypted:

- **Round trip** (`values_round_trip_compressed_shared_and_with_a_dictionary`): values of every shape (empty,
  small, text, random bytes that do not compress, 100 KB of zeros, maps, lists), compressed, shared and with a
  trained dictionary, read back equal through `get`, paged `scan`, a snapshot and after reopening;
  `remove_compression` then gives plain stored forms and the same values.
- **Random model** (`random_model`, 400 operations x 2 seeds per case): puts, conditional puts (both outcomes),
  deletes, rolled-back transactions, settings changes, `recompress` with random batch sizes, dictionary training and
  `drop_unused_dictionaries`, reopening; checked against a plain map after every 50 operations. At the end every
  record is deleted and **no shared value is left and the quota's byte count is back where it started** (reference
  counts and quota accounting exact).
- **Indexes and versions** (`compressed_records_keep_indexes_versions_and_conditional_puts_right`): an index over
  shared, compressed records verifies clean before and after updates and deletes.
- **Damaged stored forms** (`damaged_compressed_values_are_errors_not_panics`): each kind of stored form (inline,
  shared, with a dictionary) is truncated at every header boundary, bit-flipped at random, given lengths of 0, 1, the
  limit plus one and 4 GiB, an unknown dictionary and an unknown kind, written **through the storage layer** (so
  under encryption too). Reads, scans and overwrites return `corruption` (or, for a flip inside the data, possibly
  a value) and never panic; more than 30 forms per case are refused. A damaged, truncated or missing shared value or
  dictionary is an error.
- **Flag** (`a_file_stays_v1_until_compression_is_turned_on_and_can_go_back`): refused settings do not set the bit;
  no compressed form, setting, dictionary or shared value is left after `remove_compression`. Without the cargo
  feature, `a_build_without_compression_refuses_a_file_that_uses_it`.
- **Backups** of compressed databases into encrypted and plaintext copies read the same.
- **Decoder fuzzing**: `fuzz_the_decoder` (deterministic, up to 30,000 inputs: random bytes, mutated and truncated
  frames, foreign bytes under a valid header, random shared values and dictionaries; each under `catch_unwind`) and
  `a_zip_bomb_is_refused_by_the_length_limit` (a frame under 64 KiB that would expand to 64 MiB + 1 KiB). Coverage-guided target
  `fuzz/fuzz_targets/value_unpack.rs` (needs nightly; not run here).
- **Compaction** (`compact_shrinks_a_redb_file_and_keeps_the_data`): more than halves a redb file after deletes,
  plaintext and encrypted, values unchanged after reopening; refused while a snapshot is open; `None` elsewhere.
- Unit tests freeze the stored settings form and check that the decoder refuses a frame that declares more or less
  than the stored length, before allocating.
- `driply-search`: unit tests for both quantized engines; the whole search suite (ACL, recovery, encryption,
  sealed snapshots) now runs on `ExactInt8` and `ExactBinary` as well.

## What is not covered

- Delta chains (decision 4) and semantic summaries: not built.
- Events, checkpoints and tasks are never compressed.
- Coverage-guided fuzzing of the decoder: the target exists, it has not run (needs nightly and libFuzzer).
- zstd is C. Its decoder is fuzzed continuously upstream (OSS-Fuzz), but a memory-safety bug there is outside what
  `forbid(unsafe_code)` in core protects (T82).
- The compression-ratio side channel (T80) is documented, not prevented.
- Quantization recall is measured on synthetic vectors; the real-embedding corpus of
  `docs/bench/search-real-embeddings.md` was not on this machine.
- Only Windows was run.

## Decisions for the owner

1. **Feature flag bit 3 instead of format v2** (as for indexes and the feed). Recommended: accept.
2. **zstd through C, behind a cargo feature that is off by default in `driply-core`.** Recommended: accept, and turn
   the feature on in the CLI, the C ABI and the Python and Node packages (they already build C for SQLite), so files
   written by one are readable by the others. Alternative: pure-Rust `lz4_flex`, smaller gains, no dictionaries.
3. **Defaults:** level 3, `min_bytes` 64, no dictionary, no sharing. Recommended: accept.
4. **Compression on encrypted databases** (T80): allowed per collection with this documentation, or refused unless
   an option acknowledges the side channel (as indexes do with `reveal_values_in_encrypted_file`). Recommended:
   allow; value lengths are already accepted metadata (T21) and compression is opt-in per collection.
5. **Sharing scope: one collection.** Recommended: accept. Alternative: the whole workspace.
6. **Delta chains wait for a revision history design** (DRIP-010); when built, a full copy every 8 revisions.
   Recommended: accept.
7. **Quantized vectors opt-in, default stays 32-bit floats.** Recommended: accept; consider `ExactInt8` the
   memory-saving choice (it keeps recall high, measured below) and do not recommend `ExactBinary` alone.
8. **Records only**, not events or state. Recommended: accept for now.
9. **Compaction is an explicit call** (`Db::compact`), not automatic. Recommended: accept, and add a CLI command
   (`driply compact`, not built here).
