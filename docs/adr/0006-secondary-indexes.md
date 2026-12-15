# ADR 0006: Secondary indexes

Status: **Proposed and implemented** (15 December 2026). Two points need the owner's decision, see "Decisions for the
owner".
Spec: DRIP-003 (transactions), DRIP-004 (DriplyQL index selection), DRIP-002 (format)
Related: ADR 0003 (encryption), ADR 0004 (migrations), docs/threat-model.md T34

## Decision

A collection can declare an index on one field. Queries that filter or sort on that field then read only the matching
records instead of scanning the collection.

- **One entry per record.** An index entry is a storage key with an empty value:
  `0x11 | workspace | index id | encoded field value | record id`. Every record of the collection has exactly one entry
  in each index, including records where the field is missing, null, or of an unexpected type.
- **Same transaction.** The entry is written, moved or removed in the same write transaction as the record. A reader
  never sees one without the other, and an abandoned or failed transaction leaves neither. This is the same on redb,
  SQLite and LMDB because it uses only the storage trait.
- **Order.** Field values are encoded so that the byte order of the keys is the order DriplyQL's `sort` uses: missing,
  null, false, true, integers, floats, strings, bytes, lists, maps; equal values by record id. One index therefore serves
  equality, ranges and sorted reads.
- **Catalog.** The definition (field, state, build progress) is stored under `0x04 | workspace | collection id | index
  name`. Creating, finishing or dropping an index raises the catalog version.
- **Results never change.** The scan is the definition of a query's answer, including its errors. The planner uses an
  index only when the answer is certain to be the same (see "Planner").

## Format: a feature flag, not format version 2

The index adds two key namespaces (tags `0x04` and `0x11`) and nothing else. No existing key or value changes.

A build without index support that wrote to a file with indexes would change records without updating their entries,
and the indexes would silently go wrong. So such a build must refuse the file. The catalog already has the mechanism:
`meta/feature_flags`, where every build refuses a file with a bit it does not know. Bit 0 now means "this file declares
secondary indexes". It is set when the first index is declared and cleared when the last one is dropped.

Why this instead of format v2 with a migration:

- A file that never declares an index is byte-for-byte a v1 file, and 0.2.0-alpha builds made before this change still
  open it. With a version bump every file would have to be migrated, for no change in its content.
- A file that does declare an index is refused by older builds with "unknown feature flags", which is the protection a
  version bump would give.
- Dropping the indexes makes the file readable by older builds again.
- The v1 golden fixtures are untouched and still open. No migration step was written, so the first real use of the
  experimental migration framework (ADR 0004) is not spent on a change that does not need it.

The byte encoding of index values is frozen by a test with hand-written expected bytes
(`index::tests::value_encoding_is_frozen`), like the rest of the format. Changing it later does need a new flag or
version.

## What is indexed

- **Single field only**, a top-level field of a map record. A record that is not a map counts as having the one field
  `value`, as in DriplyQL. `id` and `_version` cannot be indexed (records are already ordered by id).
- **Every value type.** Strings and byte strings are indexed by their first 64 bytes. Longer values still work: the
  executor re-checks the rows, and sorts rows that share a 64-byte prefix itself. Lists and maps are indexed as "a list"
  and "a map" only.
- At most 16 indexes per collection, and one per field.

Left out: indexes over several fields, nested fields (`a.b`), unique indexes, indexes on list elements, partial
indexes, and statistics about how selective an index is.

## Building, dropping, checking

- `Db::create_index` declares the index and builds it over existing records in batches of 2,000, each its own
  transaction, so other writers get their turn. Progress (the last record id done) is stored with each batch.
- From the declaration on, every write maintains the index, but queries ignore it until it is complete (`building` →
  `ready`). If the process stops part-way, the index stays `building`; `Db::build_index` (CLI `index build`) continues
  from the stored progress. Nothing restarts it automatically.
- `Db::drop_index` removes entries in batches of 10,000. From the first batch on the index is `dropping`: not used,
  not maintained. An interrupted drop is finished by calling it again.
- `verify_index` / `Db::verify_indexes` (CLI `index verify`) compares an index with its records in both directions and
  reports records without their entry and entries without their record.
- Index entries count toward the logical size and the quota. A write refused by the quota changes neither the record
  nor the index.

## Planner

Index selection happens per execution, after binding parameters. A filter becomes an index range when:

1. it is one of the leading filters (before any other stage) and is `==`, `>`, `>=`, `<`, `<=` against a value, or
   `==`/`!=` against `null`;
2. every filter before it cannot fail: it is on `id` or `_version`, compares with `null`, or is on an indexed field
   that passes the next check;
3. the index shows that the field holds only values of the compared type, null, or nothing, in every record. This is two
   bounded reads. Without it a scan could fail on a record of another type that the index read would skip. When the
   check fails the scan is used and `explain` says why.

Several filters on the same field are combined into one range. With several candidate indexes the order of preference
is: a sorted read on the sort field's own range; the first equality filter; the first range filter; a sorted read of a
whole index. There are no statistics, so this can pick the less selective index.

Other uses:

- **`sort f | limit n`** directly after the filters reads the index of `f` in order and stops after `n` matches, if no
  leading filter can fail. Ties follow record id in both directions, as `sort` defines.
- **`count`** after filters that the range covers completely is answered from the index without reading any record.
- A range over several values is collected and read in id order, because that is the order a scan returns.
- Every row read through an index is still checked against all leading filters.
- **Bound.** An index read may look at `max_scan_rows` index entries. Past that the executor runs the scan instead, so
  an index never fails a query the scan would answer; the scan then gives the answer or the usual `quota_exhausted`.
  An index can answer a query whose scan would pass the bound.

## Encryption

Encryption at rest covers values, not storage keys (ADR 0003). An index puts field values into keys. In an encrypted
database the indexed field's values (the first 64 bytes of long strings) are therefore readable by anyone who can read
the file, together with which record has which value.

Decision taken here, to be confirmed by the owner:

- Creating an index in an encrypted database is **refused** unless the caller passes
  `IndexOptions::reveal_values_in_encrypted_file` (CLI `--reveal-values`). The error explains why.
- `Db::backup_with` refuses to turn a plaintext database that has indexes into an encrypted copy: those indexes were
  never approved for it. Drop them, copy, create them again with the option.
- Field names, index definitions and all non-indexed fields stay encrypted. Index names are visible, like collection
  names.

A test writes a known value, checks it is absent from the encrypted file, creates the index with the option, and checks
it is then present, so this limit cannot change unnoticed.

## Prepared-plan cache

`PlanCache` remembers the parsed form of a query text (bounded, 256 by default), so repeated queries are tokenized and
parsed once. The access path is chosen on every run and is **not** cached, because it depends on the parameter values
(their type, null or not) and on check 3 above, which reads data. A cache keyed on the catalog version alone would also
be unsafe: an abandoned write transaction can raise the version and a later one reuse the number for a different
catalog. Choosing the path costs one catalog read plus two bounded index reads per filter.

## Evidence

All on Windows x86_64, all three backends unless stated.

- Random model test (`driply-core/tests/index_model.rs`): writes, deletes, abandoned transactions, declare, build in
  steps of 1 to 3 records, drop in steps, reopen; with and without encryption. After every few steps each index is
  verified, read end to end and compared with an order written out in the test, and random ranges are compared with the
  model.
- Interrupted build: three committed batches and one uncommitted, close, reopen, write on both sides of the progress
  point, finish, verify.
- `verify` finds an entry removed and an entry added underneath the database.
- DriplyQL: every query of the random backend-differential test and of the SQLite-oracle test also runs on databases
  with an index on every field, and must give the same rows, count and errors as without. The unit reference-model test
  does the same against its model.
- Three deliberate bugs were introduced to see whether the tests notice: `>=` losing the equal value, old entries not
  removed on update, and the type check (3) skipped. Each was noticed: the first by the range unit test in `index.rs`, the second by four tests of
  `index_model.rs`, the third by the QL unit test on sorted reads over long strings. In the third case the
  differential tests did not get to run, because cargo stops at the first failing test binary, so it is not known
  whether they would have noticed it too.

## Cost

Measured at 100,000 records with 128 B values, durable commits, one Windows workstation, median of 3 runs (full output
in `docs/bench/index-100k-128b.txt`, table in the README):

- Queries that fit an index take about a millisecond or less instead of 0.4 to 1.6 seconds for the scan (redb: filter
  `==` returning 100 records 746 ms → 1.16 ms; top 10 by sort 1646 ms → 0.07 ms).
- Building the index over the existing records takes 14.1 s on redb, 6.2 s on SQLite, 2.8 s on LMDB. Each batch of
  2,000 records is its own durable commit.
- One index adds about 11 MiB to the SQLite and LMDB files (about 110 bytes per record for this data); the redb file
  did not grow because redb had already reserved the space.
- A one-record commit costs the same within measurement noise (the disk flush dominates). Writing 10,000 records in
  one transaction is slower with the index: about 2x on redb, 1.16x on SQLite, 1.4x on LMDB.

## What is not covered

- Tested on Windows only so far; CI on Linux and macOS has not run this branch.
- Power loss during a build or drop is not simulated. Both rely on the engine's atomic commit per batch, like everything
  else.
- No statistics, so no cost-based choice between indexes, and `explain` gives a bound, not an estimate.
- A long build holds no lock across batches, but each batch is a write transaction: writers wait for at most one batch.
- An index over a field with very many records of the same value makes updates of that value no slower, but a sorted
  read of that value walks its entries in id order.
- LMDB limits keys to 511 bytes. An index key is 13 bytes + up to 131 bytes of value + the record id, so with an index
  record ids on LMDB must stay under about 360 bytes (without an index: 498). Longer ones are refused by LMDB with
  `invalid_input`.

## Decisions for the owner

**Owner decision, 15 December 2026:** both recommendations accepted. (1) Indexes on encrypted databases stay refused unless the caller accepts revealing values per index (`--reveal-values`). (2) The feature flag is accepted instead of format v2.

1. **Encrypted databases:** keep "refused unless explicitly accepted" (built), forbid indexes on encrypted databases
   entirely, or invest in an index that hides values (possible for equality only, not for ranges or sorting).
2. **Feature flag instead of format v2:** accept, or ask for a version bump with a migration.
