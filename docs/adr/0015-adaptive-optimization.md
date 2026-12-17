# ADR 0015: Compound indexes, statistics, cost-based plans, `as_of`, and adaptive recommendations

Status: **Proposed, implemented** (17 December 2026). Implementer's proposal; not reviewed.
Spec: DRIP-004 (DriplyQL: index selection, prepared plans, explain with estimated cost, `as_of`), DRIP-015 (adaptive
optimization)
Related: ADR 0001 (cache size is a manual setting), ADR 0003 (encryption), ADR 0006 (secondary indexes, feature flags),
ADR 0011 (change feed and snapshots), threat model T34, T83–T85

## Why

After ADR 0006 the planner could use one single-field index, chosen by a fixed rule (the first equality filter wins).
That rule picks badly whenever the first filter is the weak one, it cannot serve `filter a == x | filter b > y` or
`filter a == x | sort b | limit n` with one index, and nothing tells the caller why a plan was chosen. DRIP-004 also
asks for prepared plans that are invalidated when the schema changes and for an `as_of` stage. DRIP-015 asks for local
statistics and recommendations that are applied only on request, with rollback and a regression gate.

## Decision

### 1. Compound indexes

- `Db::create_compound_index(collection, name, &[fields], options)` declares an index over 1 to
  `MAX_INDEX_FIELDS = 4` fields. `create_index` is the one-field case. Declaring, building in batches, restart after an
  interruption, `verify_index`, drop, and keeping entries in the record's own transaction are exactly as in ADR 0006.
- **Entry key:** `prefix | enc(v1) | enc(v2) | … | id`. No value encoding is a prefix of another, so concatenating them
  keeps tuple order, and the id at the end still breaks ties. A record that lacks any field (or holds a value of a kind
  that is not indexed) has no entry, as for single-field indexes.
- **Use by the planner:** equality on a leading prefix of the fields, then optionally one range (or `!=`) on the next
  field; or equality on a prefix and `sort` on the next field followed by `limit`, read in index order. Entries are
  grouped by their value prefix; within a group they are already in id order when the sort field is the last, else the
  group's ids are sorted. Long strings that the key stores truncated are compared on the record (as in ADR 0006).
- **Stored definition:** the existing JSON gains `"fields"` only when there are several, so one-field definitions are
  byte-for-byte what ADR 0006 wrote.

### 2. Statistics

Two kinds, under the new key tag `0x12` (`tag | workspace | index id u32 | part`):

- **Counters** (part 0): number of entries, a change counter, and per field the number of records holding each of 9
  value kinds. **Exact and write-through**: every write that changes index entries updates them in the same
  transaction (one more `put` per index touched per write transaction, cached in the transaction so repeated writes
  cost one). They also serve the planner's type-safety rule (ADR 0006: never use an index when a record holds a value
  the comparison would refuse, since the scan must report it) for every field of a compound index, without reading
  the index.
- **Analysis** (part 1): number of entries, the change counter at the time, number of distinct values per prefix, and
  up to 64 equi-depth bounds (encoded value keys). Computed by one key-only pass, automatically after a build and on
  demand with `Db::analyze_index`. It is a hint: an old analysis gives worse estimates, never a wrong answer.

Statistics are not charged to the storage quota (like index entries). Their values are stored as values, so the
encryption layer seals them; see T83.

**Format.** A database with such an index sets **feature flag bit 4** (`FEATURE_INDEX_STATISTICS`); builds that do not
know the bit refuse the file, because an older build writing records would leave the counters wrong and the planner
would then trust a wrong type check. Every index declared by this build keeps statistics, so in practice declaring any
index sets bits 0 and 4. An index declared by an older build has none; `analyze_index` adds them (counted inside one
write transaction) and sets the bit. Dropping the last such index clears it. The v1 golden fixtures are untouched and
open unchanged.

### 3. Cost-based choice

Cost is in "record reads": `SCAN_COST = 1` per record of the ordered scan, `FETCH_COST = 1` per record fetched through an
index, `ENTRY_COST = 0.1` per index entry read, `SORT_COST = 0.01` per id sorted.

- **Estimate of a range:** read up to `DIVE = 256` entries; if the range ends within that, the count is exact
  ("counted"). Otherwise from the analysis bounds, scaled to the current entry count; otherwise a guess of a quarter
  of the index.
- **Collection size** from any index's counters; without any, `max_scan_rows`.
- The scan's cost accounts for an early stop (`limit` with no sort): it reads about `limit × size / matches` records.
  An index read with `count` costs only entries. An ordered read stops after `limit / share-matching` entries.
- The cheapest plan wins; an index wins a tie. **The safety rules are never weighed:** a plan is a candidate only if its
  answer equals the scan's (type check from the counters, truncated values rechecked, `!=` and `null` as in ADR 0006).
  The differential tests check exactly that.
- `explain` lists every candidate with its estimate (counted or estimated), its cost, the reason any index was left
  out, and the chosen plan; `Output::access` says what ran ("scan", "index NAME", "index NAME (count)", …).

### 4. Plan cache

`PlanCache` (already caching parsed text) now also remembers the **access path** per query text plus the types of its
parameters. It is reused while the relevant ready indexes (names, fields, and the analysis's change counter) are the
same and the collection size is within ×1.25 (+16) of the size at choice time; otherwise it is chosen again. The
safety checks and the ranges (which depend on the parameter values) are recomputed on every run, so a remembered path
can be slower than a fresh choice, never wrong. `Output::plan_cached` reports a hit.

### 5. `as_of`

`as_of "<position>"` must be the first stage; the position is the 64 hex characters of a `FeedPosition`
(`position_text`). It is answered only when the answer is exact:

1. a `Snapshot` passed in `QueryContext::snapshots` whose feed head is the position: the query runs on it;
2. the position is the current feed head;
3. the change feed shows no put or delete in the collection since the position (bounded by `max_scan_rows` feed
   entries; beyond that `QuotaExhausted`).

Everything else is refused with a reason: the collection changed (the error names the record and commit), the feed is
off or trimmed past the position (`FellBehind`), the position is of another history (`Diverged`), or the query runs
inside a write transaction (its own changes are not in the feed yet). **Limit:** ADR 0011 keeps which records changed,
not their old values, so a past state is readable only while a snapshot taken at it is open (at most
`max_snapshot_ttl`, 10 minutes by default). Real time travel would need the feed to copy old values, which ADR 0011
rejected; that stays an owner decision.

### 6. Adaptive recommendations (DRIP-015)

- `adaptive::Workload` records, per query **shape** (the query with every value replaced by `?`), runs, errors,
  records read, rows returned, whether a scan or an index answered, and the last 256 latencies. At most 512 shapes;
  more are counted as dropped. It lives in memory and is passed in `QueryContext::workload`; nothing is written.
- `Workload::recommend(db, options)` proposes:
  - **an index** (leading equality fields, then a sort or range field) for shapes that ran at least 20 times, were
    mostly scans, and read more than 10 records per row returned; never one already covered by an existing index's
    leading fields. On an encrypted database it says the index would reveal the fields' values (T34).
  - **a cache size**: about the file size, a power of two, at least 32 MiB, at most the caller's memory budget or
    256 MiB without one. Not for LMDB (no cache setting). Evidence: at 10M records a 1 GiB redb cache moved the p50 of
    a point read in an open snapshot from 81.5 µs to 13.6 µs (`docs/bench/10m-128b.txt` against
    `docs/bench/10m-128b-redb-cache1024.txt`).
- **Nothing changes automatically.** `adaptive::apply` declares the index and writes the journal entry in one
  transaction, then builds it; on an encrypted database it requires `reveal_values_in_encrypted_file`. A cache size is
  only recorded: per ADR 0001 the cache stays a manual setting, so the caller reads `tuned_cache_bytes(db)` and passes
  it at the next open.
- **Rollback:** `adaptive::rollback(db, id)` drops the index (if it is still the one created) or withdraws the cache
  size, and marks the journal entry. The journal is stored as the agent checkpoint `driply.tuning`, so it is
  transactional, encrypted like other values, and survives reopening.
- **Gate:** `apply_checked(db, rec, options, gate, replay)` runs the caller's replay before and after applying and
  rolls back when a shape's p99 rises above `before × 1.10 + 200 µs`, errors increase, or the change adds more bytes
  than `max_extra_bytes` (write amplification). Memory is gated by the cache cap. A cache change cannot be gated in
  place (it needs a reopen): `apply_checked` refuses it, and `compare` is public for the caller's own reopen-and-replay.

## Tests

| Claim | Test |
|---|---|
| Compound and single indexes, declared before or after the data, after random puts, deletes, abandoned transactions and rebuilds: entries, tuple order, prefix ranges, counters per field and the type check equal a model; flags `0x11`; on every backend, plain and encrypted | `driply-core/tests/index_model.rs` |
| Random queries agree with SQLite on every backend, without indexes, with single indexes, and with single plus three compound indexes (encrypted for 3 seeds of 8), each also run twice through a plan cache | `driply-ql/tests/differential.rs` |
| Random inputs agree across backends and with an indexed copy (four compound indexes) and, for an eighth of the inputs, an encrypted indexed copy | `driply-ql/tests/backend_differential.rs` |
| Equality-then-range, sort with limit and count through a compound index read only the matching records, equal the scan, on every backend plain and encrypted; the planner picks the selective index whatever the filter order and says why; a type check on a later field; estimates from the analysis; plan-cache hits and invalidation; `as_of` routes and refusals; recommendations, apply, rollback, journal after reopen, cache size, the gate rejecting extra bytes and a p99 regression, consent on an encrypted database, bounded workload | `driply-ql/tests/adaptive.rs` |
| An index declared without statistics (as an older build writes it) is planned without them, and `analyze_index` counts it, sets bit 4, and from then on writes keep the counters | `index::tests::analyze_index_adds_statistics_to_an_index_without_them` |

## What is not covered

- **No benchmark of the write cost** of the counters (one extra put per index per write transaction) or of compound
  indexes; the differential tests check correctness only.
- **The cost constants are not calibrated** against measurements per backend; they are round numbers that order plans
  sensibly in the tests.
- **No power-loss test**: counters ride in the record's transaction like index entries, which the existing crash tests
  cover; there is no new migration.
- **Statistics of an index declared by an older build** stay missing until `analyze_index` runs; such an index is
  planned with the guess and the slower type check.
- **The workload is per process** and lost on close; recommendations from a short run may not represent the real load.
- Windows 11 only, like the rest of the round.

## Decisions for the owner

1. **Every new index keeps statistics, which sets feature bit 4** and makes the file unreadable by builds from before
   this change. Recommended: accept (as for bits 0 and 1). Alternative: statistics only on request.
2. **Cache ceiling without a budget: 256 MiB.** Recommended: accept; callers on small devices should pass a budget.
3. **Tuning journal as the agent checkpoint `driply.tuning`.** Recommended: accept; it reuses a transactional,
   encrypted store. Alternative: a dedicated catalog entry.
4. **Cost constants and thresholds** (`ENTRY_COST` 0.1, dive 256, 20 runs, 10 reads per row, p99 ×1.10 + 200 µs).
   Recommended: keep until a benchmark calibrates them.
5. **`as_of` stays exact-only** (snapshot, unchanged collection, or current). Real time travel needs old values in the
   feed, which ADR 0011 rejected. Recommended: keep.
