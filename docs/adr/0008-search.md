# ADR 0008: Search (documents, chunks, indexes, and what reaches the disk)

Status: **Proposed by the implementer, 15 December 2026; second round 16 December 2026** (see "Second round").
Built and tested as described. Owner decisions so far are recorded at the end; the others are open. Nothing here was reviewed by a search or security specialist.
Spec: DRIP-006 (search and Grephi), DRIP-005 (memory and context: index lag, stale index deletion), DRIP-001
(`driply-search` is optional; core never imports it), DRIP-008 (security)
Related: ADR 0001 (redb), ADR 0002 (C/C++ toolchain), ADR 0003 (encryption at rest), `docs/threat-model.md` T40, T41
Code: `crates/driply-search`

(Numbers 0006 and 0007 are left to branches written at the same time.)

## Question

How does Driply offer keyword, vector and hybrid search without making the search index a second source of truth,
without ever returning a record the database would not return, and without leaking an encrypted database's content
through index files?

## Decision in short

1. **The database is the only source of truth; a search index is derived data.** It can be deleted at any time and
   is refilled from the records.
2. **Documents are ordinary records with a fixed shape, and their chunks and embeddings live inside the record.**
3. **Every document write also appends an outbox event, in the same transaction.** An index worker follows the outbox,
   applies changes, and stores its position (the watermark) together with the index data.
4. **Every search result is read back from the database before it is returned.** The index only proposes candidates.
5. **Two index kinds, each behind a small trait and a cargo feature**: keyword (Tantivy, or a built-in in-memory
   index) and vector (USearch, or a built-in exact index). The crate builds and works with either, both or neither.
6. **For an encrypted database the index is never written to disk in readable form.** It is held in memory and saved
   as sealed snapshots, under a key that is itself stored inside the encrypted database.

## Document and chunk schema

A document is one record in a collection the application chooses (any name not starting with `_search`). DRIP-006
lists the fields; this is how each is stored.

| DRIP-006 field | Stored as | Notes |
|---|---|---|
| doc_id | the record ID | |
| workspace | the database's workspace | one index belongs to one database |
| canonical_uri | `uri`, optional text | not interpreted; Grephi owns canonical URLs |
| content_hash | `hash`, optional text | supplied by the caller, not computed or interpreted here |
| revision | `rev`, integer | assigned by `put_document`: the outbox sequence number of the write |
| language | `lang`, optional text | recorded, not yet used (see "Not covered") |
| ACL | `acl`, list of principal names | `*` means anyone who may read the collection; empty means nobody but a full-access caller |
| text_ref | `text_ref`, optional text | pointer to content kept elsewhere |
| (text) | `text` | the text that is searched; may be empty |
| fetched_at | `fetched_at`, optional integer | |
| chunks | `chunks`, list of `[start, end, vector]` | byte offsets into `text`; vector as little-endian 32-bit floats |
| embedding model | `model`, text | required when there are chunks |
| dimensions | `dims`, integer | |
| (free data) | `meta`, any value | carried, not searched |

**Why the revision is the outbox sequence number, not the record's own version.** A record's version restarts at 1
when a record is deleted and created again. Then an index entry for the old text and the new record could carry the
same number, and the re-check could not tell them apart. The outbox sequence grows with every document write in the
database and never repeats.

**Why chunks are inside the document record, not separate records** (DRIP-006 says "chunk records"). A document and its
chunks then cannot disagree, one read re-checks a hit, and a rebuild needs no join. The cost: changing only the ACL
rewrites the vectors too, and a very long document becomes a large record (384 dimensions cost about 1.5 kB per
chunk). Separate chunk records are the likely next step for long documents; the index traits do not depend on where
chunks are stored.

**Embeddings are stored in the database, not only in the index.** Driply ships no model: the application computes
embeddings (trait `Embedder`) and stores them with the document. So losing the vector index never means paying for
embeddings again. `HashEmbedder` (hashed words, no model) exists for tests and benchmarks only.

**Deduplication** ("without collapsing distinct ACLs or source identities") is not implemented. `content_hash` is
stored so a later step can group equal content; each document keeps its own ACL and ID.

## Index consistency

**Outbox.** `put_document(tx, collection, doc, now_ms)` and `delete_document(tx, collection, id, now_ms)` write the
record and append an event to the stream `_search_outbox` in the caller's transaction. The event names the collection
and the ID and carries the time; it does not contain the content. A document written past these helpers (a plain
`put`) has no event and is not indexed until the next rebuild; a record in an indexed collection that is not a
document is skipped and counted.

`driply-core` has no general change feed today, so this crate uses an event stream it writes itself. This is the
"outbox event" DRIP-006 asks for; it is not a scan-based catch-up. A scan is used only to rebuild.

**Worker.** `SearchIndex::sync` (or the `Worker` thread that calls it) reads events after the lowest watermark, in
batches. For each changed document it reads the *current* record from the same snapshot as the events and upserts it,
or deletes it if the record is gone. Applying a change twice gives the same result, so replaying after an interruption
is safe. Each index stores its watermark with its data in one atomic step (Tantivy: the commit payload, replaced with
`meta.json`; the crate's own snapshot files: inside the file, which is written under a temporary name, synced and
renamed).

**Watermarks and lag.** Each index has a searchable watermark and a durable one. Every search response carries the lag
measured in the same database snapshot as the re-check: events not yet searchable, whether an index is being
rebuilt, and when the oldest pending change was written. `SearchRequest::strict()` catches the index up inside the
call before searching.

**Saving.** A Tantivy index on disk is durable at every batch. The vector index, and the sealed keyword snapshot, are
rewritten whole when saved, so they are saved every 100,000 events while catching up, at most every 30 seconds when
caught up, and when `flush` is called or the worker stops (all configurable). What was not saved is replayed after a
restart, because the outbox is only trimmed up to the lowest *durable* watermark of every index registered for the
database.

**Rebuild.** An index is refilled from the records, not from events, when it is new against a trimmed outbox, damaged
or unreadable, written for another database or another configuration (other collections, model or dimensions), ahead
of the database (the database was restored from an older backup), or when asked (`rebuild`). The watermark is read
before the scan; changes committed during the scan are either seen by it or replayed after it. While a rebuild runs
the index is marked "rebuilding", durably: an interrupted rebuild starts again.

**Known limit.** If the database is replaced by an older backup and then written to until its outbox head passes the
index's watermark before the index is opened, the index cannot notice. Results are still re-checked, so nothing
forbidden or deleted is returned, but documents may be missing from results. After restoring a backup, call `rebuild`.
The same applies to a database opened with `Durability::NoSync` whose process is killed: redb then drops recent
commits, which is a database going back in time. Databases with the default durable commits are not affected.

## Query path

`search(db, request, access)`:

1. takes one read snapshot of the database;
2. asks the keyword index (BM25) and/or the vector index (cosine similarity) for `limit x oversample` candidates,
   already filtered inside the index by collection and by ACL principal;
3. for hybrid requests combines the two rankings by reciprocal rank fusion (`1 / (60 + rank)`, summed);
4. reads each candidate from the snapshot and keeps it only if the record exists, is a document, has exactly the
   revision that was indexed, and `access` permits it under the ACL stored in the record now;
5. if too few survive and the indexes may hold more, asks for four times as many candidates and repeats;
6. returns the documents as read from the snapshot, with the lag.

The filter inside the index (step 2) saves work. Step 4 decides. A test replaces both indexes with ones that return
forbidden, deleted, never-existing and wrong-revision candidates and ignores every filter; only the legitimate document
comes back.

The caller's text is split into words and nothing else: it is never parsed as a query language, so it cannot name
index fields. Ranking is deterministic for fixed inputs (ties are broken by collection and ID).

`Access` (principals, collections) is filled in by the embedding application, later by the server after it has
authenticated the caller. Inside one process it is not a defence against the process itself.

**Ties.** Two indexes built separately from the same records give the same scores. When several documents have
exactly the same score as the last one that fits in the answer, which of them are returned can differ between two
builds with Tantivy (it writes with several threads, so the internal order of documents differs). The same index
gives the same answer to the same request. Tested in `two_separately_built_indexes_give_the_same_answers`.

## Engines, footprint and licences

Versions checked on crates.io on 15 December 2026.

| Feature | Dependency | Licence | Adds (crates, beyond the 31 of a no-feature build) | Compiler needed |
|---|---|---|---|---|
| (none) | built-in keyword index (BM25 in memory) and exact vector index | this project | 0 | Rust only |
| `tantivy` | Tantivy 0.27.0, without default features, with `mmap` and `lz4-compression` | MIT | 110 | Rust only |
| `usearch` | USearch 2.26.6 (pulls `cxx`, `cc`, `numkong`) | Apache-2.0 | 23 | C++17 |

All added crates carry permissive licences (MIT, Apache-2.0, Unlicense, Zlib, BSD-2-Clause, Unicode-3.0, or a choice
among them; one offers MPL-2.0 as one of three options). No copyleft-only licence. `cargo audit` was not run on this
branch's lock file (see threat model T18).

Tantivy's default features would add zstd, which is C code; they are switched off, so the Tantivy build stays free of
C. Stemming and stop words are also off: text is split on non-alphanumeric characters and lower-cased, the same for
every language.

**USearch build.** It compiled and its tests ran on this Windows machine (MSVC 14.44, see ADR 0002). Linux and macOS
were **not built here**; the CI job that builds the workspace with all features on the three systems will show it. If
USearch fails somewhere, the exact vector index is the fallback and nothing else changes: it is the same `VectorStore`
with another engine behind it.

**Approximate means approximate.** USearch may return fewer results than asked although more exist (seen in a test
with 200 identical vectors). The query path therefore does not take a short answer from an approximate index as
"nothing more" until asking for more gave nothing more.

## Encryption at rest

An index holds the words of every document, their IDs, ACL principals and vectors. For an encrypted database (ADR
0003) a readable index would undo the encryption. Decision:

| Database | Index directory configured | What is on disk |
|---|---|---|
| plaintext | yes | plain files: Tantivy's own under `keyword/`, and `vector.snap` |
| encrypted | yes (default `Protection::Auto`) | **sealed snapshots only**: `keyword.sealed`, `vector.snap` |
| either | no, or `Protection::MemoryOnly` | nothing; the index is refilled at every start |

There is no setting that writes a readable index for an encrypted database. The first version had one
(`Protection::PlaintextEvenIfEncrypted`); it was **removed by owner decision on 16 December 2026**, together with
the test that showed it leaking. A test now fails to compile if a protection setting is added without a test of
its own. Readable index files found in the directory (left by an index of a plaintext database) are deleted when
the encrypted database's index opens there (tested).

**Owner decision, 16 December 2026: sealed snapshots, with the index key stored inside the database, are
accepted for v1.**

**Sealed snapshot.** The index is held in memory (Tantivy in a RAM directory). Saving collects all of its files into
one byte string and seals it with XChaCha20-Poly1305 (the cipher of ADR 0003) under a random 256-bit index key. The
authenticated data names the kind of snapshot, so a keyword snapshot offered as a vector snapshot is rejected. A
snapshot that fails authentication, or a readable one found where a sealed one belongs, is discarded and the index
refilled.

**The index key** is generated when the index is first opened and stored as a record in the database (collection
`_search_meta`). The database's own encryption protects it: whoever can open the database can read the index, and
nobody else. No change to `driply-core` was needed. `rekey` of the database does not affect it; `backup_with` copies
it into the backup.

**What a sealed index still shows** to someone who can read the directory: that an index exists, the sizes of the two
files (roughly, how much text and how many chunks there are) and when they change. Unlike the database file itself
(T21), document IDs and collection names are *not* visible.

**Costs.** The whole keyword index is in memory, not memory-mapped, and every save rewrites the whole snapshot. See
the measurements. A streaming, block-wise encrypted directory for Tantivy would avoid both and is the natural next
step if sealed indexes grow large.

**Plain files are not owner-only.** The crate's own snapshot files are created owner-only (T31). Tantivy creates its
files itself, so they inherit the directory's permissions. The directory should be private.

**Deleted text lingers in plain index files** until Tantivy merges the segment that held it. The text itself is not
stored in the index and word positions are not recorded, but the words of a deleted document remain recoverable from
the files for a while.

## Measurements

See `docs/bench/search-100k.md` for the numbers and how they were taken. In short, at 100,000 synthetic documents
(200,000 vectors of 384 dimensions) on one busy workstation: queries take a few milliseconds (p95 under 10 ms) with
Tantivy and USearch; the index is about 350 MiB, nine tenths of it vectors; filling USearch takes 6 to 10 minutes
against 5 seconds for the exact index; and USearch found only 45% of the true ten nearest documents on this
synthetic data. That last number means USearch must not be relied on before its recall is measured with real
embeddings. 1,000,000 documents were not attempted.

**Real embeddings (second round)**, `docs/bench/search-real-embeddings.md`: 22,306 Thai and English Wikipedia
chunks embedded with bge-m3 (int8 build, 1024 dimensions), 1,679 queries. USearch found 93.3% of the true ten
nearest with the first version's settings and **98.6% after raising the search expansion from 64 to 256** (now the
default; about 3 ms more per query). Denser graphs reach 99.5–99.9%; half precision loses nothing measurable and
halves memory; 8-bit stops at about 92.5%. Exact search: 11 ms per query at 22k vectors, 59 ms (p95 99 ms) at
200k. The 45% of the synthetic run came from random vectors, which have no real neighbours. Recommendation: exact
stays the default; USearch above about 100,000 chunks.

## Second round (16 December 2026)

**Thai word segmentation.** Keyword text (documents and queries alike) is now cut into words by ICU4X's dictionary
segmenter (`icu_segmenter` 2.4, pure Rust, its dictionaries compiled into the crate: no C, no files to ship). Latin
and other spaced text is cut as before. Thai digits (๐–๙) and full-width digits are read as 0–9, so `๒๕๖๗` finds
`2567` and back. Thai tone and vowel marks stay inside the word. The same cutting is used by the built-in keyword
index, by Tantivy (registered as tokenizer `driply_v2`; the index fingerprint changed, so an existing Tantivy index
is refilled once) and by memory recall. Measured on a hand-made set of 30 Thai government and legal style documents
and 45 queries (`docs/bench/thai-keyword-recall.md`): recall@5 went from 40% (first version) to 100%; ICU4X's
smaller LSTM model reached 94%, character pairs 55%. The set is small and was written by the implementer, so it
shows that Thai now works, not how well it ranks on real data.

**Searching inside a caller's transaction.** `SearchIndex::search_in(tx, request, access)` runs the query and the
re-check inside a read transaction the caller already holds, so the results agree with everything else that
transaction reads. It refuses `strict` (which needs to apply the outbox, a write). `SearchConfig::decode` lets a
caller index records that are not in the document shape (memory records use it), and `note_change` appends an
outbox event for such a record in the caller's write transaction.

**DriplyQL `search` stage.** `{"search": "$q"}` as the first stage, optionally followed by `limit` (otherwise the
best 100). Each match is read back from the database in the query's own transaction, missing or changed records are
dropped, the collection's ACL rules apply as for any other stage, and the score is added as `_score`. Later stages
(filter, sort, project, count, ...) work as usual. `explain` names the index, its engines and the number of
candidates. The index handle is passed to `driply_ql::execute_with` / `run_with` / `explain_with`
(`driply_search::QlSearch`, behind the crate's `ql` feature); without one, a search query is refused. `Output`
carries `index_lag` so a caller sees when the index is behind. DriplyQL itself does not depend on `driply-search`:
it defines a small `SearchSource` trait.

**Hybrid memory recall (opt-in).** `remember_embedded` stores a memory together with its embedding and the
embedding model's id (`embedding_model_id` is required for it) and appends an outbox event in the same transaction.
`recall_hybrid` takes keyword candidates and vector candidates (from a `SearchIndex` built with
`memory_index_config`), fuses them by rank (reciprocal rank fusion, k = 60), and re-checks every vector candidate:
it must still exist, be in the asked scope, not be expired, and have the indexed revision. Plain `recall` is
unchanged apart from Thai segmentation. A memory written with plain `remember` is never in the vector index.

**Switching from the outbox to the core change feed.** When `driply-core` offers a change feed (every committed
change to chosen collections, in commit order, with a position that survives restarts): (1) the index worker reads
the feed from its watermark instead of `_search_outbox`, keeping the watermark as the feed position; (2) the
revision checked on read becomes the record's commit version from the feed instead of the outbox sequence number
stored in the record (`search_rev`); (3) `put_document`, `note_change` and the outbox writes in
`remember_embedded`/`forget` become no-ops and are later removed; (4) an index built from the outbox is refilled
once (fingerprint change). The re-check rule stays the same. Until then, a record written without going through
these functions is not indexed.

## Third round (17 December 2026): the change feed, fused memory recall, the SDKs

**The index follows the core change feed (ADR 0011), not its own outbox.**

- **Position.** A part's watermark is a change feed position: commit number plus the random token of that commit
  (`Watermark::At { seq, token }`; `Watermark::EMPTY` is "nothing applied yet"). Snapshots store both. The
  database id is part of the index identity (`{meta id}|{database id}|{config fingerprint}`), so an index directory
  filled by another database, or by a copy that was given a new id, is discarded on open.
- **Reading.** `sync` reads the feed from the lowest part position in batches of `batch_size` commits, keeps the
  record puts and deletes of the indexed collections, reads each changed record once from one snapshot (the latest
  state wins) and applies it to every part that is behind. Any write reaches the index: `put_document`, a plain
  `put`, a DriplyQL write, an import, `remember_embedded`. Nothing has to go through Driply's helpers any more.
- **Divergence.** Before the first sync after open, every part's position is checked against the feed
  (`feed_read(position, 1)`); afterwards the head is compared on every status and search. A position the feed no
  longer holds (`FellBehind`: trimmed past it), one whose token does not match (`Diverged`: the database was
  restored or lost commits, then written again), or one ahead of the head, makes that part rebuild from the
  records. This closes known limit (4) of T41: a database that went back in time and was written past the index's
  old position before the index was opened is now detected, because the token of that commit number differs
  (`an_index_ahead_of_a_restored_database_is_refilled`).
- **Revision.** The revision a hit is re-checked against is now `content_revision(doc)`: a 63-bit FNV-1a
  fingerprint of the document as indexed (text, ACL, chunks, model, URI, hash, language, metadata), never 0.
  `put_document` stores it in the record (`rev`) and returns it; a record without `rev` (written by plain `put`)
  gets it computed on read. Re-check rule unchanged: exists, same revision, ACL permits. Two different contents
  with the same fingerprint would let a stale index entry pass the re-check (about 1 in 2^63 per pair; the
  returned document is still the current one from the database, so nothing stale or forbidden is shown).
- **Retention.** Each index registers as feed consumer `search:<name>` (`SearchConfig::feed_consumer`, default on)
  and acknowledges the position it has saved to disk (memory-only indexes acknowledge what they have applied), so
  the feed keeps the commits a saved index still needs and drops the rest. `SearchIndex::release` unregisters an
  index that will not be used again; `flush` saves and acknowledges now.
- **Turning the feed on.** Opening an index turns the change feed on if it is off (`enable_change_feed`, default
  on; with `false` the open is refused). That sets the feature-flag bit of ADR 0011 in the catalog; the on-disk
  format stays v1 and the golden fixtures are unchanged. A refused configuration is checked before anything is
  written, so it leaves the feed off.
- **Lag.** `events_behind` now counts feed commits behind (of any collection, so unrelated writes count too);
  `rebuilding` is also true for an index never filled. `oldest_pending_ms` is always `None`: the feed keeps no
  commit times.
- **Migration from the outbox.** On open, any `_search_outbox` events are trimmed (force), and the configuration
  fingerprint went to `v3`, so an index built from the outbox is refilled once from the records. Old document
  records keep their `rev` field (the outbox sequence number); it is ignored on read and replaced by the
  fingerprint. `note_change` is deprecated and does nothing. Encrypted databases: unchanged, sealed snapshots only
  (owner decision of 16 December 2026).

**Memory (`driply-memory`).** `remember`, `forget` and `remember_embedded` write the record only; the memory vector
index (`memory_index_config`) follows the change feed like any other index. Recall and context take a
`Retrieval { vector: Option<(&SearchIndex, &[f32])>, recent: usize }`: keyword candidates (BM25), vector candidates
(re-checked: exists, same scope, not expired, same revision) and the `recent` newest memories of the scope, fused
by reciprocal rank (k = 60); `Recall::ranks` says which lists found each hit, `index_lag` how far the index was
behind. `context_with` builds the prompt context from the fused list (DRIP-005). `consolidate` writes a summary
memory whose `source_refs` keep the evidence: the sources' own references plus `memory:<id>` for each source;
with `retire` the sources expire (they stay readable by id, not recalled). The caller supplies every embedding.

**C ABI 1.2, Python and Node.** See ADR 0007 section 15 and ADR 0012 section 11. Only the engines built without C
or C++ are offered there (keyword "basic", vector "exact"); Tantivy and USearch stay Rust-only features.

## Hooks for work outside this branch

- **DriplyQL `search` stage**: built in the second round (below).
- **Vector candidates in `driply-memory` recall**: built in the second round (below), with the outbox.
- **A change feed in `driply-core`**: built (ADR 0011) and used since the third round.
- **A key-derivation hook in `driply-storage`** (derive a sub-key from the database's data key) would replace the key
  record; not needed for correctness.
- **Grephi adapter**: not started. It would write documents through `put_document` and read through `search`.
- **Server**: fills `Access` from the authenticated identity; must not forward `Diagnostics` to end users (it counts
  documents the caller was not shown).

## Not covered

- **USearch and near-identical vectors.** USearch does not reliably return vectors that are almost identical to
  many others. Measured directly on USearch 2.26.6: a fresh index of 200 vectors that differ by about 1% was asked,
  for each vector, for all 210 nearest; 143 of the 200 were not in the answer, and every answer was short. The same
  with well-separated vectors: no misses, also after saving and loading and after deleting and re-adding. So a
  corpus with many near-duplicate chunks (boilerplate, repeated templates) will have vector results missing under
  USearch. Keyword search and the exact vector index are not affected, and nothing wrong is ever returned, only
  less. This first showed up as a kill test that failed now and then; the test's documents were near-duplicates.

- Thai is segmented (second round). Chinese and Japanese go through the same ICU4X segmenter, which has dictionaries
  for them too, but nothing was measured for them.
- Stemming, stop words, phrase search, a query language, highlighting.
- Quantized vectors (half precision or 8-bit) and their effect on quality and memory.
- Graph adjacency indexes and bounded traversals (DRIP-006), freshness and authority ranking (Grephi's).
- Deduplication by content hash.
- Distributed search; an index shared by several processes (one process per index directory, as for the database).
- Search quality (relevance) on real text with real users' queries. The real-embedding run measures how well
  USearch approximates exact search, not whether the nearest chunks are the right answers.

## Decisions for the owner

**Owner decision, 15 December 2026:** merged with the exact vector index as the default engine (`VectorEngine::default()`); USearch stays an opt-in feature until its recall is measured with real embeddings (point 5).

**Owner decisions, 16 December 2026:** points 1 and 2 below.

1. **Sealed snapshots for encrypted databases in v1**, with the index in memory and the key stored in the database:
   **accepted** (16 December 2026).
2. **`Protection::PlaintextEvenIfEncrypted`: removed** (16 December 2026). There is no way to write a readable
   index for an encrypted database.
3. **Thai and other unsegmented languages:** answered by measurement in the second round: ICU4X's dictionary
   segmenter, pure Rust (see "Second round"). Still open: whether a recall check on real Thai queries (not the
   implementer's own set) is needed before search is called usable for Thai.
4. **Chunks inside the document record:** acceptable for v1, or are separate chunk records required now?
5. **USearch as a default-off feature needing C++**, with exact search as the built-in: the real-embedding run
   supports keeping it that way and recommending USearch above about 100,000 chunks (98.6% recall@10, a few
   milliseconds). Still for the owner: whether to accept that recommendation, and whether half precision should
   become a setting for large indexes.
6. **Who reviews** the snapshot sealing (same question as T27 for ADR 0003)?
7. **Opening an index turns the change feed on** (third round). Recommendation: keep; an index cannot work
   without it, and a caller that wants the feed off passes `enable_change_feed: false` and gets an error.
8. **Every index registers as a feed consumer by default**, so an index that is never opened again holds the feed
   back until `max_commits` (ADR 0011) drops it. Recommendation: keep the default (a saved index then never
   needs a full refill after a restart); document `release` for indexes that are retired.
9. **Content fingerprint as the revision** instead of the record version: survives restores and needs no write
   by Driply, at a ~2^-63 collision chance per pair (third round). Recommendation: accept.
10. **Consolidation in the ABI and SDKs**: built in Rust only (`driply_memory::consolidate`). Recommendation: add
    it to the ABI in the next minor version once its shape has been used.
