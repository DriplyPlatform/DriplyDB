# ADR 0008: Search (documents, chunks, indexes, and what reaches the disk)

Status: **Proposed by the implementer, 15 December 2026.** Built and tested as described; the choices marked
"owner decision" at the end are open. Nothing here was reviewed by a search or security specialist.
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
| encrypted | yes, `Protection::PlaintextEvenIfEncrypted` | plain files. Must be asked for explicitly; it leaks |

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

## Hooks for work outside this branch

- **DriplyQL `search` stage** (owned by the DriplyQL work): call `SearchIndex::search(&db, &request, &access)` and
  feed `hits` into the pipeline. The stage needs a handle to a `SearchIndex` in the execution context and should
  surface `lag`. Nothing in `driply-ql` was changed.
- **Vector candidates in `driply-memory` recall**: memory records are written by `remember` without an outbox event
  and are not in the document shape. Either `remember` also calls an outbox helper (a few lines in `driply-memory`),
  or core gains a change feed (below). The re-check then is the scope and expiry test recall already does.
- **A change feed in `driply-core`** (every committed change to chosen collections, in commit order) would make
  `put_document` unnecessary and let any record be indexed. Until then documents must be written through the helpers.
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

- Languages without spaces between words (Thai, Chinese, Japanese): the tokenizer treats a run of such letters as one
  word, so keyword search on them is poor. Needs a segmenter or n-grams; `lang` is stored for that purpose.
- Stemming, stop words, phrase search, a query language, highlighting.
- Quantized vectors (half precision or 8-bit) and their effect on quality and memory.
- Graph adjacency indexes and bounded traversals (DRIP-006), freshness and authority ranking (Grephi's).
- Deduplication by content hash.
- Distributed search; an index shared by several processes (one process per index directory, as for the database).
- Search quality on real text and a real embedding model. The benchmark corpus is synthetic.

## Decisions for the owner

**Owner decision, 15 December 2026:** merged with the exact vector index as the default engine (`VectorEngine::default()`); USearch stays an opt-in feature until its recall is measured with real embeddings (point 5). Points 1 to 4 and 6 are still open.

1. **Is the sealed-snapshot design acceptable for encrypted databases in v1**, with the index in memory and the key
   stored in the database? The alternative is memory-only (nothing on disk, refill at every start).
2. **Should `Protection::PlaintextEvenIfEncrypted` exist at all?** It is the only way to get a memory-mapped Tantivy
   index over an encrypted database today, and it leaks by design.
3. **Thai and other unsegmented languages:** which approach (n-grams, a dictionary segmenter, ICU), and is it needed
   before search is called usable?
4. **Chunks inside the document record:** acceptable for v1, or are separate chunk records required now?
5. **USearch as a default-off feature needing C++**, with exact search as the built-in: keep it that way?
6. **Who reviews** the snapshot sealing (same question as T27 for ADR 0003)?
