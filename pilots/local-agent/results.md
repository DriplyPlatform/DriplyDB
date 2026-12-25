# Local agent pilot: first run, 24 December 2026

Windows 11, one laptop, CPU only, nothing on the network after the models were downloaded.
Driply 0.2.0-alpha at `9db8b2e` (Python SDK, C ABI 1.2, redb backend, durable writes, no
encryption). DocPipe at `88cc813`, PageRead 0.4.0 (`b4bd007`), bge-m3 int8 through fastembed 7.8.2.

## Documents

| file | source | pages | read by OCR | chunks | DocPipe time |
|---|---|---|---|---|---|
| `pdpa-2019-en.pdf` | Thai PDPA 2019, unofficial English translation | 35 | 0 | 77 | 314 s |
| `tem-feb-2025-en.pdf` | World Bank, Thailand Economic Monitor, Feb 2025 (CC BY 3.0 IGO) | 72 | 4 | 134 | 260 s |
| `tem-feb-2025-th.pdf` | the same report in Thai | 17 | 1 | 26 | 48 s |
| `th-notice.png`, `en-notice.png`, `en-notice-sideways.png`, `mix-memo.png` | PageRead's test pages (made up) | 1 each | all | 1 each | 2–8 s each |

The first PDF's time includes loading Docling and downloading its models (506 MB).

- **OCR (PageRead `openthai`)** matched PageRead's reference text on the Thai and English
  notices. It turned the sideways page upright, and misread one word on the mixed memo
  ("Mermo" for "Memo").
- **DocPipe's paragraph joining** works on PageRead's lines unchanged: PageRead gives lines,
  words and boxes in the shape DocPipe's OpenThai mapping expects.
- **Noise:** the rotated "Public Disclosure Authorized" watermark on the World Bank covers is
  read as garbage ("Dyblic DisclosUre").
- **Images:** one picture in a PDF could not be cut out (a PyMuPDF alpha-channel error). It was
  logged and skipped, and the document went through.

## Loading into Driply

- **Load time:** 241 chunks in 3 min 19 s, nearly all of it embedding on the CPU (about 1.2 chunks/s).
- **Rerun:** loading again took 1.9 s and embedded nothing (vectors are kept beside DocPipe's
  files; ingest events have content-hash ids, so no duplicates).
- **Size:** the database is 4.5 MB, plus its two search-index folders: 5.3 MB in all for 241
  chunks with 1,024-number vectors.

## Search quality (`eval.py`, `questions.json`)

21 questions:
- 14 that share words with the passage;
- 7 harder ones: paraphrases with no shared keywords, and Thai questions whose answer exists only
  in the English PDPA.

| mode | right file first | right file in top 5 | expected words in that passage | average search time |
|---|---|---|---|---|
| words only | 18/21 | 19/21 | 17/21 | 0.5 ms |
| meaning only (bge-m3) | 18/21 | 21/21 | 21/21 | 1.6 ms |
| both, fused by rank | **20/21** | **21/21** | 19/21 | 1.6 ms |

- **Word search** fails exactly where expected: a Thai question about the English-only law.
- **Meaning-only search** gets every question into the top 5, but ranks some lower.
- **Fused search** is best on rank. Its one miss on "right file first" is the household-debt
  paraphrase: the English report's passage came second, after the Thai report's.
- **A full `ask`** takes about 6 s. Nearly all of that is loading the embedding model in a new
  process for the one question; the search itself takes 3 ms.

## What worked without changes

Search documents and the change feed, keyword search on Thai, hybrid fusion, memories with recall,
tasks with leases and fencing tokens, checkpoints, streams with idempotent ids, transactions, and
indexes kept beside the database and caught up on open.

## Problems found

1. **Stream names reject dots.** Names must match `[A-Za-z_][A-Za-z0-9_]*`, so `pilot.ingest` is
   refused. That's fine, but it is not in `docs/using-driply.md`.
2. **Chunk offsets are bytes, not characters.** Search-document chunk offsets are UTF-8 bytes;
   DocPipe's are code points. For Thai text this matters (3 bytes per character). The bridge
   avoids it with one search document per chunk; anyone loading whole documents must convert.
3. **Hits lack the passage that matched.** A keyword-only hit has no chunk, so a citation needs a
   document per passage. Worth a note in the guide, or a keyword chunk position later.
4. **The model reloads for every question.** The agent embeds each question in a new process. A
   long-running agent should keep the model loaded; a Driply-side embedder is not planned.
5. **The shared build folder is fragile.** `C:\cargo-target\driply` was deleted by something
   outside the pilot mid-run. The Python SDK then failed with a clear "not a file" error, and was
   fixed by rebuilding into a folder of its own.

## Round 2, 25 December 2026

### Encryption and backups

- **Encrypted load.** The same 241 chunks went into a new database encrypted with a passphrase,
  in 7 s (the vectors were already computed).
- **Nothing readable.** No sample phrase (English or Thai) and no file name can be found in the
  database file, and none in the search index folder.
- **Access.** A wrong or missing passphrase is refused (`UnauthorizedError`).
- **Backup and restore.** `backup` copied 274 entries in 0.15 s, protected like the original. The
  restored copy scores exactly as the original on all 21 questions.
- **Keyword index in memory.** The index folder holds only `vector.snap`; the keyword index is
  rebuilt on open from the database.

### Two agents at once (`workers.py`)

A Driply file is open in one process at a time: a second process gets "file locked". Two agents
therefore share one `Database` as threads (or would go through `driply-server`).

- **Shared queue.** Two agents took 21 tasks from one queue in opposite orders. Every task was
  completed exactly once; each agent was refused 21 times on the other's leases. 2.0 s in all.
- **A stalled worker.** Agent A paused on one task past its 0.8 s lease. A sweeper re-leased it
  (token 46) and finished it; A's late finish with token 31 was refused as stale.
- **Late finish without a takeover.** When nobody had re-leased the task, A's late finish was
  accepted: the fencing token guards against reassignment, not expiry. That is by design, and is
  now in the guide.
- **A killed process.** A worker process holding a lease was killed. A new worker was refused
  until the lease ran out, then leased the task with a higher token and completed it. The dead
  worker's old token was refused.

### The model kept loaded

`embed-corpus --serve` keeps bge-m3 loaded, and `agent.py serve` answers one question per line.
Over the 21 questions:
- start to ready: 1.0 s;
- first answer: 2.5 s (model load);
- every later answer: median 45 ms, down from about 6 s per `ask`. That covers the embedding, the
  hybrid search, the memory recall and write, the task lease and finish, and the events.

### Thai scans with a known answer (`scan_test.py`)

**How the scans were made.** Every page of the Thai World Bank report was rendered at 200 dpi in
grey, tilted by up to ±1.2°, given noise and blur, saved as JPEG at quality 60, and put together as
an image-only PDF. DocPipe then sent all 17 pages to PageRead, in 67 s. The original PDF's text
layer is the reference.

| pages | what | character error rate | characters found, any order |
|---|---|---|---|
| 3–12 | body text | 3.2–4.5% | 98.5–99.6% |
| 13 | text and a chart | 7.0% | 98.3% |
| 14–17 | charts, side-by-side figures | 57–95% | 98.5–99.3% |
| 1–2 | cover (little text, the watermark) | 49–95% | 66–96% |
| all | | 14.9% | 98.9% |

- **Chart pages.** The high rates there are reading order, not misreading: PageRead reads two
  side-by-side figure titles and the chart labels in a different order than the text layer.
- **The reference is imperfect too.** Its text layer splits ำ into " า" ("ท าอะไร"), and PageRead
  reads ทำ correctly.
- **Search.** With the text copy taken out, so the scan is the only Thai version, all 6 Thai
  questions (`questions-scanned.json`) find the scanned report first, both by words alone and by
  words and meaning together. By meaning alone, 4 of 6 are first and all 6 are in the top 5.

### Fixed after the pilot

- **Hits found by words now name a chunk.** A hit found only by its words now names the chunk
  holding the most of the query's words; before, only vector hits named one. Change in
  `driply-search`, with a new test.
- **The guide has the pilot's findings.** `docs/using-driply.md` now has a section on them.

## DriplyDB as DocPipe's vector store (`docpipe_store.py`)

**The adapter.** DocPipe can now keep its chunks in DriplyDB instead of Milvus: set
`DOCPIPE_VECTOR_STORE=driply`. It is on the local branch `driply-index` of the DocPipe checkout and
is not pushed. It implements DocPipe's existing `VectorIndex` protocol, so nothing else in DocPipe
changes.

**Why there is a service.** DocPipe's API and workers are separate processes, and a Driply file
opens in one process at a time. So one process owns the file
(`python -m docpipe.driply_service`) and the others reach it over local HTTP with a bearer token,
the way they reach Milvus today.

**Tests.** DocPipe's Milvus test cases pass against it, both in one process and through the
service: generation and namespace deletes, batch deletes, folder and document scope, and Thai BM25
with Thai digits folded. All 299 DocPipe unit tests, ruff and mypy pass.

**End to end.** The service ran as its own process on a new encrypted file, and the pilot's 241
chunks went in as DocPipe's own `ChunkRow`s, the reports and the scans in two namespaces:
- a request without the token was refused (HTTP 401);
- the 241 rows went in, in batches of 64, in 0.6 s;
- DocPipe's own rank fusion put the right file first on 19 of 21 questions, and in the top 5 on
  all 21;
- dense and BM25 searches over HTTP took a median 44 ms each, and at most 132 ms;
- report words searched in the scans' namespace found nothing.

The 44 ms is HTTP, JSON and catching up the index before each search; in one process a search
took about 1.6 ms. Exact vector search suits up to about 100,000 chunks per DocPipe client.

## DocPipe on driply-server (`docpipe_store.py --server`)

**Why.** A Driply file opens in one process at a time, and the DocPipe adapter needed a service
of its own to get around that. `driply-server` now does search, tasks and memories itself, so
every DocPipe process can talk to it directly (`DOCPIPE_DRIPLY_SERVER`, second commit on the
`driply-index` branch).

**What changed in Driply:**
- **Search on the server:** words, vectors or both, filtered by ACL principals, and linearizable.
  Each node keeps an in-memory index per workspace that follows the change feed and never writes
  to the database (a new read-only mode in driply-search), so the replicas stay identical. A
  cluster test checks this.
- **Tasks:** finish (the worker must hold the lease, and the fencing token must match), reconcile,
  and reading a task.
- **Memories:** remember, forget, and recall by scope.
- **A Python client,** `driply.server`: pure Python, no native library.
- **A local pilot group,** the `pilot_node` example: one to three nodes on 127.0.0.1 with
  throwaway certificates.

**The run.** One node, release build, TLS 1.3, the same 241 chunks and 21 questions:
- the right file first on 19 of 21 questions, and in the top 5 on all 21, the same as before;
- 241 rows inserted in 0.2 s;
- dense and BM25 searches took a median 28 ms each (at most 70 ms), faster than the 44 ms through
  DocPipe's own HTTP service;
- report words searched in the scans' namespace found nothing.

A debug build of the server took 445 ms per search: exact vector search and the word index
are slow without optimisation.

## Not tested yet

DocPipe's full stack on Driply (with Postgres, object storage and the queue running), documents
over 100 pages, a corpus of a few hundred documents, scans of real paper (these scans
were made from a clean PDF), and several agents on a three-node `driply-server` group through a leader change.
