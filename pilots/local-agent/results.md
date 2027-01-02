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

## Round 3, 26 December 2026: agents on a three-node group (`cluster_agents.py`)

Six agent processes shared one task queue of 300 tasks on a three-node `driply-server`
group (the `pilot_node` example, release build, TLS, one machine). Each agent leased a task,
worked for 20 to 60 ms, then in one command wrote the result document, appended a "done"
event, stored a memory, and finished the task with its fencing token. Meanwhile:
- the leader was stopped three times, with the group running on two nodes for 2.5 s each
  time, then started again;
- one agent process was killed outright;
- one agent froze on a task until its lease ran out and another agent had leased the task,
  then tried to finish it.

| | result |
|---|---|
| tasks completed | 300 of 300, each exactly once |
| result documents | 300, each written by the agent the task names as finishing it |
| found by searching (all pages) | 300 |
| new leader after the leader stopped | 1.6, 1.6 and 1.9 s |
| errors that reached an agent | **0** (other than the expected "conflict" for a taken lease) |
| the frozen agent's late finish | refused; another agent did the task; nothing of the frozen agent's got in |
| the killed agent | its work was done by the others |
| finish command (4 operations) | median 14.7 ms; at most 2.1 s, while a leader change was going on |
| lease | median 13.9 ms, at most 44 ms |
| throughput | 11 tasks/s for six agents, including the 20 to 60 ms of "work" each |

Before this round the Python client knew one address. Now `Server(..., nodes={id: address})`
follows the leader. A node that is not the leader names the one that is. A node that cannot
be reached is skipped for the next. A retried write keeps its command ID, so the server
applies it once (it remembers each command ID for 24 hours). `pilot_node` takes `stop <n>`,
`start <n>` and `leader` on its standard input.

The first release run of this pilot spanned a night: the laptop slept twice in the middle
of it, for about 7.7 hours in all. It passed every check after waking (the agents carried on,
leases that had run out were taken over, and nothing was done twice). Only its times were
lost.

What this does not show: nodes on separate machines (all three were on 127.0.0.1), losing a
disk, a network split that leaves an old leader running, and the group under heavy load.

## Round 3: search time from 10,000 to 100,000 chunks (`server_scale.py`)

The pilot corpus is 241 chunks, and getting a few hundred real documents means downloading
them. This run measures what a larger corpus is really about: how server search time grows.
It uses made-up chunks, each about 150 words from a 5,000-word vocabulary (Zipf) with a
1024-dimension vector (the size bge-m3 gives). One node, release build, 30 queries of each
kind per step. Search time does not depend on whether the text is real; recall was measured
on the real corpus above.

| chunks | load (chunks/s) | words p50 / p95 | vector p50 / p95 | hybrid p50 / p95 | a page at offset 900 |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 1,023 | 6.9 / 10.6 ms | 12.5 / 15.3 ms | 14.9 / 20.1 ms | 117 ms |
| 30,000 | 1,107 | 13.4 / 25.3 ms | 14.0 / 16.4 ms | 20.0 / 28.6 ms | 119 ms |
| 100,000 | 1,033 | 41 / 137 ms | 55 / 79 ms | 68 / 158 ms | 235 ms |

| chunks | first search after a restart: words / vector / hybrid | first search after loading the step |
|---:|---:|---:|
| 10,000 | 1.5 / 0.6 / 1.6 s | 1.8 s |
| 30,000 | 4.0 / 1.6 / 4.3 s | 3.6 s |
| 100,000 | **17.4 / 7.4 / 15.8 s** | 11.5 s |

- **Steady-state search stays usable at 100,000 chunks:** 41 to 68 ms median. Exact vector
  search grows with the corpus as expected. Past this size it needs the approximate (HNSW)
  engine, which the server does not use yet.
- **The first search after a restart is the problem: 16 to 17 s at 100,000 chunks.** A node
  builds its in-memory indexes only when the first search of a kind arrives. After a leader
  change, the new leader's first search pays that cost, and the client's 10 s timeout would
  give up on it. Fixes, in order of effort:
  - build the indexes when a node starts, before it can be elected;
  - keep them warm on the followers too;
  - persist them beside the database.
- **Each kind of query has its own index.** Words-only, vector-only and hybrid searches each
  build one, and the vector and hybrid indexes each hold a copy of every vector. A hybrid
  index could answer the other two kinds.
- **Disk: 3.5 GB for 100,000 chunks, about 35 KB each** for about 5 KB of text and vector.
  The Raft log is JSON in this pilot, so each byte of a vector is written as a number in a
  list, and the log keeps every entry until a snapshot. This is a pilot shortcut
  (`command.rs`): the design calls for a binary log format.
- Loading ran at about 1,000 chunks/s in batches of 100 (one replicated command each).

### Binary log (2026-12-27)

The Raft log and Raft messages now use a binary encoding (`crates/driply-server/src/codec.rs`)
instead of JSON. One node, same chunks as above:

| chunks | load, JSON log | load, binary log | disk, binary log |
|---:|---:|---:|---:|
| 10,000 | 1,023 chunks/s | 1,644 chunks/s | |
| 30,000 | 1,107 chunks/s | 1,773 chunks/s | 0.89 GB (about 30 KB a chunk) |

Loading is about 60% faster. Disk fell only from about 35 to about 30 KB a chunk, so the log
was not most of it: the database records (text, a 4 KB vector and chunk data per chunk,
sealed at rest) and their indexes are. Search times did not change. A command may now hold
about 6 MB of values instead of 1.5 MB.

### Fixed the same day: warm indexes, and a group that froze

**Warm indexes.** The first search of a kind now records the kind in the workspace (a
replicated record). Every node, followers included, builds the recorded kinds when it starts
and catches them up every second. One index with words and vectors now answers all three
kinds of search on the same collections. Rerun on three nodes, stopping the leader after each
step (`server_scale.py --nodes 3`):

| chunks | hybrid p50 / p95 | new leader after | first search on the new leader: vector / hybrid | the client's first call after the failover |
|---:|---:|---:|---:|---:|
| 10,000 | 8.1 / 10.3 ms | 1.8 s | 13 / 16 ms | 2.2 s |
| 30,000 | 15.3 / 21.5 ms | 1.5 s | 21 / 36 ms | 2.2 s |
| 60,000 | 25.1 / 54.9 ms | 0.8 s | 43 / 52 ms | 2.2 s |

Before this fix, the new leader's first search built its index from every record: 7 to 17 s
at 100,000 chunks. The client's first call after a failover takes 2.2 s at any size: it
goes to the node that stopped and waits 2 s to fail to connect, then tries the next node. A
shorter connect timeout in the client would cut that. The run stopped at 60,000 chunks
because of disk space: three nodes held 8.4 GB. Loading slowed from 750 to 320 chunks/s as
the group grew (three replicas, JSON log).

**A group that froze.** Measuring this found an older bug. After a node restarted, the next
leader change could stop the group for good: no writes and no searches. A node that falls
behind is sent its missing entries in one AppendEntries message. With large documents (100
documents of 1,024 dimensions log as about 1.5 MB of JSON) that message passed the 8 MiB
limit, so it was refused every time, and the node never caught up. While the other two nodes
were up, they carried on as a majority. When one of them stopped, the two left could not
agree on anything. Fixed in driply-server:
- a batch is cut to what fits in one message; the follower acknowledges what it got, and
  OpenRaft sends the rest;
- a command that would log as more than 6 MiB is refused when it is sent, so every entry
  fits (about 1.5 MB of values per command, as the log is JSON);
- large messages are encoded and decoded off the async threads, so they do not hold up
  heartbeats.

The sequence that froze (restart a node, load 3,000 more documents, stop the leader) now
runs through. A debug build still handles entries of a few hundred KB slowly enough for
leadership to move during a load. The binary log format the design calls for would remove
most of that cost.

## Round 4, 27 to 30 December 2026: 270 real papers through DocPipe into driply-server

**The corpus.** `fetch_corpus.py` took 270 papers from arXiv: from its OAI-PMH listing, only
papers under CC BY 4.0 (243), CC BY-SA 4.0 (20) or CC0 (7), and PDFs fetched one every 3
seconds. They span 7 subject groups (statistics 49, computer science 47, physics 47,
quantitative biology 45, electrical engineering 39, economics 28, finance 15). 936 MB in
all, 8 of them long papers (up to 8 MB). The papers, DocPipe's output and the databases stay
out of git.

**DocPipe.** `docpipe_run.py --shard i/n` split the papers across three processes. 266 of
the 270 went through: 6,383 pages, a median of 20 pages a paper (153 the most), 26 of them
needing OCR on some pages, 13,006 chunks. The 4 that failed: three have more than DocPipe's
200-page limit (202, 202 and 206 pages), and on one Docling passed its 600-second limit.
Extraction took a median of 92 s a paper on this laptop's CPU. The longest times (up to 19
hours for one paper) were the laptop in modern standby, not DocPipe: Windows logged standby
periods each time.

**Embedding.** `bridge.py --embed` gave each chunk a bge-m3 (int8) vector at 0.7 to 2.4
chunks a second, about 3 hours for 13,006 chunks on the CPU. This is the slowest step by far.

**driply-server.** `docpipe_store.py --server` loaded the chunks into a one-node group
(release build, TLS) as DocPipe's index worker writes them, 64 rows a batch, and searched
through DocPipe's own retrievers and rank fusion:

| | 32 handwritten questions: first / top 5 | each paper's title (270): first / top 5 |
|---|---:|---:|
| fused (dense + BM25) | 32 / 32 | 266 / 266 |
| dense alone | 31 / 32 | 266 / 266 |
| BM25 alone | 30 / 30 | 266 / 266 |

- Loading 13,006 rows: 8.1 s and 12.1 s on two runs (about 1,100 to 1,600 rows a second).
- Dense + BM25 together over gRPC: median 58 to 59 ms, p95 80 to 90 ms. The first search
  builds the indexes: 2.0 to 3.2 s.
- A search in the other namespace found none of these papers' words.

The questions in `questions-corpus.json` are paraphrases written from the abstracts, avoiding
the titles' words. The 4 title misses are the 4 papers DocPipe could not read. Titles are an
easy test (each names its paper in words that appear in it); they show that nothing is lost
on the way from PDF to index, not how good the search is. Fusion found every handwritten
question's paper first, where either retriever alone missed one or two.

One run's load took 44,000 s: the laptop was in standby for most of it. It was run again.

## Faster embedding, and no slow first search (2 January 2027)

**Embedding.** Round 4 embedded 13,006 chunks in about 3 hours. Two things cost most of it:
`bridge.py` started `embed-corpus` once per paper, and the model takes 6 to 11 s to load
(266 loads), and it embedded 8 texts a batch. Timed on 240 of the pilot's chunks (12 cores,
on mains power; runs on this laptop vary by up to a third, so compare within one run):

| setup | chunks/s |
|---|---:|
| 1 process, batch 8 (round 4) | 0.85 |
| 1 process, batch 32 | 0.73 |
| 1 process, batch 1 | 1.17 (1.86 in a later run) |
| 2 processes x 6 threads, batch 8 | 1.20 |
| 2 processes x 6 threads, batch 1 | 2.29 |
| 4 processes x 3 threads, batch 1 | 2.32 |

Batches cost time here: the chunks are much the same length (about 1,500 characters), so
padding is not the reason; ONNX Runtime simply runs one text at a time faster on this CPU.
Batches also change the vectors: the int8 model quantizes a batch as a whole, so the same
chunk embedded beside other chunks came out at a cosine of 0.976 to 1.0 to itself. At batch
size 1 a vector depends on its text only (two runs gave identical bytes), as a query's does.

`bridge.py` now embeds every paper's missing vectors in one run of two processes at batch 1
(`--processes`, `EMBED_THREADS` in `embed-corpus`), loading the model once per process.
From the table, about 2.7 times round 4's rate: roughly 1.5 hours for the corpus instead of 3.

**The first search.** A node built a kind of search index the first time it was asked one,
from every record: 2.0 to 3.2 s at 13,006 chunks. driply-server now has `PrepareSearch`:
a writer names the kind before loading, every node builds it then and keeps it up every
second as records arrive. DocPipe's adapter prepares words and vectors for each collection
it ensures. Rerun of the 32 questions:

| | before | prepared |
|---|---:|---:|
| load 13,006 rows | 8.1 to 12.1 s | 10.7 s |
| dense + BM25, median / p95 | 58 / 90 ms | 42 / 59 ms |
| slowest search (the first) | 2,000 to 3,200 ms | 61 ms |
| right paper first (fused) | 32 of 32 | 32 of 32 |

The median fell too: one index with words and vectors now answers both of DocPipe's
searches, where before each built its own.

## Not tested yet

DocPipe's full stack on Driply (with Postgres, object storage and the queue running), documents
over 200 pages, scans of real paper (these scans
were made from a clean PDF), and a `driply-server` group across machines.
