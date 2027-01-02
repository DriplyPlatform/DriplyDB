# Local agent pilot

A first real trial of Driply: documents go through DocPipe, scanned pages are read by PageRead,
and a small agent keeps everything it knows and does in one Driply database file. It all runs on
this machine, with no services and no network once the models are on disk.

```
files ──► DocPipe (docpipe_run.py) ──► extraction.json, document.md, chunks.json, embedding.json
            │  text pages: Docling                          │
            │  scanned pages and pictures: PageRead (ocr/)  ▼
            │                                bridge.py ──► Driply: pilot_docs (one search document
            │                                 (bge-m3)       per chunk), pilot_sources, pilot_ingest
            ▼                                                │
                                              agent.py ──► tasks with leases, memories, search,
                                                            checkpoint, events (pilot_agent)
```

## Pieces

| file | runs in | does |
|---|---|---|
| `docpipe_run.py` | DocPipe's environment | calls DocPipe's own `extract()` and block chunker on a folder of files and writes DocPipe's per-document files. Postgres, object storage, the queue and Milvus are left out: they only move these files around. |
| `ocr/pageread_provider.py`, `ocr/pageread-ocr.mjs` | DocPipe's environment + Node | a DocPipe OCR provider that reads pages with [PageRead](https://github.com/akarapolb/PageRead) (what Center Work uses: OpenThai 2.0 for Thai and English, PaddleOCR's tiny reader for Latin-only lines, ONNX Runtime in WebAssembly). Its lines go through DocPipe's own OpenThai mapping into paragraphs and lists. DocPipe's code is not changed. |
| `bridge.py` | Driply's Python SDK | loads each chunk as a search document (`<document id>:<seq>`, the text DocPipe embeds, file and pages in `meta`), with a bge-m3 vector when `--embed` is given. Reruns are idempotent. It embeds every missing vector in one run (`--processes`, default 2, one text at a time). |
| `agent.py` | Driply's Python SDK | `ask`, `remember`, `status`, and `serve` (one question per line on stdin, with the database, indexes and model kept loaded). An answer is the best passages with file and pages plus matching memories: no language model. |
| `eval.py`, `questions.json`, `questions-scanned.json` | Driply's Python SDK | scores search by words, by meaning and both. |
| `workers.py` | Driply's Python SDK | two agents on one task queue: leases, a stalled worker, a killed worker process. |
| `docpipe_store.py` | DocPipe's environment, `driply-index` branch | DocPipe with Driply as its vector store: starts `docpipe.driply_service`, loads the chunks as DocPipe rows, scores the questions through DocPipe's own fusion. With `--server <pilot_node>`, the same on driply-server. |
| `cluster_agents.py` | Driply's Python SDK with grpcio | six agent processes on one task queue on a three-node driply-server group while the leader is stopped three times, an agent is killed and another freezes past its lease; checks every task was done once. |
| `server_scale.py` | Driply's Python SDK with grpcio and numpy | driply-server search time at 10,000 to 100,000 chunks, and the first search after a restart (`--nodes 3`: on a new leader after a failover). |
| `fetch_corpus.py`, `questions-corpus.json` | Python (standard library) | fetches openly licensed arXiv papers (CC BY, CC BY-SA, CC0 only; one request every 3 s) with a manifest of titles and licenses, within a size budget; 32 questions written about them. Use with `docpipe_run.py --shard i/n` and `docpipe_store.py --questions` or `--titles`. |
| `scan_test.py` | DocPipe's environment | makes a scanned copy of a text PDF and scores the OCR against its text layer. |

## Running it

Once: build PageRead (`npm install`, `npm run build` in its checkout) and DocPipe's environment
(`uv sync --frozen` in its checkout). For search by meaning, build `crates/driply-search/tools/embed-corpus`;
its first run fetches the bge-m3 model into `FASTEMBED_CACHE_DIR`.

```powershell
cd C:\Claude\docpipe
uv run python C:\Claude\Driply\pilots\local-agent\docpipe_run.py C:\Claude\pilot-docs C:\Claude\pilot-out
cd C:\Claude\Driply
uv run --project sdk/python python pilots/local-agent/bridge.py C:\Claude\pilot-out C:\Claude\pilot-db\pilot.drip
uv run --project sdk/python python pilots/local-agent/agent.py C:\Claude\pilot-db\pilot.drip ask "what does the data controller have to tell people?"
```

Add `--embed <path to embed-corpus.exe>` to both `bridge.py` and `agent.py` for hybrid search
(words and meaning, fused by rank). Set `DRIPLY_PILOT_PASSPHRASE` to keep the database encrypted
at rest. Documents, models, DocPipe's output and the database stay out of git.

## What it exercises

Search documents and the change feed (indexes in their own files beside the database, caught up on
open), keyword search on Thai and English, vector search with bge-m3, hybrid fusion, ACL
principals, memories with recall by words and meaning, tasks with leases and fencing tokens,
checkpoints with optimistic versions, streams with idempotent event ids, and transactions (a
document's chunks are replaced in one).

## Results

See [results.md](results.md).
