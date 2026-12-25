# feat: DriplyDB as the vector store, beside Milvus

Branch `driply-index` → `main`. Open at:
https://github.com/EnterpriseX-Platform/docpipe/compare/main...driply-index?expand=1

---

`DOCPIPE_VECTOR_STORE=driply` keeps the chunks in one encrypted [DriplyDB](https://github.com/DriplyPlatform/DriplyDB) file instead of Milvus, behind the existing `VectorIndex` protocol. Milvus stays the default, and nothing changes for Milvus deployments: the `driply` package is imported only when this store is chosen.

## What's in it

- **`vectors_driply.py`: `DriplyIndex`.**
  - **Chunks:** one search document per chunk (id = the row id).
  - **Search:** exact dense search (cosine), and BM25 over the same `lexical_text` of headings and text that Milvus gets. Thai is split into words with a dictionary.
  - **Scope:** checked by namespace, folder, lineage and document. Chunk ACLs narrow the candidates, and every hit is checked against the whole scope.
  - **Deletes:** a side collection maps each document to its generations' rows.
- **`driply_service.py`: a small HTTP service, and `RemoteDriplyIndex`, its client.** A Driply file is open in one process at a time, and the API and workers are separate processes. So one process owns the file (`python -m docpipe.driply_service`) and the others set `DOCPIPE_DRIPLY_URL`, the way they reach Milvus. It uses a bearer token (`DOCPIPE_DRIPLY_TOKEN`) and binds 127.0.0.1 by default. A single-process setup may set `DOCPIPE_DRIPLY_PATH` alone.
- **Wiring:** the store is chosen in config, services, the worker and the health check. `DOCPIPE_MILVUS_URI` is now required only with Milvus.
- **On driply-server** (second commit): `DOCPIPE_DRIPLY_SERVER` (+ `_SERVER_TOKEN`, `_SERVER_CA`, `_SERVER_NAME`) keeps the chunks in a driply-server workspace instead. Every process talks to the server itself, so no process owns a file and the service above is not needed. A document's side entry is updated by compare-and-set and retried, so two workers writing one document never lose rows. The health check only calls the server's `Info`.
- **Docs:** README ("Chunking and indexing"), AGENTS.md and `.env.example`.

## Tests

- **`tests/unit/test_driply_index.py`:** the cases from `tests/integration/test_milvus.py` (generation and namespace deletes, batch deletes, folder and document scope, Thai BM25 with folded digits), plus more: cosine ranking, a small namespace found among many, dropping and reusing a collection, a wrong vector size, an encrypted file reopened. Each case runs in process, through the service, and on a real driply-server (when `DRIPLY_PILOT_NODE` names DriplyDB's `pilot_node` example). The file is skipped without the `driply` package and its native library.
- **`tests/unit/test_config.py`:** the new settings rules.
- **Results:** 310 unit tests pass, and ruff, ruff format and mypy are clean.

## Tried end to end

The service ran as its own process on an encrypted file, with 241 real chunks from three PDFs and four scans, in two namespaces, with bge-m3 int8 vectors:
- Inserting them took 0.6 s.
- DocPipe's own `fuse()` put the right file first on 19 of 21 Thai and English questions, and in the top 5 on all 21.
- Each search took a median 44 ms over HTTP.
- One namespace never saw another's chunks, and a request without the token got HTTP 401.
- On driply-server (release build, one node, TLS 1.3): the same answers, inserts in 0.2 s, a median 28 ms per search.

## Not done

- **Full stack:** DocPipe's full stack (Postgres, object storage, SAQ) has not run with this store yet.
- **Packaging:** `driply` is not on PyPI. Install it from a DriplyDB checkout and set `DRIPLY_LIBRARY`.
- **Scale:** exact search suits up to about 100,000 chunks per client.
- **driply-server is a pilot:** nobody has reviewed it; keep real data out of it. A search there returns at most 100 hits.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
