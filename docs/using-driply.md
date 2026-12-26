# Using DriplyDB in a real project

This guide is for the first real-project trials of DriplyDB (version 0.2.0-alpha).
It says how to add Driply to an application, which settings to choose, what you can
rely on today and what you cannot, and what to record so the trial teaches us something.

DriplyDB is alpha. The file format is versioned (v1) and tested against golden files,
so files you create now will keep opening, but APIs may still change. Nothing is
published to crates.io, PyPI or npm yet, and the license is not decided: keep trials
inside the team.

## 1. Pick how your application talks to Driply

| Your application | Use | How to get it |
|---|---|---|
| Rust | the crates `driply-core` (records, transactions, streams, agent state), `driply-ql` (queries), `driply-memory` (agent memory), optional `driply-search` | a `git` or `path` dependency on this repository |
| Python 3.9+ | package `driply` (`sdk/python`) | build a wheel locally, then `pip install` it |
| Node.js / TypeScript | package `@driply/node` (`sdk/node`) | build the addon locally, then `npm install` the folder |
| C, C++, Go, anything with a C FFI | `driply_ffi` C library, ABI 1.2 (`crates/driply-ffi`) | `cargo build --profile ffi -p driply-ffi`; header in `crates/driply-ffi/include` |
| An AI agent that should *read* a database | `driply-mcp`, a read-only MCP server over stdio | `cargo build --release -p driply-mcp` |
| Several processes, or several machines, sharing one database | `driply-server` (a pilot) and the Python client `driply.server` | see "Sharing one database between processes" below |
| A person who wants to look inside a file | `driply-studio <file>` (read-only, local browser) or the `driply` CLI | `cargo build --release -p driply-studio -p driply-cli` |

All of these open the same file format. One process writes to a file at a time;
readers in the same process run in parallel on snapshots.

### Sharing one database between processes

An application with an API process and separate workers cannot all open one file. Either
one process owns the file and serves the others (the DocPipe adapter's
`docpipe.driply_service` does this), or every process talks to `driply-server`:

- **What the server does:** records, compare-and-set, transactions, streams, checkpoints,
  tasks (create, lease, finish with fencing, reconcile), agent memories (remember, forget,
  recall), and search: words, vectors or both, filtered by ACL principals. Reads and searches
  are linearizable: they see every write acknowledged before them.
- **Search on the server** keeps an in-memory index on each node, per workspace and kind of
  search (which collections, words, which vector model). An index with words and vectors
  also answers searches by words or by a vector alone. The first search of a kind records
  it in the workspace; from then on every node, followers included, builds that index when
  it starts and keeps it caught up from the change feed, so a new leader answers at once.
  Indexes never write to the database (the kind record is a replicated write), so the
  replicas stay identical. A node that starts builds its indexes from every document:
  about 16 s at 100,000 chunks of 1,024 dimensions. At most 100 hits per call, and further
  pages with `offset` (or `search_all` in Python) down to 1,000.
- **Command size:** a command must log as at most 6 MiB, so it can be replicated in one
  message. The log is binary (a byte of a value costs one byte, a vector number four), so
  that is about 6 MB of values per command; larger loads go in several commands. Logs
  written as JSON by earlier pilot builds are still read.
- **Documents** are records in driply-search's document shape (`Document::to_value` in Rust,
  `Server.put_document` in Python), so any client that can `Put` can index.
- **The Python client** `driply.server.Server` is pure Python (`pip install "driply[server]"`:
  grpcio and protobuf, no native library).
- **Trying it:** `cargo run -p driply-server --example pilot_node -- <empty folder>` starts a
  local group with throwaway certificates and prints its address, CA file and tokens.
- **It is a pilot** (milestone S1): TLS 1.3, tokens, roles, audit and Raft replication are in;
  nobody has reviewed it, and data in it may be lost on upgrade. Keep real data out of it.

### Rust

The repository is private, so use a path dependency on a checkout (or a `git`
dependency if your build has access to GitHub):

```toml
[dependencies]
driply-core   = { path = "../Driply/crates/driply-core" }
driply-ql     = { path = "../Driply/crates/driply-ql" }
driply-memory = { path = "../Driply/crates/driply-memory" }   # if you need agent memory
```

```rust
use driply_core::{Db, Options, Read, Value};

let db = Db::open("app.drip", Options::default())?;
db.put("people", "ada", &Value::map([("name", "Ada".into()), ("age", 36.into())]))?;

// One atomic, durable step: all of it is saved, or none of it.
db.update(|tx| {
    tx.checkpoint("agent-1", 0, &Value::from("step 1"))?;
    tx.append("audit", "evt-1", &Value::from("started"))?;
    Ok(())
})?;

let r = db.read()?;                                   // a snapshot
let out = driply_ql::run(&r, "from people | filter age > $min | count",
                         &[("min".to_string(), Value::Int(30))].into(), &Default::default())?;
```

A complete, compiling version is `crates/driply-ql/examples/readme.rs`.

### Python

```
python sdk/python/scripts/build_wheel.py      # needs cargo, a C compiler and uv
pip install dist/driply-*.whl
```

```python
import driply
with driply.open("app.drip") as db:
    db.put("people", "ada", {"name": "Ada", "age": 36})
    rows = db.query("from people | filter age > $min", {"min": 30}).rows
```

The full API is in `sdk/python/README.md`.

### Node.js

```
cd sdk/node
npm install
npm run build:native && npm run build
# then, in your project:
npm install /path/to/Driply/sdk/node
```

```ts
import { open } from "@driply/node";
const db = await open("app.drip");
await db.put("people", "ada", { name: "Ada", age: 36 });
await db.close();
```

The full API is in `sdk/node/README.md`.

## 2. Settings to choose

| Setting | Recommendation | Why |
|---|---|---|
| Storage engine | redb (the default) | The decision in ADR 0001: safest and most portable. SQLite and LMDB are there for testing and comparison. |
| Durability | durable (the default) | Every commit is on disk when it returns. `nosync` is for benchmarks only. |
| Cache (`Options::cache_bytes`, `--cache-mib`) | about the size of your hot data, within your memory budget | Default 32 MiB. At 10 million records (4.3 GB file) a 32 MiB cache made reads 15 times slower than at 1 million; a 1 GiB cache brought them back up about 6.5 times and also made single-record commits 3 times faster (ADR 0001, runs C and C2). For data under a few hundred MB, 128–512 MiB is plenty. |
| Encryption at rest | on, if the file holds anything private | ADR 0003. Values are encrypted; record IDs, collection names and sizes are not. Keep the key in the OS keystore with `driply-vault` (Windows Credential Manager, macOS Keychain, Linux Secret Service, or a DPAPI key file), never in the code or next to the file. |
| Indexes | create them for fields you filter or sort on | `create_index` builds over existing data. On an encrypted file an index stores that field's values unencrypted, so it is refused unless you opt in. |
| Backups | `backup` to another file on a schedule | Backups write to a temporary name and rename on success, so an interrupted backup never leaves a half file. |
| Quota (`Options::quota_bytes`) | set one if several tenants or agents share a machine | Writes past it fail cleanly with `QuotaExhausted`. |

Compression (ADR 0014) is built but off by default and not enabled in the CLI, SDKs or
server; files written with it are refused by builds without it. Don't use it in trials yet.

## 3. What you can rely on today, and what you cannot

**Ready to try in a real project**

- Records, compare-and-set, transactions, snapshots; streams with dedup and durable
  consumer offsets; agent checkpoints and leased tasks with fencing tokens.
- DriplyQL queries with parameters, single and compound indexes, `explain`.
- Agent memory: keyword recall (Thai included), hybrid recall with your own embeddings,
  the context pipeline with token budget and provenance.
- Search (`driply-search`): keyword, vector and hybrid, every hit re-checked against the
  database. Exact vector search is the default; switch to USearch above about 100,000 chunks.
- Import from JSON Lines, JSON, CSV and SQLite, restartable.
- Encryption at rest with OS keystore custody.
- Rust on Windows (fully tested), Python and Node on Windows (tested).

**Not ready, or not yet verified**

- Linux and macOS: the CI jobs for Python wheels, the Node SDK and the Linux keystore
  are written but have not passed a run yet. Expect to find platform bugs.
- The server (`driply-server`): a pilot with TLS, tokens and Raft replication. Do not
  put it on a network that matters yet.
- Sync between devices (`driply-sync`, ADR 0013): a first slice, the design is still
  "Proposed".
- Adaptive tuning (ADR 0015): recommendations only, nothing changes unless you apply it.
- Power loss on real hardware has not been tested (process kill and simulated power
  loss have). Keep backups.
- No independent review of the encryption design yet.
- Mobile: type-checked for Android and iOS, never built or run on a device.

### Things the first pilot ran into

From `pilots/local-agent` (documents through DocPipe into Driply, a small agent on top):

- **One process per file.** A second process that opens the same file gets a "file locked"
  storage error. Share one `Database` between threads (the SDKs allow it), or go through
  `driply-server`.
- **Stream names** must match `[A-Za-z_][A-Za-z0-9_]*` (at most 64 bytes): `agent_events`,
  not `agent.events`. Collection names follow the same rule.
- **Chunk offsets are UTF-8 bytes.** `start`/`end` of a search document's chunks count bytes
  of its `text`, not characters; a Thai character is 3 bytes. Tools that give character
  offsets (DocPipe, most chunkers) need converting.
- **Hits name a chunk only if the document has chunks.** `hit.chunk` is the chunk the vector
  index matched or, for a hit found by its words alone, the chunk holding the most of the
  query's words. Chunks need embeddings; a document stored without them has none. For
  citations either way, one search document per passage (file and pages in `meta`) is the
  simplest; it also keeps keyword scores per passage.
- **A finish after the lease ran out is accepted if nobody took the task over.** The fencing
  token protects against a worker whose task was reassigned, not against a slow one. If a
  late result must be refused, run a sweeper that re-leases expired tasks, or check
  `lease_expires_ms` yourself before acting.
- **Embedding is yours.** Driply stores and searches vectors; it does not compute them. Keep
  the model loaded in a long-running process: loading bge-m3 per question took 6 s of a 6 s
  answer, and 45 ms once it stayed loaded.

## 4. A first trial, step by step

1. Pick one feature of one application where losing the data would be annoying, not a
   disaster (an agent's memory or task state is a good fit).
2. Add Driply next to the existing store, not instead of it: write to both, read from
   Driply, compare. Keep the old store as the source of truth for the first weeks.
3. Use defaults except the cache: set it to roughly your data size, up to what the
   machine can spare.
4. Turn on encryption if the data is private, with the key in `driply-vault`.
5. Back up the file daily with `backup`, and check that a backup opens
   (`driply <backup> info` or Studio).
6. Point `driply-studio` at a copy of the file when you need to see what is inside.

## 5. What to record and send back

For each trial, keep a short note with:

- platform (OS and version, CPU, disk type), language binding and Driply commit;
- data size (records, file size) and cache size;
- the operations you use most and how fast they feel; anything slower than you expected,
  with a timing if you have one (`explain` output for slow queries);
- every error you got, with its code and message;
- anything confusing in the API or the docs.

These go into the issue tracker of the DriplyDB repository. A slow query with its
`explain` output, or a failing case we can run, is worth more than a general impression.
