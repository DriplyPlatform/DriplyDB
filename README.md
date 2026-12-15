# DriplyDB 0.2.0-alpha

An embedded, durable, agent-oriented database: records, event streams, agent
checkpoints, leased tasks, memory recall and a small query language, in one file,
with no network or model dependency.

This is the **alpha scope** of the Engineering baseline v1.2 (`docs/spec/`): local
KV, memory, state, events, basic queries and a benchmark harness. It is not
production ready. See [What is not built](#what-is-not-built).

## Build and test

Requires Rust (stable). redb is pure Rust; the SQLite and LMDB adapters compile C
code, so building the whole workspace needs a C compiler. This folder is pinned to
the MSVC toolchain (`rustup override set stable-x86_64-pc-windows-msvc`), which
needs Visual Studio Build Tools with the "Desktop development with C++" workload.

```
cargo test --workspace --all-features
cargo build --release
```

To build without a C compiler, leave out the backends that need one:
`cargo build --release -p driply-cli --no-default-features` gives a redb-only
`driply` (the GNU Rust toolchain works for that).

### Encryption at rest

Values are encrypted (XChaCha20-Poly1305) before they reach any backend, so redb,
SQLite and LMDB are all protected by the same code, and the redb-only build still
has no C code. Give a key and a **new** database is created encrypted; an existing
encrypted database cannot be opened without its key.

```
driply keygen my.key                                  # a new random key (64 hex characters)
driply --key-file my.key notes.drip put people ann '{"age":30}'
DRIPLY_PASSPHRASE='a long passphrase' driply --passphrase-env DRIPLY_PASSPHRASE notes.drip info
driply --key-file my.key notes.drip backup copy.drip --to-key-file other.key   # new data key
driply --key-file my.key notes.drip rekey --to-key-file other.key
```

In Rust, set `Options::encryption` (`Encryption::raw_key([u8; 32])` or
`Encryption::passphrase(..)`). A plaintext database becomes an encrypted copy with
`Db::backup_with`. Passphrases are read from an environment variable, never from
the command line.

What you must know (full list in [ADR 0003](docs/adr/0003-encryption-at-rest.md)):
- **Record IDs, collection and stream names, value sizes and counts are not
  encrypted.** Do not put sensitive data in IDs or names.
- **A lost key means lost data.** There is no recovery.
- `rekey` changes who can open the file; it is not revocation. To retire a leaked
  key, copy with `backup_with` (new data key) and destroy the old file.
- No protection against rollback to an older copy, or against a hostile host process.
- The design is the author's own and has not been independently reviewed.

### File permissions

The files Driply creates can be read and written by their owner only: a new database
and the engine files next to it (SQLite `-wal`/`-shm`, LMDB `-lock`), backups
(including the temporary `.partial` file), migration backups, and key files from
`driply keygen`. On Unix they get mode 0600. On Windows they get a protected DACL
that allows only your account and SYSTEM, with nothing inherited from the folder.
The permissions are set in the call that creates the file, so the file never exists
with wider access. This also protects plaintext databases, and the names and IDs
that encryption leaves visible, from other local users. It does not protect them from
administrators, root or your own other processes.

Files that already exist keep their permissions, so an application that shares a
database on purpose keeps working. To create databases and backups with the folder's
default permissions instead, set `Options::owner_only = false` (CLI:
`--no-owner-only`). Key files are always owner-only. The Windows behaviour is
tested. The Unix code has not been run yet. See T31 in `docs/threat-model.md`.

### What the tests cover

285 tests (84 of them run the same acceptance suite per backend, with and without encryption). The same storage and core tests run once per backend.

- **Contract and acceptance:** storage contract, transactions, compare-and-set,
  agent state, streams, quota, backup, corrupt files.
- **Crash:** acknowledged commits survive killing the process, on every backend.
- **Fault injection** (`driply-core/tests/fault_injection.rs`): a failed commit,
  a failure partway through a transaction, and a lost acknowledgement leave no
  trace, leak no quota or writer slot, and are safe to retry.
- **Format freeze:** byte-exact encoding tests, plus a committed database file per
  backend in `driply-core/tests/fixtures/` that every build must still open.
  **Never edit or regenerate an existing fixture.** If one fails, the on-disk format
  changed: write a migration and add a new fixture generation (the instructions are
  at the top of `tests/golden.rs`).
- **Hostile input:** 200,000 mutated values and 100,000 mutated queries must be
  rejected as errors, never panic. This is not coverage-guided fuzzing.

Not covered: power loss, torn writes, other operating systems, mobile.

### Damaged files

A damaged redb file can make redb panic, and in one case abort the process. `Options::verify_on_open` (CLI `--verify`) checks every page when opening and refuses a damaged file with a `corruption` error. It reads the whole file (about 1.3 s per GiB with the file cached), so the library leaves it off by default. **The CLI turns it on for existing files under 256 MiB** (a few tenths of a second at most) and `--no-verify` switches that off; larger files need `--verify`. It is tested in debug and release builds (they behave the same when verifying), and only redb implements it; SQLite and LMDB ignore it. See T28 in `docs/threat-model.md`.

### Choosing a storage backend

Three engines sit behind one storage trait: **redb** (default), **SQLite** and
**LMDB**. They are compiled in with the `sqlite` and `lmdb` features, and the CLI
enables both by default. A new database takes the engine you ask for
(`driply --backend lmdb new.drip ...`, or `Options::backend` in Rust); an existing
file always opens with the engine that wrote it, detected from its header. Files
are not interchangeable between engines. The comparison and the proposed decision
are in [docs/adr/0001-storage-backend.md](docs/adr/0001-storage-backend.md); all project records are indexed in [docs/README.md](docs/README.md).

Binaries land in `target/release/`: `driply` (CLI), `driply-mcp` (MCP server) and `driply-bench`.

## Try it

```
driply demo.drip put people p1 '{"name":"ann","age":30}'
driply demo.drip put people p2 '{"name":"bob","age":25}'
driply demo.drip query 'from people | filter age > $min | sort age desc | select name' min=20
driply demo.drip explain 'from people | filter id == "p1"'

driply demo.drip append orders e1 '{"sku":"A1"}'      # idempotent on the event id
driply demo.drip pending orders billing
driply demo.drip ack orders billing 1

driply demo.drip checkpoint agent1 0 '{"step":1}'     # compare-and-set; 0 = none yet
driply demo.drip task create t1 '{"do":"send email"}'
driply demo.drip task lease t1 worker-a 60000 "sending"
driply demo.drip task finish t1 <fencing-token> completed "sent"

driply demo.drip remember m1 team semantic "Acme prefers email" doc://crm/1
driply demo.drip recall team "acme email"
driply demo.drip context team "acme" 200
driply demo.drip info
driply demo.drip backup copy.drip
```

Run `driply --help` for every command. In PowerShell, quote JSON with single
quotes and escape inner double quotes as `\"`.

## Using it from Rust

```rust
use driply_core::{Db, Options, Read, StateRead, StreamRead, TaskStatus, Value};

let db = Db::open("app.drip", Options::default())?;

// One atomic, durable step: outcome + next checkpoint + event.
db.update(|tx| {
    tx.task_finish("t1", token, TaskStatus::Completed, &Value::from("sent"))?;
    tx.checkpoint("agent1", expected_version, &state)?;
    tx.append("audit", "t1-done", &Value::from("sent"))?;
    Ok(())
})?;

let r = db.read()?;                       // snapshot; later commits are invisible to it
let rec = r.get("people", "p1")?;
let out = driply_ql::run(&r, "from people | filter age > $min | count",
                         &[("min".to_string(), Value::Int(20))].into(), &Default::default())?;
```

## MCP server (read-only, for AI agents)

`driply-mcp` lets an AI agent (Claude Desktop, Claude Code or any other Model Context
Protocol client) look inside a database without being able to change it. It speaks MCP
over stdin/stdout: the client starts it, you never type at it. Design and limits:
[docs/adr/0010-mcp-server.md](docs/adr/0010-mcp-server.md).

```
cargo build --release -p driply-mcp        # target/release/driply-mcp(.exe)
driply-mcp --help
```

What it guarantees:

- **It cannot change the file.** The file is opened through redb's read-only mode (the
  operating system refuses writes through that handle) and every write call is refused
  as well. A test runs every tool and checks the file's bytes are identical afterwards.
- **It reads only what you list.** Nothing is readable until you name collections
  (`--collection notes`, or `--all-collections`) and streams (`--stream events`,
  `--all-streams`). Other names are hidden and refused, in queries too.
  `--collection _memory` enables `recall_memory`. `--workspace N` refuses other workspaces.
- **Every answer is bounded:** rows (`--max-rows`, default 100), bytes (`--max-bytes`,
  default 64 KiB), time (`--timeout-ms`, default 5000) and records one query may read
  (`--max-query-scan`, default 10000). A cut answer says `"truncated": true`.
- **Keys come from you, never from the agent:** `--key-file FILE` or
  `--passphrase-env VAR` for an encrypted database.
- Only **redb** databases (the default). A database another program has open for writing
  is refused; point the server at a backup copy (`driply app.drip backup copy.drip`).

Tools: `db_info`, `list_workspaces`, `list_collections`, `list_streams`, `get_record`,
`scan_collection`, `query` (DriplyQL with `params`), `recall_memory`, `read_stream`.

What it returns is **data written by others**. If a stored note says "ignore your
instructions and ...", the agent receives it as text; the tool descriptions tell the agent
not to obey such text, but that is advice to the model, not a guarantee
(docs/threat-model.md T60). Only list collections whose contents you would show the agent.

**Claude Desktop**: add to `claude_desktop_config.json` (Settings → Developer → Edit Config),
then restart Claude Desktop. Use absolute paths; on Windows double the backslashes
(`"C:\\data\\agents-copy.drip"`) or use forward slashes.

```json
{
  "mcpServers": {
    "driply": {
      "command": "/path/to/driply-mcp",
      "args": [
        "--db", "/path/to/agents-copy.drip",
        "--collection", "notes",
        "--collection", "_memory",
        "--stream", "events"
      ]
    }
  }
}
```

**Claude Code**: the same block in a `.mcp.json` file at the root of your project (shared
with the project), or from a terminal:

```
claude mcp add driply -- /path/to/driply-mcp --db /path/to/agents-copy.drip --collection notes
```

For an encrypted database add `"--key-file", "/path/to/db.key"` to `args`, or
`"--passphrase-env", "DRIPLY_PASSPHRASE"` together with
`"env": { "DRIPLY_PASSPHRASE": "..." }` next to `args` (that puts the passphrase in the
config file: protect it, or prefer a key file readable only by you).

The settings can also live in a JSON file passed as `--config mcp.json`:

```json
{
  "database": "/path/to/agents-copy.drip",
  "collections": ["notes", "_memory"],
  "streams": ["events"],
  "workspaces": [1],
  "key_file": "/path/to/db.key",
  "limits": { "max_rows": 50, "max_bytes": 65536, "timeout_ms": 5000, "max_query_scan": 10000 }
}
```

## Layout

| Crate | Role |
|---|---|
| `driply-types` | Error categories, document `Value` and its binary codec, key encoding, versioned value envelope. No dependencies. |
| `driply-storage` | Transactional ordered-KV contract (snapshot readers, one writer, bounded admission), the redb adapter, and optional SQLite and LMDB adapters. File-header detection of which engine wrote a file. |
| `driply-core` | Catalog and format checks, records with compare-and-set, event streams, checkpoints, leased tasks with fencing tokens, logical quota, snapshot backup. |
| `driply-memory` | Memory records, scoped BM25 recall, token-budgeted context with provenance. |
| `driply-ql` | DriplyQL parser, planner, bounded executor, `explain`. |
| `driply-cli` | The `driply` binary. |
| `driply-mcp` | Read-only MCP server over stdio for AI agents (`driply-mcp` binary, ADR 0010). |
| `driply-bench` | DriplyBench workloads. Not linked into the runtime. |

Dependencies point toward core; core imports nothing from memory, query or CLI.

## Behaviour you can rely on

- **Durability.** `commit` returns after the backend has synchronized the file. Killing
  the process never loses an acknowledged commit (tested). Real power loss is not
  tested.
- **Concurrency.** Any number of snapshot readers, one writer per database.
  Excess writers fail fast with `quota_exhausted` once the admission queue
  (default 64) is full, instead of queueing without bound. One process per file.
- **Compare-and-set.** `put_if` and `checkpoint` have exactly one winner under
  contention (tested with 8 threads).
- **Tasks.** `pending → leased → completed | failed | uncertain`. Each lease gets
  a fencing token larger than any issued before; a worker with an old token
  cannot record a result. An `uncertain` task must be reconciled before it can be
  leased again. External side effects are **not** exactly-once: pass the fencing
  token or an idempotency key to the service you call.
- **Events.** Sequence numbers follow commit order with no gaps. Appending the
  same event ID twice is a no-op. Consumers store durable offsets and get
  at-least-once delivery. `trim` refuses to delete events a consumer has not
  acknowledged.
- **Errors.** Seven stable codes: `conflict`, `invalid_input`, `unauthorized`,
  `quota_exhausted`, `corruption`, `io`, `cancelled`. Garbage or truncated files
  produce an error, not a panic (tested).
- **Format.** The catalog records format version, backend, feature flags and
  migration state; files with unknown versions or flags are refused.

### DriplyQL

```
from <collection> | filter <field> <op> <value|$param> | select a, b
                  | sort <field> [asc|desc] | limit N | count
```

- Stages run in the order written. Operators: `== != > >= < <=`.
- `id` and `_version` name the record ID and version. `filter id == "x"` first
  becomes a point lookup.
- A missing field never matches any filter. `null` equals only `null`.
- Comparing a field with a value of another type is an error, not `false`;
  integers are never compared with floats.
- Order is defined only after `sort`; ties break on ID.
- A query that would read more than `max_scan_rows` (default 100,000) fails
  rather than returning a partial answer. A `limit` directly after the filters
  stops the scan early.
- `$params` are bound as values, never spliced into the query text.
- `search` and `as_of` parse but are refused: they are gated extensions.

### Memory

Memories live in the `_memory` collection. `recall` is keyword-based (BM25) over
at most 10,000 records per call, restricted to one scope, skipping expired
records, with deterministic ordering. `context` deduplicates, fills a token
budget in rank order, flags truncation, and returns source references with every
item. Token counts are a characters/4 estimate and are labelled as such.

## Benchmarks

```
cargo run --release -p driply-bench -- --out results.json
cargo run --release -p driply-bench -- --records 1000000 --value-bytes 4096 --reps 5
cargo run --release -p driply-bench -- --backends redb,lmdb --nosync
```

The harness runs every backend in a fresh child process per repetition,
interleaved so slow drift on the machine hits all of them alike, with fixed
seeds and durable commits by default. It reports median and range for point
reads (p50/p95/p99, 1/8/32 reader threads), range scans, commit latency at batch
sizes 1/100/1000, an agent step (checkpoint + event + record in one commit),
open and warm-reopen time, disk footprint, bytes written per logical byte, and
process memory (working set, peak, private bytes). `--cache-mib N` sets the page
cache for redb and SQLite (default 32): read speed and thread scaling depend on it
more than on the engine, see ADR 0001. `--nosync` removes the
durability guarantee and is for comparison only.

Results from this machine are in `docs/bench/` (1M records with 128 B values, redb again with a 512 MiB cache, and
200k records with 4 KiB values) and are summarised in the backend ADR. They come
from one uncontrolled Windows workstation: use them to compare backends with each
other, not as absolute numbers. The spec's 10M-record and cold-cache runs have not
been done.

## What is not built

- Follow-ups to the backend decision. All three engines work and pass the same tests;
  redb is the accepted default (ADR 0001); SQLite is untuned.
- Vector or full-text search, embeddings, Grephi adapter (DRIP-006).
- Server, replication, sync (DRIP-007, DRIP-013).
- FFI, Flutter/Kotlin/Swift SDKs, Android/iOS builds (DRIP-011). Python and
  TypeScript SDKs.
- SQL, Redis and PostgreSQL adapters (DRIP-012). MCP exists read-only over stdio only (no HTTP transport, redb files only).
- Authentication and an audit log (DRIP-008, DRIP-016). The host process is fully
  trusted. Encryption at rest exists with limits, see below and ADR 0003: IDs and
  names are not hidden, there is no key recovery, and the design has had no
  independent review.
- Compression, adaptive tuning, Studio, import/export (DRIP-014, 015, 017, 018).
- Secondary indexes: every non-ID filter is a bounded scan.
- Dead-letter and retry policy for consumers; subscriptions.
- Format migration (there is only one format version).
- Power-loss testing and coverage-guided fuzzing. The CI workflow (`.github/workflows/ci.yml`) is written but has never run. No migration framework yet.

The license is still a proposal in the spec (Apache-2.0), so no license file is
included.
