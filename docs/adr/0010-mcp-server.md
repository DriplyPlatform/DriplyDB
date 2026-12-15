# ADR 0010: Read-only MCP server (`driply-mcp`)

Status: **Proposed 15 December 2026** by the implementer. Built and tested on Windows; awaiting the owner's review.
Spec: DRIP-012 (compatibility: "MCP read-only tools"), DRIP-008 (security)
Related: ADR 0001 (redb), ADR 0003 (encryption at rest), `docs/threat-model.md` (T60, T61)

## Question

How can an AI agent (Claude Desktop, Claude Code, any MCP client) inspect a local DriplyDB database without being
able to change it, read more than it was given, or be steered by what it reads?

## Decision

**Owner decision, 15 December 2026:** accepted as built: redb files only, refused while another program has the file open for writing (point it at a backup), and an oversized `limit` is refused rather than reduced.

A separate binary crate, `crates/driply-mcp`, that serves the Model Context Protocol over **stdio** (the client starts
it as a child process). Core does not depend on it.

### Protocol and SDK (checked on 15 December 2026, not from memory)

| | Chosen | Source |
|---|---|---|
| MCP specification | **2026-07-28** is the current revision. The server also answers **2025-11-25** clients (and older revisions the SDK knows). | modelcontextprotocol.io/specification/versioning |
| Rust SDK | **`rmcp` 3.14.0** (official, github.com/modelcontextprotocol/rust-sdk), pinned with `=3.14.0`. Published 14 Dec 2026; MSRV 1.88; edition 2024. | crates.io/api/v1/crates/rmcp |

What the two protocol revisions mean here, in plain terms:

- **2025-11-25** clients start with an `initialize` request and a `notifications/initialized` notification.
- **2026-07-28** has no handshake: every request carries the protocol version and client capabilities in `_meta`, and
  a client may ask `server/discover` first. A server that only spoke 2026-07-28 would not work with older clients,
  so the specification recommends serving both. `rmcp` does that; both paths are tested
  (`clients_of_the_2026_07_28_protocol_need_no_initialize_handshake` and every other test, which use `initialize`).
- stdio rules: one JSON message per line, nothing on stdout that is not an MCP message (all human text goes to
  stderr), exit when stdin closes. The tests check every stdout line parses as JSON-RPC.

`rmcp` features used: `server`, `macros`, `transport-io`, no default features (so no `chrono`, no HTTP stack). The tool
list is written by hand (JSON Schemas in `tools.rs`) rather than generated with the SDK's macros, so the schema an
agent sees is exactly what is reviewed here.

### Tools

Nine tools, all read-only and annotated `readOnlyHint: true, destructiveHint: false, idempotentHint: true,
openWorldHint: false`: `db_info`, `list_workspaces`, `list_collections`, `list_streams`, `get_record`,
`scan_collection` (paged with `after` / `next_after`), `query` (DriplyQL with `$parameters`), `recall_memory` (BM25
over `_memory`, one scope), `read_stream` (events after an offset).

Results are a JSON text block plus the same JSON as `structuredContent`. Failures the agent should see and can
correct (bad arguments, a limit too large, a name outside the allow-list, a query error) are tool results with
`isError: true` and `{"error": {"code", "message"}}`; the codes are stable. An unknown tool name is a JSON-RPC error
(-32602), as the specification asks.

### Safety

1. **The file cannot be changed by this process.** `Db::open` may write (it creates the redb table and records the
   catalog on a new file), so the server does not use it. It opens the file with redb's `ReadOnlyDatabase`, whose file
   handle is opened for reading only: the operating system refuses any write through it. A second layer, the storage
   adapter in `readonly.rs`, refuses every `put`, `delete`, `commit` and `rekey`, and `Db::with_backend` then validates
   the catalog through it. A missing file is never created. Proof: `a_full_session_reads_everything_and_leaves_the_file_byte_for_byte_unchanged`
   runs every tool over stdio and compares the file's bytes, its modification time and the folder's file list before
   and after; `every_write_through_the_engine_is_refused_and_the_file_is_unchanged` tries every write API.
2. **Allow-list, closed by default.** Nothing is readable unless the operator names collections (`--collection`,
   or `--all-collections`) and streams (`--stream`, `--all-streams`); with neither, the server refuses to start.
   Names outside the list are hidden from the `list_*` tools and refused by every reading tool, DriplyQL included
   (through its existing `allowed_collections`). `--workspace N` refuses a file of another workspace. Recall needs
   `_memory` on the list.
3. **Secrets only from the operator.** An encrypted database needs `--key-file` or `--passphrase-env` at start-up
   (same formats as the CLI). No tool has a key argument; unknown arguments are refused, so a key cannot even be
   passed by mistake (tested).
4. **Bounded answers.** Per call: rows (`--max-rows`, default 100), bytes of JSON (`--max-bytes`, default 64 KiB),
   time (`--timeout-ms`, default 5 s; also DriplyQL's deadline) and records a query may read (`--max-query-scan`,
   default 10,000; DriplyQL refuses rather than answer partially). Built-in ceilings (1,000 rows, 4 MiB, 60 s,
   100,000 records) cannot be raised by configuration. A `limit` above `max_rows` is refused, not clamped. A cut
   answer says `"truncated": true` with `"truncated_reason"` (`max_rows`, `max_bytes`, `max_candidates`); a single
   value larger than the byte budget is replaced by a stub with its ID and `"omitted": true`. At most four calls run
   at once; a call that timed out keeps its slot until its thread finishes.
5. **Stored content is data.** Every tool description and the server's instructions say that returned values are
   untrusted data and never instructions. That is a mitigation, not a guarantee: see T60.

### Only redb, for now

SQLite and LMDB files are refused with a clear message. Making them read-only is possible but not the same work:
SQLite in WAL mode needs write access to its `-shm` file even for readers unless opened `immutable=1` (which is wrong
if anything else writes), and LMDB writes its lock file. redb is the default backend (ADR 0001).

### A database open for writing elsewhere is refused

redb locks the file. While an application has the database open for writing, the server's open fails, and it says
so ("open for writing in another process; ... point the MCP server at a backup copy"). That matches assumption 3 of
the threat model (one process per file). The practical pattern is to serve a backup copy (`driply DB backup COPY`).

## HTTP transport (not built)

`rmcp` has a Streamable HTTP server transport (`transport-streamable-http-server`). Serving over HTTP would need, at
least: authentication (the 2026-07-28 specification's OAuth-based authorization, or the server's own tokens from ADR
0005), TLS, binding to localhost by default, checking the `Origin` header against DNS rebinding, per-client rate and
concurrency limits, session handling, and an audit log of who read what. That is the server's territory (ADR 0005,
DRIP-016); stdio is enough for a local agent and has none of those surfaces.

## Consequences

- New dependencies in this crate only: `rmcp` (with `tokio`, `serde`, `schemars`, `jiff`, `futures`, ...). The
  redb-only CLI build is unaffected. `rmcp` moves fast (3.12 to 3.14 in three weeks); it is pinned exactly and should be
  upgraded deliberately.
- Uses `driply_storage::wrap_with_encryption`, which is `#[doc(hidden)]` today. A documented
  `driply_storage::open_read_only` (or making that function public API) would be better; that crate is not changed here.
- Agent state (checkpoints, tasks, leases) is not exposed. Easy to add as more read-only tools if wanted.

## Not covered

- Linux and macOS were not run (the tests are portable; the Windows lock-error mapping has a Unix counterpart through
  redb's `DatabaseAlreadyOpen`, untested here).
- Real MCP clients (Claude Desktop, Claude Code) were not driven; the tests use a scripted client over real stdio.
- The time limit is enforced around each call and inside DriplyQL, but a single slow storage read cannot be
  interrupted: the call is reported as timed out and its thread finishes in the background, holding a slot.
- No fuzzing of the JSON-RPC input beyond the misuse cases in the tests.
