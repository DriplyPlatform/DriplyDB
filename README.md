# DriplyDB 0.2.0-alpha

An embedded, durable, agent-oriented database: records, event streams, agent
checkpoints, leased tasks, memory recall and a small query language, in one file,
with no network or model dependency.

This is the **alpha scope** of the Engineering baseline v1.2 (`docs/spec/`): local
KV, memory, state, events, basic queries and a benchmark harness. It is not
production ready. See [What is not built](#what-is-not-built). To try it in a real
project, start with [docs/using-driply.md](docs/using-driply.md).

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
`driply` (the GNU Rust toolchain works for that), and
`cargo build --release -p driply-vault --no-default-features` the same for `driply-vault`.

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
- **An index makes the indexed field readable.** In an encrypted database an index
  stores that field's values unencrypted, so creating one is refused unless you pass
  `--reveal-values` (`IndexOptions::reveal_values_in_encrypted_file`). See
  [Secondary indexes](#secondary-indexes).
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

### Keys in the OS keystore (`driply-vault`)

`driply-vault` keeps a database key in this machine's keystore instead of a file:
Windows Credential Manager, the macOS Keychain, or the Linux Secret Service (GNOME
Keyring, KWallet).

```
driply-vault store orders --generate          # a new random key, kept under the name "orders"
driply-vault store orders --from-key-file my.key   # or copy an existing key file into the keystore
driply-vault check orders --db orders.drip    # is it there, and does it open this database?
driply-vault export orders --to-key-file E:\orders-backup.key   # a backup copy (see the warning below)
driply-vault remove orders --yes
```

A key is never taken from the command line and never printed: `store` reads it
from a prompt (without echo), from standard input (`--stdin`), or from a key file.
`store` will not overwrite a key unless you add `--replace`.

**Back up a keystore key with `export`.** It writes the key into a new key file (the
`driply keygen` format), readable by you only, and never overwrites an existing file.

> **Warning: an exported key file holds the key in clear.** Anyone who can read it can
> open every database that key encrypts. Write it straight to a removable drive (or put
> its contents in a password manager), keep that offline and somewhere safe, and do not
> leave a copy on the computer or next to the database. To use it again:
> `driply-vault store orders --from-key-file E:\orders-backup.key`.

**On Windows, a key file encrypted for your account (DPAPI).** Instead of Credential
Manager, the key can live in a file that Windows encrypts for the current Windows user:

```
driply-vault store --to-dpapi-file orders.dpapi --generate
driply-vault check --dpapi-file orders.dpapi --db orders.drip
driply-vault export --dpapi-file orders.dpapi --to-key-file E:\orders-backup.key
```

A copy of that file is useless on another machine or to another Windows user, so it is
safe against a stolen disk or a copied folder. It is **not** safe against programs you
run yourself: any program running as you can decrypt it, without a prompt. It is also
lost if your Windows profile is lost, or if an administrator resets your password (a
password you change yourself is fine), so export a backup too.

In Rust, every key source (keystore, DPAPI key file, key file, passphrase) implements
`driply_vault::KeyProvider`, whose `encryption()` gives the value for
`Options::encryption`:

```rust
let key = driply_vault::KeystoreKey::new("orders")?;
let db = Db::open("orders.drip", Options { encryption: Some(key.encryption()?), ..Options::default() })?;
```

What you must know (details in [ADR 0009](docs/adr/0009-vault-keys-rotation-identities.md)
and T50 to T59 in `docs/threat-model.md`):
- The keystore (and a DPAPI key file) protects a key from **other** users and from a
  copied disk, not from programs you run yourself.
- **A key kept only in the keystore is lost with it** (reinstall, new machine,
  `remove`). `--generate` warns about this. Keep a copy with `export`, offline.
- A headless Linux server usually has no Secret Service; `driply-vault` says so,
  and you use a key file there (the server's choice too, ADR 0005).
- Tested on Windows (keystore and DPAPI key file: create, read, open an encrypted
  database, remove; export). On Linux only the "no Secret Service" path has been run
  so far; a CI job that starts a Secret Service (gnome-keyring) is written but has not
  run yet. macOS has not been run.
- Keys are changed offline in v1 (owner decision, ADR 0009 O1): `driply rekey` replaces
  the key that unlocks a file; copying it to a new file under a new key (`backup_with`)
  also replaces the inner data key. Online rotation, agent identities and audited key
  access are designed (ADR 0009), not built.

### What the tests cover

600 tests on Windows (84 of them run the same acceptance suite per backend, with and without encryption; 10 more check the change feed and snapshots on every backend, with and without encryption). The same storage and core tests run once per backend.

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
- **Import** (`driply-import`, `driply-cli/tests/import.rs`): round trips for every
  source; the CLI killed in the middle of an import on every backend, and storage
  that dies at every commit and at sampled writes, each time resumed to exactly the
  uninterrupted result; conflicts, quota, rejected rows, dry run, verification that
  notices a changed source or target; 12,000 mutated JSON and CSV inputs and 300
  damaged SQLite files (60,000 and 1,500 in a release build) that must give rows or
  errors, never a panic, with memory checked.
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

Binaries land in `target/release/`: `driply` (CLI), `driply-mcp` (MCP server), `driply-studio`, `driply-vault` and `driply-bench`.

## Try it

```
driply demo.drip put people p1 '{"name":"ann","age":30}'
driply demo.drip put people p2 '{"name":"bob","age":25}'
driply demo.drip query 'from people | filter age > $min | sort age desc | select name' min=20
driply demo.drip explain 'from people | filter id == "p1"'
driply demo.drip index create people by_age age       # filters and sorts on age stop scanning
driply demo.drip explain 'from people | filter age > 20'
driply demo.drip index list
driply demo.drip index verify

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


### Importing data

`driply import` brings a file into a collection (DRIP-018). Sources: JSON Lines,
one JSON array, CSV, and one table of a SQLite database file.

```
driply demo.drip import people.csv people --dry-run        # read and check, write nothing
driply demo.drip import people.csv people                  # IDs from the `id` column
driply demo.drip import events.jsonl events --id field:event_id --max-errors 100 --rejects bad.jsonl
driply demo.drip import old.sqlite customers --table customers --conflict skip
driply demo.drip import --help                             # every option
```

What it does, and what it does not:

- **Restartable.** Rows are committed in batches (10,000 by default). Each batch
  and a checkpoint are one transaction, so after a crash, a kill or an error the
  database holds a whole number of batches and knows which. Run the same command
  again and it continues after them: no duplicates, no gaps. The checkpoint is a
  record in the `_import` collection.
- **Verified.** After the last batch the source is read again and the collection
  is scanned; record counts and a content checksum must match what was recorded
  while importing, or the import fails. The checksum catches accidents (a lost,
  duplicated or changed record); it is not protection against tampering.
  `--no-verify` skips it.
- **Rejected rows** (bad JSON, wrong number of CSV fields, a value that does not
  fit its column type, invalid UTF-8, a missing or unusable ID, a record over the
  size limit) are reported with row number, byte offset and reason, and written to
  the `--rejects` file if one is given. The import stops when there are more than
  `--max-errors` (default 0).
- **Existing IDs:** `--conflict fail` (default: stop), `skip` (keep the existing
  record) or `overwrite`. A duplicate ID inside the source is treated the same way.
- **IDs:** the field `id` by default for JSON and CSV (`--id field:NAME` for
  another, `--id row` to number the rows); the primary key for SQLite, or the
  rowid when the table has none (`--id pk`, `--id rowid`). Several key columns are
  joined with `/`.
- **Types.** JSON keeps its own types (whole numbers outside the 64-bit range become
  floats). CSV column types are guessed from the first 1,000 rows (`--infer-rows`):
  int, float, `true`/`false`, otherwise string; a number written with leading zeros
  stays a string. `--types zip=string,age=int` sets them explicitly, `--no-infer`
  makes everything a string. An empty cell is null in a typed column and an empty
  string in a string column. SQLite values keep the type they were stored with
  (INTEGER, REAL, TEXT, BLOB, NULL); `--types flag=bool,doc=json` converts a column.
  Dates and times are imported as the text or number they are: Driply has no
  timestamp type yet.
- **Memory.** The source is streamed. A 1.1 GB JSON Lines file (8 million rows)
  imports with about 60 MiB of memory; a single record over `--max-record-mib`
  (default 16) is rejected without being loaded.
- **Not atomic as a whole.** A failed import leaves its committed batches in the
  collection (and continues from them next time). Importing into a staging
  collection and switching over in one step needs a collection rename, which the
  engine does not have yet.
- **One writer.** Nothing else should write to the target collection while an
  import runs; if something does, verification fails.
- Text must be UTF-8. Servers (PostgreSQL, Redis, MongoDB) and export are not built.
- The SQLite source needs a build with the `sqlite` feature (the default). The
  redb-only build imports JSON and CSV.

Measured on a Windows laptop (12 logical CPUs), release build, redb with durable
commits, default batch size, 1 million rows (the same data in each format, about
100 bytes a row as CSV and 136 as JSON). The machine
was running other builds at the time (near 100% CPU), so the figures are low and
noisy; the first column is the quietest run, the second the range of three busy runs.

| Source | Import, rows per second (quietest) | Busy runs | Parse and check only (`--dry-run`) |
|---|---|---|---|
| JSON Lines | 75,000 | 25,000 to 26,000 | 134,000 to 251,000 |
| JSON array | 57,000 | 19,000 to 30,000 | 187,000 |
| CSV | 49,000 | 22,000 to 25,000 | 189,000 |
| SQLite table | 38,000 | 25,000 to 27,000 | 51,000 to 114,000 |

The rates are for the import itself; verification then takes about another third to
half of that time. Most of the time is the
database write, not the parsing. Into the other engines, JSON Lines, busy machine:
SQLite 25,000 rows per second, LMDB 9,000. The 1.1 GB file (8 million rows) took
12 minutes on the busy machine including verification, peak memory 60 MiB (working
set; 55 MiB private), and left a 2.8 GB redb file.
## Looking inside a database: Driply Studio

`driply-studio` shows one database file in your web browser, read-only (DRIP-017):

```
driply-studio demo.drip                        # or: driply-studio --demo
driply-studio --key-file my.key secret.drip    # encrypted: --key-file or --passphrase-env VAR
```

It prints a link such as `http://127.0.0.1:53817/#token=...`; open it. Screens:
workspaces and collections with counts; a collection browser with paging and a
record viewer that shows each value's type (long values are cut, with "show all");
a DriplyQL editor with results and the `explain` plan; memory records with their
provenance and a recall box; streams with offsets and consumer positions; agent
checkpoints and tasks with lease holder and fencing token; database info. Light and
dark themes. `--demo` creates a temporary database with sample data.

What keeps it safe (details in `docs/threat-model.md`, T42 to T44):

- **It cannot change the file.** The file is opened through redb's read-only mode
  (the operating system gives Studio read access only), behind a storage layer that
  refuses every write, and the web server has only `GET`. A test browses every
  screen and checks the file is byte-for-byte unchanged.
- **Only you can read it.** It listens on 127.0.0.1 only, and every data request
  needs the random token from the link (new on every start). Other web pages cannot
  read the data: no CORS, foreign `Origin` and `Host` headers are refused, and a
  strict Content-Security-Policy is sent. Stored text is always shown as text,
  never as HTML.
- **Every request is bounded**: rows per page (500), rows shown per query (1,000),
  records a query may read (100,000), query time (5 s), response size (8 MiB).

Limits of this first version: redb files only (SQLite and LMDB files are refused);
the file must not be open in another program while Studio runs, and while Studio
runs no other program can open it for writing (redb's file lock), so point it at a
copy (`driply app.drip backup copy.drip`) to look at a database that is in use.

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

## Using it from other languages (C ABI and Python)

`crates/driply-ffi` is a C interface to the engine (ADR 0007), version 1.2: 56
functions (records, queries and `explain`, transactions, streams, memory and hybrid
memory recall, agent state, secondary indexes, file import with progress, and search
with the built-in keyword and exact vector engines), a generated header (`crates/driply-ffi/include/driply.h`), a shared and a static
library. A closed or wrong handle, a null pointer or bad text returns an error
code; it does not crash. Values and results are JSON. Build it with

```
cargo build -p driply-ffi --profile ffi
```

which writes `driply_ffi.dll` (or `libdriply_ffi.so` / `.dylib`) to `target/ffi`.
Use that profile, not `--release`: it lets the library catch an internal error and
report it instead of stopping the host program. A C example is in
`crates/driply-ffi/examples/c/smoke.c`.

`sdk/python` is the Python package `driply` on top of that library (plain
`ctypes`, Python 3.9+). Its wheels bundle the library, so installing one needs no
Rust and no compiler: `python sdk/python/scripts/build_wheel.py` builds one for
this machine (CI builds Windows x86_64, manylinux_2_28 x86_64, macOS arm64 and
x86_64). **Nothing is published to PyPI**; see `sdk/python/README.md`.

```python
import driply

with driply.open("app.drip") as db:
    db.put("people", "ada", {"name": "Ada", "age": 36})
    with db.transaction() as tx:              # saved together, or not at all
        tx.put("people", "bob", {"name": "Bob", "age": 25})
        tx.append("audit", "evt-1", {"added": "bob"})
    rows = db.query("from people | filter age > $min", {"min": 30}).rows
    try:
        db.put("people", "ada", {"age": 37}, expected_version=7)
    except driply.ConflictError:
        pass                                  # someone else changed it first
    db.create_index("people", "by_age", "age")
    print(db.explain("from people | filter age == 36"))   # uses by_age
    db.import_file("more.csv", "people", types={"age": "int"})  # restartable, verified
```

Run its tests with `uv run --project sdk/python pytest sdk/python/tests` (after
the build above). Verified on Windows only, also from an installed wheel; Linux and
macOS (tests and wheels) are in CI but those jobs have not run yet. Search is not
in the C ABI yet (ADR 0007, section 13). Android and iOS: the engine and the C ABI pass `cargo check` for
`aarch64-linux-android` and `aarch64-apple-ios`; nothing has been linked or run
on a device.
## Using it from Node.js and TypeScript

`sdk/node` is a TypeScript package (`@driply/node`, not published) over a native
addon, `crates/driply-node`, built with napi-rs directly on the engine crates
(ADR 0012). Every method returns a promise and the work runs on the addon's own
threads, so Node's JavaScript thread is never blocked. 64-bit integers come back
exactly (as a `bigint` when a JavaScript number cannot hold them) and bytes as
`Uint8Array`. Errors are `DriplyError` subclasses with the same codes as the C ABI.

```ts
import { open, ConflictError } from "@driply/node";

const db = await open("app.drip");
await db.put("people", "ada", { name: "Ada", age: 36 });
await db.transaction(async (tx) => {          // saved together, or not at all
  await tx.put("people", "bob", { name: "Bob", age: 25 });
  await tx.append("audit", "evt-1", { added: "bob" });
});
const { rows } = await db.query("from people | filter age > $min", { params: { min: 30 } });
await db.close();
```

Build and test it from `sdk/node`: `npm ci`, `npm run build:native`, `npm run build`,
`npm test` (49 tests: normal use, misuse, concurrency) and `npm run typecheck`. See
`sdk/node/README.md`. Verified on Windows with Node 26 only; the CI job for Windows,
Linux and macOS arm64 has not run yet.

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
| `driply-core` | Catalog and format checks, records with compare-and-set, secondary indexes (single and compound, with statistics), event streams, checkpoints, leased tasks with fencing tokens, logical quota, snapshot backup, change feed, long-lived read snapshots, optional value compression and compaction (`compression` feature, off by default). |
| `driply-memory` | Memory records, scoped BM25 recall, hybrid recall with caller-supplied embeddings (also inside the context pipeline), recent-candidate retrieval, consolidation with evidence links, token-budgeted context with provenance. |
| `driply-ql` | DriplyQL parser, cost-based planner over single and compound indexes, bounded executor, `explain` with estimates, plan cache, `as_of`, workload statistics and index/cache recommendations with apply and rollback (ADR 0015). |
| `driply-import` | Import from JSON Lines, JSON arrays, CSV and SQLite files: batches with a checkpoint, resume, verification, rejected-row reports. SQLite source behind the optional `sqlite` feature. |
| `driply-search` | Optional. Keyword, vector and hybrid search over documents kept as ordinary records, kept up to date from the core change feed. Exact, USearch, int8 and binary vector engines. The index is derived data that can always be rebuilt. Nothing else depends on it. |
| `driply-sync` | First slice of sync between devices (DRIP-013, ADR 0013): signed, optionally sealed change bundles built from the change feed, idempotent apply, tombstones, last-writer-wins by hybrid logical clock, restore detection. |
| `driply-cli` | The `driply` binary. |
| `driply-ffi` | The C ABI (version 1.2, with search and hybrid memory recall): handles, error codes, JSON values, generated `driply.h`. The way in for C, Python and future mobile SDKs. |
| `driply-node` | Node.js addon (napi-rs) behind the TypeScript SDK in `sdk/node`: async calls on its own threads, exact 64-bit integers and bytes (ADR 0012). |
| `driply-studio` | The `driply-studio` binary: read-only web page for one database file, on 127.0.0.1 (DRIP-017). |
| `driply-mcp` | Read-only MCP server over stdio for AI agents (`driply-mcp` binary, ADR 0010). |
| `driply-vault` | Where a database key comes from (OS keystore, key file, passphrase) behind one trait, and the `driply-vault` binary. Optional; core does not depend on it. |
| `driply-bench` | DriplyBench workloads. Not linked into the runtime. |
| `driply-server` | **Unsupported pilot (S1); not for the internet.** An OpenRaft 0.10.2 group of three nodes whose state machine applies replicated commands to `driply-core` databases on redb, over gRPC with TLS 1.3 (mutual TLS between nodes), server-issued tokens, roles and hash-chained audit logs. Raft log and snapshots encrypted at rest, snapshots built from core snapshots, followers fed from the change feed, adding and removing nodes, backup and restore of a running group. Tested by a deterministic simulation with network faults, crashes and membership changes (500 seeds), power-loss tests and a localhost cluster. See `docs/server-design.md` sections 15-17. |

Dependencies point toward core; core imports nothing from memory, query, CLI or FFI.
`sdk/python` is the Python package over `driply-ffi`; `sdk/node` is the TypeScript package over `driply-node`.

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
- **Change feed** (when enabled). Commit sequence numbers follow commit order with no
  gaps; the log is written in the data's own transaction (tested with a random model
  and by killing the process, on every backend, with and without encryption).

### Search (optional crate)

`driply-search` indexes documents for keyword search (BM25), vector search and a
hybrid of both (reciprocal rank fusion). Design and decisions: `docs/adr/0008-search.md`.
Measurements: `docs/bench/search-100k.md`.

- A document is an ordinary record, with its chunks and their embeddings inside it.
  `driply_search::put_document` writes one, but any write reaches the index: a plain
  `put`, a DriplyQL write, an import.
- The index follows the core change feed (ADR 0011) and remembers how far it got. If
  the database was restored or went back in time, the index notices and rebuilds. `status()` reports the
  lag; `rebuild()` refills it from the records. Deleting the index directory loses
  nothing: it is refilled at the next open (tested, including a process killed while
  indexing).
- Every result is read back from the database before it is returned. A document that
  was deleted, changed since it was indexed, or that the caller's `Access` does not
  permit is never returned, even when the index is stale or wrong (tested).
- Engines are cargo features. With none, the crate uses a built-in in-memory keyword
  index and an exact (compare with every vector) vector index, in pure Rust.
  `tantivy` adds an on-disk keyword index (pure Rust as configured). `usearch` adds an
  approximate vector index (C++, needs a C++17 compiler; built and tested on Windows
  only so far).
- With an encrypted database the index is kept in memory and saved only as encrypted
  snapshots; there is no setting that writes a readable index for an encrypted
  database (owner decision, 16 December 2026). See T40 in `docs/threat-model.md` for
  what that does and does not cover.
- **Thai.** Words are cut by the Unicode rules with a dictionary for Thai (ICU4X, pure
  Rust), so `กฎหมายแรงงาน` is found by `แรงงาน`. Thai digits match Arabic digits (`๒๕๖๗`
  = `2567`). On a small hand-made set of Thai legal and government texts this found
  every relevant document in the top 5 (the first version found 40%):
  `docs/bench/thai-keyword-recall.md`. The same word cutting is used by memory recall.
- **From DriplyQL:** `from docs | search $q | limit 10` (feature `ql`, see DriplyQL below).
- **Vectors.** The exact vector index is the default and never misses. USearch (approximate,
  needs a C++ compiler) was measured on 22,306 real bge-m3 embeddings of Thai and English
  text: it finds 98.6% of the true ten nearest with Driply's settings, in a few milliseconds.
  Exact search took 11 ms per query at 22k chunks and 60–100 ms at 200k, so USearch is
  recommended above about 100,000 chunks: `docs/bench/search-real-embeddings.md`.

```
cargo test -p driply-search                       # no optional engine, no C compiler
cargo test -p driply-search --features tantivy,ql # still no C compiler
cargo test -p driply-search --all-features        # adds USearch (C++)
cargo run --release -p driply-search --all-features --example search_bench -- --docs 100000 --recall
cargo run --release -p driply-search --features usearch --example real_recall -- corpus.f32 queries.f32
```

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
- `search <text|$param>` must be the first stage. It needs a search index, passed to
  `driply_ql::execute_with` / `run_with` / `explain_with` as a `SearchSource`
  (`driply_search::QlSearch`, feature `ql`, carries the caller's `Access`). It yields
  the best matches, best first, with the score in `_score`: as many as a `limit`
  directly after it asks for, otherwise 100. Later stages work on those rows only.
  Every match is read again from the query's own snapshot and dropped if it was
  deleted, changed since it was indexed, or is not readable by the caller.
  `Output::index_lag` says how far behind the index was. Without a search index the
  stage is refused as before (so the MCP server and the C ABI still refuse it).
- `as_of` parses but is refused: it is a gated extension.
- A filter or `sort ... | limit` on an indexed field reads through the index. The
  answer is the same as without the index, only faster; `explain` shows which is used.

### Secondary indexes

An index on one field lets queries that filter or sort on that field read only the
records they need. Details and limits are in
[ADR 0006](docs/adr/0006-secondary-indexes.md).

```
driply app.drip index create people by_age age
driply app.drip index list
driply app.drip index verify          # compares every index with its records
driply app.drip index drop people by_age
```

In Rust: `db.create_index("people", "by_age", "age", &IndexOptions::default())?`,
`db.drop_index(..)`, `db.indexes(..)`, `db.verify_indexes()`.

- **Kept up to date automatically.** The index entry is written in the same
  transaction as the record, on every backend.
- **Building over existing data** runs in batches and can be interrupted. An
  unfinished index is listed as `building` and is not used by queries;
  `index build` (`Db::build_index`) finishes it from where it stopped.
- **What uses it:** leading filters with `== > >= < <=` (and `== null`, `!= null`),
  several filters on the same field combined into one range, `count` after such
  filters (answered from the index alone), and `sort f | limit n` directly after
  the filters. Not used for `!=` a value, for a `sort` without `limit`, or behind
  a stage that is not a filter.
- **Same answers.** The index is used only when the result is certain to equal the
  scan's, including errors. If some record holds a value of another type in that
  field (which makes the scan fail the query), the scan is used and `explain` says so.
- **Limits:** one field per index, top-level fields only, at most 16 per collection.
  Strings are indexed by their first 64 bytes (longer values still give exact
  answers). No statistics: with two usable indexes the planner prefers an equality
  filter, then a range, without knowing which matches fewer records.
- **Format:** the file stays format version 1. A file that has an index sets a
  feature flag, and builds without index support refuse to open it until the
  indexes are dropped.
- **Encryption:** see above. Index entries hold the field's values unencrypted.
- Index entries count toward the logical size and the quota.

`driply_ql::PlanCache` keeps parsed queries by their text so a repeated query is
parsed once. It does not cache which index is used; that is decided on every run.

### Change feed and long-lived snapshots

Off by default; `db.enable_change_feed(FeedRetention::default())` turns it on for one database. From then on every
write transaction that changes something gets the next commit sequence number, and a log entry per change (record,
event, consumer offset, checkpoint, task) is written in the same transaction, so the log can never disagree with the
data. Entries name what changed; values are read from the database. Consumers keep a `FeedPosition` and call
`feed_read(&position, max_changes)`; they are told when they fell behind the retained log or when the database is no
longer the history they followed (restored from an older copy, commits lost, another database), and then rebuild.
Registered consumers hold trimming back up to a maximum. Enabling it sets a feature flag, so older builds refuse the
file until `disable_change_feed`.

`db.snapshot(label, ttl)` returns a read view that can be kept across calls and threads until its deadline (at most
10 minutes by default); `db.readers()` lists every open reader with its age. A held snapshot makes the engine keep old
data (redb file, SQLite write-ahead log, LMDB map). Details, costs and limits: [ADR 0011](docs/adr/0011-change-feed-and-snapshots.md).

### Memory

Memories live in the `_memory` collection. `recall` is keyword-based (BM25) over
at most 10,000 records per call, restricted to one scope, skipping expired
records, with deterministic ordering. `context` deduplicates, fills a token
budget in rank order, flags truncation, and returns source references with every
item. Token counts are a characters/4 estimate and are labelled as such. Words are cut
as the search index cuts them (Thai included).

Vector recall is opt-in: `remember_embedded` stores a memory with its embedding (its
`embedding_model_id` names the model); a `driply_search::SearchIndex` opened with
`memory_index_config(model, dims)` follows it through the change feed;
`recall_hybrid` combines the keyword ranking with the nearest memories by reciprocal
rank fusion, also inside the context pipeline. Vector candidates are re-read and dropped
if forgotten, replaced, of another scope or expired, however far behind the index is.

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

Results from this machine are in `docs/bench/` (1M records with 128 B values, redb again with a 512 MiB cache,
200k records with 4 KiB values, and 10M records with 128 B values) and are summarised in the backend ADR.
They come from one Windows workstation: use them to compare backends with each other, not as
absolute numbers. At 10M records with the default 32 MiB cache, redb and SQLite reads are 10 to
15 times slower than at 1M because the data no longer fits the cache. A 1 GiB redb cache (a
quarter of the file) brought reads back up by about 6 times, at 1.35 GB of memory; set
`--cache-mib` (or `Options::cache_bytes`) near the size of the hot data. Cold-cache runs have not been done.

### Index against scan

```
cargo run --release -p driply-bench -- --index --records 100000 --reps 3 --commits 100
```

`--index` loads a collection, times four queries by scan, builds an index on the
filtered field, times the same queries again, checks that both give the same
answer and that the index verifies. 100,000 records with 128 B values, durable
commits, median of 3 runs (`docs/bench/index-100k-128b.txt`):

| | redb | SQLite | LMDB |
|---|---|---|---|
| filter `==` returning 100 records: scan → index (ms, p50) | 746 → 1.16 | 576 → 1.51 | 488 → 0.53 |
| count of that filter: scan → index (ms, p50) | 768 → 0.17 | 534 → 0.29 | 412 → 0.09 |
| count of a range holding 1% of records: scan → index (ms, p50) | 835 → 0.91 | 443 → 1.41 | 486 → 0.65 |
| top 10 by `sort desc`: scan → index (ms, p50) | 1646 → 0.07 | 956 → 0.18 | 982 → 0.06 |
| build the index over the existing records (s) | 14.1 | 6.2 | 2.8 |
| file size without → with the index (MiB) | 68.0 → 68.0 | 52.4 → 63.6 | 88.3 → 99.7 |
| one-record commit without → with (ms, p50) | 5.13 → 5.69 | 2.92 → 2.94 | 3.24 → 3.22 |
| 10,000 records in one transaction without → with (ms) | 1847 → 3775 | 2284 → 2646 | 632 → 881 |

The scan reads all 100,000 records for each query; the index reads 100, 0, 0 and
10. The slowest 1% of index queries were much slower than the median (up to
about 50 ms for the 100-record filter), which on this machine is mostly noise
from other programs. The redb file does not grow because redb had already
reserved the space. Same caveat as above: one uncontrolled Windows workstation.

## What is not built

- Follow-ups to the backend decision. All three engines work and pass the same tests;
  redb is the accepted default (ADR 0001); SQLite is untuned.
- Search (`driply-search`, ADR 0008): built and fed from the core change feed, and
  exposed in the C ABI, Python and Node. Not built: the Grephi adapter, an embedding model
  inside Driply (the caller supplies vectors), runs at 1 million documents, relevance on
  real users' queries, and USearch builds on Linux and macOS (DRIP-005, DRIP-006).
- A production server: `driply-server` is an unsupported pilot (one group, no security
  review, no multi-group routing; a removed node that keeps running can still report itself
  as leader, see `docs/server-design.md` section 15). The offline mesh (DRIP-007).
- Sync beyond the first slice (ADR 0013, "Proposed"; the design review DRIP-013 asks for
  has not happened): streams, checkpoints and tasks are not synced, no limit on clock skew,
  no single-authority records, no transport (bundles are files you move yourself).
- Flutter, Kotlin and Swift SDKs; linked Android/iOS libraries and any test on a device
  (DRIP-011). The C ABI and a Python SDK exist (ADR 0007), and a TypeScript SDK for
  Node.js (ADR 0012); all verified on Windows only, and nothing is published to PyPI or npm.
- SQL, Redis and PostgreSQL adapters (DRIP-012). MCP exists read-only over stdio only
  (no HTTP transport, redb files only).
- Import from servers (PostgreSQL, Redis, MongoDB, Qdrant) and Parquet, export, and
  an all-or-nothing import through a staging collection (DRIP-018). File import
  (JSON, CSV, SQLite) is built, see "Importing data".
- Authentication and an audit log in the embedded library (DRIP-008, DRIP-016; the server pilot has both). The host process is fully
  trusted. Encryption at rest exists with limits, see above and ADR 0003: IDs and
  names are not hidden, there is no key recovery, and the design has had no
  independent review. Keys can be kept in the OS keystore (`driply-vault`); data-key
  rotation, agent identities and audited key access are designed (ADR 0009), not built.
- Compression (ADR 0014, "Proposed") is built behind the `compression` cargo feature,
  off by default, and not turned on in the CLI, SDKs or server; its 1M benchmark numbers
  are unfinished. Adaptive tuning (ADR 0015) only recommends; nothing changes until the
  caller applies it. Studio (DRIP-017) is read-only,
  local and redb-only: no editing, no remote databases, no query cancel button.
- Indexes on nested fields or list elements; unique indexes. `as_of` answers only
  exactly (an open snapshot, an unchanged collection or the current state), not real time
  travel. A filter on a field without an index is still a bounded scan.
- Dead-letter and retry policy for consumers; subscriptions.
- A real format migration (the framework of ADR 0004 exists but has no step yet).
- Power-loss tests on real hardware.
- Linux and macOS: the CI jobs for the Python wheels, the Node SDK and the Linux keystore
  have not passed a run yet.

The license is still a proposal in the spec (Apache-2.0), so no license file is
included.
