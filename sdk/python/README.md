# DriplyDB for Python

A small Python package for DriplyDB, the embedded database for AI agents. It is
plain Python (`ctypes`) on top of the DriplyDB C library `driply_ffi`; nothing is
compiled when you install it. Python 3.9 or newer.

Status: alpha, like the engine. **Not published to PyPI or anywhere else** (the
owner decides when). License: not decided yet, so the package declares none.

## Install

A wheel bundles the native library, so installing it needs no Rust and no
compiler. Wheels are built for Windows x86_64, Linux x86_64 (manylinux_2_28: glibc
2.28 or newer) and macOS (arm64, and x86_64). One wheel per platform serves every
Python 3.9+. Until wheels are published, build one from the repository root:

```
python sdk/python/scripts/build_wheel.py      # needs cargo, a C compiler and uv
pip install dist/driply-*.whl
```

## Use

```python
import driply

with driply.open("app.drip") as db:
    # Records: any JSON-like value, plus bytes.
    db.put("people", "ada", {"name": "Ada", "age": 36})
    print(db.get("people", "ada").value)

    # Compare-and-set: only write if nobody else changed it.
    record = db.get("people", "ada")
    db.put("people", "ada", {"name": "Ada", "age": 37}, expected_version=record.version)

    # A transaction: all of it is saved, or none of it.
    with db.transaction() as tx:
        tx.put("people", "bob", {"name": "Bob", "age": 25})
        tx.append("audit", "evt-1", {"added": "bob"})

    # Queries. User input goes in parameters, never into the query text.
    for row in db.query("from people | filter age > $min | sort age desc", {"min": 30}).rows:
        print(row.id, row.fields)

    # Agent memory.
    db.remember("m1", "The deploy runs every Friday", owner_id="agent-1", scope="team")
    for hit in db.recall("when is the deploy", scope="team").hits:
        print(hit.score, hit.memory.content)
```

Secondary indexes, query plans and data import:

```python
with driply.open("app.drip") as db:
    db.create_index("people", "by_age", "age")       # built over existing records
    print(db.explain("from people | filter age == 36"))   # says which index is used
    print(db.indexes(), db.verify_indexes().ok)

    # JSON Lines, JSON array, CSV, or a SQLite table. Restartable: run the same call
    # again after a crash and it continues after the last committed batch.
    report = db.import_file("people.csv", "people", id="field:email", conflict="skip",
                            types={"age": "int"}, progress=lambda p: print(p.inserted))
    print(report.inserted, report.rejected, report.verified)
    print(db.import_dry_run("more.jsonl", "people").would_fail)   # writes nothing
```

On an encrypted database `create_index` is refused unless you pass
`reveal_values_in_encrypted_file=True`: an index keeps the field's values where
encryption does not reach, readable by anyone who can read the file. If an import
fails, the exception's `report` says what was committed before it stopped.

Also available: `scan` / `records`, `delete`, streams (`append`, `events`, `ack`),
checkpoints (`checkpoint`, `get_checkpoint`), leased tasks (`create_task`,
`lease_task`, `finish_task`, `reconcile_task`), `backup`, `info`, and encryption
(`driply.open(path, key=<32 bytes>)` or `passphrase="..."`).

## Errors

Every failure is a `driply.DriplyError` with a `code` and a `message`. There is
one subclass per DriplyDB error code:

| Exception | `code` | Typical cause |
|---|---|---|
| `ConflictError` | `conflict` | `expected_version` did not match; stale fencing token |
| `InvalidInputError` | `invalid_input` | bad name, bad query, closed database |
| `UnauthorizedError` | `unauthorized` | wrong encryption key or workspace |
| `QuotaExhaustedError` | `quota_exhausted` | storage quota or scan limit reached |
| `CorruptionError` | `corruption` | damaged file, or not a database |
| `StorageIOError` | `io` | the disk or operating system failed |
| `CancelledError` | `cancelled` | query timeout; transaction left idle too long |
| `InternalError` | `internal` | a bug in DriplyDB; please report it |

## Values

`None`, `bool`, `int` (64-bit signed), `float`, `str`, `bytes`, `list` and `dict`
with string keys. A `tuple` is stored as a list. Integers outside 64 bits and
other types are refused with `InvalidInputError` before anything is written.

## Threads

A `Database` may be shared by several threads. A `Transaction` may be used from
any thread, one call at a time. Only one transaction (or single write) runs at a
time; others wait. A transaction that is not used for 60 seconds is rolled back
(`db.transaction(idle_timeout_ms=...)` changes that).

## driply-server (pilot)

`driply.server.Server` talks to driply-server, for processes that share one database. It is
pure Python and needs no native library: `pip install "driply[server]"` (grpcio and protobuf).

```python
from driply.server import Server

with Server("127.0.0.1:7443", token, ca_file="ca.pem", server_name="api.driply.test") as s:
    s.put_document("docs", "d1", "household debt rose", acl=["team"],
                   chunks=[(0, 19, vector)], model="bge-m3")
    hits = s.search(["docs"], text="household debt", vector=query, model="bge-m3", principals=["team"])
    lease = s.lease_task("job-1", "agent-a", 60_000)
    s.finish_task("job-1", "agent-a", lease.fencing_token, "completed")
```

For a group of nodes, pass the others too: `Server(address, token, ..., nodes={1: "10.0.0.1:7443",
2: "10.0.0.2:7443", 3: "10.0.0.3:7443"})`. The client then follows the leader, and a write it
retries on another node keeps its command ID, so it is applied once. A node that does not
connect within `connect_timeout` (0.5 s) is skipped for the next, so the first call after
a leader stops takes about 0.6 to 1 s.

A search returns at most 100 hits; `search(..., offset=100)` gets the next page, and
`search_all(...)` follows the pages, best first, down to 1,000 hits.

Call `prepare_search(["docs"], model="bge-m3", dims=1024)` before loading a collection, so
every node builds its index as records arrive and the first search does not build it from
every record. `drop_search(...)` with the same arguments stops that. Writers only.

Several operations go in one command with `execute([s.op_put(...), s.op_put_if(...)])`: all or
nothing. Messages are built at run time from `server_api.binpb`, a copy of the server's
protocol that a Rust test keeps current. `tests/test_server.py` runs against a real server when
`DRIPLY_PILOT_NODE` names the built `pilot_node` example.

## Where the native library comes from

The package looks for `driply_ffi.dll` / `libdriply_ffi.so` / `libdriply_ffi.dylib` in
this order:

1. the file named by the `DRIPLY_LIBRARY` environment variable;
2. `driply/_lib/` inside the installed package (where a wheel puts it);
3. when run from a checkout of the DriplyDB repository, the newest build under
   `target/ffi`, `target/release` or `target/debug`.

Build the library from the repository root:

```
cargo build -p driply-ffi --profile ffi
```

The package checks the library's ABI version on load (major 1, minor 1 or newer)
and refuses a library it was not written for.

## Tests

From the repository root, with [uv](https://docs.astral.sh/uv/):

```
cargo build -p driply-ffi --profile ffi
uv run --project sdk/python pytest sdk/python/tests
```

Against an installed wheel instead (what CI does on every platform):

```
python sdk/python/scripts/build_wheel.py
uv venv wheel-test && uv pip install --python wheel-test dist/driply-*.whl pytest
DRIPLY_EXPECT_BUNDLED=1 wheel-test/bin/python -m pytest sdk/python/tests   # Scripts\python.exe on Windows
```

Search (`driply-search`) is not in the C ABI or this package yet; see ADR 0007.
