# DriplyDB for Python

A small Python package for DriplyDB, the embedded database for AI agents. It is
plain Python (`ctypes`) on top of the DriplyDB C library `driply_ffi`; nothing is
compiled when you install it. Python 3.9 or newer.

Status: alpha, like the engine. Not published to PyPI.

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

## Where the native library comes from

The package looks for `driply_ffi.dll` / `libdriply_ffi.so` / `libdriply_ffi.dylib` in
this order:

1. the file named by the `DRIPLY_LIBRARY` environment variable;
2. `driply/_lib/` inside the installed package (for a future bundled wheel);
3. when run from a checkout of the DriplyDB repository, the newest build under
   `target/ffi`, `target/release` or `target/debug`.

Build the library from the repository root:

```
cargo build -p driply-ffi --profile ffi
```

The package checks the library's ABI version on load and refuses a library it was
not written for.

## Tests

From the repository root, with [uv](https://docs.astral.sh/uv/):

```
cargo build -p driply-ffi --profile ffi
uv run --project sdk/python pytest sdk/python/tests
```
