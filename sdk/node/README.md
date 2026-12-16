# DriplyDB for Node.js and TypeScript

DriplyDB, the embedded database for AI agents, inside your Node.js process:
records with compare-and-set, transactions, DriplyQL queries, event streams,
agent memory with recall, checkpoints and leased tasks. Written in TypeScript;
types included. The database engine is Rust, loaded as a native addon.

Status: alpha, like the engine. **Not published to npm.** Design and reasons:
[ADR 0012](../../docs/adr/0012-node-sdk.md).

## Use

```ts
import { open, ConflictError } from "@driply/node";

const db = await open("app.drip");

// Records: plain JavaScript values, plus bigints and Uint8Array.
await db.put("people", "ada", { name: "Ada", age: 36 });
const ada = await db.get("people", "ada");          // { id, version, value } or null

// Compare-and-set: only write if nobody else changed it.
try {
  await db.put("people", "ada", { name: "Ada", age: 37 }, { expectedVersion: ada!.version });
} catch (e) {
  if (!(e instanceof ConflictError)) throw e;          // someone else changed it first
}

// A transaction: all of it is saved, or none of it. Throwing rolls it back.
await db.transaction(async (tx) => {
  await tx.put("people", "bob", { name: "Bob", age: 25 });
  await tx.append("audit", "evt-1", { added: "bob" });
});

// Queries. User input goes in params, never into the query text.
const { rows } = await db.query("from people | filter age > $min | sort age desc", { params: { min: 30 } });
console.log(await db.explain("from people | filter age > $min", { params: { min: 30 } }));

// Agent memory.
await db.remember({ memoryId: "m1", ownerId: "agent-1", scope: "team", kind: "semantic",
                    content: "The deploy runs every Friday" });
const { hits } = await db.recall("when is the deploy", { scope: "team" });

// Agent state: checkpoints and leased tasks with fencing tokens.
await db.checkpoint("planner", { step: 3 });
await db.createTask("send-report", { to: "team" });
const task = await db.leaseTask("send-report", "worker-1", { ttlMs: 30_000 });
await db.finishTask("send-report", task.fencingToken, "completed", { sent: true });

await db.close();
```

Also: `scan` and `records` (an async iterator over a whole collection), `delete`,
streams (`events`, `streamHead`, `ack`, `consumerOffset`, `resetConsumer`, `trim`),
`memory` and `forget`, `getCheckpoint`, `getTask`, `reconcileTask`, `begin` for a
transaction you commit or abort yourself, `info`, `backup`.

Every method returns a promise. The database work runs on the addon's own
threads, so the JavaScript thread is never blocked, not even by a slow disk or a
passphrase's key derivation.

### Options

```ts
const db = await open("app.drip", {
  key: myKey,                // a 32-byte Uint8Array; or passphrase: "...". Encrypts a new file.
  durability: "durable",     // default; "nosync" is faster and may lose the last writes on power loss
  ownerOnly: true,           // default: new files are readable by their owner only
  backend: "redb",           // default; "sqlite" and "lmdb" when the addon was built with them
  quotaBytes: 1_000_000_000,
});
await db.backup("copy.drip", { passphrase: "another passphrase" });   // or { key }, { plaintext: true }
```

Options are checked strictly: a misspelt option is an error, never ignored.
`await using db = await open(...)` closes the database at the end of the block.

## Values

| You write | Stored as | You read back |
|---|---|---|
| `null`, `true`, `false`, strings | the same | the same |
| a whole number within ±(2^53 − 1) | 64-bit integer | `number` |
| a `bigint` within 64 bits | 64-bit integer | `number` if it fits exactly, else `bigint` |
| any other number (`1.5`, `NaN`, `Infinity`, `1e300`) | 64-bit float | `number` |
| `Uint8Array` (a `Buffer` is one) | bytes | `Uint8Array` |
| arrays, plain objects | list, map | arrays, plain objects |

No integer is ever rounded: one that does not fit a JavaScript number exactly
comes back as a `bigint`. One thing does not round-trip: a float with no fraction
(`2.0`, written by another SDK) reads back as the number `2`, and is an integer
if you write it back.

Refused with `InvalidInputError` before anything is written: `undefined` (except
as an object property, which is left out like `JSON.stringify` does), functions,
symbols, `Date`, `Map`, `Set`, class instances, objects that contain themselves,
nesting deeper than 128 levels, bigints outside 64 bits, and strings with a lone
UTF-16 surrogate. Convert dates to numbers or strings yourself.

## Errors

Every failure is a `DriplyError` with a stable `code` and a message, with one
subclass per code (the same codes as the C ABI and the Python SDK):

| Class | `code` | Typical cause |
|---|---|---|
| `ConflictError` | `conflict` | `expectedVersion` did not match; stale fencing token; lease held; closing with a transaction open |
| `InvalidInputError` | `invalid_input` | wrong argument type, bad name or query, unknown option, closed database or finished transaction |
| `UnauthorizedError` | `unauthorized` | wrong or missing encryption key; wrong workspace; collection not allowed |
| `QuotaExhaustedError` | `quota_exhausted` | storage quota or query scan limit reached |
| `CorruptionError` | `corruption` | damaged file, or not a database |
| `StorageIOError` | `io` | the disk or operating system failed; file not found with `create: false` |
| `CancelledError` | `cancelled` | query timeout; transaction left idle too long |
| `InternalError` | `internal` | a bug in DriplyDB; please report it |
| `AddonNotFoundError` | `addon_not_found` | no native addon for this platform |

## Transactions and concurrency

- Any number of calls may be in flight at once (`Promise.all` is fine). Reads
  never wait for writers.
- One writer at a time per database: a direct write or a transaction waits while
  another transaction is open. Direct writes run in the order they were called.
- Inside `db.transaction(async (tx) => ...)`, use `tx`, not `db`, for writes. A
  write on `db` there would wait for the transaction itself; the SDK refuses it
  with a clear error instead of hanging.
- A transaction with no call for 60 seconds is rolled back
  (`{ idleTimeoutMs }` changes that); so is one that is garbage-collected.
- `close()` waits for every call made before it. It is refused while a
  transaction is open.

## Where the native addon comes from

The package looks for the addon in this order:

1. the file named by the `DRIPLY_NODE_ADDON` environment variable;
2. `driply.<platform>.node` in this folder, written by `npm run build:native`;
3. the package `@driply/node-<platform>` (how a published release would ship it,
   one small package per platform: `win32-x64-msvc`, `linux-x64-gnu`,
   `darwin-arm64`; see `npm/`).

## Build and test

Needs Node.js 22 or newer for the tests, and Rust (stable) to build the addon.
From this folder:

```
npm ci
npm run build:native     # optimized addon (cargo profile "ffi"); add -- --debug for a quick build
npm run build            # TypeScript to dist/
npm run typecheck        # the type test: correct use compiles, misuse does not
npm test                 # node:test: normal use, misuse, concurrency
```

Verified on Windows with Node 26 only. Linux and macOS run in CI (the `node-sdk`
job), which has not run yet.
