# ADR 0012: The Node.js and TypeScript SDK

Status: **Proposed, built on 16 December 2026.** Nothing is published to npm. The owner decisions this record
asks for are listed at the end.
Spec: DRIP-011 (SDKs: "opaque handles, stable error codes, cancellation and close"), DRIP-001 (stable error codes)
Related: ADR 0007 (the C ABI and the Python SDK), ADR 0003 (encryption at rest), `docs/threat-model.md` T75

## Question

The owner decided on 16 December 2026 that the next SDK is TypeScript for Node.js, so that PromptX (a TypeScript
product) can embed DriplyDB in its own process before the server exists. How does JavaScript reach the engine,
without blocking Node's single JavaScript thread, without losing data on the way (64-bit integers, bytes), and
with the same error codes as every other SDK?

## What was built

- `crates/driply-node`: a Node-API addon written with napi-rs 3 (a Rust shared library that Node loads as a
  `.node` file). About 1 600 lines of Rust including comments, no `unsafe` of its own (`#![deny(unsafe_code)]`; the napi-rs macros
  generate the glue to Node-API).
- `sdk/node`: the npm package `@driply/node` (name not final, see the decisions). Written in TypeScript, compiled
  with `tsc` to CommonJS JavaScript plus `.d.ts` type declarations. It contains the public API (`open`,
  `Database`, `Transaction`, the error classes, the result types), the value encoding, and the code that finds
  the addon.
- Tests with Node's built-in runner (`node:test`): 49 tests in three files (normal use, misuse, concurrency) and a
  compile-only type test (`test/types-check.ts`) in which correct use must compile and 12 kinds of misuse must
  not.
- `sdk/node/npm/<platform>/package.json`: the per-platform packages of the napi-rs convention, for Windows x64,
  Linux x64 (glibc) and macOS arm64. All marked `private`, so `npm publish` refuses them.
- A CI job `node-sdk` that builds the addon, compiles the TypeScript, runs the type test and the Node tests, and
  lays out the platform package, on those three platforms (Linux also with a second Node version).

API coverage is at least the Python SDK's: open and close with every engine option (backend, durability, raw key
or passphrase, owner-only files, quota, workspace, key-derivation cost), records with compare-and-set, scan and
an async iterator over a whole collection, DriplyQL with parameters, `explain`, write transactions, streams
(append, read, consumer read, acknowledge, and also consumer offset, reset and trim, which the C ABI lacks),
memory (remember, get, recall, forget), checkpoints, leased tasks with fencing tokens, backup (same protection,
new key, new passphrase or plaintext), info.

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

## Decisions

### 1. A napi-rs addon directly over the engine crates, not over the C ABI

Three ways were considered:

| Way | For | Against |
|---|---|---|
| **A. napi-rs addon over `driply-core`, `driply-memory`, `driply-ql`** (chosen) | Values cross once, in a form that keeps 64-bit integers and bytes exact. Everything the engine offers is reachable (`explain`, stream trim and consumer reset are not in the C ABI). No C toolchain or FFI library at install time. One file per platform. | A second boundary next to the C ABI to maintain: about 150 lines (the transaction worker, closing rules) repeat what `driply-ffi` does. |
| B. The C ABI (`driply_ffi` shared library) through a Node FFI library (koffi, ffi-napi) | One boundary for all languages. | Values cross as JSON, and JSON numbers in JavaScript lose precision above 2^53 (ADR 0007 already lists this). Two native things to ship: the library and the FFI library's own addon. ffi-napi is unmaintained; koffi is a one-person project. Bun and Deno each have their own different FFI API. |
| C. napi-rs addon calling the C ABI's functions | One boundary's behaviour. | Still JSON, plus raw pointers between two Rust crates: `unsafe` for no gain. `explain` still missing. |

A is the usual way to ship a Rust library to Node (it is how SWC, Rspack, Prisma's engines and the `@napi-rs/*`
packages work). The repeated code is small, and its behaviour (closed handles, transactions that outlive a
forgotten caller, panics) is held to the same rules as the C ABI and tested from JavaScript.

### 2. Node-API, so one binary serves every runtime that has it

The addon uses only Node-API version 6 or lower (BigInt support is version 6). Node-API is stable across Node
versions: one `.node` file works on Node 18, 20, 22, 24 and 26 without a rebuild, and in Electron (which ships
Node-API). Bun and Deno implement Node-API too and can load the same file. Electron's memory cage forbids
"external" buffers; napi-rs falls back to copying in that case, so results still work. **Only Node 26 on Windows
has been run** (see "What was verified").

### 3. Every call returns a promise; the engine runs on the addon's own threads

Node runs JavaScript on one thread. A durable commit waits for the disk, a write waits for the single writer
slot, and opening with a passphrase runs a deliberately slow key derivation. None of that may happen on the
JavaScript thread, so every method is `async`: the addon returns a promise at once, does the work elsewhere,
and the promise settles back on the JavaScript thread.

Where the work runs:

- **Reads**, `info` and `backup` run on a small pool of threads shared by all databases in the process (as many
  as there are cores, between 2 and 8). Reads never wait for writers (each read is its own snapshot), so this
  pool cannot be held up by a long transaction.
- **Writes made directly on a database** run on that database's own writer thread, in the order they were called.
  The engine allows one writer at a time anyway; a dedicated thread means a waiting writer never occupies a pool
  thread.
- **A write transaction** runs on its own thread, as in the C ABI (ADR 0007, decision 6): the engine's
  transaction must stay on one thread, and JavaScript may call it from any `await`.

Node's own thread pool (libuv, 4 threads, also used for file system calls) is deliberately not used. With it,
four writes waiting behind an open transaction would fill the pool; the transaction's next call could then never
run, and neither could any `fs` call in the program, until the 60-second idle timeout. A test checks that timers
keep firing while a transaction holds the writer and other writes wait.

### 4. Values: plain JavaScript objects, through a small byte format

What you store and get back is plain JavaScript: `null`, booleans, numbers, bigints, strings, `Uint8Array`
(a Node `Buffer` is one), arrays and plain objects. Arguments and results cross the boundary as one tagged byte
string (`crates/driply-node/src/wire.rs`, `sdk/node/src/wire.ts`): a tag per value, then little-endian numbers
and length-prefixed text and bytes. It is internal to the package (the addon and the code that reads it always
ship together), so it can change between versions. It is not the on-disk format, which the engine keeps to
itself.

Rules, chosen so that nothing changes silently:

- **64-bit integers.** The engine stores signed 64-bit integers. One comes back as a JavaScript `number` when it
  fits exactly (within ±(2^53 − 1)) and as a `bigint` otherwise, so no integer is ever rounded. A `bigint`
  outside 64 bits is refused. Version numbers, sequence numbers and times in results are typed `number`;
  reaching 2^53 would take hundreds of years of writes.
- **Integers and floats.** JavaScript has one number type. A whole number within ±(2^53 − 1) is stored as an
  integer; any other number (fractions, NaN, infinities, `1e300`) as a float. So a float `2.0` written by
  another SDK reads back as the number `2` and, written back, becomes the integer `2`. This is the one value that
  does not round-trip exactly; it is stated in the README.
- **Bytes** come back as a plain `Uint8Array` copy.
- **Refused, with `InvalidInputError`, before anything is written:** `undefined` as a value or inside an array
  (inside an object, a key whose value is `undefined` is left out, as `JSON.stringify` does), functions, symbols,
  `Date`, `Map`, `Set` and class instances (convert them first), objects that contain themselves, nesting deeper
  than 128 levels, and strings with a lone UTF-16 surrogate (they have no UTF-8 form; the alternative would
  silently change them).
- A stored map key named `__proto__` comes back as an ordinary property, never as the object's prototype.

### 5. Errors: the same codes as every SDK

Every failure is a `DriplyError` with a stable `code`, with one subclass per code: `ConflictError` (`conflict`),
`InvalidInputError`, `UnauthorizedError`, `QuotaExhaustedError`, `CorruptionError`, `StorageIOError` (`io`),
`CancelledError`, `InternalError` (`internal`, a caught bug). The numbers behind them are the C ABI's
(ADR 0007, decision 3), so the same failure has the same code in C, Python and JavaScript. One code is added for
this SDK only: `addon_not_found` (`AddonNotFoundError`), when no addon exists for the platform. Wrong argument
types are caught in TypeScript before the call and again in the addon.

Options are read strictly, as in the C ABI: an unknown key (`owner_only` instead of `ownerOnly`) is an error, so
a misspelt option can never silently leave a file world-readable or a query unbounded.

### 6. Transactions

`db.transaction(async (tx) => { ... })` commits when the function returns and rolls back (and rethrows) when it
throws. `db.begin()` gives a transaction to commit or abort by hand; it also supports `await using`, which rolls
back unless committed. As in the C ABI: a transaction idle for 60 seconds (configurable) is rolled back and later
calls fail with `cancelled`; a failed call inside a transaction leaves it open. Two additions:

- **A garbage-collected transaction is rolled back** at once (the worker sees its last handle disappear), so a
  forgotten transaction frees the writer before the idle timeout.
- **Self-deadlock is refused.** Inside `db.transaction(fn)`, a write on `db` instead of `tx` would wait for the
  transaction's own writer slot, and the transaction would wait for `fn`. The SDK notices this case (with Node's
  `AsyncLocalStorage`) and fails the call at once with a message that says to use `tx`. Reads on `db` are
  allowed: they never wait.

### 7. Closing

`close()` stops accepting calls at once, waits for every call made before it (reads included), then closes the
file; when its promise resolves, the file is closed. It is refused with `ConflictError` while a transaction is
open. Calls after `close` fail with `InvalidInputError`. A `Database` that is garbage-collected without `close`
closes its file once its last call has finished (not tested). `await using db = await open(...)` closes it at the end of the
block.

### 8. A bug in DriplyDB becomes an error, not the end of the process

Every operation runs inside `catch_unwind`; a Rust panic becomes an `InternalError` carrying the panic message,
and a panic inside a transaction rolls it back. This works only if the addon is built with panics that unwind,
so it is built with the workspace's `ffi` profile (release with `panic = "unwind"`, ADR 0007 decision 7):
`npm run build:native` does that. A promise is always settled: if a worker drops a call without running it,
the promise rejects with `InternalError` instead of waiting forever.

### 9. Packaging: the napi-rs layout, nothing published

The main package holds the JavaScript and types. Each platform's addon would be its own small package
(`@driply/node-win32-x64-msvc`, `-linux-x64-gnu`, `-darwin-arm64`), installed by npm only on the matching platform.
The loader tries, in order: the file in `DRIPLY_NODE_ADDON`, a local build `driply.<platform>.node` in the package
folder (`npm run build:native`), then the platform package.

The platform packages are **not** listed as `optionalDependencies` yet. The `@driply` scope is not registered
on npm (checked 16 December 2026). Listing names nobody owns would mean that anyone who registered the scope
later could have their code installed and loaded by `npm install` here (dependency confusion, threat model T75).
The release step adds them once the owner holds the scope.

Prebuilt binaries are planned for three platforms only: Windows x64, Linux x64 with glibc, macOS on Apple
silicon. Elsewhere (Linux arm64, Alpine, Intel Macs, Windows on ARM) the addon builds from source with Rust;
the loader says so.

### 10. TypeScript

The SDK is written in TypeScript (5.9, `strict`), so its declarations are generated from the code that runs
and cannot drift from it. It compiles to CommonJS, which loads with both `require` and `import` in Node, and in
Electron, Bun and Deno. `npm run typecheck` also compiles `test/types-check.ts`, where each misuse line carries
`@ts-expect-error`: if a type became too loose, that line would compile and the check would fail.

### 11. Search and fused memory recall (17 December 2026)

The addon calls `driply-search` and `driply-memory` directly, like everything else. New on `Database` and
`Transaction`: `putDocument`, `document`, `deleteDocument`, `rememberEmbedded`, `recall(query, { scope, limit,
nowMs, recent })` (`recent` is new; results gained `ranks` and `indexLag`) and `context(query, { scope,
budgetTokens, maxItems, nowMs, recent })`. `db.openSearch(options)` returns a `SearchIndex` (a `NativeSearch`
object in the addon) with `sync`, `rebuild`, `flush`, `status`, `search`, `recall(query, vector, options)`,
`context(query, vector, options)` and `close`. Its calls run on the shared read threads against committed data;
unlike the C ABI, a search or a recall by meaning inside a transaction is not offered (the transaction's own
recall and context work, by words and recency). Embeddings are arrays of numbers or `Float32Array`s, checked
for finiteness before they leave JavaScript. Engines: basic keyword and exact vector only. Tests:
`test/search.test.mjs` (4 tests: documents through the feed with re-checks and ACLs, sealed snapshots on an
encrypted database, fused memory recall and context, 40 misuse cases).

## What was verified, and what was not

Verified on Windows 11 x86_64 (this machine), Node 26.14, addon built in the `dev` profile:

- 49 Node tests: 48 pass, 1 skipped (it checks POSIX file permissions; on Windows the Rust tests check the ACL).
  - Normal use (21): every operation above, every value kind round-tripping (64-bit limits, bigints, NaN and
    infinities, bytes, Unicode, `__proto__`), encryption with key and passphrase, wrong keys, backups in all
    four protections, quota, workspace, transactions (commit, rollback on throw, disposal, failed call inside).
  - Misuse (18): every method on a closed database; close twice; close with a transaction open; calls after
    commit or abort; idle timeout; garbage-collected transaction (with `--expose-gc`); direct write inside a
    transaction callback; wrong argument types; 14 kinds of unstorable values; bad whole numbers; misspelt and
    wrong-typed options; bad keys; names the engine refuses; a file that is not a database; the same file
    opened twice; a value over the 64 MiB argument limit; an 8 MiB value and a 100 000-item list; 11 malformed
    byte strings sent straight to the addon (truncated, forged counts, bad UTF-8, trailing bytes, too deep).
  - Concurrency (10): 2 000 writes and 2 000 reads in flight together; call order of direct writes; 40
    concurrent read-modify-write transactions with no lost update; 100 racing compare-and-set loops with no lost
    update; one lease among 50 workers; two databases in one process; reads continuing and timers firing while a
    transaction holds the writer; a passphrase open not blocking timers; close waiting for 1 000 calls in flight;
    50 transactions begun and ended.
- The type test compiles (correct use) and fails where expected (12 misuse lines).
- `cargo clippy` with `-D warnings` and `cargo fmt --check` on the crate.

Not verified:

- **Linux and macOS**: nothing of this SDK has run there. The CI job is written and has not run.
- **The optimized (`ffi` profile) addon**: the tests ran against the `dev` build. The CI job builds and tests the
  `ffi` build.
- **Electron, Bun, Deno, and Node versions other than 26.** Node 22 and 24 are in the CI matrix.
- **Performance**: not measured. Per call there is one encode in JavaScript, one copy into the addon, one thread
  hand-over and one decode. No comparison with the C ABI or Python.
- **Rust-side unit tests**: the crate has none (a test binary would have to link Node-API, which only a Node
  process provides); it is tested entirely from JavaScript.
- **Fuzzing** of the byte format's reader. It checks every length before use and is exercised with malformed
  input by the tests, but has not been fuzzed.
- Installing from a packed `.tgz` into another project. `npm pack --dry-run` runs in CI.

## Decisions for the owner

1. **Package name.** `@driply/node` with platform packages `@driply/node-<platform>`, or an unscoped `driply`
   (free on npm on 16 December 2026, as is `driplydb`). Recommendation: register the `@driply` scope now, even
   before publishing, so nobody else can.
2. **Which prebuilt platforms.** Recommendation: the three built here for the first release, adding Linux arm64
   and Windows arm64 when someone needs them.
3. **Integers as `number` or `bigint`** (decision 4). Recommendation: keep the mixed rule (exact number when it
   fits, bigint otherwise); the alternative, always `bigint`, is exact but makes every count and age awkward.
4. **Lowest supported Node version.** The package says 18.17 (Node-API 6 is far older); CI tests 22 and 24.
   Node 18 and 20 are past their end of life. Recommendation: say 20 or newer.
5. **Module format.** CommonJS today (works everywhere). Recommendation: keep it until someone needs ESM-only.
6. **Searching inside a transaction from Node** (section 11). Recommendation: add when a caller needs it; the
   engine side (`search_in`) exists.
