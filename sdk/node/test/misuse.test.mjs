// Misuse: closed handles, finished transactions, wrong types, malformed and huge
// inputs. Every case must end in a DriplyError with the right code; none may crash
// the process or hang.

import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { driply, fresh, rejectsWith, tempPath } from "./helpers.mjs";

const require = createRequire(import.meta.url);
const native = require("../dist/native.js");
const wire = require("../dist/wire.js");

describe("closed database", () => {
  test("every call after close fails with invalid_input, close twice too", async () => {
    const db = await fresh();
    await db.put("c", "k", 1);
    await db.close();
    assert.equal(db.closed, true);
    const calls = [
      () => db.get("c", "k"),
      () => db.put("c", "k", 2),
      () => db.delete("c", "k"),
      () => db.scan("c"),
      () => db.query("from c"),
      () => db.explain("from c"),
      () => db.append("s", "e", 1),
      () => db.events("s"),
      () => db.remember({ memoryId: "m", ownerId: "o", scope: "s", kind: "working", content: "x" }),
      () => db.recall("x", { scope: "s" }),
      () => db.checkpoint("a", 1),
      () => db.createTask("t"),
      () => db.info(),
      () => db.backup(tempPath("b.drip")),
      () => db.begin(),
      () => db.transaction(async () => {}),
      () => db.close(),
    ];
    for (const call of calls) await rejectsWith(call(), "invalid_input", "closed");
  });

  test("close is refused while a transaction is open, then works", async () => {
    const db = await fresh();
    const tx = await db.begin();
    await tx.put("c", "k", 1);
    const e = await rejectsWith(db.close(), "conflict", "transaction");
    assert.ok(e instanceof driply.ConflictError);
    assert.equal(db.closed, false, "a refused close leaves the database open");
    await tx.commit();
    await db.close();
  });
});

describe("finished transactions", () => {
  test("calls after commit or abort fail, and committing twice fails", async () => {
    const db = await fresh();
    const tx = await db.begin();
    await tx.put("c", "k", 1);
    await tx.commit();
    await rejectsWith(tx.put("c", "k", 2), "invalid_input", "already committed or aborted");
    await rejectsWith(tx.get("c", "k"), "invalid_input");
    await rejectsWith(tx.commit(), "invalid_input");
    await rejectsWith(tx.abort(), "invalid_input");
    const tx2 = await db.begin();
    await tx2.abort();
    await rejectsWith(tx2.commit(), "invalid_input");
    assert.equal((await db.get("c", "k")).value, 1);
    await db.close();
  });

  test("an idle transaction is rolled back and reports cancelled", async () => {
    const db = await fresh();
    const tx = await db.begin({ idleTimeoutMs: 100 });
    await tx.put("c", "k", 1);
    await sleep(500);
    await rejectsWith(tx.put("c", "k", 2), "cancelled", "rolled back");
    await rejectsWith(tx.commit(), "cancelled");
    assert.equal(await db.get("c", "k"), null, "nothing was committed");
    await db.put("c", "k", 3); // the writer slot is free again
    await db.close(); // and the transaction no longer blocks closing
  });

  test("a direct write on the database inside its own transaction callback is refused, not a hang", async () => {
    const db = await fresh();
    await db.transaction(async (tx) => {
      await tx.put("c", "a", 1);
      await rejectsWith(db.put("c", "b", 2), "invalid_input", "inside its own db.transaction()");
      // Reads on the database are fine: they never wait for the writer.
      assert.equal(await db.get("c", "a"), null);
    });
    assert.equal((await db.get("c", "a")).value, 1);
    await db.close();
  });

  test("a garbage-collected transaction is rolled back", { skip: typeof globalThis.gc !== "function" && "needs --expose-gc" }, async () => {
    const db = await fresh();
    await (async () => {
      const tx = await db.begin({ idleTimeoutMs: 60_000 });
      await tx.put("c", "k", 1);
    })();
    // The transaction object is unreachable now. Collecting it releases the writer;
    // without that this write would wait 60 seconds for the idle timeout.
    for (let i = 0; i < 20; i++) {
      globalThis.gc();
      await sleep(20);
    }
    const started = Date.now();
    await db.put("c", "other", 1);
    assert.ok(Date.now() - started < 10_000, "the write did not wait for the idle timeout");
    assert.equal(await db.get("c", "k"), null);
    await db.close();
  });
});

describe("wrong argument types", () => {
  test("names must be strings", async () => {
    const db = await fresh();
    await rejectsWith(db.put(1, "k", 1), "invalid_input", "collection must be a string");
    await rejectsWith(db.get("c", null), "invalid_input", "id must be a string");
    await rejectsWith(db.append("s", undefined, 1), "invalid_input");
    await rejectsWith(db.query(42), "invalid_input");
    await rejectsWith(db.recall("q", {}), "invalid_input", "scope");
    await db.close();
  });

  test("values that cannot be stored are refused before anything is written", async () => {
    const db = await fresh();
    const cyclic = { a: 1 };
    cyclic.self = cyclic;
    const deep = [];
    let cur = deep;
    for (let i = 0; i < 200; i++) {
      const next = [];
      cur.push(next);
      cur = next;
    }
    class Thing {}
    const bad = [
      [() => 1, "function"],
      [Symbol("s"), "symbol"],
      [new Date(), "Date"],
      [new Map(), "Map"],
      [new Set(), "Set"],
      [new Thing(), "Thing"],
      [undefined, "undefined"],
      [[1, undefined], "undefined"],
      [cyclic, "contains itself"],
      [deep, "nested deeper"],
      [2n ** 63n, "64-bit"],
      [-(2n ** 63n) - 1n, "64-bit"],
      ["\uD800 lone surrogate", "surrogate"],
      [{ k: "\uDC00" }, "surrogate"],
    ];
    for (const [value, part] of bad) await rejectsWith(db.put("c", "k", value), "invalid_input", part);
    assert.equal(await db.get("c", "k"), null);
    assert.deepEqual((await db.info()).collections, [], "nothing at all was written");
    await db.close();
  });

  test("whole-number arguments must be non-negative integers", async () => {
    const db = await fresh();
    await db.put("c", "k", 1);
    for (const v of [-1, 1.5, NaN, Infinity, "1", -1n, 2n ** 64n]) {
      await rejectsWith(db.put("c", "k", 2, { expectedVersion: v }), "invalid_input", "expectedVersion");
    }
    await rejectsWith(db.ack("s", "c", -3), "invalid_input");
    await rejectsWith(db.leaseTask("t", "w", {}), "invalid_input", "ttlMs");
    await rejectsWith(db.begin({ idleTimeoutMs: 0 }), "invalid_input");
    // In range for JavaScript, out of range for the engine's signed 64-bit integers.
    await rejectsWith(db.put("c", "k", 2, { expectedVersion: 2n ** 63n }), "invalid_input");
    await db.close();
  });

  test("options are read strictly: a misspelt or wrong-typed option is an error", async () => {
    await rejectsWith(driply.open(tempPath(), { owner_only: false }), "invalid_input", 'unknown key "owner_only"');
    await rejectsWith(driply.open(tempPath(), { backend: "mongo" }), "invalid_input");
    await rejectsWith(driply.open(tempPath(), { durability: "fast" }), "invalid_input", "durability");
    await rejectsWith(driply.open(tempPath(), { create: "yes" }), "invalid_input", "create");
    await rejectsWith(driply.open(tempPath(), { kdf: { rounds: 3 } }), "invalid_input", "rounds");
    await rejectsWith(driply.open(tempPath(), "not an object"), "invalid_input");
    await rejectsWith(driply.open(42), "invalid_input", "path");
    const db = await fresh();
    await rejectsWith(db.query("from c", { maxRows: 5 }), "invalid_input", "maxRows");
    await rejectsWith(db.query("from c", { allowedCollections: "c" }), "invalid_input");
    await db.close();
  });

  test("encryption keys are checked", async () => {
    await rejectsWith(driply.open(tempPath(), { key: new Uint8Array(16) }), "invalid_input", "32 bytes");
    await rejectsWith(driply.open(tempPath(), { key: "0".repeat(32) }), "invalid_input", "Uint8Array");
    await rejectsWith(driply.open(tempPath(), { key: new Uint8Array(32), passphrase: "p" }), "invalid_input", "not both");
    await rejectsWith(driply.open(tempPath(), { passphrase: "" }), "invalid_input", "empty");
    const db = await fresh();
    await rejectsWith(db.backup(tempPath("b.drip"), { plaintext: true, passphrase: "p" }), "invalid_input");
    await db.close();
  });

  test("names the engine refuses", async () => {
    const db = await fresh();
    await rejectsWith(db.put("has space", "k", 1), "invalid_input", "collection name");
    await rejectsWith(db.put("c", "", 1), "invalid_input");
    await rejectsWith(db.put("c", "x".repeat(10_000), 1), "invalid_input");
    await rejectsWith(db.finishTask("t", 1, "sleeping"), "invalid_input");
    await db.close();
  });
});

describe("files", () => {
  test("a file that is not a database", async () => {
    const path = tempPath("garbage.drip");
    writeFileSync(path, Buffer.alloc(64 * 1024, 0xab));
    const e = await rejectsWith(driply.open(path), "corruption");
    assert.ok(e instanceof driply.CorruptionError);
  });

  test("the same file opened twice in one process", async () => {
    const path = tempPath();
    const db = await driply.open(path);
    const e = await driply.open(path).then(
      (second) => second.close().then(() => null),
      (err) => err,
    );
    if (e !== null) assert.ok(e instanceof driply.DriplyError, `a DriplyError, got ${e}`);
    await db.close();
  });
});

describe("huge inputs", () => {
  test("a value above the 64 MiB argument limit is refused", async () => {
    const db = await fresh();
    await rejectsWith(db.put("c", "k", "x".repeat(65 * 1024 * 1024)), "invalid_input", "limit");
    assert.equal(await db.get("c", "k"), null);
    await db.close();
  });

  test("a large value below the limit round-trips", async () => {
    const db = await fresh();
    const big = new Uint8Array(8 * 1024 * 1024);
    for (let i = 0; i < big.length; i += 4096) big[i] = i % 251;
    await db.put("c", "big", { big, text: "y".repeat(1024 * 1024) });
    const back = (await db.get("c", "big")).value;
    assert.equal(back.big.length, big.length);
    assert.deepEqual(back.big.subarray(0, 8192), big.subarray(0, 8192));
    assert.equal(back.text.length, 1024 * 1024);
    await db.close();
  });

  test("many records in one scan page, a long list value", async () => {
    const db = await fresh();
    await db.transaction(async (tx) => {
      for (let i = 0; i < 2000; i++) await tx.put("n", `k${String(i).padStart(5, "0")}`, i);
    });
    assert.equal((await db.scan("n", { limit: 10_000 })).length, 2000);
    // An absurd page size is clamped by the engine (largest page 10 000) or refused; never a crash.
    const page = await db.scan("n", { limit: 2 ** 40 }).catch((e) => e);
    assert.ok(Array.isArray(page) ? page.length === 2000 : page instanceof driply.InvalidInputError, String(page));
    const list = Array.from({ length: 100_000 }, (_, i) => i);
    await db.put("c", "list", list);
    assert.equal((await db.get("c", "list")).value.length, 100_000);
    await db.close();
  });
});

describe("the internal layer under malformed input", () => {
  test("malformed argument bytes and unknown operations are invalid_input, not a crash", async () => {
    const nativeDb = native.created(await native.binding().open(tempPath(), wire.encode({}), 0, undefined));
    const cases = [
      ["get", new Uint8Array([])],
      ["get", new Uint8Array([99])],
      ["get", new Uint8Array([5, 0xff, 0xff, 0xff, 0xff])], // text longer than the input
      ["get", new Uint8Array([7, 0xff, 0xff, 0xff, 0x7f])], // list count far beyond the input
      ["get", new Uint8Array([8, 1, 0, 0, 0, 1, 0, 0, 0, 0xff, 0])], // key not UTF-8
      ["get", new Uint8Array([0, 0])], // trailing bytes
      ["get", wire.encode([1, 2])], // not an object
      ["get", wire.encode({ collection: "c" })], // missing id
      ["get", wire.encode({ collection: "c", id: "k", extra: 1 })], // unknown key
      ["get", wire.encode({ collection: 5, id: "k" })], // wrong type
      ["no_such_operation", wire.encode({})],
    ];
    for (const [op, bytes] of cases) {
      const env = await nativeDb.call(op, bytes);
      assert.throws(() => native.unwrap(env), (e) => e.code === "invalid_input", `${op} ${[...bytes]}`);
    }
    // Nested 200 levels deep, written by hand (the JavaScript encoder refuses it earlier).
    const deep = new Uint8Array(200 * 5 + 1);
    for (let i = 0; i < 200; i++) deep.set([7, 1, 0, 0, 0], i * 5);
    assert.throws(() => native.unwrap(deep.subarray(0, 0)), (e) => e.code === "internal");
    assert.throws(() => native.unwrap(Buffer.concat([Buffer.from([2]), Buffer.from("bad")])), (e) => e.code === "invalid_input");
    const env = await nativeDb.call("get", deep);
    assert.throws(() => native.unwrap(env), (e) => e.code === "invalid_input" && /nested/.test(e.message));
    native.unwrap(await nativeDb.close());
  });
});
