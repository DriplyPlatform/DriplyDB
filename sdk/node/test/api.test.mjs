// Normal use: every operation of the API, and values that must survive exactly.

import assert from "node:assert/strict";
import { existsSync, statSync } from "node:fs";
import { describe, test } from "node:test";
import { driply, fresh, rejectsWith, tempPath } from "./helpers.mjs";

describe("records", () => {
  test("put, get, delete, versions", async () => {
    const db = await fresh();
    assert.equal(await db.put("people", "ada", { name: "Ada", age: 36 }), 1);
    assert.deepEqual(await db.get("people", "ada"), { id: "ada", version: 1, value: { age: 36, name: "Ada" } });
    assert.equal(await db.put("people", "ada", { name: "Ada", age: 37 }), 2);
    assert.equal(await db.get("people", "nobody"), null);
    assert.equal(await db.get("nothing_here", "x"), null);
    assert.equal(await db.delete("people", "ada"), true);
    assert.equal(await db.delete("people", "ada"), false);
    assert.equal(await db.get("people", "ada"), null);
    await db.close();
  });

  test("compare-and-set", async () => {
    const db = await fresh();
    assert.equal(await db.put("c", "k", 1, { expectedVersion: 0 }), 1, "0 means: only if absent");
    await rejectsWith(db.put("c", "k", 2, { expectedVersion: 0 }), "conflict");
    await rejectsWith(db.put("c", "k", 2, { expectedVersion: 5 }), "conflict");
    assert.equal(await db.put("c", "k", 2, { expectedVersion: 1 }), 2);
    assert.equal(await db.put("c", "k", 3, { expectedVersion: 2n }), 3, "a bigint version works too");
    assert.equal((await db.get("c", "k")).value, 3);
    const e = await rejectsWith(db.put("c", "k", 9, { expectedVersion: 1 }), "conflict");
    assert.ok(e instanceof driply.ConflictError);
    await db.close();
  });

  test("scan pages in id order and records() walks everything", async () => {
    const db = await fresh();
    for (let i = 0; i < 25; i++) await db.put("n", `id-${String(i).padStart(2, "0")}`, i);
    const first = await db.scan("n", { limit: 10 });
    assert.deepEqual(first.map((r) => r.value), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    const next = await db.scan("n", { after: first.at(-1).id, limit: 10 });
    assert.equal(next[0].value, 10);
    const all = [];
    for await (const r of db.records("n", { pageSize: 7 })) all.push(r.value);
    assert.equal(all.length, 25);
    assert.deepEqual(all, [...all].sort((a, b) => a - b));
    assert.deepEqual(await db.scan("missing"), []);
    await db.close();
  });
});

describe("values", () => {
  test("every kind of value survives exactly", async () => {
    const db = await fresh();
    const value = {
      nul: null,
      t: true,
      f: false,
      small: 42,
      negative: -7,
      zero: 0,
      maxSafe: Number.MAX_SAFE_INTEGER,
      minSafe: Number.MIN_SAFE_INTEGER,
      bigPositive: 2n ** 63n - 1n,
      bigNegative: -(2n ** 63n),
      bigJustOverSafe: 2n ** 53n,
      float: 1.5,
      tiny: 5e-324,
      huge: 1e300,
      nan: NaN,
      inf: Infinity,
      ninf: -Infinity,
      text: "héllo, 世界 👋",
      empty: "",
      bytes: new Uint8Array([0, 1, 254, 255]),
      emptyBytes: new Uint8Array(0),
      list: [1, "two", [3, [4]], { five: 5 }],
      nested: { a: { b: { c: [] } } },
      ["__proto__"]: { notAPrototype: true },
      "key with spaces and ünïcode": 1,
    };
    // A real "__proto__" key, not the prototype setter used by the literal above.
    Object.defineProperty(value, "__proto__", { value: { notAPrototype: true }, enumerable: true });
    await db.put("v", "all", value);
    const back = (await db.get("v", "all")).value;
    assert.equal(back.bigPositive, 2n ** 63n - 1n);
    assert.equal(back.bigNegative, -(2n ** 63n));
    assert.equal(back.bigJustOverSafe, 2n ** 53n, "beyond 2^53 comes back as a bigint");
    assert.equal(typeof back.maxSafe, "number", "within 2^53 comes back as a number");
    assert.equal(back.maxSafe, Number.MAX_SAFE_INTEGER);
    assert.ok(Number.isNaN(back.nan));
    assert.equal(back.inf, Infinity);
    assert.equal(back.ninf, -Infinity);
    assert.equal(back.tiny, 5e-324);
    assert.equal(back.text, "héllo, 世界 👋");
    assert.ok(back.bytes instanceof Uint8Array);
    assert.deepEqual([...back.bytes], [0, 1, 254, 255]);
    assert.equal(back.emptyBytes.length, 0);
    assert.deepEqual(back.list, [1, "two", [3, [4]], { five: 5 }]);
    assert.deepEqual(back.nested, { a: { b: { c: [] } } });
    assert.equal(Object.getPrototypeOf(back), Object.prototype, "the prototype was not replaced");
    assert.deepEqual(Object.getOwnPropertyDescriptor(back, "__proto__").value, { notAPrototype: true });
    assert.equal(back["key with spaces and ünïcode"], 1);
    await db.close();
  });

  test("top-level scalars, bytes and Buffers", async () => {
    const db = await fresh();
    for (const [i, v] of [null, true, 3, 2.25, "s", [1]].entries()) {
      await db.put("s", `k${i}`, v);
      assert.deepEqual((await db.get("s", `k${i}`)).value, v);
    }
    await db.put("s", "buf", Buffer.from("hi"));
    assert.deepEqual([...(await db.get("s", "buf")).value], [104, 105]);
    await db.close();
  });

  test("keys whose value is undefined are left out", async () => {
    const db = await fresh();
    await db.put("u", "k", { a: 1, b: undefined });
    assert.deepEqual((await db.get("u", "k")).value, { a: 1 });
    await db.close();
  });
});

describe("queries", () => {
  test("DriplyQL with parameters, count, explain", async () => {
    const db = await fresh();
    for (const [id, age] of [["a", 20], ["b", 35], ["c", 50]]) await db.put("people", id, { name: id.toUpperCase(), age });
    const out = await db.query("from people | filter age > $min | sort age desc", { params: { min: 30 } });
    assert.deepEqual(out.rows.map((r) => r.id), ["c", "b"]);
    assert.equal(out.rows[0].fields.age, 50);
    assert.equal(out.rows[0].version, 1);
    assert.equal(out.count, null);
    assert.equal(out.scanned, 3);
    const counted = await db.query("from people | filter age > $min | count", { params: { min: 30 } });
    assert.equal(counted.count, 2);
    assert.deepEqual(counted.rows, []);
    const plan = await db.explain("from people | filter age > $min", { params: { min: 30 } });
    assert.match(plan, /source: people/);
    await rejectsWith(db.query("from people | nonsense"), "invalid_input");
    await rejectsWith(db.query("from people", { maxScanRows: 1 }), "quota_exhausted");
    await rejectsWith(db.query("from people", { allowedCollections: ["other"] }), "unauthorized");
    await db.close();
  });
});

describe("transactions", () => {
  test("transaction() commits, sees its own writes, returns the callback's value", async () => {
    const db = await fresh();
    const result = await db.transaction(async (tx) => {
      await tx.put("c", "a", 1);
      await tx.append("log", "e1", { added: "a" });
      assert.equal((await tx.get("c", "a")).value, 1, "reads inside see uncommitted writes");
      assert.equal(await db.get("c", "a"), null, "readers outside do not");
      return "done";
    });
    assert.equal(result, "done");
    assert.equal((await db.get("c", "a")).value, 1);
    assert.equal(await db.streamHead("log"), 1);
    await db.close();
  });

  test("transaction() rolls back when the callback throws, and rethrows", async () => {
    const db = await fresh();
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx.put("c", "a", 1);
        throw new Error("boom");
      }),
      /boom/,
    );
    assert.equal(await db.get("c", "a"), null);
    // The writer slot was released: a new write goes through.
    await db.put("c", "b", 2);
    await db.close();
  });

  test("begin / commit / abort by hand, and disposal", async () => {
    const db = await fresh();
    const tx = await db.begin();
    await tx.put("c", "a", 1);
    await tx.abort();
    assert.equal(tx.finished, true);
    assert.equal(await db.get("c", "a"), null);

    const tx2 = await db.begin({ idleTimeoutMs: 5000 });
    await tx2.put("c", "a", 2);
    await tx2.commit();
    assert.equal((await db.get("c", "a")).value, 2);

    // What `await using tx3 = await db.begin()` does at the end of its block.
    const tx3 = await db.begin();
    await tx3.put("c", "b", 3);
    await tx3[Symbol.asyncDispose ?? Symbol.for("Symbol.asyncDispose")]();
    assert.equal(tx3.finished, true);
    assert.equal(await db.get("c", "b"), null);
    await db.close();
  });

  test("a failed call inside a transaction leaves it open", async () => {
    const db = await fresh();
    await db.put("c", "k", 1);
    await db.transaction(async (tx) => {
      await rejectsWith(tx.put("c", "k", 5, { expectedVersion: 9 }), "conflict");
      await tx.put("c", "other", 1);
    });
    assert.equal((await db.get("c", "other")).value, 1);
    await db.close();
  });
});

describe("streams", () => {
  test("append, duplicates, events, consumers, ack, reset, trim", async () => {
    const db = await fresh();
    assert.deepEqual(await db.append("s", "e1", { n: 1 }), { seq: 1, duplicate: false });
    assert.deepEqual(await db.append("s", "e2", { n: 2 }), { seq: 2, duplicate: false });
    assert.deepEqual(await db.append("s", "e1", { n: 99 }), { seq: 1, duplicate: true });
    assert.equal(await db.append("s", "e3", null).then((a) => a.seq), 3);
    const all = await db.events("s");
    assert.deepEqual(all.map((e) => [e.seq, e.eventId]), [[1, "e1"], [2, "e2"], [3, "e3"]]);
    assert.deepEqual(all[0].payload, { n: 1 });
    assert.deepEqual((await db.events("s", { after: 1, limit: 1 })).map((e) => e.seq), [2]);
    assert.equal(await db.streamHead("s"), 3);
    assert.equal(await db.streamHead("nothing"), 0);

    assert.equal((await db.events("s", { consumer: "w" })).length, 3);
    assert.equal(await db.ack("s", "w", 2), 2);
    assert.equal(await db.consumerOffset("s", "w"), 2);
    assert.deepEqual((await db.events("s", { consumer: "w" })).map((e) => e.seq), [3]);
    await db.resetConsumer("s", "w", 0);
    assert.equal(await db.consumerOffset("s", "w"), 0);
    await db.ack("s", "w", 3);
    assert.equal(await db.trim("s", 2), 2);
    assert.deepEqual((await db.events("s")).map((e) => e.seq), [3]);
    await db.close();
  });
});

describe("memory", () => {
  test("remember, memory, recall, forget", async () => {
    const db = await fresh();
    const base = { ownerId: "agent-1", scope: "team", kind: "semantic" };
    assert.equal(await db.remember({ ...base, memoryId: "m1", content: "The deploy runs every Friday", sourceRefs: ["doc:1"], confidence: 0.9 }), 1);
    await db.remember({ ...base, memoryId: "m2", content: "Lunch is at noon" });
    await db.remember({ ...base, memoryId: "m3", scope: "private", content: "The deploy key is rotated" });
    const m = await db.memory("m1");
    assert.equal(m.content, "The deploy runs every Friday");
    assert.equal(m.kind, "semantic");
    assert.deepEqual(m.sourceRefs, ["doc:1"]);
    assert.equal(m.confidence, 0.9);
    assert.equal(typeof m.createdAt, "number");
    assert.equal(m.expiresAt, null);

    const r = await db.recall("when is the deploy", { scope: "team" });
    assert.equal(r.hits[0].record.memoryId, "m1");
    assert.ok(r.hits[0].score > 0);
    assert.ok(r.hits.every((h) => h.record.scope === "team"), "recall never crosses scopes");
    assert.equal(r.scanTruncated, false);

    // A record read back can be written back as it is (its version is ignored).
    assert.equal(await db.remember({ ...m, content: "The deploy runs every Thursday" }), 2);
    assert.equal(await db.forget("m1"), true);
    assert.equal(await db.forget("m1"), false);
    assert.equal(await db.memory("m1"), null);
    await rejectsWith(db.remember({ ...base, memoryId: "x", kind: "dream", content: "c" }), "invalid_input");
    await rejectsWith(db.remember({ ...base, memoryId: "x", content: "c", colour: "red" }), "invalid_input", "colour");
    await db.close();
  });
});

describe("agent state", () => {
  test("checkpoints with compare-and-set", async () => {
    const db = await fresh();
    assert.equal(await db.getCheckpoint("bot"), null);
    assert.equal(await db.checkpoint("bot", { step: 1 }), 1);
    await rejectsWith(db.checkpoint("bot", { step: 2 }), "conflict");
    assert.equal(await db.checkpoint("bot", { step: 2 }, { expectedVersion: 1 }), 2);
    assert.deepEqual(await db.getCheckpoint("bot"), { agent: "bot", version: 2, payload: { step: 2 } });
    await db.close();
  });

  test("tasks: create, lease, fencing, finish, reconcile", async () => {
    const db = await fresh();
    const created = await db.createTask("t1", { job: "send" });
    assert.equal(created.status, "pending");
    assert.equal(created.fencingToken, 0);
    const now = 1_000_000;
    const leased = await db.leaseTask("t1", "w1", { ttlMs: 1000, nowMs: now, intent: { about: "to send" } });
    assert.equal(leased.status, "leased");
    assert.equal(leased.owner, "w1");
    assert.equal(leased.leaseExpiresMs, now + 1000);
    assert.deepEqual(leased.intent, { about: "to send" });
    await rejectsWith(db.leaseTask("t1", "w2", { ttlMs: 1000, nowMs: now + 10 }), "conflict");
    // The lease expires; another worker takes it with a newer token.
    const stolen = await db.leaseTask("t1", "w2", { ttlMs: 1000, nowMs: now + 5000 });
    assert.ok(stolen.fencingToken > leased.fencingToken);
    await rejectsWith(db.finishTask("t1", leased.fencingToken, "completed"), "conflict");
    const done = await db.finishTask("t1", stolen.fencingToken, "completed", { sent: true });
    assert.equal(done.status, "completed");
    assert.deepEqual(done.outcome, { sent: true });
    assert.deepEqual(await db.getTask("t1"), done);
    assert.equal(await db.getTask("none"), null);

    await db.createTask("t2");
    const l2 = await db.leaseTask("t2", "w", { ttlMs: 10 });
    await db.finishTask("t2", l2.fencingToken, "uncertain");
    const settled = await db.reconcileTask("t2", "failed", "gave up");
    assert.equal(settled.status, "failed");
    assert.equal(settled.outcome, "gave up");
    await db.close();
  });
});

describe("database", () => {
  test("info, engineVersion", async () => {
    const db = await fresh();
    await db.put("c1", "k", 1);
    await db.append("s1", "e", 1);
    const info = await db.info();
    assert.equal(info.backend, "redb");
    assert.equal(info.encrypted, false);
    assert.deepEqual(info.collections, ["c1"]);
    assert.deepEqual(info.streams, ["s1"]);
    assert.ok(info.diskBytes > 0);
    assert.equal(info.workspace, 1);
    assert.match(driply.engineVersion(), /^\d+\.\d+\.\d+/);
    await db.close();
  });

  test("encryption: raw key, passphrase, wrong key, backups", async () => {
    const key = new Uint8Array(32).fill(7);
    const path = tempPath();
    // Cheap key derivation for the passphrase backup below (the default is deliberately slow).
    const db = await driply.open(path, { key, kdf: { memoryKib: 64, iterations: 1, parallelism: 1 } });
    await db.put("secret", "k", "value");
    assert.equal((await db.info()).encrypted, true);

    const sameKeyCopy = tempPath("same.drip");
    assert.ok((await db.backup(sameKeyCopy)) > 0);
    const plainCopy = tempPath("plain.drip");
    await db.backup(plainCopy, { plaintext: true });
    const passCopy = tempPath("pass.drip");
    await db.backup(passCopy, { passphrase: "correct horse", });
    await db.close();

    await rejectsWith(driply.open(path), "unauthorized");
    await rejectsWith(driply.open(path, { key: new Uint8Array(32).fill(8) }), "unauthorized");
    const again = await driply.open(sameKeyCopy, { key });
    assert.equal((await again.get("secret", "k")).value, "value");
    await again.close();
    const plain = await driply.open(plainCopy);
    assert.equal((await plain.info()).encrypted, false);
    assert.equal((await plain.get("secret", "k")).value, "value");
    await plain.close();
    await rejectsWith(driply.open(passCopy, { passphrase: "wrong" }), "unauthorized");
    const fromPass = await driply.open(passCopy, { passphrase: "correct horse" });
    assert.equal((await fromPass.get("secret", "k")).value, "value");
    await fromPass.close();
  });

  test("backup refuses an existing destination", async () => {
    const db = await fresh();
    const dest = tempPath("b.drip");
    await db.backup(dest);
    assert.ok(existsSync(dest));
    await rejectsWith(db.backup(dest), "invalid_input");
    await db.close();
  });

  test("new files are owner-only by default (POSIX permissions)", { skip: process.platform === "win32" && "Windows uses an ACL; checked by the Rust tests" }, async () => {
    const path = tempPath();
    const db = await driply.open(path);
    await db.close();
    assert.equal(statSync(path).mode & 0o077, 0, "no group or other permissions");
  });

  test("open options: create false, workspace, quota", async () => {
    await rejectsWith(driply.open(tempPath(), { create: false }), "io", "not found");
    const path = tempPath();
    const db = await driply.open(path, { quotaBytes: 200, durability: "nosync" });
    await rejectsWith(db.put("c", "k", "x".repeat(1000)), "quota_exhausted");
    await db.close();
    await rejectsWith(driply.open(path, { workspace: 2 }), "unauthorized");
  });

  test("disposing (await using) closes the database, once", async () => {
    const db = await fresh();
    await db.put("c", "k", 1);
    const dispose = Symbol.asyncDispose ?? Symbol.for("Symbol.asyncDispose");
    await db[dispose]();
    assert.equal(db.closed, true);
    await db[dispose](); // a second dispose is harmless
  });
});
