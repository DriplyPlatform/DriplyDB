// Concurrency: many calls in flight at once, one writer at a time, and the
// JavaScript thread never blocked by the database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { driply, fresh, rejectsWith, tempPath } from "./helpers.mjs";

describe("many calls at once", () => {
  test("2000 writes and 2000 reads in flight together", async () => {
    const db = await fresh();
    const n = 2000;
    const versions = await Promise.all(Array.from({ length: n }, (_, i) => db.put("c", `k${i}`, { i })));
    assert.ok(versions.every((v) => v === 1));
    const records = await Promise.all(Array.from({ length: n }, (_, i) => db.get("c", `k${i}`)));
    records.forEach((r, i) => assert.equal(r.value.i, i));
    const mixed = await Promise.all(
      Array.from({ length: n }, (_, i) => (i % 2 ? db.put("c", `k${i}`, { i, again: true }) : db.get("c", `k${i}`))),
    );
    assert.equal(mixed.filter((x) => x === 2).length, n / 2);
    await db.close();
  });

  test("writes made directly run in the order they were called", async () => {
    const db = await fresh();
    const order = await Promise.all(Array.from({ length: 300 }, (_, i) => db.append("s", `e${i}`, i)));
    assert.deepEqual(
      order.map((a) => a.seq),
      Array.from({ length: 300 }, (_, i) => i + 1),
    );
    await db.close();
  });

  test("concurrent transactions take turns: no lost update", async () => {
    const db = await fresh();
    await db.put("c", "counter", 0);
    await Promise.all(
      Array.from({ length: 40 }, () =>
        db.transaction(async (tx) => {
          const cur = await tx.get("c", "counter");
          await sleep(1); // give the others every chance to interleave
          await tx.put("c", "counter", cur.value + 1);
        }),
      ),
    );
    assert.equal((await db.get("c", "counter")).value, 40);
    await db.close();
  });

  test("compare-and-set with retries from many callers: no lost update", async () => {
    const db = await fresh();
    await db.put("c", "n", 0);
    let conflicts = 0;
    const increment = async () => {
      for (;;) {
        const cur = await db.get("c", "n");
        try {
          await db.put("c", "n", cur.value + 1, { expectedVersion: cur.version });
          return;
        } catch (e) {
          if (!(e instanceof driply.ConflictError)) throw e;
          conflicts++;
        }
      }
    };
    await Promise.all(Array.from({ length: 100 }, increment));
    assert.equal((await db.get("c", "n")).value, 100);
    assert.ok(conflicts > 0, "the callers really did race");
    await db.close();
  });

  test("tasks: only one of many workers gets the lease", async () => {
    const db = await fresh();
    await db.createTask("job");
    const results = await Promise.allSettled(
      Array.from({ length: 50 }, (_, i) => db.leaseTask("job", `w${i}`, { ttlMs: 60_000 })),
    );
    const won = results.filter((r) => r.status === "fulfilled");
    assert.equal(won.length, 1);
    assert.ok(results.filter((r) => r.status === "rejected").every((r) => r.reason.code === "conflict"));
    await db.close();
  });

  test("two databases in one process work independently", async () => {
    const [a, b] = await Promise.all([fresh(), fresh()]);
    await Promise.all([a.put("c", "k", "a"), b.put("c", "k", "b")]);
    const ta = await a.begin();
    await b.put("c", "k2", "b2"); // b's writer is not blocked by a's transaction
    await ta.put("c", "k2", "a2");
    await ta.commit();
    assert.equal((await a.get("c", "k2")).value, "a2");
    assert.equal((await b.get("c", "k2")).value, "b2");
    await Promise.all([a.close(), b.close()]);
  });
});

describe("one writer, and nothing blocks JavaScript", () => {
  test("reads go on while a transaction holds the writer; a direct write waits for it", async () => {
    const db = await fresh();
    await db.put("c", "k", "before");
    const tx = await db.begin();
    await tx.put("c", "k", "inside");

    // 200 reads complete while the transaction is open, and see the committed value.
    const reads = await Promise.all(Array.from({ length: 200 }, () => db.get("c", "k")));
    assert.ok(reads.every((r) => r.value === "before"));

    let writeDone = false;
    const write = db.put("c", "w", 1).then((v) => {
      writeDone = true;
      return v;
    });
    // A second transaction also has to wait.
    let secondStarted = false;
    const second = db.begin().then((t) => {
      secondStarted = true;
      return t;
    });

    // Meanwhile the JavaScript thread runs freely: timers fire on time.
    let ticks = 0;
    const timer = setInterval(() => ticks++, 5);
    await sleep(150);
    clearInterval(timer);
    // A blocked thread would give 0 or 1 tick. (Windows timers tick about every 15 ms,
    // and a busy machine stretches that, so the bound is loose on purpose.)
    assert.ok(ticks >= 2, `timers kept firing (${ticks} ticks)`);
    assert.equal(writeDone, false, "the direct write waits for the transaction");
    assert.equal(secondStarted, false, "so does a second transaction");

    await tx.commit();
    assert.equal(await write, 1);
    const tx2 = await second;
    assert.equal((await tx2.get("c", "k")).value, "inside");
    await tx2.abort();
    await db.close();
  });

  test("a slow key derivation does not block the JavaScript thread", async () => {
    let ticks = 0;
    const timer = setInterval(() => ticks++, 5);
    // Default Argon2id cost: tens of milliseconds or more, on an addon thread.
    const db = await driply.open(tempPath(), { passphrase: "a passphrase" });
    clearInterval(timer);
    assert.ok(ticks >= 1, `timers kept firing during open (${ticks} ticks)`);
    await db.close();
  });

  test("close waits for every call made before it, then refuses new ones", async () => {
    const db = await fresh();
    const pending = [];
    for (let i = 0; i < 500; i++) {
      pending.push(db.put("c", `k${i}`, i));
      pending.push(db.get("c", `k${i}`));
    }
    const closing = db.close();
    await rejectsWith(db.put("c", "late", 1), "invalid_input", "closed");
    const results = await Promise.allSettled(pending);
    const failed = results.filter((r) => r.status === "rejected");
    assert.deepEqual(failed.map((r) => r.reason.message), [], "every call made before close completed");
    await closing;

    const again = await driply.open(db.path);
    assert.equal((await again.scan("c", { limit: 10_000 })).length, 500);
    await again.close();
  });

  test("many transactions begun and abandoned do not leak the writer", async () => {
    const db = await fresh();
    for (let i = 0; i < 50; i++) {
      const tx = await db.begin({ idleTimeoutMs: 5000 });
      await tx.put("c", "k", i);
      await (i % 2 ? tx.commit() : tx.abort());
    }
    assert.equal((await db.get("c", "k")).value, 49);
    await db.close();
  });
});
