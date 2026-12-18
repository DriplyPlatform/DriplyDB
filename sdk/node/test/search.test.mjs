// Search indexes, search documents, embedded memories and fused recall (ADR 0008,
// ADR 0012 amendment). The embeddings are made up here: the caller supplies them,
// there is no model inside Driply.

import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, test } from "node:test";
import { driply, fresh, rejectsWith, tempPath } from "./helpers.mjs";

const doc = (id, text, acl, vector) => ({
  id,
  text,
  acl,
  model: "toy",
  chunks: vector ? [{ start: 0, end: [...text].length, vector }] : [],
});

const memory = (memoryId, content, observedAt) => ({
  memoryId,
  ownerId: "agent",
  scope: "team",
  kind: "semantic",
  content,
  createdAt: observedAt,
  observedAt,
  embeddingModelId: "toy",
});

describe("search documents", () => {
  test("indexed from the change feed, searched by words and vectors, rechecked", async () => {
    const db = await fresh();
    await db.putDocument("docs", doc("a", "the deploy runbook", ["*"], [1, 0, 0]));
    const rev = await db.putDocument("docs", doc("b", "a secret deploy plan", ["alice"], [0, 1, 0]));
    // A document written inside a transaction is indexed like any other write.
    await db.transaction(async (tx) => {
      await tx.putDocument("docs", doc("c", "lunch menu", ["*"], [0, 0, 1]));
    });
    const index = await db.openSearch({ collections: ["docs"], vector: { model: "toy", dimensions: 3 } });
    const report = await index.sync();
    assert.equal(report.upserts, 3);
    assert.ok(report.lag.caughtUp);

    const words = await index.search({ text: "deploy", limit: 10 });
    assert.deepEqual(words.hits.map((h) => h.id).sort(), ["a", "b"]);
    const b = words.hits.find((h) => h.id === "b");
    assert.equal(b.document.revision, rev, "the revision is the one putDocument returned");
    assert.equal(b.document.chunks[0].vector, undefined, "hits leave chunk vectors out");

    const bob = await index.search({ text: "deploy", access: { principals: ["bob"] } });
    assert.deepEqual(bob.hits.map((h) => h.id), ["a"], "an ACL the caller is not on hides the document");

    const near = await index.search({ vector: new Float32Array([0, 0.1, 1]), limit: 1 });
    assert.equal(near.hits[0].id, "c");
    assert.equal(near.hits[0].vectorRank, 1);
    assert.deepEqual(near.hits[0].chunk, { index: 0, start: 0, end: 10 });

    // Deleted behind the index's back: the database recheck drops it before any sync.
    assert.equal(await db.deleteDocument("docs", "a"), true);
    const after = await index.search({ text: "runbook" });
    assert.deepEqual(after.hits, []);
    assert.equal(after.lag.eventsBehind, 1);
    assert.equal((await index.sync()).deletes, 1);

    const stored = await db.document("docs", "b");
    assert.deepEqual(stored.chunks[0].vector, [0, 1, 0]);
    assert.deepEqual(stored.acl, ["alice"]);
    assert.equal(await db.document("docs", "a"), null);

    const status = await index.status();
    assert.equal(status.storage, "memory");
    assert.equal(status.keyword.docs, 2);
    assert.equal(status.vector.docs, 2);
    assert.equal(status.keyword.searchable, status.head);

    const rebuilt = await index.rebuild();
    assert.equal(rebuilt.rebuiltParts, 2);
    index.close();
    assert.ok(index.closed);
    await rejectsWith(index.search({ text: "x" }), "invalid_input", "closed");
    await db.close();
  });

  test("an index on an encrypted database writes only sealed snapshots", async () => {
    const path = tempPath();
    const dir = join(path, "..", "index");
    const db = await driply.open(path, {
      durability: "nosync",
      passphrase: "correct horse",
      kdf: { memoryKib: 64, iterations: 1, parallelism: 1 },
    });
    // The basic keyword index lives in memory only; the vector index writes snapshots,
    // which hold document ids (here the secret word) and vectors.
    await db.putDocument("docs", doc("uniquewordzebra", "uniquewordzebra in the ledger", ["*"], [0.5, 0.25]));
    const index = await db.openSearch({ collections: ["docs"], dir, vector: { model: "toy", dimensions: 2 } });
    await index.sync();
    assert.equal((await index.status()).storage, "sealed");
    await index.flush();
    index.close();
    await db.close();
    const files = readdirSync(dir, { recursive: true, withFileTypes: true }).filter((f) => f.isFile());
    assert.ok(files.length > 0, "the flush wrote the index snapshots");
    for (const f of files) {
      const bytes = readFileSync(join(f.parentPath ?? f.path, f.name));
      assert.ok(!bytes.includes(Buffer.from("uniquewordzebra")), `${f.name} holds plaintext`);
    }
  });
});

describe("memory recall", () => {
  test("embedded memories are recalled by meaning, recency and words, and fill a context", async () => {
    const db = await fresh();
    await db.rememberEmbedded(memory("deploy", "deploys happen on fridays", 1000), [1, 0]);
    await db.rememberEmbedded(memory("lunch", "lunch is at noon", 2000), [0, 1]);
    await db.remember(memory("plain", "a memory without an embedding", 3000));
    const index = await db.openSearch({ memory: { model: "toy", dimensions: 2 } });
    await index.sync();

    const byMeaning = await index.recall("", [0.9, 0.1], { scope: "team", limit: 1, nowMs: 5000 });
    assert.equal(byMeaning.hits[0].record.memoryId, "deploy");
    assert.equal(byMeaning.ranks[0].vector, 1);
    assert.ok(byMeaning.indexLag.caughtUp);

    const recent = await db.recall("", { scope: "team", recent: 1, nowMs: 5000 });
    assert.deepEqual(recent.hits.map((h) => h.record.memoryId), ["plain"]);
    assert.equal(recent.ranks[0].recent, 1);
    assert.equal(recent.indexLag, null);

    const words = await db.recall("lunch", { scope: "team", nowMs: 5000 });
    assert.equal(words.hits[0].record.memoryId, "lunch");
    assert.equal(words.ranks[0].keyword, 1);

    const ctx = await index.context("noon", [1, 0], { scope: "team", budgetTokens: 1000, recent: 3, nowMs: 5000 });
    assert.deepEqual(ctx.items.map((i) => i.memoryId).sort(), ["deploy", "lunch", "plain"]);
    assert.ok(ctx.estimatedTokensUsed <= ctx.budgetTokens);
    assert.ok(ctx.indexLag.caughtUp);
    const small = await db.context("noon", { scope: "team", budgetTokens: 1000, nowMs: 5000 });
    assert.deepEqual(small.items.map((i) => i.memoryId), ["lunch"]);

    // A memory forgotten after the sync is not returned: the database is rechecked.
    assert.equal(await db.forget("deploy"), true);
    const gone = await index.recall("", [1, 0], { scope: "team", nowMs: 5000 });
    assert.ok(!gone.hits.some((h) => h.record.memoryId === "deploy"));
    index.close();
    await db.close();
  });
});

describe("search misuse", () => {
  test("bad configurations, requests and vectors are refused", async () => {
    const db = await fresh();
    for (const bad of [
      {},
      { collections: [] },
      { collections: "docs" },
      { collections: ["docs"], colour: 1 },
      { collections: ["bad name"] },
      { collections: ["_search_meta"] },
      { collections: ["docs"], keyword: "tantivy" },
      { collections: ["docs"], keyword: "none" },
      { collections: ["docs"], vector: { model: "m" } },
      { collections: ["docs"], vector: { model: "m", dimensions: 0 } },
      { collections: ["docs"], vector: { model: "m", dimensions: 3, engine: "usearch" } },
      { memory: { model: "m", dimensions: 2 }, collections: ["docs"] },
      { memory: { model: "m", dimensions: 2 }, keyword: "basic" },
      { collections: ["docs"], batchSize: 0 },
      { collections: ["docs"], name: "" },
    ]) {
      await rejectsWith(db.openSearch(bad), "invalid_input");
    }
    await rejectsWith(db.openSearch(null), "invalid_input");
    await rejectsWith(
      db.openSearch({ collections: ["docs"], enableChangeFeed: false }),
      "invalid_input",
      "change feed",
    );

    const index = await db.openSearch({ collections: ["docs"], vector: { model: "m", dimensions: 2 } });
    await rejectsWith(index.search({}), "invalid_input", "text");
    await rejectsWith(index.search({ text: "x", colour: 1 }), "invalid_input");
    await rejectsWith(index.search({ vector: [1, Number.NaN] }), "invalid_input", "finite");
    await rejectsWith(index.search({ vector: "1,2" }), "invalid_input");
    await rejectsWith(index.search({ text: "x", access: { principals: "bob" } }), "invalid_input");
    await rejectsWith(index.search({ text: "x", limit: -1 }), "invalid_input");
    await rejectsWith(index.recall("x", [1, 0], {}), "invalid_input", "scope");
    await rejectsWith(index.recall("x", null, { scope: "s" }), "invalid_input");
    await rejectsWith(index.context("x", [1, 0], { scope: "s" }), "invalid_input", "budgetTokens");

    await rejectsWith(db.putDocument("docs", null), "invalid_input");
    await rejectsWith(db.putDocument("docs", { text: "no id" }), "invalid_input", "id");
    await rejectsWith(db.putDocument("docs", { id: "x", chunks: [{ start: 0, end: 1 }] }), "invalid_input");
    await rejectsWith(db.putDocument("docs", { id: "x", chunks: [{ start: 0, end: 1, vector: [Infinity] }] }), "invalid_input");
    await rejectsWith(db.putDocument("docs", { id: "x", colour: 1 }), "invalid_input");
    await rejectsWith(db.document("docs", 7), "invalid_input");
    await rejectsWith(db.deleteDocument(null, "x"), "invalid_input");
    await rejectsWith(db.rememberEmbedded(memory("m", "c", 1), [1, Number.NaN]), "invalid_input");
    await rejectsWith(db.rememberEmbedded(null, [1]), "invalid_input");
    await rejectsWith(db.context("x", { scope: "s" }), "invalid_input", "budgetTokens");
    await rejectsWith(db.recall("x", { scope: "s", recent: -1 }), "invalid_input");

    // A memory index needs a vector to search by meaning.
    const mem = await db.openSearch({ memory: { model: "m", dimensions: 2 } });
    await rejectsWith(mem.recall("x", [1, 0, 0], { scope: "s" }), "invalid_input");
    mem.close();
    index.close();
    await db.close();
    await rejectsWith(db.openSearch({ collections: ["docs"] }), "invalid_input", "closed");
    await rejectsWith(index.sync(), "invalid_input", "closed");
  });
});
