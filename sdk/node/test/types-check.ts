// Compile-only check of the published types (`npm run typecheck`); never run.
// Correct use must type-check, and each line marked @ts-expect-error must not.

import * as driply from "../dist/index";
import { open, type Database, type Record, type Task, type Value } from "../dist/index";

export async function correctUse(): Promise<void> {
  const db: Database = await open("app.drip", { durability: "nosync", ownerOnly: true, key: new Uint8Array(32) });
  const v: number = await db.put("people", "ada", { name: "Ada", tags: ["a"], big: 2n ** 60n, raw: new Uint8Array(1) });
  await db.put("people", "ada", null, { expectedVersion: v });
  await db.put("people", "ada", 1, { expectedVersion: 7n });
  const r: Record | null = await db.get("people", "ada");
  const value: Value | undefined = r?.value;
  void value;
  const page: Record[] = await db.scan("people", { after: "a", limit: 10 });
  void page;
  for await (const rec of db.records("people")) void rec.id;
  const q = await db.query("from people | filter age > $min", { params: { min: 30 }, timeoutMs: 100 });
  const firstAge: Value | undefined = q.rows[0]?.fields["age"];
  void firstAge;
  const plan: string = await db.explain("from people");
  void plan;
  const appended = await db.append("s", "e1", { x: 1 });
  const dup: boolean = appended.duplicate;
  void dup;
  const events = await db.events("s", { consumer: "w", limit: 5 });
  await db.ack("s", "w", events[0]?.seq ?? 0);
  await db.remember({ memoryId: "m", ownerId: "o", scope: "s", kind: "semantic", content: "c", confidence: 0.5 });
  const recall = await db.recall("query", { scope: "s" });
  const content: string | undefined = recall.hits[0]?.record.content;
  void content;
  await db.checkpoint("agent", { step: 1 }, { expectedVersion: 0 });
  const t: Task = await db.leaseTask("t", "w", { ttlMs: 1000 });
  await db.finishTask("t", t.fencingToken, "completed", { ok: true });
  const n: number = await db.transaction(async (tx) => {
    await tx.put("c", "k", 1);
    return 5;
  });
  void n;
  const tx = await db.begin({ idleTimeoutMs: 1000 });
  await tx.commit();
  const info = await db.info();
  const enc: boolean = info.encrypted;
  void enc;
  await db.backup("copy.drip", { passphrase: "p" });
  await db.close();
  try {
    await db.get("c", "k");
  } catch (e) {
    if (e instanceof driply.ConflictError) {
      const code: "conflict" | "invalid_input" | "unauthorized" | "quota_exhausted" | "corruption" | "io" | "cancelled" | "internal" | "addon_not_found" = e.code;
      void code;
    }
  }
}

export async function misuse(db: Database): Promise<void> {
  // @ts-expect-error a collection name is a string
  await db.put(1, "k", 1);
  // @ts-expect-error functions cannot be stored
  await db.put("c", "k", () => 1);
  // @ts-expect-error dates cannot be stored (convert them)
  await db.put("c", "k", { at: new Date() });
  // @ts-expect-error undefined cannot be stored
  await db.put("c", "k", undefined);
  // @ts-expect-error expectedVersion is a number or bigint
  await db.put("c", "k", 1, { expectedVersion: "1" });
  // @ts-expect-error a misspelt option
  await db.scan("c", { limt: 5 });
  // @ts-expect-error recall needs a scope
  await db.recall("q", {});
  // @ts-expect-error unknown memory kind
  await db.remember({ memoryId: "m", ownerId: "o", scope: "s", kind: "dream", content: "c" });
  // @ts-expect-error unknown task status
  await db.finishTask("t", 1, "sleeping");
  // @ts-expect-error unknown backend
  await open("x.drip", { backend: "mongo" });
  // @ts-expect-error snake_case option names are not the JavaScript names
  await open("x.drip", { owner_only: false });
  // @ts-expect-error a key is bytes, not text
  await open("x.drip", { key: "secret" });
}
