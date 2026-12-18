// DriplyDB for Node.js: the public API.
//
// Every method returns a promise. The database work runs on threads of the native
// addon, never on the JavaScript thread (docs/adr/0012-node-sdk.md).

import { AsyncLocalStorage } from "node:async_hooks";
import { InvalidInputError } from "./errors";
import { binding, created, unwrap, type NativeDb, type NativeSearch, type NativeTxn } from "./native";
import { encode, type Value } from "./wire";

export * from "./errors";
export type { Value } from "./wire";

// --- result types ---------------------------------------------------------------

/** A stored record. `version` grows by one on every write of this ID. */
export interface Record {
  id: string;
  version: number;
  value: Value;
}

export interface Row {
  id: string;
  version: number;
  fields: { [field: string]: Value };
}

export interface QueryResult {
  rows: Row[];
  /** Set when the query ends in `count`; `rows` is then empty. */
  count: number | null;
  /** Records read from storage to answer the query. */
  scanned: number;
}

export interface Appended {
  seq: number;
  /** True when the event ID was already in the stream; `seq` is the original's. */
  duplicate: boolean;
}

export interface Event {
  seq: number;
  eventId: string;
  payload: Value;
}

export interface Checkpoint {
  agent: string;
  version: number;
  payload: Value;
}

export type TaskStatus = "pending" | "leased" | "completed" | "failed" | "uncertain";

export interface Task {
  id: string;
  version: number;
  status: TaskStatus;
  /** Token of the most recent lease; 0 if never leased. Pass it to `finishTask`. */
  fencingToken: number;
  owner: string | null;
  leaseExpiresMs: number;
  payload: Value;
  intent: Value;
  outcome: Value;
}

export type MemoryKind = "working" | "episodic" | "semantic" | "procedural" | "shared" | "prospective";

/** A memory record as stored. */
export interface Memory {
  memoryId: string;
  ownerId: string;
  scope: string;
  kind: MemoryKind;
  content: string;
  contentRef: string | null;
  createdAt: number;
  observedAt: number;
  expiresAt: number | null;
  sourceRefs: string[];
  confidence: number;
  verificationStatus: string;
  embeddingModelId: string | null;
  version: number;
}

/** A memory record to write. Times left out are now; `version` is ignored. */
export interface MemoryInput {
  memoryId: string;
  ownerId: string;
  scope: string;
  kind: MemoryKind;
  content: string;
  contentRef?: string | null;
  createdAt?: number;
  observedAt?: number;
  expiresAt?: number | null;
  sourceRefs?: string[];
  /** Between 0 and 1. Metadata, not proof. */
  confidence?: number;
  verificationStatus?: string;
  embeddingModelId?: string | null;
  version?: number;
}

export interface Hit {
  /** BM25 relevance; 0 when the query has no searchable terms. */
  score: number;
  record: Memory;
}

/** How a recalled memory was found: its 1-based rank in each list, or null. */
export interface Ranks {
  keyword: number | null;
  vector: number | null;
  recent: number | null;
}

export interface Recall {
  hits: Hit[];
  scanned: number;
  /** True when there were more records than recall considers, so some were skipped. */
  scanTruncated: boolean;
  /** One entry per hit, in the same order. */
  ranks: Ranks[];
  /** How far behind the database the vector index was; null when none was searched. */
  indexLag: Lag | null;
}

/** How far a search index is behind its database's change feed. */
export interface Lag {
  /** Commits (of any collection) the index has not applied yet. */
  eventsBehind: number;
  /** True while (part of) the index must be refilled from the database. */
  rebuilding: boolean;
  caughtUp: boolean;
}

/** One piece of a document's text with the embedding the caller computed for it. */
export interface Chunk {
  /** Character offsets (Unicode scalar values) into the text. */
  start: number;
  end: number;
  vector: number[];
}

/** A search document to write. */
export interface DocumentInput {
  id: string;
  text?: string;
  /** Principals that may read it; "*" for everyone. Empty: nobody but full access. */
  acl?: string[];
  uri?: string | null;
  hash?: string | null;
  lang?: string | null;
  textRef?: string | null;
  fetchedAt?: number | null;
  /** The embedding model the chunk vectors came from. */
  model?: string | null;
  chunks?: Chunk[];
  meta?: Value;
  /** Ignored: a document that was read can be written back. */
  revision?: number;
}

/** A search document as stored. `revision` is a fingerprint of its content. */
export interface Document extends Required<Omit<DocumentInput, "chunks">> {
  /** Chunk vectors are included by `document()`, left out of search hits. */
  chunks: { start: number; end: number; vector?: number[] }[];
  revision: number;
}

export interface SearchHit {
  collection: string;
  id: string;
  score: number;
  keywordRank: number | null;
  vectorRank: number | null;
  chunk: { index: number; start: number; end: number } | null;
  /** The current document, read from the database (not from the index). */
  document: Document;
}

export interface SearchResult {
  hits: SearchHit[];
  lag: Lag;
  diagnostics: {
    keywordCandidates: number;
    vectorCandidates: number;
    droppedDeleted: number;
    droppedStale: number;
    droppedForbidden: number;
    rounds: number;
  };
}

export interface SyncReport {
  events: number;
  upserts: number;
  deletes: number;
  skipped: number;
  rebuiltParts: number;
  lag: Lag;
}

export interface SearchPartStatus {
  engine: string;
  /** Feed sequence the part answers from, or "rebuilding". */
  searchable: number | "rebuilding";
  /** Feed sequence saved to disk, or "rebuilding". */
  durable: number | "rebuilding";
  docs: number;
  entries: number;
  diskBytes: number;
}

export interface SearchStatus {
  name: string;
  /** The change feed's head sequence. */
  head: number;
  /** "memory", "plain" or "sealed" (encrypted database). */
  storage: string;
  lag: Lag;
  keyword: SearchPartStatus | null;
  vector: SearchPartStatus | null;
}

/** Who is asking. Not a security boundary inside one process (threat model). */
export interface Access {
  /** Leave out for every document; otherwise only documents whose ACL names one of these or "*". */
  principals?: string[];
  /** Leave out for every collection of the index. */
  collections?: string[];
}

export interface SearchRequest {
  text?: string;
  /** The query embedding, from the same model as the documents' chunks. */
  vector?: number[] | Float32Array;
  limit?: number;
  collections?: string[];
  strict?: boolean;
  oversample?: number;
  access?: Access;
}

/** A search index over document collections, or (with `memory`) over embedded memories. */
export interface SearchIndexOptions {
  collections?: string[];
  keyword?: "basic" | "none";
  vector?: { model: string; dimensions: number; engine?: "exact" };
  memory?: { model: string; dimensions: number };
  name?: string;
  /** Folder for the index files. Left out: the index lives in memory and is refilled on open. */
  dir?: string;
  /** Register with the change feed so it keeps what the index has not saved (default true). */
  feedConsumer?: boolean;
  /** Turn the database's change feed on if it is off (default true; false refuses to open then). */
  enableChangeFeed?: boolean;
  batchSize?: number;
}

export interface RecallOptions {
  scope: string;
  limit?: number;
  nowMs?: Uint;
  /** Also take this many of the most recently observed memories as candidates. */
  recent?: number;
}

export interface ContextOptions {
  scope: string;
  budgetTokens: number;
  maxItems?: number;
  nowMs?: Uint;
  recent?: number;
}

export interface ContextItem {
  memoryId: string;
  content: string;
  truncated: boolean;
  estimatedTokens: number;
  score: number;
  kind: MemoryKind;
  sourceRefs: string[];
  confidence: number;
  verificationStatus: string;
  observedAt: number;
}

export interface Context {
  items: ContextItem[];
  budgetTokens: number;
  estimatedTokensUsed: number;
  tokensAreEstimates: boolean;
  omittedForBudget: number;
  duplicatesRemoved: number;
  scanTruncated: boolean;
  indexLag: Lag | null;
}

export interface Info {
  formatVersion: number;
  backend: string;
  workspace: number;
  catalogVersion: number;
  logicalBytes: number;
  diskBytes: number;
  encrypted: boolean;
  collections: string[];
  streams: string[];
}

// --- option types ---------------------------------------------------------------

/** A non-negative whole number. A bigint is accepted where a number could lose precision. */
export type Uint = number | bigint;

export interface OpenOptions {
  /** Create the file if it is missing. Default true. */
  create?: boolean;
  /** Refuse the file unless it belongs to this workspace. */
  workspace?: Uint;
  /** Logical storage quota in bytes; writes beyond it fail with QuotaExhaustedError. */
  quotaBytes?: Uint;
  /** Storage engine for a new file. An existing file keeps its engine. Default "redb". */
  backend?: "redb" | "sqlite" | "lmdb";
  /** "durable" (default): a write survives power loss once it returns. "nosync": faster, may lose the last writes. */
  durability?: "durable" | "nosync";
  cacheBytes?: Uint;
  maxPendingWriters?: Uint;
  /** Largest the file may grow; LMDB only. */
  maxSizeBytes?: Uint;
  /** Check every page of the file when opening (redb only). */
  verifyOnOpen?: boolean;
  /** Create new files readable by their owner only. Default true. */
  ownerOnly?: boolean;
  /** Encrypt with a raw 32-byte key. Do not combine with `passphrase`. */
  key?: Uint8Array;
  /** Encrypt with a key derived from this passphrase (Argon2id). */
  passphrase?: string;
  /** Cost of deriving a key from a passphrase. */
  kdf?: { memoryKib?: number; iterations?: number; parallelism?: number };
}

export interface QueryOptions {
  /** Values for `$name` placeholders. Put user input here, never into the query text. */
  params?: { [name: string]: Value };
  /** Most records the query may read before failing with QuotaExhaustedError. Default 100 000. */
  maxScanRows?: number;
  /** Fail with CancelledError after this many milliseconds. */
  timeoutMs?: number;
  /** When given, the query may read only these collections. */
  allowedCollections?: string[];
}

export interface TransactionOptions {
  /** Roll back if no call is made for this long. Default 60 000 ms. */
  idleTimeoutMs?: number;
}

export interface BackupOptions {
  /** Protect the copy with this raw 32-byte key instead of the source's protection. */
  key?: Uint8Array;
  /** Protect the copy with this passphrase instead of the source's protection. */
  passphrase?: string;
  /** Write the copy unencrypted, even from an encrypted database. */
  plaintext?: boolean;
}

// --- argument checks --------------------------------------------------------------

const utf8 = new TextEncoder();
const MAX_U64 = 2n ** 64n - 1n;

function name(what: string, v: unknown): string {
  if (typeof v !== "string") throw new InvalidInputError(`${what} must be a string, got ${typeof v}`);
  return v;
}

function uint(what: string, v: unknown): number | bigint {
  if (typeof v === "number" && Number.isSafeInteger(v) && v >= 0) return v;
  if (typeof v === "bigint" && v >= 0n && v <= MAX_U64) return v;
  throw new InvalidInputError(`${what} must be a non-negative whole number, got ${String(v)}`);
}

function optUint(what: string, v: unknown): number | bigint | undefined {
  return v === undefined || v === null ? undefined : uint(what, v);
}

/**
 * An options object. With `allowed`, any other key is an error: a misspelt option
 * must not be silently ignored (the addon reads its own options the same way).
 */
function obj(what: string, v: unknown, allowed?: readonly string[]): { [key: string]: unknown } {
  if (v === undefined || v === null) return {};
  if (typeof v !== "object" || Array.isArray(v)) throw new InvalidInputError(`${what} must be an object`);
  const o = v as { [key: string]: unknown };
  if (allowed) {
    for (const k of Object.keys(o)) {
      if (!allowed.includes(k)) {
        throw new InvalidInputError(`${what}: unknown key "${k}" (expected one of: ${allowed.join(", ")})`);
      }
    }
  }
  return o;
}

/** A value to store. `undefined` is refused rather than silently stored as null. */
function val(what: string, v: unknown): unknown {
  if (v === undefined) throw new InvalidInputError(`${what}: undefined cannot be stored (use null)`);
  return v;
}

/** An embedding: a list of finite numbers. */
function vec(what: string, v: unknown): number[] {
  const list = v instanceof Float32Array || v instanceof Float64Array ? Array.from(v) : v;
  if (!Array.isArray(list) || !list.every((x) => typeof x === "number" && Number.isFinite(x))) {
    throw new InvalidInputError(`${what} must be a list of finite numbers`);
  }
  return list as number[];
}

function optVec(what: string, v: unknown): number[] | undefined {
  return v === undefined || v === null ? undefined : vec(what, v);
}

function recallArgs(query: string, options: RecallOptions, vector?: unknown): { [key: string]: unknown } {
  const o = obj("options", options, ["scope", "limit", "nowMs", "recent"]);
  return {
    query: name("query", query),
    scope: name("scope", o.scope),
    limit: optUint("limit", o.limit),
    nowMs: optUint("nowMs", o.nowMs),
    recent: optUint("recent", o.recent),
    vector,
  };
}

function contextArgs(query: string, options: ContextOptions, vector?: unknown): { [key: string]: unknown } {
  const o = obj("options", options, ["scope", "budgetTokens", "maxItems", "nowMs", "recent"]);
  return {
    query: name("query", query),
    scope: name("scope", o.scope),
    budgetTokens: uint("budgetTokens", o.budgetTokens),
    maxItems: optUint("maxItems", o.maxItems),
    nowMs: optUint("nowMs", o.nowMs),
    recent: optUint("recent", o.recent),
    vector,
  };
}

/** Which key a call carries, as the addon reads it: 0 none, 1 raw, 2 passphrase. */
function keyArgs(what: string, key: unknown, passphrase: unknown): [number, Uint8Array | undefined] {
  if (key !== undefined && passphrase !== undefined) {
    throw new InvalidInputError(`${what}: give either key or passphrase, not both`);
  }
  if (key !== undefined) {
    if (!(key instanceof Uint8Array)) throw new InvalidInputError(`${what}: key must be a Uint8Array of 32 bytes`);
    return [1, key];
  }
  if (passphrase !== undefined) {
    if (typeof passphrase !== "string") throw new InvalidInputError(`${what}: passphrase must be a string`);
    return [2, utf8.encode(passphrase)];
  }
  return [0, undefined];
}

// --- operations -------------------------------------------------------------------

/**
 * Inside `db.transaction(fn)`, the database whose transaction is running. A direct
 * write on that database from inside `fn` would wait for the transaction's own
 * writer slot, so it is refused with a clear error instead of hanging.
 */
const inTransaction = new AsyncLocalStorage<Operations>();

/** The data operations, shared by `Database` and `Transaction`. */
export abstract class Operations {
  /** Run one operation in the addon. */
  protected abstract run(op: string, args: { [key: string]: unknown }): Promise<unknown>;

  protected async read(op: string, args: { [key: string]: unknown }): Promise<unknown> {
    return this.run(op, args);
  }

  protected async write(op: string, args: { [key: string]: unknown }): Promise<unknown> {
    if (inTransaction.getStore() === this) {
      throw new InvalidInputError(
        `${op}: called on the database inside its own db.transaction() callback; use the transaction ` +
          `object passed to the callback (a direct write would wait for the transaction to end)`,
      );
    }
    return this.run(op, args);
  }

  // records

  /** Write a record. With `expectedVersion`, only if the stored version is that (0: only if absent). Returns the new version. */
  async put(collection: string, id: string, value: Value, options: { expectedVersion?: Uint } = {}): Promise<number> {
    const expectedVersion = optUint("expectedVersion", obj("options", options, ["expectedVersion"]).expectedVersion);
    return (await this.write("put", { collection: name("collection", collection), id: name("id", id), value: val("value", value), expectedVersion })) as number;
  }

  /** The record, or null when there is none. */
  async get(collection: string, id: string): Promise<Record | null> {
    return (await this.read("get", { collection: name("collection", collection), id: name("id", id) })) as Record | null;
  }

  /** Delete a record. Returns whether it existed. */
  async delete(collection: string, id: string): Promise<boolean> {
    return (await this.write("delete", { collection: name("collection", collection), id: name("id", id) })) as boolean;
  }

  /** Records ordered by ID, after `after` when given. At most `limit` (default 100, largest 10 000). */
  async scan(collection: string, options: { after?: string; limit?: number } = {}): Promise<Record[]> {
    const o = obj("options", options, ["after", "limit"]);
    return (await this.read("scan", {
      collection: name("collection", collection),
      after: o.after === undefined ? undefined : name("after", o.after),
      limit: optUint("limit", o.limit),
    })) as Record[];
  }

  /** Every record of a collection, fetched page by page. */
  async *records(collection: string, options: { pageSize?: number } = {}): AsyncGenerator<Record, void, undefined> {
    const limit = optUint("pageSize", obj("options", options, ["pageSize"]).pageSize) ?? 500;
    let after: string | undefined;
    for (;;) {
      const page = await this.scan(collection, { after, limit: Number(limit) });
      yield* page;
      if (page.length < Number(limit)) return;
      after = page[page.length - 1]!.id;
    }
  }

  /** Run a DriplyQL query, e.g. `from people | filter age > $min | sort age desc`. */
  async query(text: string, options: QueryOptions = {}): Promise<QueryResult> {
    return (await this.read("query", queryArgs(text, options))) as QueryResult;
  }

  /** How a query would run (which index, which filters), without running it. */
  async explain(text: string, options: QueryOptions = {}): Promise<string> {
    return (await this.read("explain", queryArgs(text, options))) as string;
  }

  // streams

  /** Append an event. Appending the same `eventId` again is a no-op that reports `duplicate`. */
  async append(stream: string, eventId: string, payload: Value): Promise<Appended> {
    return (await this.write("append", { stream: name("stream", stream), eventId: name("eventId", eventId), payload: val("payload", payload) })) as Appended;
  }

  /** Events after `after` (default 0), or with `consumer`, the ones it has not acknowledged. */
  async events(stream: string, options: { after?: Uint; limit?: number; consumer?: string } = {}): Promise<Event[]> {
    const o = obj("options", options, ["after", "limit", "consumer"]);
    const out = (await this.read("events", {
      stream: name("stream", stream),
      after: optUint("after", o.after),
      limit: optUint("limit", o.limit),
      consumer: o.consumer === undefined ? undefined : name("consumer", o.consumer),
    })) as { events: Event[] };
    return out.events;
  }

  /** Sequence number of the last event in the stream; 0 when empty. */
  async streamHead(stream: string): Promise<number> {
    return (await this.read("streamHead", { stream: name("stream", stream) })) as number;
  }

  /** Mark events up to `seq` as handled by `consumer`. Returns the consumer's new offset. */
  async ack(stream: string, consumer: string, seq: Uint): Promise<number> {
    return (await this.write("ack", { stream: name("stream", stream), consumer: name("consumer", consumer), seq: uint("seq", seq) })) as number;
  }

  /** The last sequence number `consumer` acknowledged. */
  async consumerOffset(stream: string, consumer: string): Promise<number> {
    return (await this.read("consumerOffset", { stream: name("stream", stream), consumer: name("consumer", consumer) })) as number;
  }

  /** Move a consumer's offset, forwards or backwards (to replay events). */
  async resetConsumer(stream: string, consumer: string, seq: Uint): Promise<void> {
    await this.write("resetConsumer", { stream: name("stream", stream), consumer: name("consumer", consumer), seq: uint("seq", seq) });
  }

  /** Delete events up to `through`. Refused past an unacknowledged consumer unless `force`. Returns how many were deleted. */
  async trim(stream: string, through: Uint, options: { force?: boolean } = {}): Promise<number> {
    const force = obj("options", options, ["force"]).force;
    if (force !== undefined && typeof force !== "boolean") throw new InvalidInputError("force must be true or false");
    return (await this.write("trim", { stream: name("stream", stream), through: uint("through", through), force })) as number;
  }

  // memory

  /** Store a memory record. Returns its new version. */
  async remember(record: MemoryInput): Promise<number> {
    if (typeof record !== "object" || record === null) throw new InvalidInputError("record must be an object");
    return (await this.write("remember", { record })) as number;
  }

  /** A memory record by ID, or null. */
  async memory(memoryId: string): Promise<Memory | null> {
    return (await this.read("memory", { memoryId: name("memoryId", memoryId) })) as Memory | null;
  }

  /** Delete a memory record. Returns whether it existed. */
  async forget(memoryId: string): Promise<boolean> {
    return (await this.write("forget", { memoryId: name("memoryId", memoryId) })) as boolean;
  }

  /**
   * Memory records of `scope` that match `query`, best first. With `recent`, the
   * newest memories are candidates too, fused with the keyword matches. To search
   * by meaning as well, use `SearchIndex.recall` on a memory index.
   */
  async recall(query: string, options: RecallOptions): Promise<Recall> {
    return (await this.read("recall", recallArgs(query, options))) as Recall;
  }

  /** The memories of `scope` that fit a token budget, for a model's context. */
  async context(query: string, options: ContextOptions): Promise<Context> {
    return (await this.read("context", contextArgs(query, options))) as Context;
  }

  /** Store a memory with the embedding the caller computed for its content. Returns its new version. */
  async rememberEmbedded(record: MemoryInput, embedding: number[] | Float32Array): Promise<number> {
    if (typeof record !== "object" || record === null) throw new InvalidInputError("record must be an object");
    return (await this.write("rememberEmbedded", { record, embedding: vec("embedding", embedding) })) as number;
  }

  // search documents

  /** Write a search document. Returns its revision (a fingerprint of its content). */
  async putDocument(collection: string, document: DocumentInput): Promise<number> {
    if (typeof document !== "object" || document === null) throw new InvalidInputError("document must be an object");
    const chunks = document.chunks?.map((c) => ({ ...c, vector: vec("chunk vector", c?.vector) }));
    return (await this.write("putDocument", {
      collection: name("collection", collection),
      document: chunks === undefined ? document : { ...document, chunks },
    })) as number;
  }

  /** A search document with its chunk vectors, or null. */
  async document(collection: string, id: string): Promise<Document | null> {
    return (await this.read("document", { collection: name("collection", collection), id: name("id", id) })) as Document | null;
  }

  /** Delete a search document. Returns whether it existed. */
  async deleteDocument(collection: string, id: string): Promise<boolean> {
    return (await this.write("deleteDocument", { collection: name("collection", collection), id: name("id", id) })) as boolean;
  }

  // agent state

  /** Save an agent's checkpoint. `expectedVersion` 0 (default) means "only if none exists". Returns the new version. */
  async checkpoint(agent: string, payload: Value, options: { expectedVersion?: Uint } = {}): Promise<number> {
    const expectedVersion = optUint("expectedVersion", obj("options", options, ["expectedVersion"]).expectedVersion);
    return (await this.write("checkpoint", { agent: name("agent", agent), payload: val("payload", payload), expectedVersion })) as number;
  }

  async getCheckpoint(agent: string): Promise<Checkpoint | null> {
    return (await this.read("getCheckpoint", { agent: name("agent", agent) })) as Checkpoint | null;
  }

  async createTask(id: string, payload: Value = null): Promise<Task> {
    return (await this.write("createTask", { id: name("id", id), payload: val("payload", payload) })) as Task;
  }

  async getTask(id: string): Promise<Task | null> {
    return (await this.read("getTask", { id: name("id", id) })) as Task | null;
  }

  /** Take a task's lease for `ttlMs`. The returned `fencingToken` must be given to `finishTask`. */
  async leaseTask(id: string, worker: string, options: { ttlMs: Uint; nowMs?: Uint; intent?: Value }): Promise<Task> {
    const o = obj("options", options, ["ttlMs", "nowMs", "intent"]);
    return (await this.write("leaseTask", {
      id: name("id", id),
      worker: name("worker", worker),
      ttlMs: uint("ttlMs", o.ttlMs),
      nowMs: optUint("nowMs", o.nowMs),
      intent: o.intent as Value | undefined,
    })) as Task;
  }

  /** Finish a leased task. Fails with ConflictError when the token is stale (someone else took the lease). */
  async finishTask(id: string, fencingToken: Uint, status: TaskStatus, outcome: Value = null): Promise<Task> {
    return (await this.write("finishTask", {
      id: name("id", id),
      fencingToken: uint("fencingToken", fencingToken),
      status: name("status", status),
      outcome: val("outcome", outcome),
    })) as Task;
  }

  /** Settle a task whose outcome was `uncertain`. */
  async reconcileTask(id: string, status: TaskStatus, outcome: Value = null): Promise<Task> {
    return (await this.write("reconcileTask", { id: name("id", id), status: name("status", status), outcome: val("outcome", outcome) })) as Task;
  }
}

function queryArgs(text: string, options: QueryOptions): { [key: string]: unknown } {
  const o = obj("options", options, ["params", "maxScanRows", "timeoutMs", "allowedCollections"]);
  const params = o.params === undefined ? undefined : obj("params", o.params);
  let allowed: string[] | undefined;
  if (o.allowedCollections !== undefined) {
    if (!Array.isArray(o.allowedCollections)) throw new InvalidInputError("allowedCollections must be an array of strings");
    allowed = o.allowedCollections.map((c: unknown) => name("allowedCollections[]", c));
  }
  return {
    text: name("query", text),
    params,
    maxScanRows: optUint("maxScanRows", o.maxScanRows),
    timeoutMs: optUint("timeoutMs", o.timeoutMs),
    allowedCollections: allowed,
  };
}

// --- transaction ------------------------------------------------------------------

const asyncDispose: symbol = (Symbol as { asyncDispose?: symbol }).asyncDispose ?? Symbol.for("Symbol.asyncDispose");

/**
 * A write transaction: every write in it is saved by `commit`, or none is. Reads in
 * it see its own uncommitted writes. Only one transaction (or direct write) runs at
 * a time on a database; others wait. Prefer `db.transaction(async tx => ...)`, which
 * commits or rolls back for you.
 */
export class Transaction extends Operations {
  #native: NativeTxn;
  #finished = false;

  /** @internal */
  constructor(native: NativeTxn) {
    super();
    this.#native = native;
  }

  /** Whether `commit` or `abort` was called. */
  get finished(): boolean {
    return this.#finished;
  }

  protected async run(op: string, args: { [key: string]: unknown }): Promise<unknown> {
    return unwrap(await this.#native.call(op, encode(args, op)));
  }

  protected override async write(op: string, args: { [key: string]: unknown }): Promise<unknown> {
    return this.run(op, args);
  }

  /** Save every write of the transaction. */
  async commit(): Promise<void> {
    this.#finished = true;
    unwrap(await this.#native.commit());
  }

  /** Discard every write of the transaction. */
  async abort(): Promise<void> {
    this.#finished = true;
    unwrap(await this.#native.abort());
  }

  /** `await using tx = await db.begin()`: rolls back unless committed. */
  async [asyncDispose](): Promise<void> {
    if (!this.#finished) await this.abort();
  }
}

// --- database ---------------------------------------------------------------------

export class Database extends Operations {
  #native: NativeDb;
  /** The path the database was opened with. */
  readonly path: string;

  /** @internal Use `open()`. */
  constructor(native: NativeDb, path: string) {
    super();
    this.#native = native;
    this.path = path;
  }

  /** Whether `close` was called. */
  get closed(): boolean {
    return this.#native.closed;
  }

  protected async run(op: string, args: { [key: string]: unknown }): Promise<unknown> {
    return unwrap(await this.#native.call(op, encode(args, op)));
  }

  /** Start a write transaction. Waits while another writer holds the database. You must commit or abort it. */
  async begin(options: TransactionOptions = {}): Promise<Transaction> {
    const ms = optUint("idleTimeoutMs", obj("options", options, ["idleTimeoutMs"]).idleTimeoutMs);
    if (ms !== undefined && (Number(ms) < 1 || Number(ms) > 2 ** 32 - 1)) {
      throw new InvalidInputError("idleTimeoutMs must be between 1 and 4294967295");
    }
    return new Transaction(created(await this.#native.begin(ms === undefined ? 0 : Number(ms))));
  }

  /**
   * Run `fn` in a write transaction: commit when it returns, roll back when it
   * throws (the error is rethrown). Returns what `fn` returned.
   */
  async transaction<T>(fn: (tx: Transaction) => Promise<T> | T, options: TransactionOptions = {}): Promise<T> {
    if (typeof fn !== "function") throw new InvalidInputError("transaction() needs a function");
    const tx = await this.begin(options);
    let result: T;
    try {
      result = await inTransaction.run(this, () => fn(tx));
    } catch (e) {
      if (!tx.finished) await tx.abort().catch(() => undefined);
      throw e;
    }
    if (!tx.finished) await tx.commit();
    return result;
  }

  /** Size, engine, collections and streams. */
  async info(): Promise<Info> {
    return unwrap(await this.#native.info()) as unknown as Info;
  }

  /**
   * Write a consistent copy of the database to `dest` (which must not exist).
   * The copy is protected like the source unless `key`, `passphrase` or `plaintext`
   * says otherwise. Returns the number of entries copied.
   */
  async backup(dest: string, options: BackupOptions = {}): Promise<number> {
    const o = obj("options", options, ["key", "passphrase", "plaintext"]);
    const [kind, key] = keyArgs("backup", o.key, o.passphrase);
    if (o.plaintext !== undefined && typeof o.plaintext !== "boolean") throw new InvalidInputError("plaintext must be true or false");
    if (o.plaintext && kind !== 0) throw new InvalidInputError("backup: plaintext cannot be combined with a key or passphrase");
    const mode = o.plaintext ? 1 : kind === 0 ? 0 : kind + 1;
    return unwrap(await this.#native.backup(name("dest", dest), mode, key)) as number;
  }

  /**
   * Close the database once the calls already made have finished. Fails with
   * ConflictError while a transaction is open. Calls made afterwards fail with
   * InvalidInputError.
   */
  async close(): Promise<void> {
    unwrap(await this.#native.close());
  }

  /** `await using db = await open(...)`: closes the database (if still open). */
  async [asyncDispose](): Promise<void> {
    if (!this.closed) await this.close();
  }

  /**
   * Open a search index that follows this database's change feed (turning the
   * feed on). Give `collections` for search documents or `memory` for embedded
   * memories. Call `sync()` to bring it up to date before searching.
   */
  async openSearch(options: SearchIndexOptions): Promise<SearchIndex> {
    const o = obj("options", options, [
      "collections", "keyword", "vector", "memory", "name", "dir", "feedConsumer", "enableChangeFeed", "batchSize",
    ]);
    return new SearchIndex(created(await this.#native.openSearch(encode(o, "search config"))));
  }
}

/**
 * A search index (keyword, vector or both). Every hit is checked against the
 * database before it is returned: deleted, changed or forbidden documents are
 * dropped. Its calls read committed data.
 */
export class SearchIndex {
  #native: NativeSearch;

  /** @internal Use `db.openSearch()`. */
  constructor(native: NativeSearch) {
    this.#native = native;
  }

  /** Whether `close` was called. */
  get closed(): boolean {
    return this.#native.closed;
  }

  async #call(op: string, args: { [key: string]: unknown }): Promise<unknown> {
    return unwrap(await this.#native.call(op, encode(args, op)));
  }

  /** Apply the changes committed since the last sync (refilling parts that need it). */
  async sync(): Promise<SyncReport> {
    return (await this.#call("sync", {})) as SyncReport;
  }

  /** Throw the index data away and refill it from the database. */
  async rebuild(): Promise<SyncReport> {
    return (await this.#call("rebuild", {})) as SyncReport;
  }

  /**
   * Save the index to its `dir` now (a sync saves only every so many changes or
   * seconds) and tell the change feed how far it got.
   */
  async flush(): Promise<void> {
    await this.#call("flush", {});
  }

  async status(): Promise<SearchStatus> {
    return (await this.#call("status", {})) as SearchStatus;
  }

  /** Search by words, by an embedding, or both (fused). */
  async search(request: SearchRequest): Promise<SearchResult> {
    const o = obj("request", request, ["text", "vector", "limit", "collections", "strict", "oversample", "access"]);
    return (await this.#call("search", { ...o, vector: optVec("vector", o.vector) })) as SearchResult;
  }

  /** Recall memories by words, meaning (`vector`) and recency, fused. Needs a memory index. */
  async recall(query: string, vector: number[] | Float32Array, options: RecallOptions): Promise<Recall> {
    return (await this.#call("recall", recallArgs(query, options, vec("vector", vector)))) as Recall;
  }

  /** Like `Database.context`, with memories found by meaning too. */
  async context(query: string, vector: number[] | Float32Array, options: ContextOptions): Promise<Context> {
    return (await this.#call("context", contextArgs(query, options, vec("vector", vector)))) as Context;
  }

  /** Stop using the index; nothing is saved (see `flush`). Its feed registration stays (ADR 0008). */
  close(): void {
    this.#native.close();
  }
}

/** Open (or create) a database file. */
export async function open(path: string, options: OpenOptions = {}): Promise<Database> {
  const { key, passphrase, ...rest } = obj("options", options);
  const [keyKind, keyBytes] = keyArgs("open", key, passphrase);
  const native = binding().open(name("path", path), encode(rest, "options"), keyKind, keyBytes);
  return new Database(created(await native), path);
}

/** Version of the DriplyDB engine inside the addon. */
export function engineVersion(): string {
  return binding().version();
}
