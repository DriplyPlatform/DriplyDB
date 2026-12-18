/*
 * driply.h - the C ABI of DriplyDB, version 1 (minor version: DRIPLY_ABI_MINOR).
 *
 * GENERATED from crates/driply-ffi/src by cbindgen. Do not edit by hand; see
 * crates/driply-ffi/cbindgen.toml. The design is in docs/adr/0007-c-abi.md.
 *
 * Rules that hold for every function:
 *
 * - Return value: DRIPLY_OK (0) or an error code. After an error, the message is
 *   available from driply_last_error_message() on the same thread. Output
 *   arguments are set to 0 / empty before work starts, so they are defined even
 *   after an error.
 * - Handles (driply_handle) are numbers, not pointers. A closed, unknown or
 *   wrong-kind handle returns DRIPLY_INVALID_INPUT; it does not crash.
 * - Input (driply_str): you own it; it must stay readable until the call returns.
 *   The library copies what it needs. No terminating zero is needed. Text must be
 *   UTF-8. At most DRIPLY_MAX_INPUT_LEN bytes each.
 * - Output (driply_buf): the library allocates it, you own it afterwards and must
 *   release it with driply_buf_free(), exactly once and unchanged. Never free it
 *   with free(). It holds UTF-8 JSON followed by a zero byte.
 * - Strings returned as `const char *` belong to the library. Never free them.
 * - Values are JSON. Bytes are written {"$bytes": "<hex>"}; the floats JSON cannot
 *   write are {"$float": "nan" | "inf" | "-inf"}.
 * - Threads: any function may be called from any thread. A database handle may be
 *   used by many threads at once. A transaction handle may be used from any
 *   thread, one call at a time (calls made at the same time take turns).
 * - No function lets a Rust panic escape: it is caught and returned as
 *   DRIPLY_INTERNAL. (This needs a library built with panic=unwind, which is what
 *   `cargo build --profile ffi` produces. With panic=abort the process stops
 *   instead.)
 */


#ifndef DRIPLY_H
#define DRIPLY_H

#include <stddef.h>
#include <stdint.h>

// Longest single input (a path, name, JSON text or key), in bytes. Longer inputs
// are refused with `DRIPLY_INVALID_INPUT` before anything is read.
#define DRIPLY_MAX_INPUT_LEN ((64 * 1024) * 1024)

// `key_kind`: no encryption key.
#define DRIPLY_KEY_NONE 0

// `key_kind`: a raw 256-bit key, exactly 32 bytes.
#define DRIPLY_KEY_RAW 1

// `key_kind`: a UTF-8 passphrase, stretched with Argon2id.
#define DRIPLY_KEY_PASSPHRASE 2

// Version of this C ABI (the major number). It changes only when an existing
// function, structure or documented JSON shape changes incompatibly.
#define DRIPLY_ABI_VERSION 1

// Minor version: grows by one each time functions are added, so a caller can tell
// whether a library has the functions it needs. 0: the first release. 1: secondary
// indexes (`driply_index_*`), `driply_explain`, `driply_import` and
// `driply_import_dry_run`. 2: search indexes (`driply_search_*`, `driply_search`),
// search documents (`driply_document_*`), `driply_memory_put_embedded`,
// `driply_memory_recall_with` and `driply_memory_context`. Back to 0 if
// `DRIPLY_ABI_VERSION` ever changes.
#define DRIPLY_ABI_MINOR 2

// Success.
#define DRIPLY_OK 0

// A version check failed: compare-and-set mismatch, stale fencing token, lease held.
#define DRIPLY_CONFLICT 1

// A bad argument: null pointer, closed or wrong-kind handle, invalid UTF-8 or JSON,
// malformed query or identifier, input over `DRIPLY_MAX_INPUT_LEN`.
#define DRIPLY_INVALID_INPUT 2

// Not permitted: wrong workspace, wrong or missing encryption key, collection not allowed.
#define DRIPLY_UNAUTHORIZED 3

// A bound was hit: storage quota, scan limit, writer queue.
#define DRIPLY_QUOTA_EXHAUSTED 4

// Stored bytes could not be decoded: the file is damaged or is not a database.
#define DRIPLY_CORRUPTION 5

// The operating system or the storage engine failed.
#define DRIPLY_IO 6

// A deadline passed: query timeout, or a transaction left idle too long.
#define DRIPLY_CANCELLED 7

// A bug inside DriplyDB was caught at the boundary (a Rust panic). Not one of the
// engine's seven codes. The call did not complete; please report it.
#define DRIPLY_INTERNAL 99

// Bytes the library hands to the caller: `len` bytes of UTF-8 JSON at `ptr`,
// followed by one zero byte that `len` does not count. The caller owns it and
// must give it back with `driply_buf_free`, exactly once, unchanged. `{NULL, 0}`
// means "nothing" and needs no free.
typedef struct driply_buf {
    uint8_t *ptr;
    size_t len;
} driply_buf;

// Text or bytes the caller lends for the length of one call: `len` bytes at `ptr`,
// UTF-8 unless stated otherwise, no terminating zero needed. The library copies
// what it needs and never keeps the pointer. Where an argument is optional,
// `{NULL, 0}` means "not given".
typedef struct driply_str {
    const uint8_t *ptr;
    size_t len;
} driply_str;

// A database or transaction handle. 0 is never a valid handle.
typedef uint64_t driply_handle;

// Called by `driply_import` after every committed batch, on the thread that
// called `driply_import`. `progress_json` is `len` bytes of UTF-8 JSON
// `{"rows_read", "inserted", "overwritten", "skipped", "rejected", "batches"}`
// followed by a zero byte; it is valid only during the call, so copy what you
// need. `user_data` is the pointer given to `driply_import`, passed through
// untouched. The callback must return normally (no exception, longjmp or unwind
// across it) and must not close the database being imported into. It cannot stop
// the import.
typedef void (*driply_progress_fn)(void *user_data, const uint8_t *progress_json, size_t len);

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

// The ABI version this library implements (`DRIPLY_ABI_VERSION` at build time).
// Check it once after loading: a different number means this header does not
// describe the library.
uint32_t driply_abi_version(void);

// The minor ABI version this library implements (`DRIPLY_ABI_MINOR` at build
// time). It grows when functions are added; a caller that needs a function from
// minor version N checks that this is at least N. Added in minor version 1: a
// library without this function is minor version 0.
uint32_t driply_abi_minor(void);

// The DriplyDB version, for example "0.2.0-alpha". A static zero-terminated
// string; do not free it.
const char *driply_version(void);

// Status of the most recent call made on this thread (0 after a success).
int32_t driply_last_error_code(void);

// Message of the most recent failed call made on this thread; empty after a
// success. Zero-terminated UTF-8 owned by the library: do not free it, and copy
// it before the next call into the library on this thread, which replaces it.
const char *driply_last_error_message(void);

// The stable name of a status code ("conflict", "invalid_input", ...; "unknown"
// for a number that is not a status code). A static zero-terminated string.
const char *driply_error_name(int32_t code);

// Give back a buffer the library filled and reset it to `{NULL, 0}`. A null
// `buf` or an empty buffer is ignored, so freeing the same `driply_buf` variable
// twice is harmless. Changing `ptr` or `len` first, or freeing a copy of the
// structure after the original, is not.
void driply_buf_free(struct driply_buf *buf);

// Open or create a database file and write its handle to `out_db`.
//
// `options_json` is optional: a JSON object with any of `create` (bool, default
// true), `backend` ("redb", or "sqlite"/"lmdb" when compiled in; used for a new
// file only), `durability` ("durable" or "nosync"), `owner_only` (bool, default
// true), `workspace`, `quota_bytes`, `cache_bytes`, `max_pending_writers`,
// `max_size_bytes`, `verify_on_open`, and `kdf` (`memory_kib`, `iterations`,
// `parallelism`; passphrase cost for a new file). An unknown key is an error.
//
// `key_kind` and `key` ask for encryption at rest: `DRIPLY_KEY_NONE` with an
// absent key, `DRIPLY_KEY_RAW` with 32 bytes, or `DRIPLY_KEY_PASSPHRASE` with
// UTF-8 text. The key is copied into memory that is wiped when the database is
// closed; wiping the caller's own copy is the caller's job.
int32_t driply_open(struct driply_str path,
                    struct driply_str options_json,
                    int32_t key_kind,
                    struct driply_str key,
                    driply_handle *out_db);

// Close a database. The file is closed when this returns. Fails with
// `DRIPLY_CONFLICT` while a transaction on it is still open. After a successful
// close the handle is invalid and using it returns `DRIPLY_INVALID_INPUT`.
int32_t driply_close(driply_handle db);

// Describe the database as JSON: `format_version`, `backend`, `workspace`,
// `catalog_version`, `logical_bytes`, `disk_bytes`, `encrypted`, `collections`,
// `streams`.
int32_t driply_info(driply_handle db, struct driply_buf *out_json);

// Copy one consistent snapshot into a new database file at `dest_path`, protected
// the same way as this database. The target must not exist. Writes the number of
// key-value pairs copied to `out_pairs` (which may be null).
int32_t driply_backup(driply_handle db, struct driply_str dest_path, uint64_t *out_pairs);

// Like `driply_backup`, but the copy is protected by the given key whatever this
// database uses. `DRIPLY_KEY_NONE` writes a PLAINTEXT copy, even of an encrypted
// database: only do that on purpose.
int32_t driply_backup_with_key(driply_handle db,
                               struct driply_str dest_path,
                               int32_t key_kind,
                               struct driply_str key,
                               uint64_t *out_pairs);

// Start a write transaction and write its handle to `out_txn`. Pass that handle
// as the `target` of the data functions below; everything done through it is
// applied together by `driply_txn_commit`, or not at all.
//
// A database has one writer at a time: this call waits while another transaction
// or write is in progress, and other writers wait until this one ends. If no call
// uses the transaction for `idle_timeout_ms` (0 means 60 000) it is rolled back
// and its later calls return `DRIPLY_CANCELLED`. The handle may be used from any
// thread, one call at a time.
int32_t driply_txn_begin(driply_handle db, uint64_t idle_timeout_ms, driply_handle *out_txn);

// Apply everything done in the transaction, atomically and (by default) durably.
// The handle is invalid afterwards, whether the commit succeeded or not.
int32_t driply_txn_commit(driply_handle txn);

// Discard everything done in the transaction. The handle is invalid afterwards.
int32_t driply_txn_abort(driply_handle txn);

// Insert or replace a record. `value_json` is the record's value as JSON. Writes
// the record's new version (1 for a new record) to `out_version`, which may be null.
int32_t driply_put(driply_handle target,
                   struct driply_str collection,
                   struct driply_str id,
                   struct driply_str value_json,
                   uint64_t *out_version);

// Compare-and-set: like `driply_put`, but only if the record is at
// `expected_version` (0 means "must not exist yet"). Otherwise `DRIPLY_CONFLICT`
// and nothing changes.
int32_t driply_put_if(driply_handle target,
                      struct driply_str collection,
                      struct driply_str id,
                      uint64_t expected_version,
                      struct driply_str value_json,
                      uint64_t *out_version);

// Read a record. When it exists, `out_found` is 1 and `out_json` holds
// `{"id", "version", "value"}`; when it does not, `out_found` is 0, `out_json` is
// empty and the call still returns `DRIPLY_OK`.
int32_t driply_get(driply_handle target,
                   struct driply_str collection,
                   struct driply_str id,
                   struct driply_buf *out_json,
                   int32_t *out_found);

// Delete a record. Writes 1 to `out_existed` (which may be null) if it existed.
int32_t driply_delete(driply_handle target,
                      struct driply_str collection,
                      struct driply_str id,
                      int32_t *out_existed);

// List records in ID order: `{"records": [{"id", "version", "value"}, ...]}`, at
// most `limit` of them (and never more than 10 000). `after` is optional: only
// records with an ID greater than it are returned, so pass the last ID of one
// page to get the next.
int32_t driply_scan(driply_handle target,
                    struct driply_str collection,
                    struct driply_str after,
                    uint32_t limit,
                    struct driply_buf *out_json);

// Run a DriplyQL query. `params_json` is optional: a JSON object giving a value
// for each `$name` in the query (user input belongs here, never in the query
// text). `options_json` is optional: `max_scan_rows`, `timeout_ms`,
// `allowed_collections`. The result is
// `{"rows": [{"id", "version", "fields": {...}}], "count": null or a number, "scanned"}`.
int32_t driply_query(driply_handle target,
                     struct driply_str query,
                     struct driply_str params_json,
                     struct driply_str options_json,
                     struct driply_buf *out_json);

// Append an event to a stream. `event_id` makes the append idempotent: appending
// an ID already in the stream changes nothing, sets `out_duplicate` to 1 and
// reports the original sequence number in `out_seq`. Both outputs may be null.
int32_t driply_stream_append(driply_handle target,
                             struct driply_str stream,
                             struct driply_str event_id,
                             struct driply_str payload_json,
                             uint64_t *out_seq,
                             int32_t *out_duplicate);

// Read events with a sequence number greater than `after`, oldest first, at most
// `limit`: `{"events": [{"seq", "event_id", "payload"}, ...], "head": newest seq}`.
// `consumer` is optional: when given, `after` is ignored and the events that
// consumer has not acknowledged yet are returned.
int32_t driply_stream_read(driply_handle target,
                           struct driply_str stream,
                           struct driply_str consumer,
                           uint64_t after,
                           uint32_t limit,
                           struct driply_buf *out_json);

// Record that `consumer` has processed the stream up to `seq`. The stored offset
// never moves backwards; the offset now stored is written to `out_offset` (which
// may be null).
int32_t driply_stream_ack(driply_handle target,
                          struct driply_str stream,
                          struct driply_str consumer,
                          uint64_t seq,
                          uint64_t *out_offset);

// Store or replace a memory record. `record_json` needs `memory_id`, `owner_id`,
// `scope`, `kind` (working, episodic, semantic, procedural, shared, prospective)
// and `content`; optional: `content_ref`, `created_at`, `observed_at` (both
// default to now), `expires_at`, `source_refs`, `confidence` (0 to 1),
// `verification_status`, `embedding_model_id`. Times are milliseconds since 1970.
// Writes the record's new version to `out_version` (which may be null).
int32_t driply_memory_put(driply_handle target,
                          struct driply_str record_json,
                          uint64_t *out_version);

// Read a memory record by ID, in the shape `driply_memory_put` takes plus
// `version`. `out_found` is 0 and `out_json` empty when there is none.
int32_t driply_memory_get(driply_handle target,
                          struct driply_str memory_id,
                          struct driply_buf *out_json,
                          int32_t *out_found);

// Delete a memory record; it can never be recalled afterwards. Writes 1 to
// `out_existed` (which may be null) if it existed.
int32_t driply_memory_forget(driply_handle target,
                             struct driply_str memory_id,
                             int32_t *out_existed);

// Recall the memories in `scope` that best match the words of `query`, best
// first, at most `limit`:
// `{"hits": [{"score", "record": {...}}], "scanned", "scan_truncated"}`.
// An empty `query` returns the most recent memories. Records whose `expires_at`
// is not after `now_ms` are skipped; pass 0 to use the system clock.
int32_t driply_memory_recall(driply_handle target,
                             struct driply_str query,
                             struct driply_str scope,
                             uint32_t limit,
                             uint64_t now_ms,
                             struct driply_buf *out_json);

// Compare-and-set an agent's checkpoint: succeeds only if the stored checkpoint
// is at `expected_version` (0 for "none yet"), otherwise `DRIPLY_CONFLICT`.
// Writes the new version to `out_version` (which may be null).
int32_t driply_checkpoint_put(driply_handle target,
                              struct driply_str agent,
                              uint64_t expected_version,
                              struct driply_str payload_json,
                              uint64_t *out_version);

// Read an agent's checkpoint: `{"agent", "version", "payload"}`. `out_found` is 0
// and `out_json` empty when there is none.
int32_t driply_checkpoint_get(driply_handle target,
                              struct driply_str agent,
                              struct driply_buf *out_json,
                              int32_t *out_found);

// Create a pending task (`DRIPLY_CONFLICT` if the ID is taken). `out_json`
// receives the task: `{"id", "version", "status", "fencing_token", "owner",
// "lease_expires_ms", "payload", "intent", "outcome"}`.
int32_t driply_task_create(driply_handle target,
                           struct driply_str id,
                           struct driply_str payload_json,
                           struct driply_buf *out_json);

// Read a task. `out_found` is 0 and `out_json` empty when there is none.
int32_t driply_task_get(driply_handle target,
                        struct driply_str id,
                        struct driply_buf *out_json,
                        int32_t *out_found);

// Lease a task to `worker` for `ttl_ms` milliseconds, recording what the worker
// is about to do (`intent_json`). Allowed when the task is pending or its lease
// has expired; otherwise `DRIPLY_CONFLICT`. The returned task carries a fresh
// `fencing_token`, larger than every earlier one. `now_ms` is the current time;
// pass 0 to use the system clock.
int32_t driply_task_lease(driply_handle target,
                          struct driply_str id,
                          struct driply_str worker,
                          uint64_t ttl_ms,
                          uint64_t now_ms,
                          struct driply_str intent_json,
                          struct driply_buf *out_json);

// Record the result of a leased task. `status` is "completed", "failed" or
// "uncertain". `fencing_token` must be the token of the current lease: a worker
// whose lease was given to someone else gets `DRIPLY_CONFLICT`.
int32_t driply_task_finish(driply_handle target,
                           struct driply_str id,
                           uint64_t fencing_token,
                           struct driply_str status,
                           struct driply_str outcome_json,
                           struct driply_buf *out_json);

// Settle a task whose outcome was "uncertain" once the truth is known: `status`
// is "pending" (the action did not happen; it may be leased again), "completed"
// or "failed".
int32_t driply_task_reconcile(driply_handle target,
                              struct driply_str id,
                              struct driply_str status,
                              struct driply_str outcome_json,
                              struct driply_buf *out_json);

// Declare an index called `name` on `field` of `collection` and build it over the
// records already there; returns when queries can use it. `DRIPLY_CONFLICT` if the
// name is taken or the field already has an index.
//
// `options_json` is optional: `build` (bool, default true; false only declares the
// index, which writes then maintain but queries do not use until
// `driply_index_build` finishes it) and `reveal_values_in_encrypted_file`.
//
// On an ENCRYPTED database the call is refused unless `options_json` holds
// `"reveal_values_in_encrypted_file": true`. An index stores the indexed values (the
// first 64 bytes of long strings) in storage keys, which encryption does not cover:
// anyone who can read the file can read them. Set it only for fields where that is
// acceptable.
int32_t driply_index_create(driply_handle db,
                            struct driply_str collection,
                            struct driply_str name,
                            struct driply_str field,
                            struct driply_str options_json);

// Finish building an index, from wherever an earlier build stopped (a crash, or
// `"build": false`). Does nothing for an index that is already ready.
int32_t driply_index_build(driply_handle db, struct driply_str collection, struct driply_str name);

// Remove an index and all its entries. Writes 1 to `out_existed` (which may be
// null) if it existed. If interrupted, the index stays in the "dropping" state,
// unused, and calling this again finishes the job.
int32_t driply_index_drop(driply_handle db,
                          struct driply_str collection,
                          struct driply_str name,
                          int32_t *out_existed);

// List indexes: `{"indexes": [{"collection", "name", "field", "state"}, ...]}`,
// where `state` is "building", "ready" or "dropping". `collection` is optional:
// without it, the indexes of every collection.
int32_t driply_index_list(driply_handle target,
                          struct driply_str collection,
                          struct driply_buf *out_json);

// Check indexes against their records, in one snapshot: `{"ok": true when every
// index is consistent, "indexes": [{"collection", "name", "state", "consistent",
// "records", "entries", "missing", "stale", "examples"}, ...]}`. An inconsistent
// index is reported, not an error. `collection` is optional: without it, every
// collection. Reads every record of the collections checked.
int32_t driply_index_verify(driply_handle target,
                            struct driply_str collection,
                            struct driply_buf *out_json);

// Describe how a DriplyQL query would run, without running it: `{"plan": "<text>"}`.
// The text names the access path (point lookup, ordered scan or an index) and a
// worst-case read bound; it is meant for people and its wording may change.
// Arguments as for `driply_query`.
int32_t driply_explain(driply_handle target,
                       struct driply_str query,
                       struct driply_str params_json,
                       struct driply_str options_json,
                       struct driply_buf *out_json);

// Import a file into a collection (JSON Lines, a JSON array, CSV, or a SQLite
// table when the library was built with the `sqlite` feature).
//
// `options_json` is required: `source` (file path) and `collection`; optional:
// `format` ("auto" (default), "jsonl", "json", "csv", "sqlite"), `id` ("field:NAME",
// "row", "pk", "rowid"; default: the field `id`, or a SQLite primary key),
// `conflict` ("fail" (default), "skip", "overwrite"), `job` (name of the import's
// checkpoint; default the collection), `max_errors` (rejected rows tolerated,
// default 0), `batch_rows`, `batch_bytes`, `max_record_bytes`, `verify` (default
// true), `restart`, `rejects_file`, `table` (SQLite), `csv` (`delimiter`,
// `header`, `infer_rows`, `null_token`) and `types` (column name to "string",
// "int", "float", "bool" or "json").
//
// Rows are written in batches; each batch and the job's checkpoint are committed
// together. If the import stops (error, crash, kill), calling it again with the
// same options continues after the last committed batch, with no duplicates;
// `"restart": true` starts over instead. After the last batch the source and the
// collection are read again and compared (`verify`).
//
// `progress` may be null. `out_json` receives the report (`status`, `rows_read`,
// `inserted`, `skipped`, `rejected`, `rejects`, `verification`, ...). Unlike other
// functions, `out_json` may hold a report ALSO when an error is returned (what was
// committed before the import stopped), so free it either way.
int32_t driply_import(driply_handle db,
                      struct driply_str options_json,
                      driply_progress_fn progress,
                      void *user_data,
                      struct driply_buf *out_json);

// Read the whole source and report what `driply_import` would do with the same
// options, writing nothing: rows that would be rejected, IDs already taken, the
// estimated size against the quota the database was opened with. The report's
// `would_fail` lists the reasons the real import would stop (empty: it would not).
// As with `driply_import`, `out_json` may hold a report also when an error is returned.
int32_t driply_import_dry_run(driply_handle db,
                              struct driply_str options_json,
                              struct driply_buf *out_json);

// Open a search index over the database `db` and write its handle to `out_index`.
// `config_json` is either, for documents, `{"collections": [...], "keyword":
// "basic" | "none", "vector": {"model", "dimensions"}}` (keyword defaults to
// "basic"; vector is optional) or, for memories, `{"memory": {"model",
// "dimensions"}}`. Both take `name` (default "default", or "memory"), `dir` (keep
// the index there; without it the index lives in memory and is refilled at every
// open; on an encrypted database only sealed snapshots are written),
// `feed_consumer` (default true), `enable_change_feed` (default true) and
// `batch_size`.
//
// The index follows the database's change feed. If the feed is off it is turned
// on, which marks the file so that builds without the change feed refuse it; with
// `"enable_change_feed": false` the call fails instead. Opening does not fill the
// index: call `driply_search_sync`. Close the handle with `driply_search_close`.
// The caller supplies every embedding; Driply runs no model.
int32_t driply_search_open(driply_handle db,
                           struct driply_str config_json,
                           driply_handle *out_index);

// Close a search index handle. Nothing is saved: call `driply_search_flush` first
// if the index (opened with a `dir`) should not replay changes at the next open.
// Calls already running with the handle finish first.
int32_t driply_search_close(driply_handle index);

// Save the index to its folder now (a sync saves only every so many changes or
// seconds) and tell the change feed how far it got, so the feed may drop older
// commits. An index without a `dir` keeps nothing on disk; this then only
// acknowledges.
int32_t driply_search_flush(driply_handle index);

// Apply every committed change the index has not seen yet (refilling it from the
// records when it cannot continue: new, damaged, behind a trimmed feed, or ahead of
// a restored database). `out_json` (may be null) receives `{"events", "upserts",
// "deletes", "skipped", "rebuilt_parts", "lag": {"events_behind", "rebuilding",
// "caught_up"}}`.
int32_t driply_search_sync(driply_handle index, struct driply_buf *out_json);

// Throw the index contents away and refill them from the records, then sync.
// `out_json` (may be null) as for `driply_search_sync`.
int32_t driply_search_rebuild(driply_handle index, struct driply_buf *out_json);

// Where the index stands: `{"name", "head", "storage": "memory" | "plain" |
// "sealed", "lag", "keyword": {"engine", "searchable", "durable", "docs",
// "entries", "disk_bytes"} | null, "vector": ... | null}`. `searchable` and
// `durable` are change feed commit numbers, or "rebuilding".
int32_t driply_search_status(driply_handle index, struct driply_buf *out_json);

// Search. `request_json`: `{"text", "vector": [numbers], "limit" (default 10),
// "collections", "strict", "oversample", "access": {"principals": [...],
// "collections": [...]}}`; `text`, `vector` or both (fused by rank). Without
// `access` the caller may read everything. `target` is 0 (search the index's
// database as it is now; `strict` catches the index up first) or a database or
// transaction handle of the same database (every hit is then re-checked inside
// that transaction; `strict` is refused there).
//
// `out_json`: `{"hits": [{"collection", "id", "score", "keyword_rank",
// "vector_rank", "chunk", "document"}], "lag", "diagnostics"}`. Every hit was read
// back from the database and permitted by `access`; `document` is as stored now,
// without chunk vectors. `diagnostics` counts candidates the caller was NOT given;
// do not pass it on to an end user.
int32_t driply_search(driply_handle index,
                      driply_handle target,
                      struct driply_str request_json,
                      struct driply_buf *out_json);

// Store or replace a search document in `collection` (any name not starting with
// `_search`). `document_json`: `{"id", "text", "acl": [principals; "*" for anyone
// who may read the collection], "uri", "hash", "lang", "text_ref", "fetched_at",
// "model", "chunks": [{"start", "end", "vector": [numbers]}], "meta"}`; chunk
// offsets are bytes of `text`; `model` is required with chunks. Writes the
// document's revision (a fingerprint of its indexed content) to `out_revision`
// (which may be null). Search indexes pick the write up from the change feed.
int32_t driply_document_put(driply_handle target,
                            struct driply_str collection,
                            struct driply_str document_json,
                            uint64_t *out_revision);

// Read a search document, in the shape `driply_document_put` takes plus
// `revision`, chunk vectors included. `out_found` is 0 and `out_json` empty when
// there is none; a record that is not a document is `DRIPLY_CORRUPTION`.
int32_t driply_document_get(driply_handle target,
                            struct driply_str collection,
                            struct driply_str id,
                            struct driply_buf *out_json,
                            int32_t *out_found);

// Delete a search document. Writes 1 to `out_existed` (which may be null) if it
// existed. No search returns it after the delete commits, whether or not an index
// has caught up.
int32_t driply_document_delete(driply_handle target,
                               struct driply_str collection,
                               struct driply_str id,
                               int32_t *out_existed);

// Store or replace a memory together with its embedding (`embedding_json`: a list
// of finite numbers made by the model named in the record's `embedding_model_id`,
// which is required). `record_json` as for `driply_memory_put`. A memory search
// index (`{"memory": ...}` in `driply_search_open`) of that model picks it up.
// Writes the new version to `out_version` (which may be null).
int32_t driply_memory_put_embedded(driply_handle target,
                                   struct driply_str record_json,
                                   struct driply_str embedding_json,
                                   uint64_t *out_version);

// Recall memories from several candidate sources, fused by rank:
// `request_json` = `{"query", "scope", "limit" (default 10), "now_ms" (0 or absent:
// the system clock), "vector": [numbers], "recent": n}`. `query` matches words;
// `vector` (with `index`, a memory search index of the same database) finds
// memories by meaning; `recent` adds the n most recently observed memories of the
// scope. `index` is 0 when no vector is given. With neither `vector` nor `recent`
// this is `driply_memory_recall`.
//
// `out_json`: as for `driply_memory_recall`, plus `"ranks": [{"keyword",
// "vector", "recent"}]` (one per hit) and `"index_lag"`. Only live memories of
// `scope` are returned, each read in `target`.
int32_t driply_memory_recall_with(driply_handle target,
                                  driply_handle index,
                                  struct driply_str request_json,
                                  struct driply_buf *out_json);

// Build a context block for a prompt (DRIP-005): recall as
// `driply_memory_recall_with` does, drop duplicate content, fill `budget_tokens`
// in rank order. `request_json` = `{"query", "scope", "budget_tokens",
// "max_items" (default 50), "now_ms", "vector", "recent"}`; `index` as for
// `driply_memory_recall_with`.
//
// `out_json`: `{"items": [{"memory_id", "content", "truncated",
// "estimated_tokens", "score", "kind", "source_refs", "confidence",
// "verification_status", "observed_at"}], "budget_tokens",
// "estimated_tokens_used", "tokens_are_estimates", "omitted_for_budget",
// "duplicates_removed", "scan_truncated", "index_lag"}`. Token counts are
// estimates (four characters per token), not a model's tokenizer. Content is
// returned as stored data; nothing in it is interpreted.
int32_t driply_memory_context(driply_handle target,
                              driply_handle index,
                              struct driply_str request_json,
                              struct driply_buf *out_json);

#ifdef __cplusplus
}  // extern "C"
#endif  // __cplusplus

#endif  /* DRIPLY_H */
