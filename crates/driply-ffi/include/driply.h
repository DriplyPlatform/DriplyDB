/*
 * driply.h - the C ABI of DriplyDB, version 1.
 *
 * GENERATED from crates/driply-ffi/src by cbindgen. Do not edit by hand; see
 * crates/driply-ffi/cbindgen.toml. The design is in docs/adr/0006-c-abi.md.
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

// Version of this C ABI. It changes only when an existing function or structure
// changes incompatibly; adding functions does not change it.
#define DRIPLY_ABI_VERSION 1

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

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

// The ABI version this library implements (`DRIPLY_ABI_VERSION` at build time).
// Check it once after loading: a different number means this header does not
// describe the library.
uint32_t driply_abi_version(void);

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

#ifdef __cplusplus
}  // extern "C"
#endif  // __cplusplus

#endif  /* DRIPLY_H */
