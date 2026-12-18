//! The exported C functions. This is the only module of the crate allowed to use
//! `unsafe`: it reads the caller's pointers, copies what they point at into owned
//! Rust values, calls `ops`, and writes results back.
//!
//! The safety contract is the same for every function and is stated once, in the
//! header's opening comment (`cbindgen.toml`) and in docs/adr/0007-c-abi.md:
//! every `driply_str` must point at `len` readable bytes (or be absent where the
//! function allows it), every `out_` pointer must be null or point at writable
//! memory of its type, and a `driply_buf` passed to `driply_buf_free` must be one
//! this library filled, unchanged.

#![allow(unsafe_code)]
#![allow(clippy::missing_safety_doc)]

pub use crate::error::{
    DRIPLY_ABI_MINOR, DRIPLY_ABI_VERSION, DRIPLY_CANCELLED, DRIPLY_CONFLICT, DRIPLY_CORRUPTION, DRIPLY_INTERNAL,
    DRIPLY_INVALID_INPUT, DRIPLY_IO, DRIPLY_OK, DRIPLY_QUOTA_EXHAUSTED, DRIPLY_UNAUTHORIZED,
};

use crate::admin;
use crate::error::{code_name, Fail};
use crate::json::parse_value;
use crate::ops::{self, BackupKey, Target};
use crate::search;
use crate::txn::Out;
use driply_core::{KeySource, Secret};
use driply_types::Value;
use std::cell::RefCell;
use std::ffi::{c_char, c_void, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Longest single input (a path, name, JSON text or key), in bytes. Longer inputs
/// are refused with `DRIPLY_INVALID_INPUT` before anything is read.
pub const DRIPLY_MAX_INPUT_LEN: usize = 64 * 1024 * 1024;

/// `key_kind`: no encryption key.
pub const DRIPLY_KEY_NONE: i32 = 0;
/// `key_kind`: a raw 256-bit key, exactly 32 bytes.
pub const DRIPLY_KEY_RAW: i32 = 1;
/// `key_kind`: a UTF-8 passphrase, stretched with Argon2id.
pub const DRIPLY_KEY_PASSPHRASE: i32 = 2;

/// A database or transaction handle. 0 is never a valid handle.
pub type DriplyHandle = u64;

/// Text or bytes the caller lends for the length of one call: `len` bytes at `ptr`,
/// UTF-8 unless stated otherwise, no terminating zero needed. The library copies
/// what it needs and never keeps the pointer. Where an argument is optional,
/// `{NULL, 0}` means "not given".
#[repr(C)]
#[derive(Clone, Copy)]
pub struct DriplyStr {
    pub ptr: *const u8,
    pub len: usize,
}

/// Bytes the library hands to the caller: `len` bytes of UTF-8 JSON at `ptr`,
/// followed by one zero byte that `len` does not count. The caller owns it and
/// must give it back with `driply_buf_free`, exactly once, unchanged. `{NULL, 0}`
/// means "nothing" and needs no free.
#[repr(C)]
pub struct DriplyBuf {
    pub ptr: *mut u8,
    pub len: usize,
}

// --- plumbing ---------------------------------------------------------------

thread_local! {
    /// Status and message of this thread's most recent call.
    static LAST: RefCell<(i32, CString)> = RefCell::new((DRIPLY_OK, CString::default()));
}

fn remember(code: i32, message: &str) {
    let text = CString::new(message.replace('\0', " ")).unwrap_or_default();
    // `try_with` fails only while the thread is shutting down; then there is nobody to read it.
    let _ = LAST.try_with(|last| *last.borrow_mut() = (code, text));
}

/// Run one exported function's body: record the outcome for this thread, turn an
/// error into its code, and stop a panic from leaving Rust.
fn call(body: impl FnOnce() -> Result<(), Fail>) -> i32 {
    match catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|panic| Err(Fail::from_panic(panic))) {
        Ok(()) => {
            remember(DRIPLY_OK, "");
            DRIPLY_OK
        }
        Err(fail) => {
            remember(fail.code, &fail.message);
            fail.code
        }
    }
}

/// Borrow the caller's bytes, or `None` when the argument was left out.
unsafe fn opt_bytes<'a>(s: DriplyStr, what: &str) -> Result<Option<&'a [u8]>, Fail> {
    if s.ptr.is_null() {
        return if s.len == 0 {
            Ok(None)
        } else {
            Err(Fail::invalid(format!("{what} is a null pointer with length {}", s.len)))
        };
    }
    if s.len > DRIPLY_MAX_INPUT_LEN {
        return Err(Fail::invalid(format!(
            "{what} is {} bytes; the limit is {DRIPLY_MAX_INPUT_LEN} (DRIPLY_MAX_INPUT_LEN)",
            s.len
        )));
    }
    // SAFETY: the caller promises `len` readable bytes at `ptr` for the length of
    // this call (see the module comment); `ptr` is not null and `len` is far below
    // `isize::MAX` because of the limit just checked.
    Ok(Some(unsafe { std::slice::from_raw_parts(s.ptr, s.len) }))
}

unsafe fn bytes<'a>(s: DriplyStr, what: &str) -> Result<&'a [u8], Fail> {
    unsafe { opt_bytes(s, what) }?.ok_or_else(|| Fail::invalid(format!("{what} is a null pointer")))
}

fn utf8<'a>(raw: &'a [u8], what: &str) -> Result<&'a str, Fail> {
    std::str::from_utf8(raw).map_err(|_| Fail::invalid(format!("{what} is not valid UTF-8")))
}

unsafe fn text<'a>(s: DriplyStr, what: &str) -> Result<&'a str, Fail> {
    utf8(unsafe { bytes(s, what) }?, what)
}

unsafe fn opt_text<'a>(s: DriplyStr, what: &str) -> Result<Option<&'a str>, Fail> {
    unsafe { opt_bytes(s, what) }?.map(|raw| utf8(raw, what)).transpose()
}

unsafe fn owned(s: DriplyStr, what: &str) -> Result<String, Fail> {
    Ok(unsafe { text(s, what) }?.to_string())
}

unsafe fn value(s: DriplyStr, what: &str) -> Result<Value, Fail> {
    Ok(parse_value(what, unsafe { text(s, what) }?)?)
}

/// Check an output pointer and give it a defined value before any work is done, so
/// the caller never reads garbage after an error.
unsafe fn init<T>(out: *mut T, zero: T, what: &str) -> Result<(), Fail> {
    if out.is_null() {
        return Err(Fail::invalid(format!("{what} is a null pointer")));
    }
    // SAFETY: not null, and the caller promises it points at writable memory for a `T`.
    unsafe { out.write(zero) };
    Ok(())
}

const EMPTY: DriplyBuf = DriplyBuf { ptr: std::ptr::null_mut(), len: 0 };

/// Hand `data` to the caller, with a zero byte after it.
fn lend(mut data: Vec<u8>) -> DriplyBuf {
    let len = data.len();
    data.push(0);
    let boxed: Box<[u8]> = data.into_boxed_slice();
    DriplyBuf { ptr: Box::into_raw(boxed).cast::<u8>(), len }
}

/// Write an operation's JSON (if any) and whether there was any.
unsafe fn give(out: Out, out_json: *mut DriplyBuf, out_found: *mut i32) {
    // SAFETY: both pointers were checked by `init` before the operation ran;
    // `out_found` may be null for functions that always produce a result.
    unsafe {
        if !out_found.is_null() {
            out_found.write(i32::from(out.data.is_some()));
        }
        if let Some(data) = out.data {
            out_json.write(lend(data));
        }
    }
}

unsafe fn key_source(kind: i32, key: DriplyStr) -> Result<Option<KeySource>, Fail> {
    match kind {
        DRIPLY_KEY_NONE => match unsafe { opt_bytes(key, "key") }? {
            None => Ok(None),
            Some(_) => Err(Fail::invalid("a key was given with key_kind DRIPLY_KEY_NONE")),
        },
        DRIPLY_KEY_RAW => {
            let raw = unsafe { bytes(key, "key") }?;
            if raw.len() != 32 {
                return Err(Fail::invalid(format!("a raw key must be exactly 32 bytes, got {}", raw.len())));
            }
            Ok(Some(KeySource::Raw(Secret::new(raw.to_vec()))))
        }
        DRIPLY_KEY_PASSPHRASE => {
            let raw = unsafe { bytes(key, "passphrase") }?;
            if raw.is_empty() {
                return Err(Fail::invalid("the passphrase is empty"));
            }
            utf8(raw, "passphrase")?;
            Ok(Some(KeySource::Passphrase(Secret::new(raw.to_vec()))))
        }
        other => Err(Fail::invalid(format!("unknown key_kind {other} (0 none, 1 raw key, 2 passphrase)"))),
    }
}

// --- library ----------------------------------------------------------------

/// The ABI version this library implements (`DRIPLY_ABI_VERSION` at build time).
/// Check it once after loading: a different number means this header does not
/// describe the library.
#[no_mangle]
pub extern "C" fn driply_abi_version() -> u32 {
    DRIPLY_ABI_VERSION
}

/// The minor ABI version this library implements (`DRIPLY_ABI_MINOR` at build
/// time). It grows when functions are added; a caller that needs a function from
/// minor version N checks that this is at least N. Added in minor version 1: a
/// library without this function is minor version 0.
#[no_mangle]
pub extern "C" fn driply_abi_minor() -> u32 {
    DRIPLY_ABI_MINOR
}

/// The DriplyDB version, for example "0.2.0-alpha". A static zero-terminated
/// string; do not free it.
#[no_mangle]
pub extern "C" fn driply_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

/// Status of the most recent call made on this thread (0 after a success).
#[no_mangle]
pub extern "C" fn driply_last_error_code() -> i32 {
    LAST.try_with(|last| last.borrow().0).unwrap_or(DRIPLY_OK)
}

/// Message of the most recent failed call made on this thread; empty after a
/// success. Zero-terminated UTF-8 owned by the library: do not free it, and copy
/// it before the next call into the library on this thread, which replaces it.
#[no_mangle]
pub extern "C" fn driply_last_error_message() -> *const c_char {
    LAST.try_with(|last| last.borrow().1.as_ptr()).unwrap_or(c"".as_ptr())
}

/// The stable name of a status code ("conflict", "invalid_input", ...; "unknown"
/// for a number that is not a status code). A static zero-terminated string.
#[no_mangle]
pub extern "C" fn driply_error_name(code: i32) -> *const c_char {
    code_name(code).as_ptr().cast()
}

/// Give back a buffer the library filled and reset it to `{NULL, 0}`. A null
/// `buf` or an empty buffer is ignored, so freeing the same `driply_buf` variable
/// twice is harmless. Changing `ptr` or `len` first, or freeing a copy of the
/// structure after the original, is not.
#[no_mangle]
pub unsafe extern "C" fn driply_buf_free(buf: *mut DriplyBuf) {
    if buf.is_null() {
        return;
    }
    // SAFETY: the caller promises `buf` points at a `driply_buf` that this library
    // filled (through `lend`) and that was not changed or freed since. `lend`
    // allocated `len + 1` bytes as a boxed slice, which is rebuilt and dropped here.
    unsafe {
        let DriplyBuf { ptr, len } = buf.replace(EMPTY);
        if !ptr.is_null() {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len + 1)));
        }
    }
}

// --- database ---------------------------------------------------------------

/// Open or create a database file and write its handle to `out_db`.
///
/// `options_json` is optional: a JSON object with any of `create` (bool, default
/// true), `backend` ("redb", or "sqlite"/"lmdb" when compiled in; used for a new
/// file only), `durability` ("durable" or "nosync"), `owner_only` (bool, default
/// true), `workspace`, `quota_bytes`, `cache_bytes`, `max_pending_writers`,
/// `max_size_bytes`, `verify_on_open`, and `kdf` (`memory_kib`, `iterations`,
/// `parallelism`; passphrase cost for a new file). An unknown key is an error.
///
/// `key_kind` and `key` ask for encryption at rest: `DRIPLY_KEY_NONE` with an
/// absent key, `DRIPLY_KEY_RAW` with 32 bytes, or `DRIPLY_KEY_PASSPHRASE` with
/// UTF-8 text. The key is copied into memory that is wiped when the database is
/// closed; wiping the caller's own copy is the caller's job.
#[no_mangle]
pub unsafe extern "C" fn driply_open(
    path: DriplyStr,
    options_json: DriplyStr,
    key_kind: i32,
    key: DriplyStr,
    out_db: *mut DriplyHandle,
) -> i32 {
    call(|| {
        unsafe { init(out_db, 0, "out_db") }?;
        let path = unsafe { text(path, "path") }?;
        let options = unsafe { opt_text(options_json, "options_json") }?;
        let key = unsafe { key_source(key_kind, key) }?;
        let handle = ops::open(path, options, key)?;
        // SAFETY: checked by `init` above.
        unsafe { out_db.write(handle) };
        Ok(())
    })
}

/// Close a database. The file is closed when this returns. Fails with
/// `DRIPLY_CONFLICT` while a transaction on it is still open. After a successful
/// close the handle is invalid and using it returns `DRIPLY_INVALID_INPUT`.
#[no_mangle]
pub extern "C" fn driply_close(db: DriplyHandle) -> i32 {
    call(|| ops::close(db))
}

/// Describe the database as JSON: `format_version`, `backend`, `workspace`,
/// `catalog_version`, `logical_bytes`, `disk_bytes`, `encrypted`, `collections`,
/// `streams`.
#[no_mangle]
pub unsafe extern "C" fn driply_info(db: DriplyHandle, out_json: *mut DriplyBuf) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let data = ops::info(db)?;
        // SAFETY: checked by `init` above.
        unsafe { out_json.write(lend(data)) };
        Ok(())
    })
}

/// Copy one consistent snapshot into a new database file at `dest_path`, protected
/// the same way as this database. The target must not exist. Writes the number of
/// key-value pairs copied to `out_pairs` (which may be null).
#[no_mangle]
pub unsafe extern "C" fn driply_backup(db: DriplyHandle, dest_path: DriplyStr, out_pairs: *mut u64) -> i32 {
    call(|| {
        let dest = unsafe { text(dest_path, "dest_path") }?;
        let pairs = ops::backup(db, dest, BackupKey::Same)?;
        if !out_pairs.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_pairs.write(pairs) };
        }
        Ok(())
    })
}

/// Like `driply_backup`, but the copy is protected by the given key whatever this
/// database uses. `DRIPLY_KEY_NONE` writes a PLAINTEXT copy, even of an encrypted
/// database: only do that on purpose.
#[no_mangle]
pub unsafe extern "C" fn driply_backup_with_key(
    db: DriplyHandle,
    dest_path: DriplyStr,
    key_kind: i32,
    key: DriplyStr,
    out_pairs: *mut u64,
) -> i32 {
    call(|| {
        let dest = unsafe { text(dest_path, "dest_path") }?;
        let key = unsafe { key_source(key_kind, key) }?;
        let pairs = ops::backup(db, dest, BackupKey::With(key))?;
        if !out_pairs.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_pairs.write(pairs) };
        }
        Ok(())
    })
}

// --- transactions -----------------------------------------------------------

/// Start a write transaction and write its handle to `out_txn`. Pass that handle
/// as the `target` of the data functions below; everything done through it is
/// applied together by `driply_txn_commit`, or not at all.
///
/// A database has one writer at a time: this call waits while another transaction
/// or write is in progress, and other writers wait until this one ends. If no call
/// uses the transaction for `idle_timeout_ms` (0 means 60 000) it is rolled back
/// and its later calls return `DRIPLY_CANCELLED`. The handle may be used from any
/// thread, one call at a time.
#[no_mangle]
pub unsafe extern "C" fn driply_txn_begin(db: DriplyHandle, idle_timeout_ms: u64, out_txn: *mut DriplyHandle) -> i32 {
    call(|| {
        unsafe { init(out_txn, 0, "out_txn") }?;
        let handle = ops::txn_begin(db, idle_timeout_ms)?;
        // SAFETY: checked by `init` above.
        unsafe { out_txn.write(handle) };
        Ok(())
    })
}

/// Apply everything done in the transaction, atomically and (by default) durably.
/// The handle is invalid afterwards, whether the commit succeeded or not.
#[no_mangle]
pub extern "C" fn driply_txn_commit(txn: DriplyHandle) -> i32 {
    call(|| ops::txn_finish(txn, true))
}

/// Discard everything done in the transaction. The handle is invalid afterwards.
#[no_mangle]
pub extern "C" fn driply_txn_abort(txn: DriplyHandle) -> i32 {
    call(|| ops::txn_finish(txn, false))
}

// --- records ----------------------------------------------------------------
//
// In every function from here on, `target` is a database handle (the call is its
// own transaction) or a transaction handle (the call is part of that transaction
// and sees its uncommitted writes).

/// Insert or replace a record. `value_json` is the record's value as JSON. Writes
/// the record's new version (1 for a new record) to `out_version`, which may be null.
#[no_mangle]
pub unsafe extern "C" fn driply_put(
    target: DriplyHandle,
    collection: DriplyStr,
    id: DriplyStr,
    value_json: DriplyStr,
    out_version: *mut u64,
) -> i32 {
    call(|| {
        let collection = unsafe { owned(collection, "collection") }?;
        let id = unsafe { owned(id, "id") }?;
        let value = unsafe { value(value_json, "value_json") }?;
        let version = ops::put(&Target::of(target)?, collection, id, None, value)?;
        if !out_version.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_version.write(version) };
        }
        Ok(())
    })
}

/// Compare-and-set: like `driply_put`, but only if the record is at
/// `expected_version` (0 means "must not exist yet"). Otherwise `DRIPLY_CONFLICT`
/// and nothing changes.
#[no_mangle]
pub unsafe extern "C" fn driply_put_if(
    target: DriplyHandle,
    collection: DriplyStr,
    id: DriplyStr,
    expected_version: u64,
    value_json: DriplyStr,
    out_version: *mut u64,
) -> i32 {
    call(|| {
        let collection = unsafe { owned(collection, "collection") }?;
        let id = unsafe { owned(id, "id") }?;
        let value = unsafe { value(value_json, "value_json") }?;
        let version = ops::put(&Target::of(target)?, collection, id, Some(expected_version), value)?;
        if !out_version.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_version.write(version) };
        }
        Ok(())
    })
}

/// Read a record. When it exists, `out_found` is 1 and `out_json` holds
/// `{"id", "version", "value"}`; when it does not, `out_found` is 0, `out_json` is
/// empty and the call still returns `DRIPLY_OK`.
#[no_mangle]
pub unsafe extern "C" fn driply_get(
    target: DriplyHandle,
    collection: DriplyStr,
    id: DriplyStr,
    out_json: *mut DriplyBuf,
    out_found: *mut i32,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        unsafe { init(out_found, 0, "out_found") }?;
        let collection = unsafe { owned(collection, "collection") }?;
        let id = unsafe { owned(id, "id") }?;
        let out = ops::get(&Target::of(target)?, collection, id)?;
        unsafe { give(out, out_json, out_found) };
        Ok(())
    })
}

/// Delete a record. Writes 1 to `out_existed` (which may be null) if it existed.
#[no_mangle]
pub unsafe extern "C" fn driply_delete(
    target: DriplyHandle,
    collection: DriplyStr,
    id: DriplyStr,
    out_existed: *mut i32,
) -> i32 {
    call(|| {
        let collection = unsafe { owned(collection, "collection") }?;
        let id = unsafe { owned(id, "id") }?;
        let existed = ops::delete(&Target::of(target)?, collection, id)?;
        if !out_existed.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_existed.write(i32::from(existed)) };
        }
        Ok(())
    })
}

/// List records in ID order: `{"records": [{"id", "version", "value"}, ...]}`, at
/// most `limit` of them (and never more than 10 000). `after` is optional: only
/// records with an ID greater than it are returned, so pass the last ID of one
/// page to get the next.
#[no_mangle]
pub unsafe extern "C" fn driply_scan(
    target: DriplyHandle,
    collection: DriplyStr,
    after: DriplyStr,
    limit: u32,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let collection = unsafe { owned(collection, "collection") }?;
        let after = unsafe { opt_text(after, "after") }?.map(str::to_string);
        let out = ops::scan(&Target::of(target)?, collection, after, limit)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Run a DriplyQL query. `params_json` is optional: a JSON object giving a value
/// for each `$name` in the query (user input belongs here, never in the query
/// text). `options_json` is optional: `max_scan_rows`, `timeout_ms`,
/// `allowed_collections`. The result is
/// `{"rows": [{"id", "version", "fields": {...}}], "count": null or a number, "scanned"}`.
#[no_mangle]
pub unsafe extern "C" fn driply_query(
    target: DriplyHandle,
    query: DriplyStr,
    params_json: DriplyStr,
    options_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let query = unsafe { owned(query, "query") }?;
        let params = unsafe { opt_text(params_json, "params_json") }?;
        let options = unsafe { opt_text(options_json, "options_json") }?;
        let out = ops::query(&Target::of(target)?, query, params, options)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

// --- streams ----------------------------------------------------------------

/// Append an event to a stream. `event_id` makes the append idempotent: appending
/// an ID already in the stream changes nothing, sets `out_duplicate` to 1 and
/// reports the original sequence number in `out_seq`. Both outputs may be null.
#[no_mangle]
pub unsafe extern "C" fn driply_stream_append(
    target: DriplyHandle,
    stream: DriplyStr,
    event_id: DriplyStr,
    payload_json: DriplyStr,
    out_seq: *mut u64,
    out_duplicate: *mut i32,
) -> i32 {
    call(|| {
        let stream = unsafe { owned(stream, "stream") }?;
        let event_id = unsafe { owned(event_id, "event_id") }?;
        let payload = unsafe { value(payload_json, "payload_json") }?;
        let out = ops::stream_append(&Target::of(target)?, stream, event_id, payload)?;
        // SAFETY: each pointer is written only when not null; the caller promises they are writable.
        unsafe {
            if !out_seq.is_null() {
                out_seq.write(out.num);
            }
            if !out_duplicate.is_null() {
                out_duplicate.write(i32::from(out.flag));
            }
        }
        Ok(())
    })
}

/// Read events with a sequence number greater than `after`, oldest first, at most
/// `limit`: `{"events": [{"seq", "event_id", "payload"}, ...], "head": newest seq}`.
/// `consumer` is optional: when given, `after` is ignored and the events that
/// consumer has not acknowledged yet are returned.
#[no_mangle]
pub unsafe extern "C" fn driply_stream_read(
    target: DriplyHandle,
    stream: DriplyStr,
    consumer: DriplyStr,
    after: u64,
    limit: u32,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let stream = unsafe { owned(stream, "stream") }?;
        let consumer = unsafe { opt_text(consumer, "consumer") }?.map(str::to_string);
        let out = ops::stream_read(&Target::of(target)?, stream, consumer, after, limit)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Record that `consumer` has processed the stream up to `seq`. The stored offset
/// never moves backwards; the offset now stored is written to `out_offset` (which
/// may be null).
#[no_mangle]
pub unsafe extern "C" fn driply_stream_ack(
    target: DriplyHandle,
    stream: DriplyStr,
    consumer: DriplyStr,
    seq: u64,
    out_offset: *mut u64,
) -> i32 {
    call(|| {
        let stream = unsafe { owned(stream, "stream") }?;
        let consumer = unsafe { owned(consumer, "consumer") }?;
        let offset = ops::stream_ack(&Target::of(target)?, stream, consumer, seq)?;
        if !out_offset.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_offset.write(offset) };
        }
        Ok(())
    })
}

// --- memory -----------------------------------------------------------------

/// Store or replace a memory record. `record_json` needs `memory_id`, `owner_id`,
/// `scope`, `kind` (working, episodic, semantic, procedural, shared, prospective)
/// and `content`; optional: `content_ref`, `created_at`, `observed_at` (both
/// default to now), `expires_at`, `source_refs`, `confidence` (0 to 1),
/// `verification_status`, `embedding_model_id`. Times are milliseconds since 1970.
/// Writes the record's new version to `out_version` (which may be null).
#[no_mangle]
pub unsafe extern "C" fn driply_memory_put(target: DriplyHandle, record_json: DriplyStr, out_version: *mut u64) -> i32 {
    call(|| {
        let record = unsafe { text(record_json, "record_json") }?;
        let version = ops::memory_put(&Target::of(target)?, record)?;
        if !out_version.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_version.write(version) };
        }
        Ok(())
    })
}

/// Read a memory record by ID, in the shape `driply_memory_put` takes plus
/// `version`. `out_found` is 0 and `out_json` empty when there is none.
#[no_mangle]
pub unsafe extern "C" fn driply_memory_get(
    target: DriplyHandle,
    memory_id: DriplyStr,
    out_json: *mut DriplyBuf,
    out_found: *mut i32,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        unsafe { init(out_found, 0, "out_found") }?;
        let memory_id = unsafe { owned(memory_id, "memory_id") }?;
        let out = ops::memory_get(&Target::of(target)?, memory_id)?;
        unsafe { give(out, out_json, out_found) };
        Ok(())
    })
}

/// Delete a memory record; it can never be recalled afterwards. Writes 1 to
/// `out_existed` (which may be null) if it existed.
#[no_mangle]
pub unsafe extern "C" fn driply_memory_forget(
    target: DriplyHandle,
    memory_id: DriplyStr,
    out_existed: *mut i32,
) -> i32 {
    call(|| {
        let memory_id = unsafe { owned(memory_id, "memory_id") }?;
        let existed = ops::memory_forget(&Target::of(target)?, memory_id)?;
        if !out_existed.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_existed.write(i32::from(existed)) };
        }
        Ok(())
    })
}

/// Recall the memories in `scope` that best match the words of `query`, best
/// first, at most `limit`:
/// `{"hits": [{"score", "record": {...}}], "scanned", "scan_truncated"}`.
/// An empty `query` returns the most recent memories. Records whose `expires_at`
/// is not after `now_ms` are skipped; pass 0 to use the system clock.
#[no_mangle]
pub unsafe extern "C" fn driply_memory_recall(
    target: DriplyHandle,
    query: DriplyStr,
    scope: DriplyStr,
    limit: u32,
    now_ms: u64,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let query = unsafe { owned(query, "query") }?;
        let scope = unsafe { owned(scope, "scope") }?;
        let out = ops::memory_recall(&Target::of(target)?, query, scope, limit, now_ms)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

// --- agent state ------------------------------------------------------------

/// Compare-and-set an agent's checkpoint: succeeds only if the stored checkpoint
/// is at `expected_version` (0 for "none yet"), otherwise `DRIPLY_CONFLICT`.
/// Writes the new version to `out_version` (which may be null).
#[no_mangle]
pub unsafe extern "C" fn driply_checkpoint_put(
    target: DriplyHandle,
    agent: DriplyStr,
    expected_version: u64,
    payload_json: DriplyStr,
    out_version: *mut u64,
) -> i32 {
    call(|| {
        let agent = unsafe { owned(agent, "agent") }?;
        let payload = unsafe { value(payload_json, "payload_json") }?;
        let version = ops::checkpoint_put(&Target::of(target)?, agent, expected_version, payload)?;
        if !out_version.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_version.write(version) };
        }
        Ok(())
    })
}

/// Read an agent's checkpoint: `{"agent", "version", "payload"}`. `out_found` is 0
/// and `out_json` empty when there is none.
#[no_mangle]
pub unsafe extern "C" fn driply_checkpoint_get(
    target: DriplyHandle,
    agent: DriplyStr,
    out_json: *mut DriplyBuf,
    out_found: *mut i32,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        unsafe { init(out_found, 0, "out_found") }?;
        let agent = unsafe { owned(agent, "agent") }?;
        let out = ops::checkpoint_get(&Target::of(target)?, agent)?;
        unsafe { give(out, out_json, out_found) };
        Ok(())
    })
}

/// Create a pending task (`DRIPLY_CONFLICT` if the ID is taken). `out_json`
/// receives the task: `{"id", "version", "status", "fencing_token", "owner",
/// "lease_expires_ms", "payload", "intent", "outcome"}`.
#[no_mangle]
pub unsafe extern "C" fn driply_task_create(
    target: DriplyHandle,
    id: DriplyStr,
    payload_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let id = unsafe { owned(id, "id") }?;
        let payload = unsafe { value(payload_json, "payload_json") }?;
        let out = ops::task_create(&Target::of(target)?, id, payload)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Read a task. `out_found` is 0 and `out_json` empty when there is none.
#[no_mangle]
pub unsafe extern "C" fn driply_task_get(
    target: DriplyHandle,
    id: DriplyStr,
    out_json: *mut DriplyBuf,
    out_found: *mut i32,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        unsafe { init(out_found, 0, "out_found") }?;
        let id = unsafe { owned(id, "id") }?;
        let out = ops::task_get(&Target::of(target)?, id)?;
        unsafe { give(out, out_json, out_found) };
        Ok(())
    })
}

/// Lease a task to `worker` for `ttl_ms` milliseconds, recording what the worker
/// is about to do (`intent_json`). Allowed when the task is pending or its lease
/// has expired; otherwise `DRIPLY_CONFLICT`. The returned task carries a fresh
/// `fencing_token`, larger than every earlier one. `now_ms` is the current time;
/// pass 0 to use the system clock.
#[no_mangle]
pub unsafe extern "C" fn driply_task_lease(
    target: DriplyHandle,
    id: DriplyStr,
    worker: DriplyStr,
    ttl_ms: u64,
    now_ms: u64,
    intent_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let id = unsafe { owned(id, "id") }?;
        let worker = unsafe { owned(worker, "worker") }?;
        let intent = unsafe { value(intent_json, "intent_json") }?;
        let out = ops::task_lease(&Target::of(target)?, id, worker, ttl_ms, now_ms, intent)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Record the result of a leased task. `status` is "completed", "failed" or
/// "uncertain". `fencing_token` must be the token of the current lease: a worker
/// whose lease was given to someone else gets `DRIPLY_CONFLICT`.
#[no_mangle]
pub unsafe extern "C" fn driply_task_finish(
    target: DriplyHandle,
    id: DriplyStr,
    fencing_token: u64,
    status: DriplyStr,
    outcome_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let id = unsafe { owned(id, "id") }?;
        let status = unsafe { text(status, "status") }?;
        let outcome = unsafe { value(outcome_json, "outcome_json") }?;
        let out = ops::task_finish(&Target::of(target)?, id, Some(fencing_token), status, outcome)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Settle a task whose outcome was "uncertain" once the truth is known: `status`
/// is "pending" (the action did not happen; it may be leased again), "completed"
/// or "failed".
#[no_mangle]
pub unsafe extern "C" fn driply_task_reconcile(
    target: DriplyHandle,
    id: DriplyStr,
    status: DriplyStr,
    outcome_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let id = unsafe { owned(id, "id") }?;
        let status = unsafe { text(status, "status") }?;
        let outcome = unsafe { value(outcome_json, "outcome_json") }?;
        let out = ops::task_finish(&Target::of(target)?, id, None, status, outcome)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

// --- secondary indexes (ABI minor version 1) --------------------------------
//
// Creating, building and dropping an index take a database handle, not a
// transaction: they work in batches, each its own transaction, so other writers
// get their turn and an interruption loses at most one batch (ADR 0006).

/// Declare an index called `name` on `field` of `collection` and build it over the
/// records already there; returns when queries can use it. `DRIPLY_CONFLICT` if the
/// name is taken or the field already has an index.
///
/// `options_json` is optional: `build` (bool, default true; false only declares the
/// index, which writes then maintain but queries do not use until
/// `driply_index_build` finishes it) and `reveal_values_in_encrypted_file`.
///
/// On an ENCRYPTED database the call is refused unless `options_json` holds
/// `"reveal_values_in_encrypted_file": true`. An index stores the indexed values (the
/// first 64 bytes of long strings) in storage keys, which encryption does not cover:
/// anyone who can read the file can read them. Set it only for fields where that is
/// acceptable.
#[no_mangle]
pub unsafe extern "C" fn driply_index_create(
    db: DriplyHandle,
    collection: DriplyStr,
    name: DriplyStr,
    field: DriplyStr,
    options_json: DriplyStr,
) -> i32 {
    call(|| {
        let collection = unsafe { text(collection, "collection") }?;
        let name = unsafe { text(name, "name") }?;
        let field = unsafe { text(field, "field") }?;
        let options = unsafe { opt_text(options_json, "options_json") }?;
        admin::index_create(db, collection, name, field, options)
    })
}

/// Finish building an index, from wherever an earlier build stopped (a crash, or
/// `"build": false`). Does nothing for an index that is already ready.
#[no_mangle]
pub unsafe extern "C" fn driply_index_build(db: DriplyHandle, collection: DriplyStr, name: DriplyStr) -> i32 {
    call(|| {
        let collection = unsafe { text(collection, "collection") }?;
        let name = unsafe { text(name, "name") }?;
        admin::index_build(db, collection, name)
    })
}

/// Remove an index and all its entries. Writes 1 to `out_existed` (which may be
/// null) if it existed. If interrupted, the index stays in the "dropping" state,
/// unused, and calling this again finishes the job.
#[no_mangle]
pub unsafe extern "C" fn driply_index_drop(
    db: DriplyHandle,
    collection: DriplyStr,
    name: DriplyStr,
    out_existed: *mut i32,
) -> i32 {
    call(|| {
        let collection = unsafe { text(collection, "collection") }?;
        let name = unsafe { text(name, "name") }?;
        let existed = admin::index_drop(db, collection, name)?;
        if !out_existed.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_existed.write(i32::from(existed)) };
        }
        Ok(())
    })
}

/// List indexes: `{"indexes": [{"collection", "name", "field", "state"}, ...]}`,
/// where `state` is "building", "ready" or "dropping". `collection` is optional:
/// without it, the indexes of every collection.
#[no_mangle]
pub unsafe extern "C" fn driply_index_list(
    target: DriplyHandle,
    collection: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let collection = unsafe { opt_text(collection, "collection") }?.map(str::to_string);
        let out = admin::index_list(&Target::of(target)?, collection)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Check indexes against their records, in one snapshot: `{"ok": true when every
/// index is consistent, "indexes": [{"collection", "name", "state", "consistent",
/// "records", "entries", "missing", "stale", "examples"}, ...]}`. An inconsistent
/// index is reported, not an error. `collection` is optional: without it, every
/// collection. Reads every record of the collections checked.
#[no_mangle]
pub unsafe extern "C" fn driply_index_verify(
    target: DriplyHandle,
    collection: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let collection = unsafe { opt_text(collection, "collection") }?.map(str::to_string);
        let out = admin::index_verify(&Target::of(target)?, collection)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

// --- explain (ABI minor version 1) -------------------------------------------

/// Describe how a DriplyQL query would run, without running it: `{"plan": "<text>"}`.
/// The text names the access path (point lookup, ordered scan or an index) and a
/// worst-case read bound; it is meant for people and its wording may change.
/// Arguments as for `driply_query`.
#[no_mangle]
pub unsafe extern "C" fn driply_explain(
    target: DriplyHandle,
    query: DriplyStr,
    params_json: DriplyStr,
    options_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let query = unsafe { owned(query, "query") }?;
        let params = unsafe { opt_text(params_json, "params_json") }?;
        let options = unsafe { opt_text(options_json, "options_json") }?;
        let out = admin::explain(&Target::of(target)?, query, params, options)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

// --- data import (ABI minor version 1) ---------------------------------------

/// Called by `driply_import` after every committed batch, on the thread that
/// called `driply_import`. `progress_json` is `len` bytes of UTF-8 JSON
/// `{"rows_read", "inserted", "overwritten", "skipped", "rejected", "batches"}`
/// followed by a zero byte; it is valid only during the call, so copy what you
/// need. `user_data` is the pointer given to `driply_import`, passed through
/// untouched. The callback must return normally (no exception, longjmp or unwind
/// across it) and must not close the database being imported into. It cannot stop
/// the import.
pub type DriplyProgressFn = Option<unsafe extern "C" fn(user_data: *mut c_void, progress_json: *const u8, len: usize)>;

/// Import a file into a collection (JSON Lines, a JSON array, CSV, or a SQLite
/// table when the library was built with the `sqlite` feature).
///
/// `options_json` is required: `source` (file path) and `collection`; optional:
/// `format` ("auto" (default), "jsonl", "json", "csv", "sqlite"), `id` ("field:NAME",
/// "row", "pk", "rowid"; default: the field `id`, or a SQLite primary key),
/// `conflict` ("fail" (default), "skip", "overwrite"), `job` (name of the import's
/// checkpoint; default the collection), `max_errors` (rejected rows tolerated,
/// default 0), `batch_rows`, `batch_bytes`, `max_record_bytes`, `verify` (default
/// true), `restart`, `rejects_file`, `table` (SQLite), `csv` (`delimiter`,
/// `header`, `infer_rows`, `null_token`) and `types` (column name to "string",
/// "int", "float", "bool" or "json").
///
/// Rows are written in batches; each batch and the job's checkpoint are committed
/// together. If the import stops (error, crash, kill), calling it again with the
/// same options continues after the last committed batch, with no duplicates;
/// `"restart": true` starts over instead. After the last batch the source and the
/// collection are read again and compared (`verify`).
///
/// `progress` may be null. `out_json` receives the report (`status`, `rows_read`,
/// `inserted`, `skipped`, `rejected`, `rejects`, `verification`, ...). Unlike other
/// functions, `out_json` may hold a report ALSO when an error is returned (what was
/// committed before the import stopped), so free it either way.
#[no_mangle]
pub unsafe extern "C" fn driply_import(
    db: DriplyHandle,
    options_json: DriplyStr,
    progress: DriplyProgressFn,
    user_data: *mut c_void,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let options = unsafe { text(options_json, "options_json") }?;
        let mut report = |json: &[u8]| {
            if let Some(callback) = progress {
                let mut data = json.to_vec();
                data.push(0);
                // SAFETY: the caller supplied this function for exactly this use and
                // promises it returns normally; `data` lives until it returns.
                unsafe { callback(user_data, data.as_ptr(), json.len()) };
            }
        };
        let imported = admin::import(db, options, &mut report);
        if let Some(data) = imported.report {
            // SAFETY: checked by `init` above.
            unsafe { out_json.write(lend(data)) };
        }
        imported.result
    })
}

/// Read the whole source and report what `driply_import` would do with the same
/// options, writing nothing: rows that would be rejected, IDs already taken, the
/// estimated size against the quota the database was opened with. The report's
/// `would_fail` lists the reasons the real import would stop (empty: it would not).
/// As with `driply_import`, `out_json` may hold a report also when an error is returned.
#[no_mangle]
pub unsafe extern "C" fn driply_import_dry_run(
    db: DriplyHandle,
    options_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let options = unsafe { text(options_json, "options_json") }?;
        let imported = admin::import_dry_run(db, options);
        if let Some(data) = imported.report {
            // SAFETY: checked by `init` above.
            unsafe { out_json.write(lend(data)) };
        }
        imported.result
    })
}

// --- search (ABI minor version 2) ----------------------------------------------

/// Open a search index over the database `db` and write its handle to `out_index`.
/// `config_json` is either, for documents, `{"collections": [...], "keyword":
/// "basic" | "none", "vector": {"model", "dimensions"}}` (keyword defaults to
/// "basic"; vector is optional) or, for memories, `{"memory": {"model",
/// "dimensions"}}`. Both take `name` (default "default", or "memory"), `dir` (keep
/// the index there; without it the index lives in memory and is refilled at every
/// open; on an encrypted database only sealed snapshots are written),
/// `feed_consumer` (default true), `enable_change_feed` (default true) and
/// `batch_size`.
///
/// The index follows the database's change feed. If the feed is off it is turned
/// on, which marks the file so that builds without the change feed refuse it; with
/// `"enable_change_feed": false` the call fails instead. Opening does not fill the
/// index: call `driply_search_sync`. Close the handle with `driply_search_close`.
/// The caller supplies every embedding; Driply runs no model.
#[no_mangle]
pub unsafe extern "C" fn driply_search_open(
    db: DriplyHandle,
    config_json: DriplyStr,
    out_index: *mut DriplyHandle,
) -> i32 {
    call(|| {
        unsafe { init(out_index, 0, "out_index") }?;
        let config = unsafe { text(config_json, "config_json") }?;
        let handle = search::search_open(db, config)?;
        // SAFETY: checked by `init` above.
        unsafe { out_index.write(handle) };
        Ok(())
    })
}

/// Close a search index handle. Nothing is saved: call `driply_search_flush` first
/// if the index (opened with a `dir`) should not replay changes at the next open.
/// Calls already running with the handle finish first.
#[no_mangle]
pub extern "C" fn driply_search_close(index: DriplyHandle) -> i32 {
    call(|| search::search_close(index))
}

/// Save the index to its folder now (a sync saves only every so many changes or
/// seconds) and tell the change feed how far it got, so the feed may drop older
/// commits. An index without a `dir` keeps nothing on disk; this then only
/// acknowledges.
#[no_mangle]
pub extern "C" fn driply_search_flush(index: DriplyHandle) -> i32 {
    call(|| search::search_flush(index))
}

/// Apply every committed change the index has not seen yet (refilling it from the
/// records when it cannot continue: new, damaged, behind a trimmed feed, or ahead of
/// a restored database). `out_json` (may be null) receives `{"events", "upserts",
/// "deletes", "skipped", "rebuilt_parts", "lag": {"events_behind", "rebuilding",
/// "caught_up"}}`.
#[no_mangle]
pub unsafe extern "C" fn driply_search_sync(index: DriplyHandle, out_json: *mut DriplyBuf) -> i32 {
    call(|| {
        if !out_json.is_null() {
            unsafe { init(out_json, EMPTY, "out_json") }?;
        }
        let data = search::search_sync(index, false)?;
        if !out_json.is_null() {
            // SAFETY: not null, checked by `init` above.
            unsafe { out_json.write(lend(data)) };
        }
        Ok(())
    })
}

/// Throw the index contents away and refill them from the records, then sync.
/// `out_json` (may be null) as for `driply_search_sync`.
#[no_mangle]
pub unsafe extern "C" fn driply_search_rebuild(index: DriplyHandle, out_json: *mut DriplyBuf) -> i32 {
    call(|| {
        if !out_json.is_null() {
            unsafe { init(out_json, EMPTY, "out_json") }?;
        }
        let data = search::search_sync(index, true)?;
        if !out_json.is_null() {
            // SAFETY: not null, checked by `init` above.
            unsafe { out_json.write(lend(data)) };
        }
        Ok(())
    })
}

/// Where the index stands: `{"name", "head", "storage": "memory" | "plain" |
/// "sealed", "lag", "keyword": {"engine", "searchable", "durable", "docs",
/// "entries", "disk_bytes"} | null, "vector": ... | null}`. `searchable` and
/// `durable` are change feed commit numbers, or "rebuilding".
#[no_mangle]
pub unsafe extern "C" fn driply_search_status(index: DriplyHandle, out_json: *mut DriplyBuf) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let data = search::search_status(index)?;
        // SAFETY: checked by `init` above.
        unsafe { out_json.write(lend(data)) };
        Ok(())
    })
}

/// Search. `request_json`: `{"text", "vector": [numbers], "limit" (default 10),
/// "collections", "strict", "oversample", "access": {"principals": [...],
/// "collections": [...]}}`; `text`, `vector` or both (fused by rank). Without
/// `access` the caller may read everything. `target` is 0 (search the index's
/// database as it is now; `strict` catches the index up first) or a database or
/// transaction handle of the same database (every hit is then re-checked inside
/// that transaction; `strict` is refused there).
///
/// `out_json`: `{"hits": [{"collection", "id", "score", "keyword_rank",
/// "vector_rank", "chunk", "document"}], "lag", "diagnostics"}`. Every hit was read
/// back from the database and permitted by `access`; `document` is as stored now,
/// without chunk vectors. `diagnostics` counts candidates the caller was NOT given;
/// do not pass it on to an end user.
#[no_mangle]
pub unsafe extern "C" fn driply_search(
    index: DriplyHandle,
    target: DriplyHandle,
    request_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let request = unsafe { text(request_json, "request_json") }?;
        let data = search::search(index, target, request)?;
        // SAFETY: checked by `init` above.
        unsafe { out_json.write(lend(data)) };
        Ok(())
    })
}

/// Store or replace a search document in `collection` (any name not starting with
/// `_search`). `document_json`: `{"id", "text", "acl": [principals; "*" for anyone
/// who may read the collection], "uri", "hash", "lang", "text_ref", "fetched_at",
/// "model", "chunks": [{"start", "end", "vector": [numbers]}], "meta"}`; chunk
/// offsets are bytes of `text`; `model` is required with chunks. Writes the
/// document's revision (a fingerprint of its indexed content) to `out_revision`
/// (which may be null). Search indexes pick the write up from the change feed.
#[no_mangle]
pub unsafe extern "C" fn driply_document_put(
    target: DriplyHandle,
    collection: DriplyStr,
    document_json: DriplyStr,
    out_revision: *mut u64,
) -> i32 {
    call(|| {
        let collection = unsafe { owned(collection, "collection") }?;
        let doc = unsafe { text(document_json, "document_json") }?;
        let revision = search::document_put(&Target::of(target)?, collection, doc)?;
        if !out_revision.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_revision.write(revision) };
        }
        Ok(())
    })
}

/// Read a search document, in the shape `driply_document_put` takes plus
/// `revision`, chunk vectors included. `out_found` is 0 and `out_json` empty when
/// there is none; a record that is not a document is `DRIPLY_CORRUPTION`.
#[no_mangle]
pub unsafe extern "C" fn driply_document_get(
    target: DriplyHandle,
    collection: DriplyStr,
    id: DriplyStr,
    out_json: *mut DriplyBuf,
    out_found: *mut i32,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        unsafe { init(out_found, 0, "out_found") }?;
        let collection = unsafe { owned(collection, "collection") }?;
        let id = unsafe { owned(id, "id") }?;
        let out = search::document_get(&Target::of(target)?, collection, id)?;
        unsafe { give(out, out_json, out_found) };
        Ok(())
    })
}

/// Delete a search document. Writes 1 to `out_existed` (which may be null) if it
/// existed. No search returns it after the delete commits, whether or not an index
/// has caught up.
#[no_mangle]
pub unsafe extern "C" fn driply_document_delete(
    target: DriplyHandle,
    collection: DriplyStr,
    id: DriplyStr,
    out_existed: *mut i32,
) -> i32 {
    call(|| {
        let collection = unsafe { owned(collection, "collection") }?;
        let id = unsafe { owned(id, "id") }?;
        let existed = search::document_delete(&Target::of(target)?, collection, id)?;
        if !out_existed.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_existed.write(i32::from(existed)) };
        }
        Ok(())
    })
}

/// Store or replace a memory together with its embedding (`embedding_json`: a list
/// of finite numbers made by the model named in the record's `embedding_model_id`,
/// which is required). `record_json` as for `driply_memory_put`. A memory search
/// index (`{"memory": ...}` in `driply_search_open`) of that model picks it up.
/// Writes the new version to `out_version` (which may be null).
#[no_mangle]
pub unsafe extern "C" fn driply_memory_put_embedded(
    target: DriplyHandle,
    record_json: DriplyStr,
    embedding_json: DriplyStr,
    out_version: *mut u64,
) -> i32 {
    call(|| {
        let record = unsafe { text(record_json, "record_json") }?;
        let embedding = unsafe { text(embedding_json, "embedding_json") }?;
        let version = search::memory_put_embedded(&Target::of(target)?, record, embedding)?;
        if !out_version.is_null() {
            // SAFETY: not null; the caller promises it is writable.
            unsafe { out_version.write(version) };
        }
        Ok(())
    })
}

/// Recall memories from several candidate sources, fused by rank:
/// `request_json` = `{"query", "scope", "limit" (default 10), "now_ms" (0 or absent:
/// the system clock), "vector": [numbers], "recent": n}`. `query` matches words;
/// `vector` (with `index`, a memory search index of the same database) finds
/// memories by meaning; `recent` adds the n most recently observed memories of the
/// scope. `index` is 0 when no vector is given. With neither `vector` nor `recent`
/// this is `driply_memory_recall`.
///
/// `out_json`: as for `driply_memory_recall`, plus `"ranks": [{"keyword",
/// "vector", "recent"}]` (one per hit) and `"index_lag"`. Only live memories of
/// `scope` are returned, each read in `target`.
#[no_mangle]
pub unsafe extern "C" fn driply_memory_recall_with(
    target: DriplyHandle,
    index: DriplyHandle,
    request_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let request = unsafe { text(request_json, "request_json") }?;
        let out = search::memory_recall_with(&Target::of(target)?, index, request)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

/// Build a context block for a prompt (DRIP-005): recall as
/// `driply_memory_recall_with` does, drop duplicate content, fill `budget_tokens`
/// in rank order. `request_json` = `{"query", "scope", "budget_tokens",
/// "max_items" (default 50), "now_ms", "vector", "recent"}`; `index` as for
/// `driply_memory_recall_with`.
///
/// `out_json`: `{"items": [{"memory_id", "content", "truncated",
/// "estimated_tokens", "score", "kind", "source_refs", "confidence",
/// "verification_status", "observed_at"}], "budget_tokens",
/// "estimated_tokens_used", "tokens_are_estimates", "omitted_for_budget",
/// "duplicates_removed", "scan_truncated", "index_lag"}`. Token counts are
/// estimates (four characters per token), not a model's tokenizer. Content is
/// returned as stored data; nothing in it is interpreted.
#[no_mangle]
pub unsafe extern "C" fn driply_memory_context(
    target: DriplyHandle,
    index: DriplyHandle,
    request_json: DriplyStr,
    out_json: *mut DriplyBuf,
) -> i32 {
    call(|| {
        unsafe { init(out_json, EMPTY, "out_json") }?;
        let request = unsafe { text(request_json, "request_json") }?;
        let out = search::memory_context(&Target::of(target)?, index, request)?;
        unsafe { give(out, out_json, std::ptr::null_mut()) };
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CStr;

    fn last_message() -> String {
        // SAFETY: the pointer is a zero-terminated string owned by this thread's
        // slot, read before any other call replaces it.
        unsafe { CStr::from_ptr(driply_last_error_message()) }.to_str().unwrap().to_string()
    }

    #[test]
    fn a_panic_is_caught_and_reported_as_internal() {
        let code = call(|| panic!("kaboom {}", 7));
        assert_eq!(code, DRIPLY_INTERNAL);
        assert_eq!(driply_last_error_code(), DRIPLY_INTERNAL);
        assert!(last_message().contains("kaboom 7"), "{}", last_message());
        // The next successful call clears it.
        assert_eq!(call(|| Ok(())), DRIPLY_OK);
        assert_eq!(driply_last_error_code(), DRIPLY_OK);
        assert_eq!(last_message(), "");
    }

    #[test]
    fn the_last_error_is_kept_per_thread() {
        assert_eq!(call(|| Err(Fail::invalid("mine"))), DRIPLY_INVALID_INPUT);
        std::thread::spawn(|| {
            assert_eq!(driply_last_error_code(), DRIPLY_OK, "a new thread starts clean");
            call(|| Err(Fail::internal("theirs")));
        })
        .join()
        .unwrap();
        assert_eq!(last_message(), "mine");
    }

    #[test]
    fn a_zero_byte_in_a_message_cannot_cut_it_short() {
        call(|| Err(Fail::invalid("before\0after")));
        assert_eq!(last_message(), "before after");
    }

    #[test]
    fn a_buffer_carries_a_trailing_zero_and_frees_once() {
        let mut buf = lend(b"{}".to_vec());
        assert_eq!(buf.len, 2);
        // SAFETY: `lend` allocated `len + 1` bytes.
        assert_eq!(unsafe { std::slice::from_raw_parts(buf.ptr, 3) }, b"{}\0");
        // SAFETY: `buf` came from `lend`; the second and third calls see an empty buffer or null.
        unsafe {
            driply_buf_free(&mut buf);
            assert!(buf.ptr.is_null() && buf.len == 0);
            driply_buf_free(&mut buf);
            driply_buf_free(std::ptr::null_mut());
        }
    }
}
