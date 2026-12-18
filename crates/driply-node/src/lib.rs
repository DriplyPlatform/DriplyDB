//! driply-node: the Node.js addon behind the TypeScript SDK in `sdk/node`.
//!
//! Design and reasons: docs/adr/0012-node-sdk.md. In short:
//!
//! * Built with napi-rs directly over the engine crates (not over the C ABI), as a
//!   Node-API addon, so one binary works with every Node version from 18 on, with
//!   Electron, and with the Node-API support of Bun and Deno.
//! * Every call returns a promise at once; the engine work runs on threads of this
//!   addon (`runtime.rs`), never on the JavaScript thread and never on Node's own
//!   thread pool.
//! * Arguments and results travel as one small tagged byte string (`wire.rs`) that
//!   keeps 64-bit integers, bytes, NaN and infinity exact. The JavaScript side
//!   (`sdk/node/src`) turns it into plain objects and typed errors.
//! * The JavaScript API is not this file: it is the typed wrapper in `sdk/node/src`.
//!   These classes are an internal layer it uses.
//!
//! This crate contains no `unsafe` code of its own (the napi-rs macros generate the
//! glue to Node-API).

#![deny(unsafe_code)]

mod args;
mod ops;
mod runtime;
mod search;
mod txn;
mod wire;

use args::{Args, Fail};
use driply_core::{Db, Encryption, KeySource, Secret};
use napi::bindgen_prelude::{Buffer, Either, Object, Uint8Array};
use napi::Env;
use napi_derive::napi;
use ops::OpKind;
use runtime::{lock, spawn_read, DbShared, Deferred, Outcome, Reply, Writer};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use txn::Txn;

/// Longest argument byte string accepted for one call (the same limit as the C ABI).
const MAX_INPUT_LEN: usize = 64 * 1024 * 1024;

/// Default idle time after which an open transaction is rolled back.
const DEFAULT_TXN_TIMEOUT_MS: u32 = 60_000;

/// A new promise and the `Reply` that will settle it.
fn promise<'env, D: Outcome>(env: &'env Env) -> napi::Result<(Reply<D>, Object<'env>)> {
    let (deferred, promise): (Deferred<D>, Object<'env>) = env.create_deferred()?;
    Ok((Reply::new(deferred), promise))
}

/// Copy the caller's argument bytes and decode them, on the worker thread.
fn decode_args(what: &str, raw: &[u8]) -> args::Result<Args> {
    if raw.len() > MAX_INPUT_LEN {
        return Err(Fail::invalid(format!("{what}: arguments are {} bytes; the limit is {MAX_INPUT_LEN}", raw.len())));
    }
    Args::new(what, wire::decode(raw)?)
}

/// `0` no key, `1` a raw 32-byte key, `2` a UTF-8 passphrase.
fn key_source(kind: u32, key: Option<&[u8]>) -> args::Result<Option<KeySource>> {
    match (kind, key) {
        (0, None) => Ok(None),
        (0, Some(_)) => Err(Fail::invalid("a key was given with key kind 0 (none)")),
        (1 | 2, None) => Err(Fail::invalid("the key is missing")),
        (1, Some(raw)) if raw.len() != 32 => {
            Err(Fail::invalid(format!("a raw key must be exactly 32 bytes, got {}", raw.len())))
        }
        (1, Some(raw)) => Ok(Some(KeySource::Raw(Secret::new(raw.to_vec())))),
        (2, Some([])) => Err(Fail::invalid("the passphrase is empty")),
        (2, Some(raw)) => {
            std::str::from_utf8(raw).map_err(|_| Fail::invalid("the passphrase is not valid UTF-8"))?;
            Ok(Some(KeySource::Passphrase(Secret::new(raw.to_vec()))))
        }
        (other, _) => Err(Fail::invalid(format!("unknown key kind {other} (0 none, 1 raw key, 2 passphrase)"))),
    }
}

/// Version of the DriplyDB engine this addon was built from.
#[napi]
pub fn version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

/// Open or create a database. Resolves with a `NativeDb`, or with an error byte string.
#[napi]
pub fn open<'env>(
    env: &'env Env,
    path: String,
    options: Uint8Array,
    key_kind: u32,
    key: Option<Uint8Array>,
) -> napi::Result<Object<'env>> {
    let (reply, promise) = promise::<Either<NativeDb, Buffer>>(env)?;
    let options = options.to_vec();
    // Copied straight into a zeroizing buffer; the caller's own copy is theirs.
    let key = key_source(key_kind, key.as_deref());
    std::thread::Builder::new()
        .name("driply-open".into())
        .spawn(move || {
            let opened = runtime::guarded(|| {
                let (mut options, kdf) = ops::parse_options(decode_args("options", &options)?)?;
                options.encryption = key?.map(|key| Encryption { key, kdf });
                let db = Db::open(&path, options)?;
                let writer = Writer::start()
                    .map_err(|e| Fail::from(driply_types::Error::Io(format!("could not start a thread: {e}"))))?;
                Ok(NativeDb { shared: Arc::new(DbShared::new(db, kdf)), writer: Mutex::new(Some(writer)) })
            });
            match opened {
                Ok(db) => reply.send(Either::A(db)),
                Err(fail) => reply.fail(fail),
            }
        })
        .map_err(|e| napi::Error::from_reason(format!("could not start a thread: {e}")))?;
    Ok(promise)
}

/// An open database (internal; the SDK's `Database` class wraps it).
#[napi]
pub struct NativeDb {
    shared: Arc<DbShared>,
    /// `None` once closed.
    writer: Mutex<Option<Writer>>,
}

#[napi]
impl NativeDb {
    /// Run one read or write operation by name with encoded arguments.
    #[napi]
    pub fn call<'env>(&self, env: &'env Env, op: String, args: Uint8Array) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        let args = args.to_vec();
        let shared = self.shared.clone();
        let kind = match ops::kind_of(&op) {
            Some(kind) => kind,
            None => {
                reply.result(Err(Fail::invalid(format!("unknown operation {op:?}"))));
                return Ok(promise);
            }
        };
        let ticket = match shared.enter() {
            Ok(ticket) => ticket,
            Err(fail) => {
                reply.result(Err(fail));
                return Ok(promise);
            }
        };
        match kind {
            OpKind::Read => spawn_read(Box::new(move || {
                let _ticket = ticket;
                reply.result(runtime::guarded(|| {
                    let args = decode_args(&op, &args)?;
                    shared.with_db(|db| ops::read(&op, &db.read()?, args))
                }))
            })),
            OpKind::Write => {
                let job: runtime::Job = Box::new(move || {
                    let _ticket = ticket;
                    reply.result(runtime::guarded(|| {
                        let args = decode_args(&op, &args)?;
                        shared.with_db(|db| {
                            let mut t = db.write()?;
                            let out = ops::write(&op, &mut t, args)?;
                            t.commit()?;
                            Ok(out)
                        })
                    }))
                });
                match lock(&self.writer).as_ref() {
                    // A send fails only if the writer thread is gone; the job (and its
                    // `Reply`) then comes back and is dropped, which settles the promise.
                    Some(writer) => drop(writer.jobs.send(job)),
                    None => drop(job),
                }
            }
        }
        Ok(promise)
    }

    /// Size, backend, collections and streams.
    #[napi]
    pub fn info<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        let shared = self.shared.clone();
        let ticket = match shared.enter() {
            Ok(ticket) => ticket,
            Err(fail) => {
                reply.result(Err(fail));
                return Ok(promise);
            }
        };
        spawn_read(Box::new(move || {
            let _ticket = ticket;
            reply.result(runtime::guarded(|| shared.with_db(|db| Ok(ops::info(&db.info()?)))));
        }));
        Ok(promise)
    }

    /// Copy the database to `dest`. `mode`: 0 protected like the source, 1 plaintext,
    /// 2 with a raw key, 3 with a passphrase. Resolves with the number of entries copied.
    #[napi]
    pub fn backup<'env>(
        &self,
        env: &'env Env,
        dest: String,
        mode: u32,
        key: Option<Uint8Array>,
    ) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        let key = match mode {
            0 | 1 if key.is_some() => Err(Fail::invalid("a key was given for a backup that takes none")),
            0 => Ok(None),
            1 => Ok(Some(None)),
            2 | 3 => key_source(mode - 1, key.as_deref()).map(Some),
            other => Err(Fail::invalid(format!("unknown backup mode {other}"))),
        };
        let shared = self.shared.clone();
        let ticket = match shared.enter() {
            Ok(ticket) => ticket,
            Err(fail) => {
                reply.result(Err(fail));
                return Ok(promise);
            }
        };
        spawn_read(Box::new(move || {
            let _ticket = ticket;
            reply.result(runtime::guarded(|| {
                let key = key?;
                shared.with_db(|db| {
                    let pairs = match key {
                        None => db.backup(&dest)?,
                        Some(key) => db.backup_with(&dest, key.map(|key| Encryption { key, kdf: shared.kdf }))?,
                    };
                    Ok(driply_types::Value::Int(i64::try_from(pairs).unwrap_or(i64::MAX)))
                })
            }));
        }));
        Ok(promise)
    }

    /// Start a write transaction. Resolves with a `NativeTxn` once the writer slot is
    /// held. `idle_timeout_ms` 0 means the default (60 seconds).
    #[napi]
    pub fn begin<'env>(&self, env: &'env Env, idle_timeout_ms: u32) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Either<NativeTxn, Buffer>>(env)?;
        let ms = if idle_timeout_ms == 0 { DEFAULT_TXN_TIMEOUT_MS } else { idle_timeout_ms };
        // The worker calls `ready` once it holds the writer slot. The transaction it
        // resolves with is the one `begin` returns, handed over through this slot.
        let slot: Arc<Mutex<Option<Arc<Txn>>>> = Arc::new(Mutex::new(None));
        let ready_slot = slot.clone();
        let mut guard = lock(&slot);
        let txn = Txn::begin(
            self.shared.clone(),
            Duration::from_millis(u64::from(ms)),
            Box::new(move |started| match started {
                Err(fail) => reply.fail(fail),
                Ok(()) => match lock(&ready_slot).take() {
                    Some(txn) => reply.send(Either::A(NativeTxn { txn })),
                    None => reply.fail(Fail::internal("the transaction was not registered")),
                },
            }),
        );
        *guard = Some(txn);
        drop(guard);
        Ok(promise)
    }

    /// Close the database once the calls already made have finished. Refused
    /// (`conflict`) while a transaction is open.
    #[napi]
    pub fn close<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        if let Err(fail) = self.shared.begin_close() {
            reply.result(Err(fail));
            return Ok(promise);
        }
        let writer = lock(&self.writer).take();
        let shared = self.shared.clone();
        let spawned = std::thread::Builder::new().name("driply-close".into()).spawn(move || {
            if let Some(Writer { jobs, thread }) = writer {
                drop(jobs); // the writer thread finishes the writes already queued, then ends
                let _ = thread.join();
            }
            shared.finish_close();
            reply.result(Ok(driply_types::Value::Null));
        });
        spawned.map_err(|e| napi::Error::from_reason(format!("could not start a thread: {e}")))?;
        Ok(promise)
    }

    /// Whether `close` was called.
    #[napi(getter)]
    pub fn closed(&self) -> bool {
        self.shared.is_closed()
    }

    /// Open a search index that follows this database's change feed (and turns the
    /// feed on). Resolves with a `NativeSearch`, or with an error byte string.
    #[napi]
    pub fn open_search<'env>(&self, env: &'env Env, config: Uint8Array) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Either<NativeSearch, Buffer>>(env)?;
        let config = config.to_vec();
        let shared = self.shared.clone();
        let ticket = match shared.enter() {
            Ok(ticket) => ticket,
            Err(fail) => {
                reply.fail(fail);
                return Ok(promise);
            }
        };
        spawn_read(Box::new(move || {
            let _ticket = ticket;
            let opened = runtime::guarded(|| {
                let config = search::parse_config(decode_args("search config", &config)?)?;
                let index = shared.with_db(|db| Ok(driply_search::SearchIndex::open(db, config)?))?;
                Ok(NativeSearch { shared: shared.clone(), index: Mutex::new(Some(Arc::new(index))) })
            });
            match opened {
                Ok(index) => reply.send(Either::A(index)),
                Err(fail) => reply.fail(fail),
            }
        }));
        Ok(promise)
    }
}

/// An open search index (internal; the SDK's `SearchIndex` class wraps it). Its calls
/// read committed data on the shared read threads.
#[napi]
pub struct NativeSearch {
    shared: Arc<DbShared>,
    /// `None` once closed.
    index: Mutex<Option<Arc<driply_search::SearchIndex>>>,
}

#[napi]
impl NativeSearch {
    /// Run one index operation by name (`sync`, `rebuild`, `status`, `search`,
    /// `recall`, `context`) with encoded arguments.
    #[napi]
    pub fn call<'env>(&self, env: &'env Env, op: String, args: Uint8Array) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        let args = args.to_vec();
        let Some(index) = lock(&self.index).clone() else {
            reply.result(Err(Fail::invalid("the search index is closed")));
            return Ok(promise);
        };
        let shared = self.shared.clone();
        let ticket = match shared.enter() {
            Ok(ticket) => ticket,
            Err(fail) => {
                reply.result(Err(fail));
                return Ok(promise);
            }
        };
        spawn_read(Box::new(move || {
            let _ticket = ticket;
            reply.result(runtime::guarded(|| {
                let args = decode_args(&op, &args)?;
                shared.with_db(|db| search::index_call(&op, db, &index, args))
            }))
        }));
        Ok(promise)
    }

    /// Close the index. Calls already running finish; later calls are refused. Its
    /// feed registration stays, so the database keeps what the index has not saved.
    #[napi]
    pub fn close(&self) {
        lock(&self.index).take();
    }

    /// Whether `close` was called.
    #[napi(getter)]
    pub fn closed(&self) -> bool {
        lock(&self.index).is_none()
    }
}

/// An open write transaction (internal; the SDK's `Transaction` class wraps it).
#[napi]
pub struct NativeTxn {
    txn: Arc<Txn>,
}

#[napi]
impl NativeTxn {
    /// Run one operation inside the transaction. Reads see its uncommitted writes.
    #[napi]
    pub fn call<'env>(&self, env: &'env Env, op: String, args: Uint8Array) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        let args = args.to_vec();
        let Some(kind) = ops::kind_of(&op) else {
            reply.result(Err(Fail::invalid(format!("unknown operation {op:?}"))));
            return Ok(promise);
        };
        self.txn.run(
            Box::new(move |t| {
                let args = decode_args(&op, &args)?;
                match kind {
                    OpKind::Read => ops::read(&op, &*t, args),
                    OpKind::Write => ops::write(&op, t, args),
                }
            }),
            Box::new(move |result| reply.result(result)),
        );
        Ok(promise)
    }

    #[napi]
    pub fn commit<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        self.finish(env, true)
    }

    #[napi]
    pub fn abort<'env>(&self, env: &'env Env) -> napi::Result<Object<'env>> {
        self.finish(env, false)
    }
}

impl NativeTxn {
    fn finish<'env>(&self, env: &'env Env, commit: bool) -> napi::Result<Object<'env>> {
        let (reply, promise) = promise::<Buffer>(env)?;
        self.txn.finish(commit, Box::new(move |result| reply.result(result)));
        Ok(promise)
    }
}
