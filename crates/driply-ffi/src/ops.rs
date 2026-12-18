//! What each exported function does, in safe Rust. `abi.rs` turns the caller's
//! pointers into the plain arguments used here and writes the results back.

use crate::error::Fail;
use crate::json::{self, Fields};
use crate::registry::{self, DbShared, Entry};
use crate::txn::{Out, ReadJob, Txn, WriteJob};
use driply_core::{
    now_ms, BackendKind, Db, Durability, Encryption, KdfParams, KeySource, Options, StateRead, StreamRead, TaskStatus,
};
use driply_ql::{ExecOptions, Params};
use driply_types::{Error, Value};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Idle time after which an open transaction is rolled back when the caller passes 0.
pub(crate) const DEFAULT_TXN_TIMEOUT_MS: u64 = 60_000;

/// Where a data call runs: straight on the database (the call is its own
/// transaction) or inside a transaction the caller opened.
pub(crate) enum Target {
    Db(Arc<DbShared>),
    Txn(Arc<Txn>),
}

impl Target {
    pub fn of(handle: u64) -> Result<Target, Fail> {
        Ok(match registry::get(handle, "a database or transaction handle")? {
            Entry::Db(db) => Target::Db(db),
            Entry::Txn(txn) => Target::Txn(txn),
            Entry::Search(_) => {
                return Err(Fail::invalid(format!(
                    "handle {handle} is a search index; expected a database or transaction handle"
                )))
            }
        })
    }

    /// The database this target belongs to.
    pub(crate) fn shared(&self) -> &Arc<DbShared> {
        match self {
            Target::Db(db) => db,
            Target::Txn(txn) => &txn.db,
        }
    }

    pub(crate) fn read(&self, job: ReadJob) -> Result<Out, Fail> {
        match self {
            Target::Db(shared) => shared.with_db(|db| Ok(job(&db.read()?)?)),
            // Inside a transaction, reads see its own uncommitted writes.
            Target::Txn(txn) => txn.run(Box::new(move |t| job(&*t))),
        }
    }

    pub(crate) fn write(&self, job: WriteJob) -> Result<Out, Fail> {
        match self {
            Target::Db(shared) => shared.with_db(|db| Ok(db.update(job)?)),
            Target::Txn(txn) => txn.run(job),
        }
    }
}

fn found(j: Option<serde_json::Value>) -> Out {
    match j {
        Some(j) => Out::data(json::to_bytes(&j)),
        None => Out::default(),
    }
}

pub(crate) fn clock(now: u64) -> u64 {
    if now == 0 {
        now_ms()
    } else {
        now
    }
}

// --- database ---------------------------------------------------------------

fn parse_options(text: Option<&str>) -> Result<(Options, KdfParams), Error> {
    let mut f = Fields::parse("options", text)?;
    let mut o = Options::default();
    if let Some(create) = f.bool("create")? {
        o.create = create;
    }
    o.workspace = f.u64("workspace")?;
    o.quota_bytes = f.u64("quota_bytes")?;
    if let Some(name) = f.string("backend")? {
        o.backend = BackendKind::parse(&name)?;
    }
    if let Some(name) = f.string("durability")? {
        o.durability = match name.as_str() {
            "durable" => Durability::Durable,
            "nosync" => Durability::NoSync,
            other => return Err(Error::invalid(format!("unknown durability {other:?} (durable, nosync)"))),
        };
    }
    if let Some(n) = f.usize("cache_bytes")? {
        o.cache_bytes = n;
    }
    if let Some(n) = f.usize("max_pending_writers")? {
        o.max_pending_writers = n;
    }
    if let Some(n) = f.u64("max_size_bytes")? {
        o.max_size_bytes = n;
    }
    if let Some(verify) = f.bool("verify_on_open")? {
        o.verify_on_open = verify;
    }
    if let Some(owner_only) = f.bool("owner_only")? {
        o.owner_only = owner_only;
    }
    let mut kdf = KdfParams::default();
    if let Some(mut k) = f.object("kdf", "options.kdf")? {
        if let Some(n) = k.u32("memory_kib")? {
            kdf.memory_kib = n;
        }
        if let Some(n) = k.u32("iterations")? {
            kdf.iterations = n;
        }
        if let Some(n) = k.u32("parallelism")? {
            kdf.parallelism = n;
        }
        k.finish()?;
    }
    f.finish()?;
    Ok((o, kdf))
}

pub(crate) fn open(path: &str, options: Option<&str>, key: Option<KeySource>) -> Result<u64, Fail> {
    let (mut options, kdf) = parse_options(options)?;
    options.encryption = key.map(|key| Encryption { key, kdf });
    let quota = options.quota_bytes;
    let db = Db::open(path, options)?;
    Ok(registry::insert(Entry::Db(Arc::new(DbShared::new(db, kdf, quota)))))
}

pub(crate) fn close(handle: u64) -> Result<(), Fail> {
    registry::db(handle)?.close()?;
    registry::remove(handle);
    Ok(())
}

pub(crate) fn info(handle: u64) -> Result<Vec<u8>, Fail> {
    registry::db(handle)?.with_db(|db| Ok(json::to_bytes(&json::info(&db.info()?))))
}

/// How a backup copy is protected.
pub(crate) enum BackupKey {
    /// Like the source database.
    Same,
    /// With this key, or as plaintext when `None`.
    With(Option<KeySource>),
}

pub(crate) fn backup(handle: u64, dest: &str, key: BackupKey) -> Result<u64, Fail> {
    let shared = registry::db(handle)?;
    shared.with_db(|db| {
        Ok(match key {
            BackupKey::Same => db.backup(dest)?,
            BackupKey::With(key) => db.backup_with(dest, key.map(|key| Encryption { key, kdf: shared.kdf }))?,
        })
    })
}

// --- transactions -----------------------------------------------------------

pub(crate) fn txn_begin(db: u64, timeout_ms: u64) -> Result<u64, Fail> {
    let shared = registry::db(db)?;
    let timeout = Duration::from_millis(if timeout_ms == 0 { DEFAULT_TXN_TIMEOUT_MS } else { timeout_ms });
    let txn = Txn::begin(shared, timeout)?;
    Ok(registry::insert(Entry::Txn(Arc::new(txn))))
}

/// Commit or abort. The handle is gone afterwards, whatever the result.
pub(crate) fn txn_finish(handle: u64, commit: bool) -> Result<(), Fail> {
    let txn = registry::txn(handle)?;
    registry::remove(handle);
    txn.finish(commit)
}

// --- records ----------------------------------------------------------------

pub(crate) fn put(
    target: &Target,
    collection: String,
    id: String,
    expected: Option<u64>,
    value: Value,
) -> Result<u64, Fail> {
    let out = target.write(Box::new(move |t| {
        Ok(Out::num(match expected {
            None => t.put(&collection, &id, &value)?,
            Some(version) => t.put_if(&collection, &id, version, &value)?,
        }))
    }))?;
    Ok(out.num)
}

pub(crate) fn get(target: &Target, collection: String, id: String) -> Result<Out, Fail> {
    target.read(Box::new(move |r| Ok(found(r.get(&collection, &id)?.map(|rec| json::record(&rec))))))
}

pub(crate) fn delete(target: &Target, collection: String, id: String) -> Result<bool, Fail> {
    Ok(target.write(Box::new(move |t| Ok(Out::flag(t.delete(&collection, &id)?))))?.flag)
}

pub(crate) fn scan(target: &Target, collection: String, after: Option<String>, limit: u32) -> Result<Out, Fail> {
    target.read(Box::new(move |r| {
        let records = r.scan(&collection, after.as_deref(), limit as usize)?;
        let records: Vec<_> = records.iter().map(json::record).collect();
        Ok(Out::data(json::to_bytes(&json!({ "records": records }))))
    }))
}

/// Query parameters and options, shared by `query` and `explain`.
pub(crate) fn query_inputs(params: Option<&str>, options: Option<&str>) -> Result<(Params, ExecOptions), Fail> {
    let params = Fields::parse("query parameters", params)?.into_values()?;
    let mut f = Fields::parse("query options", options)?;
    let mut opts = ExecOptions::default();
    if let Some(n) = f.usize("max_scan_rows")? {
        opts.max_scan_rows = n;
    }
    if let Some(ms) = f.u64("timeout_ms")? {
        opts.deadline = Instant::now().checked_add(Duration::from_millis(ms));
    }
    opts.allowed_collections = f.strings("allowed_collections")?;
    f.finish()?;
    Ok((params, opts))
}

pub(crate) fn query(target: &Target, text: String, params: Option<&str>, options: Option<&str>) -> Result<Out, Fail> {
    let (params, opts) = query_inputs(params, options)?;
    target.read(Box::new(move |r| {
        let out = driply_ql::run(r, &text, &params, &opts)?;
        Ok(Out::data(json::to_bytes(&json::query_output(&out))))
    }))
}

// --- streams ----------------------------------------------------------------

pub(crate) fn stream_append(target: &Target, stream: String, event_id: String, payload: Value) -> Result<Out, Fail> {
    target.write(Box::new(move |t| {
        let appended = t.append(&stream, &event_id, &payload)?;
        Ok(Out { num: appended.seq, flag: appended.duplicate, data: None })
    }))
}

/// Events after `after`, or the ones `consumer` has not acknowledged when it is given.
pub(crate) fn stream_read(
    target: &Target,
    stream: String,
    consumer: Option<String>,
    after: u64,
    limit: u32,
) -> Result<Out, Fail> {
    target.read(Box::new(move |r| {
        let events = match &consumer {
            None => r.events(&stream, after, limit as usize)?,
            Some(consumer) => r.pending(&stream, consumer, limit as usize)?,
        };
        let events: Vec<_> = events.iter().map(json::event).collect();
        Ok(Out::data(json::to_bytes(&json!({ "events": events, "head": r.stream_head(&stream)? }))))
    }))
}

pub(crate) fn stream_ack(target: &Target, stream: String, consumer: String, seq: u64) -> Result<u64, Fail> {
    Ok(target.write(Box::new(move |t| Ok(Out::num(t.ack(&stream, &consumer, seq)?))))?.num)
}

// --- memory -----------------------------------------------------------------

pub(crate) fn memory_put(target: &Target, record: &str) -> Result<u64, Fail> {
    let record = json::parse_memory(record, now_ms())?;
    Ok(target.write(Box::new(move |t| Ok(Out::num(driply_memory::remember(t, &record)?))))?.num)
}

pub(crate) fn memory_get(target: &Target, memory_id: String) -> Result<Out, Fail> {
    target.read(Box::new(move |r| Ok(found(driply_memory::get(r, &memory_id)?.map(|m| json::memory(&m))))))
}

pub(crate) fn memory_forget(target: &Target, memory_id: String) -> Result<bool, Fail> {
    Ok(target.write(Box::new(move |t| Ok(Out::flag(driply_memory::forget(t, &memory_id)?))))?.flag)
}

pub(crate) fn memory_recall(target: &Target, query: String, scope: String, limit: u32, now: u64) -> Result<Out, Fail> {
    target.read(Box::new(move |r| {
        let recalled = driply_memory::recall(r, &query, &scope, limit as usize, clock(now))?;
        Ok(Out::data(json::to_bytes(&json::recall(&recalled))))
    }))
}

// --- agent state ------------------------------------------------------------

pub(crate) fn checkpoint_put(target: &Target, agent: String, expected: u64, payload: Value) -> Result<u64, Fail> {
    Ok(target.write(Box::new(move |t| Ok(Out::num(t.checkpoint(&agent, expected, &payload)?))))?.num)
}

pub(crate) fn checkpoint_get(target: &Target, agent: String) -> Result<Out, Fail> {
    target.read(Box::new(move |r| Ok(found(r.checkpoint_get(&agent)?.map(|c| json::checkpoint(&c))))))
}

pub(crate) fn task_get(target: &Target, id: String) -> Result<Out, Fail> {
    target.read(Box::new(move |r| Ok(found(r.task(&id)?.map(|t| json::task(&t))))))
}

pub(crate) fn task_create(target: &Target, id: String, payload: Value) -> Result<Out, Fail> {
    target.write(Box::new(move |t| Ok(found(Some(json::task(&t.task_create(&id, &payload)?))))))
}

pub(crate) fn task_lease(
    target: &Target,
    id: String,
    worker: String,
    ttl_ms: u64,
    now: u64,
    intent: Value,
) -> Result<Out, Fail> {
    target.write(Box::new(move |t| {
        Ok(found(Some(json::task(&t.task_lease(&id, &worker, ttl_ms, clock(now), &intent)?))))
    }))
}

/// `reconcile` settles a task whose outcome was `uncertain`; otherwise the caller
/// finishes a task it holds the lease of.
pub(crate) fn task_finish(
    target: &Target,
    id: String,
    fencing_token: Option<u64>,
    status: &str,
    outcome: Value,
) -> Result<Out, Fail> {
    let status = TaskStatus::parse(status)?;
    target.write(Box::new(move |t| {
        let task = match fencing_token {
            Some(token) => t.task_finish(&id, token, status, &outcome)?,
            None => t.task_reconcile(&id, status, &outcome)?,
        };
        Ok(found(Some(json::task(&task))))
    }))
}
