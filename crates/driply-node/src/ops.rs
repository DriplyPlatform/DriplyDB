//! What each call does, in plain safe Rust: read the arguments, call the engine,
//! build the result as a value. Results use camelCase keys because they become
//! JavaScript objects as they are.

use crate::args::{Args, Fail, Result};
use driply_core::{
    now_ms, BackendKind, Checkpoint, Durability, Event, Info, KdfParams, Options, Read, Record, StateRead, StreamRead,
    Task, TaskStatus, WriteTxn,
};
use driply_memory::{Hit, Kind, MemoryRecord, Recall};
use driply_ql::{ExecOptions, Output};
use driply_types::Value;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Default and largest page for `scan` and `events` when the caller gives no limit.
const DEFAULT_LIMIT: usize = 100;

fn int(n: u64) -> Value {
    Value::Int(i64::try_from(n).unwrap_or(i64::MAX))
}

fn opt_int(n: Option<u64>) -> Value {
    n.map(int).unwrap_or(Value::Null)
}

fn opt_str(s: &Option<String>) -> Value {
    s.as_ref().map(|s| Value::Str(s.clone())).unwrap_or(Value::Null)
}

fn obj<const N: usize>(pairs: [(&str, Value); N]) -> Value {
    Value::Map(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn found<T>(item: Option<T>, f: impl FnOnce(&T) -> Value) -> Value {
    item.as_ref().map(f).unwrap_or(Value::Null)
}

fn clock(now: Option<u64>) -> u64 {
    now.unwrap_or_else(now_ms)
}

// --- results ------------------------------------------------------------------

fn record(r: &Record) -> Value {
    obj([("id", Value::Str(r.id.clone())), ("version", int(r.version)), ("value", r.value.clone())])
}

fn checkpoint(c: &Checkpoint) -> Value {
    obj([("agent", Value::Str(c.agent.clone())), ("version", int(c.version)), ("payload", c.payload.clone())])
}

fn task(t: &Task) -> Value {
    obj([
        ("id", Value::Str(t.id.clone())),
        ("version", int(t.version)),
        ("status", Value::Str(t.status.as_str().into())),
        ("fencingToken", int(t.fencing_token)),
        ("owner", opt_str(&t.owner)),
        ("leaseExpiresMs", int(t.lease_expires_ms)),
        ("payload", t.payload.clone()),
        ("intent", t.intent.clone()),
        ("outcome", t.outcome.clone()),
    ])
}

fn event(e: &Event) -> Value {
    obj([("seq", int(e.seq)), ("eventId", Value::Str(e.event_id.clone())), ("payload", e.payload.clone())])
}

fn strings(items: &[String]) -> Value {
    Value::List(items.iter().map(|s| Value::Str(s.clone())).collect())
}

pub fn info(i: &Info) -> Value {
    obj([
        ("formatVersion", int(i.format_version)),
        ("backend", Value::Str(i.backend.clone())),
        ("workspace", int(i.workspace)),
        ("catalogVersion", int(i.catalog_version)),
        ("logicalBytes", int(i.logical_bytes)),
        ("diskBytes", int(i.disk_bytes)),
        ("encrypted", Value::Bool(i.encrypted)),
        ("collections", strings(&i.collections)),
        ("streams", strings(&i.streams)),
    ])
}

fn query_output(out: &Output) -> Value {
    let rows = out
        .rows
        .iter()
        .map(|row| {
            obj([
                ("id", Value::Str(row.id.clone())),
                ("version", int(row.version)),
                ("fields", Value::Map(row.fields.clone())),
            ])
        })
        .collect();
    obj([("rows", Value::List(rows)), ("count", opt_int(out.count)), ("scanned", int(out.scanned))])
}

fn memory(m: &MemoryRecord) -> Value {
    obj([
        ("memoryId", Value::Str(m.memory_id.clone())),
        ("ownerId", Value::Str(m.owner_id.clone())),
        ("scope", Value::Str(m.scope.clone())),
        ("kind", Value::Str(m.kind.as_str().into())),
        ("content", Value::Str(m.content.clone())),
        ("contentRef", opt_str(&m.content_ref)),
        ("createdAt", int(m.created_at)),
        ("observedAt", int(m.observed_at)),
        ("expiresAt", opt_int(m.expires_at)),
        ("sourceRefs", strings(&m.source_refs)),
        ("confidence", Value::Float(m.confidence)),
        ("verificationStatus", Value::Str(m.verification_status.clone())),
        ("embeddingModelId", opt_str(&m.embedding_model_id)),
        ("version", int(m.version)),
    ])
}

fn recall(r: &Recall) -> Value {
    let hits = r
        .hits
        .iter()
        .map(|Hit { record, score }| obj([("score", Value::Float(*score)), ("record", memory(record))]))
        .collect();
    obj([
        ("hits", Value::List(hits)),
        ("scanned", int(r.scanned as u64)),
        ("scanTruncated", Value::Bool(r.scan_truncated)),
    ])
}

// --- arguments ----------------------------------------------------------------

/// Database options, as `open()` passes them. Returns the engine options (without
/// the key, which travels separately) and the key-derivation cost.
pub fn parse_options(mut f: Args) -> Result<(Options, KdfParams)> {
    let mut o = Options::default();
    if let Some(create) = f.opt_bool("create")? {
        o.create = create;
    }
    o.workspace = f.opt_u64("workspace")?;
    o.quota_bytes = f.opt_u64("quotaBytes")?;
    if let Some(name) = f.opt_str("backend")? {
        o.backend = BackendKind::parse(&name)?;
    }
    if let Some(name) = f.opt_str("durability")? {
        o.durability = match name.as_str() {
            "durable" => Durability::Durable,
            "nosync" => Durability::NoSync,
            other => return Err(Fail::invalid(format!("unknown durability {other:?} (durable, nosync)"))),
        };
    }
    if let Some(n) = f.opt_usize("cacheBytes")? {
        o.cache_bytes = n;
    }
    if let Some(n) = f.opt_usize("maxPendingWriters")? {
        o.max_pending_writers = n;
    }
    if let Some(n) = f.opt_u64("maxSizeBytes")? {
        o.max_size_bytes = n;
    }
    if let Some(verify) = f.opt_bool("verifyOnOpen")? {
        o.verify_on_open = verify;
    }
    if let Some(owner_only) = f.opt_bool("ownerOnly")? {
        o.owner_only = owner_only;
    }
    let mut kdf = KdfParams::default();
    if let Some(mut k) = f.opt_args("kdf")? {
        if let Some(n) = k.opt_u32("memoryKib")? {
            kdf.memory_kib = n;
        }
        if let Some(n) = k.opt_u32("iterations")? {
            kdf.iterations = n;
        }
        if let Some(n) = k.opt_u32("parallelism")? {
            kdf.parallelism = n;
        }
        k.finish()?;
    }
    f.finish()?;
    Ok((o, kdf))
}

fn limit(a: &mut Args) -> Result<usize> {
    Ok(a.opt_usize("limit")?.unwrap_or(DEFAULT_LIMIT))
}

fn query_args(a: &mut Args) -> Result<(String, BTreeMap<String, Value>, ExecOptions)> {
    let text = a.str("text")?;
    let params = a.opt_map("params")?.unwrap_or_default();
    let mut opts = ExecOptions::default();
    if let Some(n) = a.opt_usize("maxScanRows")? {
        opts.max_scan_rows = n;
    }
    if let Some(ms) = a.opt_u64("timeoutMs")? {
        opts.deadline = Instant::now().checked_add(Duration::from_millis(ms));
    }
    opts.allowed_collections = a.opt_strings("allowedCollections")?;
    Ok((text, params, opts))
}

fn memory_record(mut f: Args) -> Result<MemoryRecord> {
    let now = now_ms();
    let mut m = MemoryRecord::new(
        &f.str("memoryId")?,
        &f.str("ownerId")?,
        &f.str("scope")?,
        Kind::parse(&f.str("kind")?)?,
        &f.str("content")?,
        now,
    );
    m.content_ref = f.opt_str("contentRef")?;
    if let Some(t) = f.opt_u64("createdAt")? {
        m.created_at = t;
    }
    if let Some(t) = f.opt_u64("observedAt")? {
        m.observed_at = t;
    }
    m.expires_at = f.opt_u64("expiresAt")?;
    if let Some(refs) = f.opt_strings("sourceRefs")? {
        m.source_refs = refs;
    }
    if let Some(c) = f.opt_f64("confidence")? {
        m.confidence = c;
    }
    if let Some(s) = f.opt_str("verificationStatus")? {
        m.verification_status = s;
    }
    m.embedding_model_id = f.opt_str("embeddingModelId")?;
    // Accepted and ignored, so a record that was read can be written back as it is.
    let _ = f.take("version");
    f.finish()?;
    Ok(m)
}

// --- operations ---------------------------------------------------------------

/// Whether an operation reads or writes. Reads run on the shared read threads (or
/// inside a transaction); writes run on the database's writer thread (or inside a
/// transaction).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OpKind {
    Read,
    Write,
}

pub fn kind_of(op: &str) -> Option<OpKind> {
    Some(match op {
        "get" | "scan" | "query" | "explain" | "events" | "streamHead" | "consumerOffset" | "memory" | "recall"
        | "getCheckpoint" | "getTask" => OpKind::Read,
        "put" | "delete" | "append" | "ack" | "resetConsumer" | "trim" | "remember" | "forget" | "checkpoint"
        | "createTask" | "leaseTask" | "finishTask" | "reconcileTask" => OpKind::Write,
        _ => return None,
    })
}

pub fn read(op: &str, r: &dyn Read, mut a: Args) -> Result<Value> {
    let out = match op {
        "get" => {
            let (c, id) = (a.str("collection")?, a.str("id")?);
            a.finish()?;
            found(r.get(&c, &id)?, record)
        }
        "scan" => {
            let (c, after, limit) = (a.str("collection")?, a.opt_str("after")?, limit(&mut a)?);
            a.finish()?;
            Value::List(r.scan(&c, after.as_deref(), limit)?.iter().map(record).collect())
        }
        "query" => {
            let (text, params, opts) = query_args(&mut a)?;
            a.finish()?;
            query_output(&driply_ql::run(r, &text, &params, &opts)?)
        }
        "explain" => {
            let (text, params, opts) = query_args(&mut a)?;
            a.finish()?;
            Value::Str(driply_ql::explain(r, &driply_ql::parse(&text)?, &params, &opts)?)
        }
        "events" => {
            let (stream, consumer) = (a.str("stream")?, a.opt_str("consumer")?);
            let (after, limit) = (a.opt_u64("after")?.unwrap_or(0), limit(&mut a)?);
            a.finish()?;
            let events = match &consumer {
                None => r.events(&stream, after, limit)?,
                Some(consumer) => r.pending(&stream, consumer, limit)?,
            };
            obj([("events", Value::List(events.iter().map(event).collect())), ("head", int(r.stream_head(&stream)?))])
        }
        "streamHead" => {
            let stream = a.str("stream")?;
            a.finish()?;
            int(r.stream_head(&stream)?)
        }
        "consumerOffset" => {
            let (stream, consumer) = (a.str("stream")?, a.str("consumer")?);
            a.finish()?;
            int(r.consumer_offset(&stream, &consumer)?)
        }
        "memory" => {
            let id = a.str("memoryId")?;
            a.finish()?;
            found(driply_memory::get(r, &id)?, memory)
        }
        "recall" => {
            let (query, scope) = (a.str("query")?, a.str("scope")?);
            let (limit, now) = (a.opt_usize("limit")?.unwrap_or(10), a.opt_u64("nowMs")?);
            a.finish()?;
            recall(&driply_memory::recall(r, &query, &scope, limit, clock(now))?)
        }
        "getCheckpoint" => {
            let agent = a.str("agent")?;
            a.finish()?;
            found(r.checkpoint_get(&agent)?, checkpoint)
        }
        "getTask" => {
            let id = a.str("id")?;
            a.finish()?;
            found(r.task(&id)?, task)
        }
        other => return Err(Fail::invalid(format!("unknown read operation {other:?}"))),
    };
    Ok(out)
}

pub fn write(op: &str, t: &mut WriteTxn<'_>, mut a: Args) -> Result<Value> {
    let out = match op {
        "put" => {
            let (c, id, expected) = (a.str("collection")?, a.str("id")?, a.opt_u64("expectedVersion")?);
            let value = a.value("value");
            a.finish()?;
            int(match expected {
                None => t.put(&c, &id, &value)?,
                Some(version) => t.put_if(&c, &id, version, &value)?,
            })
        }
        "delete" => {
            let (c, id) = (a.str("collection")?, a.str("id")?);
            a.finish()?;
            Value::Bool(t.delete(&c, &id)?)
        }
        "append" => {
            let (stream, event_id, payload) = (a.str("stream")?, a.str("eventId")?, a.value("payload"));
            a.finish()?;
            let appended = t.append(&stream, &event_id, &payload)?;
            obj([("seq", int(appended.seq)), ("duplicate", Value::Bool(appended.duplicate))])
        }
        "ack" => {
            let (stream, consumer, seq) = (a.str("stream")?, a.str("consumer")?, a.u64("seq")?);
            a.finish()?;
            int(t.ack(&stream, &consumer, seq)?)
        }
        "resetConsumer" => {
            let (stream, consumer, seq) = (a.str("stream")?, a.str("consumer")?, a.u64("seq")?);
            a.finish()?;
            t.reset_consumer(&stream, &consumer, seq)?;
            Value::Null
        }
        "trim" => {
            let (stream, through, force) = (a.str("stream")?, a.u64("through")?, a.opt_bool("force")?);
            a.finish()?;
            int(t.trim(&stream, through, force.unwrap_or(false))? as u64)
        }
        "remember" => {
            let record = memory_record(a.opt_args("record")?.ok_or_else(|| Fail::invalid("remember: no record"))?)?;
            a.finish()?;
            int(driply_memory::remember(t, &record)?)
        }
        "forget" => {
            let id = a.str("memoryId")?;
            a.finish()?;
            Value::Bool(driply_memory::forget(t, &id)?)
        }
        "checkpoint" => {
            let (agent, expected, payload) =
                (a.str("agent")?, a.opt_u64("expectedVersion")?.unwrap_or(0), a.value("payload"));
            a.finish()?;
            int(t.checkpoint(&agent, expected, &payload)?)
        }
        "createTask" => {
            let (id, payload) = (a.str("id")?, a.value("payload"));
            a.finish()?;
            task(&t.task_create(&id, &payload)?)
        }
        "leaseTask" => {
            let (id, worker, ttl, now) = (a.str("id")?, a.str("worker")?, a.u64("ttlMs")?, a.opt_u64("nowMs")?);
            let intent = a.value("intent");
            a.finish()?;
            task(&t.task_lease(&id, &worker, ttl, clock(now), &intent)?)
        }
        "finishTask" => {
            let (id, token, status) = (a.str("id")?, a.u64("fencingToken")?, a.str("status")?);
            let outcome = a.value("outcome");
            a.finish()?;
            task(&t.task_finish(&id, token, TaskStatus::parse(&status)?, &outcome)?)
        }
        "reconcileTask" => {
            let (id, status, outcome) = (a.str("id")?, a.str("status")?, a.value("outcome"));
            a.finish()?;
            task(&t.task_reconcile(&id, TaskStatus::parse(&status)?, &outcome)?)
        }
        other => return Err(Fail::invalid(format!("unknown write operation {other:?}"))),
    };
    Ok(out)
}
