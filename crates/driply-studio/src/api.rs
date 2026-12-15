//! The JSON API behind the page. Every function here only reads.
//!
//! Each call takes the request's query parameters and returns JSON, or an error
//! that becomes an HTTP status. Limits (rows per page, rows per query result,
//! query time, value sizes) are applied here; the HTTP layer adds the response
//! size cap and an overall timeout.

use crate::catalog;
use crate::values::{from_plain_json, typed, Budget};
use driply_core::{Db, Error, Read, Result, StateRead, StreamRead, Task};
use driply_memory::MemoryRecord;
use driply_ql::{ExecOptions, Params};
use serde_json::{json, Value as Json};
use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

/// Bounds on every request.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Rows in one page of records, events, memories, checkpoints or tasks.
    pub page_default: usize,
    pub page_max: usize,
    /// Rows of a query result sent to the page (the query itself may read more).
    pub query_rows: usize,
    /// Records a query may read before it is refused (`ExecOptions::max_scan_rows`).
    pub query_scan_rows: usize,
    /// Time a query may run before it is cancelled (`ExecOptions::deadline`).
    pub query_time: Duration,
    /// Time any request may take before the server answers 503.
    pub request_time: Duration,
    /// Largest response body in bytes.
    pub response_bytes: usize,
    /// Records counted per collection on the overview before showing "N+".
    pub count_cap: usize,
    /// Longest query text accepted.
    pub query_text_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            page_default: 50,
            page_max: 500,
            query_rows: 1_000,
            query_scan_rows: ExecOptions::default().max_scan_rows,
            query_time: Duration::from_secs(5),
            request_time: Duration::from_secs(15),
            response_bytes: 8 * 1024 * 1024,
            count_cap: 10_000,
            query_text_bytes: 8 * 1024,
        }
    }
}

pub type Args = HashMap<String, String>;

fn param<'a>(p: &'a Args, name: &str) -> Option<&'a str> {
    p.get(name).map(String::as_str).filter(|s| !s.is_empty())
}

fn required<'a>(p: &'a Args, name: &str) -> Result<&'a str> {
    param(p, name).ok_or_else(|| Error::invalid(format!("missing parameter {name:?}")))
}

fn number(p: &Args, name: &str, default: u64) -> Result<u64> {
    match param(p, name) {
        None => Ok(default),
        Some(s) => s.parse().map_err(|_| Error::invalid(format!("{name} must be a non-negative integer"))),
    }
}

fn page_size(p: &Args, l: &Limits) -> Result<usize> {
    let n = number(p, "limit", l.page_default as u64)? as usize;
    Ok(n.clamp(1, l.page_max))
}

/// Dispatch one API path. `path` is what follows `/api/`.
pub fn handle(db: &Db, path: &str, p: &Args, l: &Limits, file: &str) -> Result<Json> {
    match path {
        "info" => info(db, file, l),
        "overview" => overview(db, l),
        "records" => records(db, p, l),
        "record" => record(db, p),
        "query" => query(db, p, l),
        "explain" => explain(db, p, l),
        "memory" => memory(db, p, l),
        "recall" => recall(db, p, l),
        "streams" => streams(db, l),
        "events" => events(db, p, l),
        "checkpoints" => checkpoints(db, p, l),
        "tasks" => tasks(db, p, l),
        _ => Err(Error::invalid(format!("no such API endpoint: {path:?}"))),
    }
}

/// Every endpoint name, for the tests and the 404 message.
pub const ENDPOINTS: &[&str] = &[
    "info",
    "overview",
    "records",
    "record",
    "query",
    "explain",
    "memory",
    "recall",
    "streams",
    "events",
    "checkpoints",
    "tasks",
];

fn info(db: &Db, file: &str, l: &Limits) -> Result<Json> {
    let i = db.info()?;
    Ok(json!({
        "file": file,
        "backend": i.backend,
        "format_version": i.format_version,
        "workspace": i.workspace,
        "catalog_version": i.catalog_version,
        "logical_bytes": i.logical_bytes,
        "disk_bytes": i.disk_bytes,
        "encrypted": i.encrypted,
        "read_only": true,
        "collections": i.collections.len(),
        "streams": i.streams.len(),
        "studio_version": env!("CARGO_PKG_VERSION"),
        "limits": {
            "page_max": l.page_max,
            "query_rows": l.query_rows,
            "query_scan_rows": l.query_scan_rows,
            "query_time_ms": l.query_time.as_millis() as u64,
            "request_time_ms": l.request_time.as_millis() as u64,
            "response_bytes": l.response_bytes,
        },
    }))
}

fn overview(db: &Db, l: &Limits) -> Result<Json> {
    let r = db.read()?;
    let mut collections = Vec::new();
    for name in r.collections()? {
        let (count, more) = catalog::count_records(&r, &name, l.count_cap)?;
        collections.push(json!({
            "name": name,
            "records": count,
            "more": more,
            "memory": name == driply_memory::COLLECTION,
        }));
    }
    let mut streams = Vec::new();
    for name in r.streams()? {
        streams.push(json!({ "name": name, "head": r.stream_head(&name)? }));
    }
    let (checkpoints, cmore) = catalog::count_checkpoints(&r, l.count_cap)?;
    let (tasks, tmore) = catalog::count_tasks(&r, l.count_cap)?;
    let (memories, mmore) = catalog::count_records(&r, driply_memory::COLLECTION, l.count_cap)?;
    Ok(json!({
        "workspaces": [{
            "id": r.workspace(),
            "collections": collections,
            "streams": streams,
            "checkpoints": { "count": checkpoints, "more": cmore },
            "tasks": { "count": tasks, "more": tmore },
            "memories": { "count": memories, "more": mmore },
        }],
        "count_cap": l.count_cap,
    }))
}

fn records(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let collection = required(p, "collection")?;
    let limit = page_size(p, l)?;
    let r = db.read()?;
    // One extra row tells whether another page exists.
    let mut rows = r.scan(collection, param(p, "after"), limit + 1)?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    Ok(json!({
        "collection": collection,
        "exists": r.collection_exists(collection)?,
        "rows": rows.iter().map(|rec| json!({
            "id": rec.id, "version": rec.version, "value": typed(&rec.value, Budget::PREVIEW),
        })).collect::<Vec<_>>(),
        "next": if more { rows.last().map(|x| json!(x.id)) } else { None }.unwrap_or(Json::Null),
    }))
}

fn record(db: &Db, p: &Args) -> Result<Json> {
    let collection = required(p, "collection")?;
    let id = required(p, "id")?;
    let budget = if param(p, "full") == Some("1") { Budget::FULL } else { Budget::RECORD };
    match db.read()?.get(collection, id)? {
        None => Ok(json!({ "found": false, "collection": collection, "id": id })),
        Some(rec) => Ok(json!({
            "found": true, "collection": collection, "id": rec.id, "version": rec.version,
            "value": typed(&rec.value, budget), "full": param(p, "full") == Some("1"),
        })),
    }
}

fn query_inputs(p: &Args, l: &Limits) -> Result<(String, Params, ExecOptions)> {
    let text = required(p, "q")?;
    if text.len() > l.query_text_bytes {
        return Err(Error::invalid(format!("query text is longer than {} bytes", l.query_text_bytes)));
    }
    let params = match param(p, "params") {
        None => Params::new(),
        Some(raw) => match serde_json::from_str::<Json>(raw) {
            Ok(Json::Object(m)) => {
                m.into_iter().map(|(k, v)| Ok((k, from_plain_json(v)?))).collect::<Result<Params>>()?
            }
            _ => return Err(Error::invalid("parameters must be a JSON object, like {\"min\": 21}")),
        },
    };
    let opts = ExecOptions {
        max_scan_rows: l.query_scan_rows,
        deadline: Some(Instant::now() + l.query_time),
        allowed_collections: None,
    };
    Ok((text.to_string(), params, opts))
}

fn query(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let (text, params, opts) = query_inputs(p, l)?;
    let started = Instant::now();
    let out = driply_ql::run(&db.read()?, &text, &params, &opts)?;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    if let Some(n) = out.count {
        return Ok(json!({ "count": n, "scanned": out.scanned, "elapsed_ms": elapsed_ms }));
    }
    let total = out.rows.len();
    let shown = &out.rows[..total.min(l.query_rows)];
    // Columns in first-seen order. Fields of one row are sorted by name already.
    let mut columns: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();
    for row in shown {
        for k in row.fields.keys() {
            if seen.insert(k.clone()) {
                columns.push(k.clone());
            }
        }
    }
    Ok(json!({
        "columns": columns,
        "rows": shown.iter().map(|row| json!({
            "id": row.id,
            "version": row.version,
            "fields": row.fields.iter().map(|(k, v)| (k.clone(), typed(v, Budget::PREVIEW))).collect::<serde_json::Map<_, _>>(),
        })).collect::<Vec<_>>(),
        "total_rows": total,
        "truncated": total > shown.len(),
        "scanned": out.scanned,
        "elapsed_ms": elapsed_ms,
    }))
}

fn explain(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let (text, params, opts) = query_inputs(p, l)?;
    let parsed = driply_ql::parse(&text)?;
    let plan = driply_ql::explain(&db.read()?, &parsed, &params, &opts)?;
    Ok(json!({ "plan": plan }))
}

fn memory_json(m: &MemoryRecord, b: Budget) -> Json {
    let content = typed(&driply_core::Value::Str(m.content.clone()), b);
    json!({
        "memory_id": m.memory_id, "owner_id": m.owner_id, "scope": m.scope, "kind": m.kind.as_str(),
        "content": content, "content_ref": m.content_ref,
        "created_at": m.created_at, "observed_at": m.observed_at, "expires_at": m.expires_at,
        "source_refs": m.source_refs, "confidence": m.confidence,
        "verification_status": m.verification_status, "embedding_model_id": m.embedding_model_id,
        "version": m.version,
    })
}

fn memory(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let limit = page_size(p, l)?;
    let r = db.read()?;
    let mut page = r.scan(driply_memory::COLLECTION, param(p, "after"), limit + 1)?;
    let more = page.len() > limit;
    page.truncate(limit);
    let mut rows = Vec::new();
    for rec in &page {
        // Decoded through driply-memory so the fields mean what recall means by them.
        match driply_memory::get(&r, &rec.id) {
            Ok(Some(m)) => rows.push(memory_json(&m, Budget::RECORD)),
            Ok(None) => {}
            Err(e) => rows.push(json!({ "memory_id": rec.id, "error": e.to_string() })),
        }
    }
    Ok(json!({
        "rows": rows,
        "next": if more { page.last().map(|x| json!(x.id)) } else { None }.unwrap_or(Json::Null),
    }))
}

fn recall(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let scope = required(p, "scope")?;
    let q = param(p, "q").unwrap_or("");
    let limit = (number(p, "limit", 10)? as usize).clamp(1, l.page_max);
    let started = Instant::now();
    let r = driply_memory::recall(&db.read()?, q, scope, limit, driply_core::now_ms())?;
    Ok(json!({
        "hits": r.hits.iter().map(|h| json!({ "score": h.score, "memory": memory_json(&h.record, Budget::RECORD) })).collect::<Vec<_>>(),
        "scanned": r.scanned,
        "scan_truncated": r.scan_truncated,
        "elapsed_ms": started.elapsed().as_secs_f64() * 1000.0,
    }))
}

fn streams(db: &Db, l: &Limits) -> Result<Json> {
    let r = db.read()?;
    let mut out = Vec::new();
    for name in r.streams()? {
        let head = r.stream_head(&name)?;
        let first = r.events(&name, 0, 1)?.first().map(|e| e.seq);
        let consumers = catalog::consumers(&r, &name, l.page_max)?
            .into_iter()
            .map(|(c, offset)| json!({ "name": c, "offset": offset, "lag": head.saturating_sub(offset) }))
            .collect::<Vec<_>>();
        out.push(json!({ "name": name, "head": head, "first": first, "consumers": consumers }));
    }
    Ok(json!({ "streams": out }))
}

fn events(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let stream = required(p, "stream")?;
    let after = number(p, "after", 0)?;
    let limit = page_size(p, l)?;
    let r = db.read()?;
    let mut evs = r.events(stream, after, limit + 1)?;
    let more = evs.len() > limit;
    evs.truncate(limit);
    Ok(json!({
        "stream": stream,
        "head": r.stream_head(stream)?,
        "events": evs.iter().map(|e| json!({
            "seq": e.seq, "event_id": e.event_id, "payload": typed(&e.payload, Budget::PREVIEW),
        })).collect::<Vec<_>>(),
        "next": if more { evs.last().map(|e| json!(e.seq)) } else { None }.unwrap_or(Json::Null),
    }))
}

fn checkpoints(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let limit = page_size(p, l)?;
    let r = db.read()?;
    let mut agents = catalog::checkpoint_agents(&r, param(p, "after"), limit + 1)?;
    let more = agents.len() > limit;
    agents.truncate(limit);
    let mut rows = Vec::new();
    for agent in &agents {
        if let Some(c) = r.checkpoint_get(agent)? {
            rows.push(json!({ "agent": c.agent, "version": c.version, "payload": typed(&c.payload, Budget::PREVIEW) }));
        }
    }
    Ok(json!({
        "rows": rows,
        "next": if more { agents.last().map(|a| json!(a)) } else { None }.unwrap_or(Json::Null),
    }))
}

fn task_json(t: &Task, now: u64) -> Json {
    let leased = t.status == driply_core::TaskStatus::Leased;
    json!({
        "id": t.id, "version": t.version, "status": t.status.as_str(),
        "holder": t.owner, "fencing_token": t.fencing_token, "lease_expires_ms": t.lease_expires_ms,
        "lease_expired": leased && now >= t.lease_expires_ms,
        "payload": typed(&t.payload, Budget::PREVIEW),
        "intent": typed(&t.intent, Budget::PREVIEW),
        "outcome": typed(&t.outcome, Budget::PREVIEW),
    })
}

fn tasks(db: &Db, p: &Args, l: &Limits) -> Result<Json> {
    let limit = page_size(p, l)?;
    let r = db.read()?;
    let mut ids = catalog::task_ids(&r, param(p, "after"), limit + 1)?;
    let more = ids.len() > limit;
    ids.truncate(limit);
    let now = driply_core::now_ms();
    let mut rows = Vec::new();
    for id in &ids {
        if let Some(t) = r.task(id)? {
            rows.push(task_json(&t, now));
        }
    }
    Ok(json!({
        "rows": rows,
        "now_ms": now,
        "next": if more { ids.last().map(|a| json!(a)) } else { None }.unwrap_or(Json::Null),
    }))
}
