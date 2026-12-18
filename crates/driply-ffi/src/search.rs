//! Search indexes, search documents, embedded memories, fused recall and context
//! (ABI minor version 2; ADR 0007 amendment, ADR 0008).
//!
//! A search index gets its own handle. It belongs to one database handle and follows
//! that database's change feed (opening it turns the feed on). The caller supplies
//! every embedding: there is no model inside Driply.
//!
//! The `access` a caller passes with a search is the caller's own statement of who is
//! asking. Inside one process it is not a security boundary (threat model,
//! assumption 1); a server fills it in from an authenticated identity.

use crate::error::Fail;
use crate::json::{self, Fields};
use crate::ops::{clock, Target};
use crate::registry::{self, DbShared, Entry};
use crate::txn::Out;
use driply_core::now_ms;
use driply_memory::{ContextRequest, Retrieval};
use driply_search::{
    get_document, put_document, Access, Chunk, Document, KeywordEngine, Lag, SearchConfig, SearchIndex, SearchRequest,
    SyncReport, VectorConfig, VectorEngine, Watermark,
};
use driply_types::{Error, Result};
use serde_json::{json, Value as Json};
use std::sync::Arc;

/// An open search index and the database it follows.
pub(crate) struct SearchShared {
    pub db: Arc<DbShared>,
    pub index: Arc<SearchIndex>,
}

// --- JSON in ------------------------------------------------------------------

/// A list of finite numbers, as 32-bit floats.
fn vector(what: &str, j: Json) -> Result<Vec<f32>> {
    let bad = || Error::invalid(format!("{what} must be a list of finite numbers"));
    let Json::Array(items) = j else { return Err(bad()) };
    items
        .into_iter()
        .map(|x| {
            let f = x.as_f64().ok_or_else(bad)? as f32;
            if f.is_finite() {
                Ok(f)
            } else {
                Err(bad())
            }
        })
        .collect()
}

fn opt_vector(f: &mut Fields, key: &str) -> Result<Option<Vec<f32>>> {
    f.take(key).map(|j| vector(key, j)).transpose()
}

pub(crate) fn parse_vector(text: &str) -> Result<Vec<f32>> {
    let j: Json = serde_json::from_str(text).map_err(|e| Error::invalid(format!("embedding_json: {e}")))?;
    vector("embedding_json", j)
}

fn vector_config(mut v: Fields) -> Result<(String, usize)> {
    let model = v.required_string("model")?;
    let dimensions = v.usize("dimensions")?.ok_or_else(|| Error::invalid("vector: \"dimensions\" is required"))?;
    if dimensions == 0 {
        return Err(Error::invalid("vector: \"dimensions\" must be at least 1"));
    }
    if let Some(engine) = v.string("engine")? {
        if engine != "exact" {
            return Err(Error::invalid(format!(
                "vector: engine {engine:?} is not built into this library (only \"exact\")"
            )));
        }
    }
    v.finish()?;
    Ok((model, dimensions))
}

/// `{"collections": [...], "keyword": "basic"|"none", "vector": {"model", "dimensions"}}`
/// for documents, or `{"memory": {"model", "dimensions"}}` for memories; both take
/// `name`, `dir`, `feed_consumer`, `enable_change_feed`, `batch_size`.
pub(crate) fn parse_search_config(text: &str) -> Result<SearchConfig> {
    let mut f = Fields::parse("search config", Some(text))?;
    let memory = f.object("memory", "memory")?;
    let collections = f.strings("collections")?;
    let mut config = match (memory, collections) {
        (Some(m), None) => {
            let (model, dimensions) = vector_config(m)?;
            if f.take("keyword").is_some() || f.take("vector").is_some() {
                return Err(Error::invalid("search config: a memory index takes no \"keyword\" or \"vector\""));
            }
            driply_memory::memory_index_config(&model, dimensions)
        }
        (None, Some(collections)) => {
            let mut c = SearchConfig::new(collections);
            c.keyword = match f.string("keyword")?.as_deref() {
                None | Some("basic") => KeywordEngine::Basic,
                Some("none") => KeywordEngine::None,
                Some(other) => {
                    return Err(Error::invalid(format!(
                        "search config: keyword {other:?} is not built into this library (\"basic\" or \"none\")"
                    )))
                }
            };
            if let Some(v) = f.object("vector", "vector")? {
                let (model, dimensions) = vector_config(v)?;
                c.vector = Some(VectorConfig { engine: VectorEngine::Exact, model, dimensions });
            }
            c
        }
        (Some(_), Some(_)) => {
            return Err(Error::invalid("search config: give \"collections\" or \"memory\", not both"))
        }
        (None, None) => return Err(Error::invalid("search config: \"collections\" or \"memory\" is required")),
    };
    if let Some(name) = f.string("name")? {
        config.name = name;
    }
    config.dir = f.string("dir")?.map(Into::into);
    if let Some(b) = f.bool("feed_consumer")? {
        config.feed_consumer = b;
    }
    if let Some(b) = f.bool("enable_change_feed")? {
        config.enable_change_feed = b;
    }
    if let Some(n) = f.usize("batch_size")? {
        config.batch_size = n;
    }
    f.finish()?;
    Ok(config)
}

/// `{"principals": [...], "collections": [...]}`; absent: everything.
fn access(f: &mut Fields) -> Result<Access> {
    let Some(mut a) = f.object("access", "access")? else { return Ok(Access::all()) };
    let access = Access { principals: a.strings("principals")?, collections: a.strings("collections")? };
    a.finish()?;
    Ok(access)
}

fn parse_request(text: &str) -> Result<(SearchRequest, Access)> {
    let mut f = Fields::parse("search request", Some(text))?;
    let text = f.string("text")?;
    let vector = opt_vector(&mut f, "vector")?;
    let limit = f.usize("limit")?.unwrap_or(10);
    let mut request = match (text, vector) {
        (Some(t), Some(v)) => SearchRequest::hybrid(&t, v, limit),
        (Some(t), None) => SearchRequest::keyword(&t, limit),
        (None, Some(v)) => SearchRequest::vector(v, limit),
        (None, None) => return Err(Error::invalid("search request: \"text\", \"vector\" or both are required")),
    };
    request.collections = f.strings("collections")?;
    if let Some(s) = f.bool("strict")? {
        request.strict = s;
    }
    if let Some(n) = f.usize("oversample")? {
        request.oversample = n;
    }
    let access = access(&mut f)?;
    f.finish()?;
    Ok((request, access))
}

/// A document in the shape `driply_document_put` takes.
pub(crate) fn parse_document(text: &str) -> Result<Document> {
    let mut f = Fields::parse("document", Some(text))?;
    let mut d = Document::new(&f.required_string("id")?, &f.string("text")?.unwrap_or_default());
    d.acl = f.strings("acl")?.unwrap_or_default();
    d.canonical_uri = f.string("uri")?;
    d.content_hash = f.string("hash")?;
    d.language = f.string("lang")?;
    d.text_ref = f.string("text_ref")?;
    d.fetched_at = f.u64("fetched_at")?;
    d.embedding_model = f.string("model")?;
    if let Some(chunks) = f.take("chunks") {
        let Json::Array(items) = chunks else { return Err(Error::invalid("document: \"chunks\" must be a list")) };
        for item in items {
            let Json::Object(map) = item else {
                return Err(Error::invalid("document: each chunk must be {\"start\", \"end\", \"vector\"}"));
            };
            let mut c = Fields::from_map("chunk", map);
            let start = c.u32("start")?.ok_or_else(|| Error::invalid("chunk: \"start\" is required"))?;
            let end = c.u32("end")?.ok_or_else(|| Error::invalid("chunk: \"end\" is required"))?;
            let vector =
                opt_vector(&mut c, "vector")?.ok_or_else(|| Error::invalid("chunk: \"vector\" is required"))?;
            c.finish()?;
            d.chunks.push(Chunk { start, end, vector });
        }
    }
    if let Some(meta) = f.take("meta") {
        d.metadata = json::from_json(meta)?;
    }
    let _ = f.take("revision"); // accepted, so a document that was read can be written back
    f.finish()?;
    Ok(d)
}

// --- JSON out -----------------------------------------------------------------

fn watermark(w: Watermark) -> Json {
    match w {
        Watermark::Rebuilding => json!("rebuilding"),
        Watermark::At { seq, .. } => json!(seq),
    }
}

fn lag(l: &Lag) -> Json {
    json!({ "events_behind": l.events_behind, "rebuilding": l.rebuilding, "caught_up": l.is_caught_up() })
}

fn report(r: &SyncReport) -> Json {
    json!({
        "events": r.events, "upserts": r.upserts, "deletes": r.deletes, "skipped": r.skipped,
        "rebuilt_parts": r.rebuilt_parts, "lag": lag(&r.lag),
    })
}

/// A document; chunk vectors only with `vectors` (they can be large).
pub(crate) fn document(d: &Document, vectors: bool) -> Json {
    let chunks: Vec<Json> = d
        .chunks
        .iter()
        .map(|c| {
            if vectors {
                json!({ "start": c.start, "end": c.end, "vector": c.vector })
            } else {
                json!({ "start": c.start, "end": c.end })
            }
        })
        .collect();
    json!({
        "id": d.id, "text": d.text, "acl": d.acl, "uri": d.canonical_uri, "hash": d.content_hash,
        "lang": d.language, "text_ref": d.text_ref, "fetched_at": d.fetched_at, "model": d.embedding_model,
        "chunks": chunks, "meta": json::to_json(&d.metadata), "revision": d.revision,
    })
}

// --- operations ---------------------------------------------------------------

pub(crate) fn search_open(db: u64, config: &str) -> std::result::Result<u64, Fail> {
    let shared = registry::db(db)?;
    let config = parse_search_config(config)?;
    let index = shared.with_db(|d| Ok(SearchIndex::open(d, config)?))?;
    Ok(registry::insert(Entry::Search(Arc::new(SearchShared { db: shared, index: Arc::new(index) }))))
}

pub(crate) fn search_close(handle: u64) -> std::result::Result<(), Fail> {
    registry::search(handle)?;
    registry::remove(handle);
    Ok(())
}

pub(crate) fn search_sync(handle: u64, rebuild: bool) -> std::result::Result<Vec<u8>, Fail> {
    let s = registry::search(handle)?;
    s.db.with_db(|db| {
        let r = if rebuild { s.index.rebuild(db)? } else { s.index.sync(db)? };
        Ok(json::to_bytes(&report(&r)))
    })
}

pub(crate) fn search_flush(handle: u64) -> std::result::Result<(), Fail> {
    let s = registry::search(handle)?;
    s.db.with_db(|db| Ok(s.index.flush(db)?))
}

pub(crate) fn search_status(handle: u64) -> std::result::Result<Vec<u8>, Fail> {
    let s = registry::search(handle)?;
    s.db.with_db(|db| {
        let st = s.index.status(db)?;
        let part = |p: &driply_search::PartStatus| {
            json!({
                "engine": p.engine, "searchable": watermark(p.searchable), "durable": watermark(p.durable),
                "docs": p.stats.docs, "entries": p.stats.entries, "disk_bytes": p.stats.disk_bytes,
            })
        };
        Ok(json::to_bytes(&json!({
            "name": s.index.config().name, "head": st.head, "storage": st.storage, "lag": lag(&st.lag),
            "keyword": st.keyword.as_ref().map(part), "vector": st.vector.as_ref().map(part),
        })))
    })
}

/// The index's database must be the target's.
fn same_database(s: &SearchShared, target: &Target) -> std::result::Result<(), Fail> {
    if Arc::ptr_eq(&s.db, target.shared()) {
        Ok(())
    } else {
        Err(Fail::invalid("the search index belongs to another database handle than the target"))
    }
}

pub(crate) fn search(handle: u64, target: u64, request: &str) -> std::result::Result<Vec<u8>, Fail> {
    let s = registry::search(handle)?;
    let (request, access) = parse_request(request)?;
    let encode = |r: driply_search::SearchResponse| {
        let hits: Vec<Json> = r
            .hits
            .iter()
            .map(|h| {
                json!({
                    "collection": h.collection, "id": h.document.id, "score": h.score,
                    "keyword_rank": h.keyword_rank, "vector_rank": h.vector_rank,
                    "chunk": h.chunk.map(|c| json!({ "index": c.index, "start": c.start, "end": c.end })),
                    "document": document(&h.document, false),
                })
            })
            .collect();
        let d = r.diagnostics;
        json::to_bytes(&json!({
            "hits": hits, "lag": lag(&r.lag),
            "diagnostics": {
                "keyword_candidates": d.keyword_candidates, "vector_candidates": d.vector_candidates,
                "dropped_deleted": d.dropped_deleted, "dropped_stale": d.dropped_stale,
                "dropped_forbidden": d.dropped_forbidden, "rounds": d.rounds,
            },
        }))
    };
    if target == 0 {
        return s.db.with_db(|db| Ok(encode(s.index.search(db, &request, &access)?)));
    }
    let target = Target::of(target)?;
    same_database(&s, &target)?;
    let index = s.index.clone();
    let out = target.read(Box::new(move |r| Ok(Out::data(encode(index.search_in(r, &request, &access)?)))))?;
    Ok(out.data.unwrap_or_default())
}

pub(crate) fn document_put(target: &Target, collection: String, doc: &str) -> std::result::Result<u64, Fail> {
    let doc = parse_document(doc)?;
    Ok(target.write(Box::new(move |t| Ok(Out::num(put_document(t, &collection, &doc, now_ms())?))))?.num)
}

pub(crate) fn document_get(target: &Target, collection: String, id: String) -> std::result::Result<Out, Fail> {
    target.read(Box::new(move |r| {
        Ok(match get_document(r, &collection, &id)? {
            Some(d) => Out::data(json::to_bytes(&document(&d, true))),
            None => Out::default(),
        })
    }))
}

pub(crate) fn document_delete(target: &Target, collection: String, id: String) -> std::result::Result<bool, Fail> {
    Ok(target.write(Box::new(move |t| Ok(Out::flag(driply_search::delete_document(t, &collection, &id, 0)?))))?.flag)
}

pub(crate) fn memory_put_embedded(target: &Target, record: &str, embedding: &str) -> std::result::Result<u64, Fail> {
    let record = json::parse_memory(record, now_ms())?;
    let embedding = parse_vector(embedding)?;
    Ok(target
        .write(Box::new(move |t| {
            Ok(Out::num(driply_memory::remember_embedded(t, &record, &embedding, record.observed_at)?))
        }))?
        .num)
}

/// What the fused recall and the context functions share: the index (0: none), the
/// query vector and the number of recent candidates.
struct Sources {
    index: Option<Arc<SearchIndex>>,
    vector: Option<Vec<f32>>,
    recent: usize,
}

fn sources(target: &Target, index: u64, f: &mut Fields) -> std::result::Result<Sources, Fail> {
    let vector = opt_vector(f, "vector")?;
    let recent = f.usize("recent")?.unwrap_or(0);
    let index = match (index, &vector) {
        (0, None) => None,
        (0, Some(_)) => return Err(Fail::invalid("a \"vector\" was given but no search index handle")),
        (h, None) => {
            // Checked anyway, so a wrong handle is reported rather than ignored.
            let s = registry::search(h)?;
            same_database(&s, target)?;
            return Err(Fail::invalid("a search index handle was given but no \"vector\" to search it with"));
        }
        (h, Some(_)) => {
            let s = registry::search(h)?;
            same_database(&s, target)?;
            Some(s.index.clone())
        }
    };
    Ok(Sources { index, vector, recent })
}

impl Sources {
    fn retrieval(&self) -> Retrieval<'_> {
        Retrieval {
            vector: match (&self.index, &self.vector) {
                (Some(i), Some(v)) => Some((i.as_ref(), v.as_slice())),
                _ => None,
            },
            recent: self.recent,
        }
    }
}

pub(crate) fn memory_recall_with(target: &Target, index: u64, request: &str) -> std::result::Result<Out, Fail> {
    let mut f = Fields::parse("recall request", Some(request))?;
    let query = f.string("query")?.unwrap_or_default();
    let scope = f.required_string("scope")?;
    let limit = f.usize("limit")?.unwrap_or(10);
    let now = clock(f.u64("now_ms")?.unwrap_or(0));
    let src = sources(target, index, &mut f)?;
    f.finish()?;
    target.read(Box::new(move |r| {
        let recalled = driply_memory::recall_with(r, &query, &scope, limit, now, &src.retrieval())?;
        Ok(Out::data(json::to_bytes(&json::recall(&recalled))))
    }))
}

pub(crate) fn memory_context(target: &Target, index: u64, request: &str) -> std::result::Result<Out, Fail> {
    let mut f = Fields::parse("context request", Some(request))?;
    let request = ContextRequest {
        query: f.string("query")?.unwrap_or_default(),
        scope: f.required_string("scope")?,
        now_ms: clock(f.u64("now_ms")?.unwrap_or(0)),
        max_items: f.usize("max_items")?.unwrap_or(50),
    };
    let budget =
        f.usize("budget_tokens")?.ok_or_else(|| Error::invalid("context request: \"budget_tokens\" is required"))?;
    let src = sources(target, index, &mut f)?;
    f.finish()?;
    target.read(Box::new(move |r| {
        let c = driply_memory::context_with(r, &request, budget, &src.retrieval())?;
        let items: Vec<Json> = c
            .items
            .iter()
            .map(|i| {
                json!({
                    "memory_id": i.memory_id, "content": i.content, "truncated": i.truncated,
                    "estimated_tokens": i.estimated_tokens, "score": i.score, "kind": i.kind.as_str(),
                    "source_refs": i.source_refs, "confidence": i.confidence,
                    "verification_status": i.verification_status, "observed_at": i.observed_at,
                })
            })
            .collect();
        Ok(Out::data(json::to_bytes(&json!({
            "items": items, "budget_tokens": c.budget_tokens, "estimated_tokens_used": c.estimated_tokens_used,
            "tokens_are_estimates": c.tokens_are_estimates, "omitted_for_budget": c.omitted_for_budget,
            "duplicates_removed": c.duplicates_removed, "scan_truncated": c.scan_truncated,
            "index_lag": c.index_lag.as_ref().map(lag),
        }))))
    }))
}

pub(crate) fn lag_json(l: &Lag) -> Json {
    lag(l)
}
