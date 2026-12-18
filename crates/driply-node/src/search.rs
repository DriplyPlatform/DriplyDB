//! Search indexes, search documents, embedded memories, fused recall and context
//! (ADR 0008, ADR 0012 amendment). The caller supplies every embedding: there is no
//! model inside Driply.
//!
//! A search index follows its database's change feed (opening it turns the feed on).
//! Its operations run on the shared read threads against committed data; the
//! documents and embedded memories it indexes are written with the ordinary write
//! operations (`putDocument`, `rememberEmbedded`, ...), inside or outside a
//! transaction.
//!
//! The `access` a caller passes with a search is the caller's own statement of who
//! is asking. Inside one process it is not a security boundary (threat model,
//! assumption 1); a server fills it in from an authenticated identity.

use crate::args::{Args, Fail, Result};
use crate::ops::{clock, int, memory, memory_record, obj, opt_int, opt_str, strings};
use driply_core::{Read, WriteTxn};
use driply_memory::{Context, ContextRequest, Recall, Retrieval};
use driply_search::{
    get_document, put_document, Access, Chunk, Document, KeywordEngine, Lag, SearchConfig, SearchIndex, SearchRequest,
    SearchResponse, Status, SyncReport, VectorConfig, VectorEngine, Watermark,
};
use driply_types::Value;

// --- arguments ----------------------------------------------------------------

/// A list of finite numbers, as 32-bit floats.
fn vector(what: &str, v: Value) -> Result<Vec<f32>> {
    let bad = || Fail::invalid(format!("{what} must be a list of finite numbers"));
    let Value::List(items) = v else { return Err(bad()) };
    items
        .into_iter()
        .map(|x| {
            let f = match x {
                Value::Float(f) => f as f32,
                Value::Int(i) => i as f32,
                _ => return Err(bad()),
            };
            if f.is_finite() {
                Ok(f)
            } else {
                Err(bad())
            }
        })
        .collect()
}

pub fn opt_vector(a: &mut Args, key: &str) -> Result<Option<Vec<f32>>> {
    a.take(key).map(|v| vector(key, v)).transpose()
}

fn vector_config(mut v: Args) -> Result<(String, usize)> {
    let model = v.str("model")?;
    let dimensions = v.opt_usize("dimensions")?.ok_or_else(|| Fail::invalid("vector: \"dimensions\" is required"))?;
    if dimensions == 0 {
        return Err(Fail::invalid("vector: \"dimensions\" must be at least 1"));
    }
    if let Some(engine) = v.opt_str("engine")? {
        if engine != "exact" {
            return Err(Fail::invalid(format!(
                "vector: engine {engine:?} is not built into this addon (only \"exact\")"
            )));
        }
    }
    v.finish()?;
    Ok((model, dimensions))
}

/// `{collections, keyword: "basic"|"none", vector: {model, dimensions}}` for
/// documents, or `{memory: {model, dimensions}}` for memories; both take `name`,
/// `dir`, `feedConsumer`, `enableChangeFeed` and `batchSize`.
pub fn parse_config(mut a: Args) -> Result<SearchConfig> {
    let memory = a.opt_args("memory")?;
    let collections = a.opt_strings("collections")?;
    let mut config = match (memory, collections) {
        (Some(m), None) => {
            let (model, dimensions) = vector_config(m)?;
            if a.take("keyword").is_some() || a.take("vector").is_some() {
                return Err(Fail::invalid("search config: a memory index takes no \"keyword\" or \"vector\""));
            }
            driply_memory::memory_index_config(&model, dimensions)
        }
        (None, Some(collections)) => {
            let mut c = SearchConfig::new(collections);
            c.keyword = match a.opt_str("keyword")?.as_deref() {
                None | Some("basic") => KeywordEngine::Basic,
                Some("none") => KeywordEngine::None,
                Some(other) => {
                    return Err(Fail::invalid(format!(
                        "search config: keyword {other:?} is not built into this addon (\"basic\" or \"none\")"
                    )))
                }
            };
            if let Some(v) = a.opt_args("vector")? {
                let (model, dimensions) = vector_config(v)?;
                c.vector = Some(VectorConfig { engine: VectorEngine::Exact, model, dimensions });
            }
            c
        }
        (Some(_), Some(_)) => return Err(Fail::invalid("search config: give \"collections\" or \"memory\", not both")),
        (None, None) => return Err(Fail::invalid("search config: \"collections\" or \"memory\" is required")),
    };
    if let Some(name) = a.opt_str("name")? {
        config.name = name;
    }
    config.dir = a.opt_str("dir")?.map(Into::into);
    if let Some(b) = a.opt_bool("feedConsumer")? {
        config.feed_consumer = b;
    }
    if let Some(b) = a.opt_bool("enableChangeFeed")? {
        config.enable_change_feed = b;
    }
    if let Some(n) = a.opt_usize("batchSize")? {
        config.batch_size = n;
    }
    a.finish()?;
    Ok(config)
}

fn access(a: &mut Args) -> Result<Access> {
    let Some(mut x) = a.opt_args("access")? else { return Ok(Access::all()) };
    let access = Access { principals: x.opt_strings("principals")?, collections: x.opt_strings("collections")? };
    x.finish()?;
    Ok(access)
}

fn request(mut a: Args) -> Result<(SearchRequest, Access)> {
    let text = a.opt_str("text")?;
    let vector = opt_vector(&mut a, "vector")?;
    let limit = a.opt_usize("limit")?.unwrap_or(10);
    let mut request = match (text, vector) {
        (Some(t), Some(v)) => SearchRequest::hybrid(&t, v, limit),
        (Some(t), None) => SearchRequest::keyword(&t, limit),
        (None, Some(v)) => SearchRequest::vector(v, limit),
        (None, None) => return Err(Fail::invalid("search: \"text\", \"vector\" or both are required")),
    };
    request.collections = a.opt_strings("collections")?;
    if let Some(s) = a.opt_bool("strict")? {
        request.strict = s;
    }
    if let Some(n) = a.opt_usize("oversample")? {
        request.oversample = n;
    }
    let access = access(&mut a)?;
    a.finish()?;
    Ok((request, access))
}

fn opt_u32(a: &mut Args, key: &str) -> Result<u32> {
    a.opt_u32(key)?.ok_or_else(|| Fail::invalid(format!("chunk: \"{key}\" is required")))
}

/// A document in the shape `putDocument` takes (and `document` returns).
pub fn parse_document(mut a: Args) -> Result<Document> {
    let mut d = Document::new(&a.str("id")?, &a.opt_str("text")?.unwrap_or_default());
    d.acl = a.opt_strings("acl")?.unwrap_or_default();
    d.canonical_uri = a.opt_str("uri")?;
    d.content_hash = a.opt_str("hash")?;
    d.language = a.opt_str("lang")?;
    d.text_ref = a.opt_str("textRef")?;
    d.fetched_at = a.opt_u64("fetchedAt")?;
    d.embedding_model = a.opt_str("model")?;
    if let Some(chunks) = a.take("chunks") {
        let Value::List(items) = chunks else { return Err(Fail::invalid("document: \"chunks\" must be a list")) };
        for item in items {
            let mut c = Args::new("chunk", item)?;
            let (start, end) = (opt_u32(&mut c, "start")?, opt_u32(&mut c, "end")?);
            let vector = opt_vector(&mut c, "vector")?.ok_or_else(|| Fail::invalid("chunk: \"vector\" is required"))?;
            c.finish()?;
            d.chunks.push(Chunk { start, end, vector });
        }
    }
    d.metadata = a.value("meta");
    let _ = a.take("revision"); // accepted, so a document that was read can be written back
    a.finish()?;
    Ok(d)
}

// --- results ------------------------------------------------------------------

fn uint(n: usize) -> Value {
    int(n as u64)
}

fn opt_uint(n: Option<usize>) -> Value {
    n.map(uint).unwrap_or(Value::Null)
}

fn watermark(w: Watermark) -> Value {
    match w {
        Watermark::Rebuilding => Value::Str("rebuilding".into()),
        Watermark::At { seq, .. } => int(seq),
    }
}

pub fn lag(l: &Lag) -> Value {
    obj([
        ("eventsBehind", int(l.events_behind)),
        ("rebuilding", Value::Bool(l.rebuilding)),
        ("caughtUp", Value::Bool(l.is_caught_up())),
    ])
}

fn opt_lag(l: &Option<Lag>) -> Value {
    l.as_ref().map(lag).unwrap_or(Value::Null)
}

pub fn report(r: &SyncReport) -> Value {
    obj([
        ("events", int(r.events)),
        ("upserts", int(r.upserts)),
        ("deletes", int(r.deletes)),
        ("skipped", int(r.skipped)),
        ("rebuiltParts", int(u64::from(r.rebuilt_parts))),
        ("lag", lag(&r.lag)),
    ])
}

pub fn status(name: &str, s: &Status) -> Value {
    let part = |p: &driply_search::PartStatus| {
        obj([
            ("engine", Value::Str(p.engine.into())),
            ("searchable", watermark(p.searchable)),
            ("durable", watermark(p.durable)),
            ("docs", int(p.stats.docs)),
            ("entries", int(p.stats.entries)),
            ("diskBytes", int(p.stats.disk_bytes)),
        ])
    };
    obj([
        ("name", Value::Str(name.into())),
        ("head", int(s.head)),
        ("storage", Value::Str(s.storage.to_string())),
        ("lag", lag(&s.lag)),
        ("keyword", s.keyword.as_ref().map(part).unwrap_or(Value::Null)),
        ("vector", s.vector.as_ref().map(part).unwrap_or(Value::Null)),
    ])
}

/// A document; chunk vectors only with `vectors` (they can be large).
pub fn document(d: &Document, vectors: bool) -> Value {
    let chunks = d
        .chunks
        .iter()
        .map(|c| {
            let mut m = obj([("start", int(u64::from(c.start))), ("end", int(u64::from(c.end)))]);
            if vectors {
                if let Value::Map(m) = &mut m {
                    let v = c.vector.iter().map(|x| Value::Float(f64::from(*x))).collect();
                    m.insert("vector".into(), Value::List(v));
                }
            }
            m
        })
        .collect();
    obj([
        ("id", Value::Str(d.id.clone())),
        ("text", Value::Str(d.text.clone())),
        ("acl", strings(&d.acl)),
        ("uri", opt_str(&d.canonical_uri)),
        ("hash", opt_str(&d.content_hash)),
        ("lang", opt_str(&d.language)),
        ("textRef", opt_str(&d.text_ref)),
        ("fetchedAt", opt_int(d.fetched_at)),
        ("model", opt_str(&d.embedding_model)),
        ("chunks", Value::List(chunks)),
        ("meta", d.metadata.clone()),
        ("revision", int(d.revision)),
    ])
}

fn response(r: &SearchResponse) -> Value {
    let hits = r
        .hits
        .iter()
        .map(|h| {
            let chunk = h
                .chunk
                .map(|c| {
                    obj([
                        ("index", int(u64::from(c.index))),
                        ("start", int(u64::from(c.start))),
                        ("end", int(u64::from(c.end))),
                    ])
                })
                .unwrap_or(Value::Null);
            obj([
                ("collection", Value::Str(h.collection.clone())),
                ("id", Value::Str(h.document.id.clone())),
                ("score", Value::Float(f64::from(h.score))),
                ("keywordRank", opt_uint(h.keyword_rank)),
                ("vectorRank", opt_uint(h.vector_rank)),
                ("chunk", chunk),
                ("document", document(&h.document, false)),
            ])
        })
        .collect();
    let d = &r.diagnostics;
    obj([
        ("hits", Value::List(hits)),
        ("lag", lag(&r.lag)),
        (
            "diagnostics",
            obj([
                ("keywordCandidates", uint(d.keyword_candidates)),
                ("vectorCandidates", uint(d.vector_candidates)),
                ("droppedDeleted", uint(d.dropped_deleted)),
                ("droppedStale", uint(d.dropped_stale)),
                ("droppedForbidden", uint(d.dropped_forbidden)),
                ("rounds", uint(d.rounds)),
            ]),
        ),
    ])
}

/// A recall result: hits, how each hit was found, and the index's lag.
pub fn recall(r: &Recall) -> Value {
    let hits = r.hits.iter().map(|h| obj([("score", Value::Float(h.score)), ("record", memory(&h.record))])).collect();
    let ranks = r
        .ranks
        .iter()
        .map(|k| {
            obj([("keyword", opt_uint(k.keyword)), ("vector", opt_uint(k.vector)), ("recent", opt_uint(k.recent))])
        })
        .collect();
    obj([
        ("hits", Value::List(hits)),
        ("scanned", uint(r.scanned)),
        ("scanTruncated", Value::Bool(r.scan_truncated)),
        ("ranks", Value::List(ranks)),
        ("indexLag", opt_lag(&r.index_lag)),
    ])
}

fn context(c: &Context) -> Value {
    let items = c
        .items
        .iter()
        .map(|i| {
            obj([
                ("memoryId", Value::Str(i.memory_id.clone())),
                ("content", Value::Str(i.content.clone())),
                ("truncated", Value::Bool(i.truncated)),
                ("estimatedTokens", uint(i.estimated_tokens)),
                ("score", Value::Float(i.score)),
                ("kind", Value::Str(i.kind.as_str().into())),
                ("sourceRefs", strings(&i.source_refs)),
                ("confidence", Value::Float(i.confidence)),
                ("verificationStatus", Value::Str(i.verification_status.clone())),
                ("observedAt", int(i.observed_at)),
            ])
        })
        .collect();
    obj([
        ("items", Value::List(items)),
        ("budgetTokens", uint(c.budget_tokens)),
        ("estimatedTokensUsed", uint(c.estimated_tokens_used)),
        ("tokensAreEstimates", Value::Bool(c.tokens_are_estimates)),
        ("omittedForBudget", uint(c.omitted_for_budget)),
        ("duplicatesRemoved", uint(c.duplicates_removed)),
        ("scanTruncated", Value::Bool(c.scan_truncated)),
        ("indexLag", opt_lag(&c.index_lag)),
    ])
}

// --- operations ---------------------------------------------------------------

/// `recall` and `context`, with or without an index to search by meaning.
/// `index` is `Some` only for the search index's own calls, which then require a
/// `vector`; the database's calls refuse one.
pub fn memory_read(op: &str, r: &dyn Read, index: Option<&SearchIndex>, mut a: Args) -> Result<Value> {
    let vector = opt_vector(&mut a, "vector")?;
    let recent = a.opt_usize("recent")?.unwrap_or(0);
    let pair = match (index, &vector) {
        (Some(i), Some(v)) => Some((i, v.as_slice())),
        (Some(_), None) => {
            return Err(Fail::invalid(format!("{op}: a search index needs a \"vector\" to search by meaning")))
        }
        (None, Some(_)) => {
            return Err(Fail::invalid(format!("{op}: a \"vector\" needs a search index (use the index's {op})")))
        }
        (None, None) => None,
    };
    let retrieval = Retrieval { vector: pair, recent };
    match op {
        "recall" => {
            let (query, scope) = (a.opt_str("query")?.unwrap_or_default(), a.str("scope")?);
            let (limit, now) = (a.opt_usize("limit")?.unwrap_or(10), a.opt_u64("nowMs")?);
            a.finish()?;
            Ok(recall(&driply_memory::recall_with(r, &query, &scope, limit, clock(now), &retrieval)?))
        }
        "context" => {
            let request = ContextRequest {
                query: a.opt_str("query")?.unwrap_or_default(),
                scope: a.str("scope")?,
                now_ms: clock(a.opt_u64("nowMs")?),
                max_items: a.opt_usize("maxItems")?.unwrap_or(50),
            };
            let budget =
                a.opt_usize("budgetTokens")?.ok_or_else(|| Fail::invalid("context: \"budgetTokens\" is required"))?;
            a.finish()?;
            Ok(context(&driply_memory::context_with(r, &request, budget, &retrieval)?))
        }
        other => Err(Fail::invalid(format!("unknown memory operation {other:?}"))),
    }
}

pub fn document_get(r: &dyn Read, mut a: Args) -> Result<Value> {
    let (c, id) = (a.str("collection")?, a.str("id")?);
    a.finish()?;
    Ok(get_document(r, &c, &id)?.map(|d| document(&d, true)).unwrap_or(Value::Null))
}

pub fn document_put(t: &mut WriteTxn<'_>, mut a: Args) -> Result<Value> {
    let c = a.str("collection")?;
    let d = parse_document(a.opt_args("document")?.ok_or_else(|| Fail::invalid("putDocument: no document"))?)?;
    a.finish()?;
    Ok(int(put_document(t, &c, &d, 0)?))
}

pub fn document_delete(t: &mut WriteTxn<'_>, mut a: Args) -> Result<Value> {
    let (c, id) = (a.str("collection")?, a.str("id")?);
    a.finish()?;
    Ok(Value::Bool(driply_search::delete_document(t, &c, &id, 0)?))
}

pub fn remember_embedded(t: &mut WriteTxn<'_>, mut a: Args) -> Result<Value> {
    let record = memory_record(a.opt_args("record")?.ok_or_else(|| Fail::invalid("rememberEmbedded: no record"))?)?;
    let embedding =
        opt_vector(&mut a, "embedding")?.ok_or_else(|| Fail::invalid("rememberEmbedded: \"embedding\" is required"))?;
    a.finish()?;
    Ok(int(driply_memory::remember_embedded(t, &record, &embedding, record.observed_at)?))
}

/// The search index's own calls, against committed data.
pub fn index_call(op: &str, db: &driply_core::Db, index: &SearchIndex, a: Args) -> Result<Value> {
    match op {
        "sync" | "rebuild" | "status" | "flush" => {
            a.finish()?;
            Ok(match op {
                "flush" => {
                    index.flush(db)?;
                    Value::Null
                }
                "sync" => report(&index.sync(db)?),
                "rebuild" => report(&index.rebuild(db)?),
                _ => status(&index.config().name, &index.status(db)?),
            })
        }
        "search" => {
            let (request, access) = request(a)?;
            Ok(response(&index.search(db, &request, &access)?))
        }
        "recall" | "context" => memory_read(op, &db.read()?, Some(index), a),
        other => Err(Fail::invalid(format!("unknown search index operation {other:?}"))),
    }
}
