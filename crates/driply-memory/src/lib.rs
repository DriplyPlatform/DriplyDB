//! driply-memory: agent memory records, recall and budgeted context (DRIP-005).
//!
//! Memories are ordinary records in the reserved `_memory` collection, so they
//! share transactions, quota, backup and DriplyQL with everything else.
//!
//! [`recall`] is lexical: BM25 over a bounded scan, with words cut as the search index
//! cuts them (Thai split into words by a dictionary, Thai digits read as 0-9).
//!
//! Vector recall is opt-in. A memory written with [`remember_embedded`] carries its
//! embedding and the model that made it. A vector index opened with
//! [`memory_index_config`] follows the database's change feed (ADR 0011), so every
//! write and delete reaches it. [`recall_hybrid`] and [`recall_with`] combine the
//! keyword ranking, the vector index's nearest memories and (optionally) the most recent
//! memories by reciprocal rank fusion; [`context_with`] builds a budgeted context from
//! the same candidates. Every vector candidate is re-read in the caller's transaction
//! and dropped if it was deleted, changed since it was indexed, belongs to another
//! scope or has expired.
//!
//! [`consolidate`] stores a summary the caller wrote (summaries are made outside
//! Driply) and keeps the evidence links of the memories it replaces.
//!
//! Stored content is returned as data only; nothing in this crate interprets or
//! executes it.

#![forbid(unsafe_code)]

use driply_core::{Read, WriteTxn};
use driply_search::{
    reciprocal_rank_fusion, Access, Chunk, Document, KeywordEngine, Lag, SearchConfig, SearchIndex, SearchRequest,
    VectorConfig, VectorEngine,
};
use driply_types::{validate_id, Error, Result, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Reserved collection holding memory records.
pub const COLLECTION: &str = "_memory";
/// Most records a single recall will examine. Beyond this the result is flagged
/// `scan_truncated` rather than silently incomplete.
pub const MAX_CANDIDATES: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Working,
    Episodic,
    Semantic,
    Procedural,
    Shared,
    Prospective,
}

impl Kind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::Working => "working",
            Kind::Episodic => "episodic",
            Kind::Semantic => "semantic",
            Kind::Procedural => "procedural",
            Kind::Shared => "shared",
            Kind::Prospective => "prospective",
        }
    }
    pub fn parse(s: &str) -> Result<Kind> {
        Ok(match s {
            "working" => Kind::Working,
            "episodic" => Kind::Episodic,
            "semantic" => Kind::Semantic,
            "procedural" => Kind::Procedural,
            "shared" => Kind::Shared,
            "prospective" => Kind::Prospective,
            other => {
                return Err(Error::invalid(format!(
                    "unknown memory kind {other:?} (working, episodic, semantic, procedural, shared, prospective)"
                )))
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MemoryRecord {
    pub memory_id: String,
    pub owner_id: String,
    /// Authorization scope. Recall only ever returns records of the requested scope.
    pub scope: String,
    pub kind: Kind,
    pub content: String,
    /// Optional pointer to content stored elsewhere (blob store, document).
    pub content_ref: Option<String>,
    pub created_at: u64,
    pub observed_at: u64,
    /// Milliseconds since epoch after which the record is no longer recalled.
    pub expires_at: Option<u64>,
    /// Evidence links. Carried through recall and context untouched.
    pub source_refs: Vec<String>,
    /// Metadata, not proof. In `0.0..=1.0`.
    pub confidence: f64,
    pub verification_status: String,
    pub embedding_model_id: Option<String>,
    /// Assigned by the database; ignored on `remember`.
    pub version: u64,
}

impl MemoryRecord {
    /// A record with the required fields and neutral defaults for the rest.
    pub fn new(memory_id: &str, owner_id: &str, scope: &str, kind: Kind, content: &str, now_ms: u64) -> Self {
        MemoryRecord {
            memory_id: memory_id.to_string(),
            owner_id: owner_id.to_string(),
            scope: scope.to_string(),
            kind,
            content: content.to_string(),
            content_ref: None,
            created_at: now_ms,
            observed_at: now_ms,
            expires_at: None,
            source_refs: Vec::new(),
            confidence: 0.5,
            verification_status: "unverified".to_string(),
            embedding_model_id: None,
            version: 0,
        }
    }

    fn to_value(&self) -> Value {
        let opt = |s: &Option<String>| s.clone().map_or(Value::Null, Value::Str);
        Value::map([
            ("owner_id", Value::Str(self.owner_id.clone())),
            ("scope", Value::Str(self.scope.clone())),
            ("kind", Value::from(self.kind.as_str())),
            ("content", Value::Str(self.content.clone())),
            ("content_ref", opt(&self.content_ref)),
            ("created_at", Value::Int(self.created_at as i64)),
            ("observed_at", Value::Int(self.observed_at as i64)),
            ("expires_at", self.expires_at.map_or(Value::Null, |t| Value::Int(t as i64))),
            ("source_refs", Value::List(self.source_refs.iter().cloned().map(Value::Str).collect())),
            ("confidence", Value::Float(self.confidence)),
            ("verification_status", Value::Str(self.verification_status.clone())),
            ("embedding_model_id", opt(&self.embedding_model_id)),
        ])
    }

    fn from_value(id: &str, version: u64, v: &Value) -> Result<MemoryRecord> {
        let bad = |f: &str| Error::corrupt(format!("memory record {id:?}: bad field {f:?}"));
        let s = |f: &str| v.get(f).and_then(Value::as_str).map(str::to_string).ok_or_else(|| bad(f));
        let int = |f: &str| v.get(f).and_then(Value::as_int).map(|i| i as u64).ok_or_else(|| bad(f));
        let opt_s = |f: &str| v.get(f).and_then(Value::as_str).map(str::to_string);
        let source_refs = match v.get("source_refs") {
            Some(Value::List(items)) => items.iter().filter_map(Value::as_str).map(str::to_string).collect(),
            _ => return Err(bad("source_refs")),
        };
        Ok(MemoryRecord {
            memory_id: id.to_string(),
            owner_id: s("owner_id")?,
            scope: s("scope")?,
            kind: Kind::parse(&s("kind")?).map_err(|_| bad("kind"))?,
            content: s("content")?,
            content_ref: opt_s("content_ref"),
            created_at: int("created_at")?,
            observed_at: int("observed_at")?,
            expires_at: v.get("expires_at").and_then(Value::as_int).map(|i| i as u64),
            source_refs,
            confidence: match v.get("confidence") {
                Some(Value::Float(f)) => *f,
                _ => return Err(bad("confidence")),
            },
            verification_status: s("verification_status")?,
            embedding_model_id: opt_s("embedding_model_id"),
            version,
        })
    }
}

fn validate(record: &MemoryRecord) -> Result<()> {
    validate_id("owner id", &record.owner_id)?;
    validate_id("scope", &record.scope)?;
    if !(0.0..=1.0).contains(&record.confidence) {
        return Err(Error::invalid("confidence must be between 0 and 1"));
    }
    Ok(())
}

/// Store or replace a memory, without an embedding. Returns its new version.
///
/// Replacing a memory written by [`remember_embedded`] removes its embedding, so a
/// vector index drops it when it applies the change (the change feed tells it).
pub fn remember(tx: &mut WriteTxn<'_>, record: &MemoryRecord) -> Result<u64> {
    validate(record)?;
    tx.put(COLLECTION, &record.memory_id, &record.to_value())
}

/// Delete a memory. Because recall reads the authoritative records directly,
/// a forgotten memory can never be returned by a later recall, whether or not a
/// vector index has applied the delete yet.
pub fn forget(tx: &mut WriteTxn<'_>, memory_id: &str) -> Result<bool> {
    tx.delete(COLLECTION, memory_id)
}

/// Field holding the embedding as little-endian `f32`.
const FIELD_EMBEDDING: &str = "embedding";

/// Store or replace a memory together with its embedding. A vector index over memories
/// ([`memory_index_config`]) picks it up from the change feed.
/// `record.embedding_model_id` must name the model that produced `embedding`; a vector
/// index only uses memories of its own model. `now_ms` is no longer used (it dated the
/// outbox event of the first rounds). Returns the memory's new version.
pub fn remember_embedded(tx: &mut WriteTxn<'_>, record: &MemoryRecord, embedding: &[f32], _now_ms: u64) -> Result<u64> {
    validate(record)?;
    if record.embedding_model_id.as_deref().is_none_or(str::is_empty) {
        return Err(Error::invalid("an embedded memory must name its embedding model (embedding_model_id)"));
    }
    if embedding.is_empty() || embedding.iter().any(|x| !x.is_finite()) {
        return Err(Error::invalid("the embedding must be a non-empty list of finite numbers"));
    }
    let Value::Map(mut map) = record.to_value() else { unreachable!("to_value returns a map") };
    map.insert(FIELD_EMBEDDING.to_string(), Value::Bytes(embedding.iter().flat_map(|x| x.to_le_bytes()).collect()));
    tx.put(COLLECTION, &record.memory_id, &Value::Map(map))
}

/// The embedding stored with a memory by [`remember_embedded`], if any.
pub fn embedding_of<T: Read + ?Sized>(tx: &T, memory_id: &str) -> Result<Option<Vec<f32>>> {
    let Some(rec) = tx.get(COLLECTION, memory_id)? else { return Ok(None) };
    Ok(match rec.value.get(FIELD_EMBEDDING) {
        Some(Value::Bytes(raw)) => Some(raw.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)).collect()),
        _ => None,
    })
}

/// How the search index sees a memory record: its content as text, its scope as the
/// only ACL entry, and its embedding as one chunk covering the whole content. A
/// memory without an embedding is not indexed. The revision the search re-check
/// compares is computed by the index from this content.
pub fn memory_document(id: &str, value: &Value) -> Result<Document> {
    let bad = || Error::corrupt(format!("memory record {id:?} is not indexable"));
    let text = value.get("content").and_then(Value::as_str).ok_or_else(bad)?.to_string();
    let scope = value.get("scope").and_then(Value::as_str).ok_or_else(bad)?.to_string();
    let model = value.get("embedding_model_id").and_then(Value::as_str).map(str::to_string);
    let chunks = match value.get(FIELD_EMBEDDING) {
        Some(Value::Bytes(raw)) if !raw.is_empty() && raw.len() % 4 == 0 && model.is_some() => {
            let vector = raw.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)).collect();
            let end = u32::try_from(text.len()).map_err(|_| bad())?;
            vec![Chunk { start: 0, end, vector }]
        }
        _ => return Err(bad()),
    };
    let mut doc = Document::new(id, &text).with_acl([scope]);
    doc.embedding_model = model;
    doc.chunks = chunks;
    Ok(doc)
}

/// Configuration for a vector index over memories embedded with `model`
/// (`dimensions` numbers each), exact nearest neighbours, kept in memory. Set `dir` on
/// the result to keep it on disk (sealed when the database is encrypted).
pub fn memory_index_config(model: &str, dimensions: usize) -> SearchConfig {
    let mut config = SearchConfig::new([COLLECTION]);
    config.name = "memory".to_string();
    config.keyword = KeywordEngine::None;
    config.vector = Some(VectorConfig { engine: VectorEngine::Exact, model: model.to_string(), dimensions });
    config.decode = memory_document;
    config
}

pub fn get<T: Read + ?Sized>(tx: &T, memory_id: &str) -> Result<Option<MemoryRecord>> {
    match tx.get(COLLECTION, memory_id)? {
        None => Ok(None),
        Some(rec) => Ok(Some(MemoryRecord::from_value(&rec.id, rec.version, &rec.value)?)),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub record: MemoryRecord,
    /// [`recall`]: BM25 relevance, 0 when the query has no searchable terms.
    /// [`recall_hybrid`] and [`recall_with`]: the fused score (higher is better,
    /// comparable only within one answer).
    pub score: f64,
}

/// Where a fused recall hit came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Ranks {
    /// Position (from 1) in the keyword ranking, if the words matched.
    pub keyword: Option<usize>,
    /// Position (from 1) among the vector index's nearest memories, if it was one.
    pub vector: Option<usize>,
    /// Position (from 1) among the most recently observed memories, if recent
    /// candidates were asked for and it was one.
    pub recent: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Recall {
    pub hits: Vec<Hit>,
    /// Records examined.
    pub scanned: usize,
    /// True when the collection holds more than [`MAX_CANDIDATES`] records, so
    /// some were not considered.
    pub scan_truncated: bool,
    /// Fused recall with a vector index only: how far the index was behind the
    /// database. Memories it has not indexed yet can still be found by their words.
    pub index_lag: Option<Lag>,
    /// One entry per hit, in the same order: where each hit ranked in each list.
    pub ranks: Vec<Ranks>,
}

/// Where recall and context candidates come from, beyond the words of the query
/// (DRIP-005: "retrieve lexical/vector/recent candidates"). The default adds nothing:
/// keyword recall only, as [`recall`] and [`context`] do.
#[derive(Clone, Copy, Default)]
pub struct Retrieval<'a> {
    /// Nearest memories by meaning: a vector index over memories
    /// ([`memory_index_config`]) and the query's embedding, made by the caller with the
    /// index's model. Driply runs no model.
    pub vector: Option<(&'a SearchIndex, &'a [f32])>,
    /// Also consider this many of the scope's most recently observed live memories,
    /// whatever their words. 0: none.
    pub recent: usize,
}

impl Retrieval<'_> {
    fn is_keyword_only(&self) -> bool {
        self.vector.is_none() && self.recent == 0
    }
}

/// The search index's word cutting ([`driply_search::tokenize`]).
fn tokenize(text: &str) -> Vec<String> {
    driply_search::tokenize(text).collect()
}

/// Recall memories in `scope` that match `query`, best first.
///
/// Ranking is deterministic for fixed inputs: BM25 score descending, then most
/// recently observed, then memory ID. A query with no terms returns the most
/// recent memories. Expired records (`expires_at <= now_ms`) are skipped.
pub fn recall<T: Read + ?Sized>(tx: &T, query: &str, scope: &str, limit: usize, now_ms: u64) -> Result<Recall> {
    let (candidates, scanned, scan_truncated) = live_in_scope(tx, scope, now_ms)?;
    let mut hits = bm25_ranked(candidates, query);
    hits.truncate(limit);
    // With no query terms the order is by recency, not by a keyword match.
    let matched = !tokenize(query).is_empty();
    let ranks = (1..=hits.len()).map(|r| Ranks { keyword: matched.then_some(r), ..Ranks::default() }).collect();
    Ok(Recall { hits, scanned, scan_truncated, index_lag: None, ranks })
}

/// Every live memory of `scope` (bounded by [`MAX_CANDIDATES`] records read), with the
/// number of records read and whether the scan stopped early.
fn live_in_scope<T: Read + ?Sized>(tx: &T, scope: &str, now_ms: u64) -> Result<(Vec<MemoryRecord>, usize, bool)> {
    validate_id("scope", scope)?;
    let mut candidates = Vec::new();
    let (mut scanned, mut truncated, mut after) = (0usize, false, None::<String>);
    loop {
        let page = tx.scan(COLLECTION, after.as_deref(), 1000)?;
        let Some(last) = page.last() else { break };
        after = Some(last.id.clone());
        let page_len = page.len();
        for rec in page {
            if scanned == MAX_CANDIDATES {
                truncated = true;
                break;
            }
            scanned += 1;
            let m = MemoryRecord::from_value(&rec.id, rec.version, &rec.value)?;
            if m.scope == scope && m.expires_at.is_none_or(|t| t > now_ms) {
                candidates.push(m);
            }
        }
        if truncated || page_len < 1000 {
            break;
        }
    }
    Ok((candidates, scanned, truncated))
}

fn by_rank(a: &Hit, b: &Hit) -> std::cmp::Ordering {
    b.score
        .total_cmp(&a.score)
        .then(b.record.observed_at.cmp(&a.record.observed_at))
        .then(a.record.memory_id.cmp(&b.record.memory_id))
}

/// The candidates matching `query`, ranked as [`recall`] ranks them (all of them,
/// most recent first, when the query has no terms).
fn bm25_ranked(candidates: Vec<MemoryRecord>, query: &str) -> Vec<Hit> {
    let candidates: Vec<(MemoryRecord, Vec<String>)> = candidates
        .into_iter()
        .map(|m| {
            let tokens = tokenize(&m.content);
            (m, tokens)
        })
        .collect();
    let terms: BTreeSet<String> = tokenize(query).into_iter().collect();
    let n = candidates.len() as f64;
    let avg_len = candidates.iter().map(|(_, t)| t.len()).sum::<usize>() as f64 / n.max(1.0);
    let mut doc_freq: BTreeMap<&str, f64> = BTreeMap::new();
    for term in &terms {
        let df = candidates.iter().filter(|(_, toks)| toks.contains(term)).count();
        doc_freq.insert(term.as_str(), df as f64);
    }
    const K1: f64 = 1.2;
    const B: f64 = 0.75;
    let mut hits: Vec<Hit> = candidates
        .into_iter()
        .filter_map(|(record, tokens)| {
            let mut score = 0.0;
            for term in &terms {
                let tf = tokens.iter().filter(|t| *t == term).count() as f64;
                if tf > 0.0 {
                    let df = doc_freq[term.as_str()];
                    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
                    let norm = 1.0 - B + B * tokens.len() as f64 / avg_len.max(1.0);
                    score += idf * tf * (K1 + 1.0) / (tf + K1 * norm);
                }
            }
            (terms.is_empty() || score > 0.0).then_some(Hit { record, score })
        })
        .collect();
    hits.sort_by(by_rank);
    hits
}

/// Recall by words and by meaning: the keyword ranking of [`recall`] and the memories
/// nearest to `query_vector` in `index` (opened with [`memory_index_config`]), combined
/// by reciprocal rank fusion (k = 60). `query_vector` must come from the index's model.
/// The same as [`recall_with`] with a vector and no recent candidates.
///
/// Each list contributes up to four times `limit` candidates. A vector candidate is
/// re-read from `tx` and kept only if it still exists unchanged since it was indexed,
/// belongs to `scope` and has not expired; memories the index has not seen yet are
/// still found by their words. Ties are broken as in [`recall`]: more recently
/// observed first, then memory ID. An empty `query` uses the vector alone.
pub fn recall_hybrid<T: Read + ?Sized>(
    tx: &T,
    index: &SearchIndex,
    query: &str,
    query_vector: &[f32],
    scope: &str,
    limit: usize,
    now_ms: u64,
) -> Result<Recall> {
    recall_with(tx, query, scope, limit, now_ms, &Retrieval { vector: Some((index, query_vector)), recent: 0 })
}

/// Recall from every candidate source `retrieval` names: the words of `query` (BM25,
/// as [`recall`]), the nearest memories in a vector index, and the most recent memories
/// of the scope, combined by reciprocal rank fusion (k = 60). With the default
/// `retrieval` this is exactly [`recall`] (BM25 scores, no ranks).
///
/// Every candidate is a live memory of `scope` read in `tx`; vector candidates are also
/// re-checked against the revision the index holds (see [`recall_hybrid`]). The
/// ranking is deterministic for fixed inputs.
pub fn recall_with<T: Read + ?Sized>(
    tx: &T,
    query: &str,
    scope: &str,
    limit: usize,
    now_ms: u64,
    retrieval: &Retrieval<'_>,
) -> Result<Recall> {
    if retrieval.is_keyword_only() {
        return recall(tx, query, scope, limit, now_ms);
    }
    validate_id("scope", scope)?;
    let pool = limit.saturating_mul(4).max(20);
    let (candidates, scanned, scan_truncated) = live_in_scope(tx, scope, now_ms)?;
    let recent_ids: Vec<String> = if retrieval.recent > 0 {
        let mut recent: Vec<&MemoryRecord> = candidates.iter().collect();
        recent.sort_by(|a, b| b.observed_at.cmp(&a.observed_at).then(a.memory_id.cmp(&b.memory_id)));
        recent.into_iter().take(retrieval.recent).map(|m| m.memory_id.clone()).collect()
    } else {
        Vec::new()
    };
    let mut records: HashMap<String, MemoryRecord> = HashMap::new();
    let keyword: Vec<Hit> = if tokenize(query).is_empty() {
        Vec::new()
    } else {
        bm25_ranked(candidates.clone(), query).into_iter().take(pool).collect()
    };
    let keyword_ids: Vec<String> = keyword.iter().map(|h| h.record.memory_id.clone()).collect();
    for m in candidates {
        records.insert(m.memory_id.clone(), m);
    }

    let mut index_lag = None;
    let mut vector_ids = Vec::new();
    if let Some((index, query_vector)) = retrieval.vector {
        let config = index.config();
        let Some(vector) = &config.vector else {
            return Err(Error::invalid("vector recall needs a search index with a vector index"));
        };
        if !config.collections.iter().any(|c| c == COLLECTION) {
            return Err(Error::invalid("vector recall needs a search index over memories (memory_index_config)"));
        }
        if query_vector.len() != vector.dimensions {
            return Err(Error::invalid(format!(
                "the query vector has {} numbers; the index's model {:?} makes {}",
                query_vector.len(),
                vector.model,
                vector.dimensions
            )));
        }
        let request = SearchRequest::vector(query_vector.to_vec(), pool).in_collections([COLLECTION]);
        let found = index.search_in(tx, &request, &Access::principals([scope]))?;
        index_lag = Some(found.lag);
        for hit in found.hits {
            // search_in has checked the revision and the scope (the ACL) in this same
            // transaction; expiry is a memory rule the index does not know, and the
            // scan above holds exactly the live memories of the scope.
            if records.contains_key(&hit.document.id) {
                vector_ids.push(hit.document.id);
            } else if let Some(m) = get(tx, &hit.document.id)? {
                // Past MAX_CANDIDATES the scan did not see it; apply the same rules.
                if m.scope == scope && m.expires_at.is_none_or(|t| t > now_ms) {
                    vector_ids.push(m.memory_id.clone());
                    records.insert(m.memory_id.clone(), m);
                }
            }
        }
    }

    let mut fused: Vec<(Hit, Ranks)> = reciprocal_rank_fusion(&[keyword_ids, vector_ids, recent_ids], 60.0)
        .into_iter()
        .filter_map(|f| {
            let record = records.remove(&f.key)?;
            let ranks = Ranks { keyword: f.ranks[0], vector: f.ranks[1], recent: f.ranks[2] };
            Some((Hit { record, score: f64::from(f.score) }, ranks))
        })
        .collect();
    fused.sort_by(|(a, _), (b, _)| by_rank(a, b));
    fused.truncate(limit);
    let (hits, ranks) = fused.into_iter().unzip();
    Ok(Recall { hits, scanned, scan_truncated, index_lag, ranks })
}

/// Token estimate used for budgeting: one token per four characters, rounded up.
/// This is a heuristic, not a model tokenizer; results label it as an estimate.
pub fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(4)
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContextRequest {
    pub query: String,
    pub scope: String,
    pub now_ms: u64,
    /// Most memories to consider before budgeting.
    pub max_items: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContextItem {
    pub memory_id: String,
    pub content: String,
    /// True when `content` was cut to fit the budget.
    pub truncated: bool,
    pub estimated_tokens: usize,
    pub score: f64,
    pub kind: Kind,
    pub source_refs: Vec<String>,
    pub confidence: f64,
    pub verification_status: String,
    pub observed_at: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Context {
    pub items: Vec<ContextItem>,
    pub budget_tokens: usize,
    /// Sum of the items' estimates. Never exceeds `budget_tokens`.
    pub estimated_tokens_used: usize,
    /// Always true in this build: counts come from [`estimate_tokens`].
    pub tokens_are_estimates: bool,
    /// Relevant memories left out because the budget ran out.
    pub omitted_for_budget: usize,
    /// Memories dropped because an earlier item had the same content.
    pub duplicates_removed: usize,
    pub scan_truncated: bool,
    /// With a vector index ([`context_with`]): how far it was behind the database.
    pub index_lag: Option<Lag>,
}

/// Build a context block: recall, drop duplicate content, then fill the token
/// budget in rank order. The last item that only partly fits is truncated and
/// flagged; anything after it is counted in `omitted_for_budget`. Keyword candidates
/// only; [`context_with`] adds vector and recent candidates.
pub fn context<T: Read + ?Sized>(tx: &T, request: &ContextRequest, budget_tokens: usize) -> Result<Context> {
    context_with(tx, request, budget_tokens, &Retrieval::default())
}

/// The context pipeline of DRIP-005: the scope is the authorization boundary; keyword,
/// vector and recent candidates (as `retrieval` asks) are fused by [`recall_with`];
/// duplicates are dropped; the token budget is filled in rank order, with provenance
/// (`source_refs`, confidence, verification status) and truncation flags. Stored
/// content is returned as data and never interpreted.
pub fn context_with<T: Read + ?Sized>(
    tx: &T,
    request: &ContextRequest,
    budget_tokens: usize,
    retrieval: &Retrieval<'_>,
) -> Result<Context> {
    /// Do not bother including a fragment shorter than this many tokens.
    const MIN_FRAGMENT_TOKENS: usize = 8;
    let recalled = recall_with(tx, &request.query, &request.scope, request.max_items, request.now_ms, retrieval)?;
    let mut out = Context {
        items: Vec::new(),
        budget_tokens,
        estimated_tokens_used: 0,
        tokens_are_estimates: true,
        omitted_for_budget: 0,
        duplicates_removed: 0,
        scan_truncated: recalled.scan_truncated,
        index_lag: recalled.index_lag,
    };
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut full = false;
    for hit in recalled.hits {
        if !seen.insert(tokenize(&hit.record.content).join(" ")) {
            out.duplicates_removed += 1;
            continue;
        }
        if full {
            out.omitted_for_budget += 1;
            continue;
        }
        let remaining = budget_tokens - out.estimated_tokens_used;
        let cost = estimate_tokens(&hit.record.content);
        let (content, truncated) = if cost <= remaining {
            (hit.record.content.clone(), false)
        } else {
            full = true;
            if remaining < MIN_FRAGMENT_TOKENS {
                out.omitted_for_budget += 1;
                continue;
            }
            (hit.record.content.chars().take(remaining * 4).collect(), true)
        };
        let estimated_tokens = estimate_tokens(&content);
        out.estimated_tokens_used += estimated_tokens;
        out.items.push(ContextItem {
            memory_id: hit.record.memory_id,
            content,
            truncated,
            estimated_tokens,
            score: hit.score,
            kind: hit.record.kind,
            source_refs: hit.record.source_refs,
            confidence: hit.record.confidence,
            verification_status: hit.record.verification_status,
            observed_at: hit.record.observed_at,
        });
    }
    Ok(out)
}

/// Prefix of the evidence link [`consolidate`] adds for each memory it summarises.
pub const MEMORY_REF_PREFIX: &str = "memory:";

/// What [`consolidate`] did.
#[derive(Debug, Clone, PartialEq)]
pub struct Consolidated {
    /// Version of the stored summary.
    pub version: u64,
    /// The summary's evidence links, as stored.
    pub source_refs: Vec<String>,
    /// Source memories whose expiry was set (with `retire`).
    pub retired: Vec<String>,
}

/// Store `summary`, a memory the caller wrote from the memories `sources` (Driply does
/// not summarise: that runs outside, DRIP-005), keeping their evidence: the summary's
/// `source_refs` become its own links, then `memory:<id>` for each source, then every
/// source's own links, without repeats and in that order.
///
/// Every source must exist, be live and be in the summary's scope: a consolidation
/// never moves content across scopes. With `retire`, each source's `expires_at` is set
/// to `now_ms` (if it was later or unset), so it is no longer recalled but stays in the
/// database as evidence; it is not deleted. With `embedding`, the summary is stored as
/// [`remember_embedded`] stores it. All in the caller's transaction.
pub fn consolidate(
    tx: &mut WriteTxn<'_>,
    summary: &MemoryRecord,
    sources: &[&str],
    retire: bool,
    embedding: Option<&[f32]>,
    now_ms: u64,
) -> Result<Consolidated> {
    validate(summary)?;
    if sources.is_empty() {
        return Err(Error::invalid("a consolidation needs at least one source memory"));
    }
    let mut refs: Vec<String> = Vec::new();
    let push = |r: String, refs: &mut Vec<String>| {
        if !refs.contains(&r) {
            refs.push(r);
        }
    };
    for r in &summary.source_refs {
        push(r.clone(), &mut refs);
    }
    let mut found = Vec::with_capacity(sources.len());
    for id in sources {
        if *id == summary.memory_id {
            return Err(Error::invalid("a summary cannot be one of its own sources"));
        }
        let m = get(tx, id)?.ok_or_else(|| Error::invalid(format!("source memory {id:?} does not exist")))?;
        if m.scope != summary.scope {
            return Err(Error::invalid(format!(
                "source memory {id:?} is in another scope; a consolidation stays within one scope"
            )));
        }
        if m.expires_at.is_some_and(|t| t <= now_ms) {
            return Err(Error::invalid(format!("source memory {id:?} has expired")));
        }
        push(format!("{MEMORY_REF_PREFIX}{id}"), &mut refs);
        found.push(m);
    }
    for m in &found {
        for r in &m.source_refs {
            push(r.clone(), &mut refs);
        }
    }
    let mut stored = summary.clone();
    stored.source_refs = refs.clone();
    let version = match embedding {
        Some(e) => remember_embedded(tx, &stored, e, now_ms)?,
        None => remember(tx, &stored)?,
    };
    let mut retired = Vec::new();
    if retire {
        for m in found {
            // Rewrite the stored value as it is (keeping an embedding), with the expiry.
            let mut rec = tx.get(COLLECTION, &m.memory_id)?.ok_or_else(|| Error::conflict("source vanished"))?;
            if let Value::Map(map) = &mut rec.value {
                map.insert("expires_at".to_string(), Value::Int(now_ms as i64));
            }
            tx.put(COLLECTION, &m.memory_id, &rec.value)?;
            retired.push(m.memory_id);
        }
    }
    Ok(Consolidated { version, source_refs: refs, retired })
}

#[cfg(test)]
mod tests {
    use super::*;
    use driply_core::{Db, Options, StreamRead};

    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    fn db(name: &str) -> (Db, Temp) {
        let p = std::env::temp_dir().join(format!("driply-memory-{}-{name}.drip", std::process::id()));
        let _ = std::fs::remove_file(&p);
        (Db::open(&p, Options::default()).unwrap(), Temp(p))
    }

    fn seed(db: &Db) {
        let mem = |id: &str, scope: &str, content: &str, at: u64| {
            let mut m = MemoryRecord::new(id, "agent1", scope, Kind::Semantic, content, at);
            m.source_refs = vec![format!("doc://{id}")];
            m
        };
        db.update(|tx| {
            remember(tx, &mem("m1", "team-a", "Customer Acme prefers email over phone calls", 100))?;
            remember(tx, &mem("m2", "team-a", "Acme renewal is due in March", 200))?;
            remember(tx, &mem("m3", "team-a", "The office coffee machine is broken", 300))?;
            remember(tx, &mem("m4", "team-b", "Acme secret pricing: email the CFO", 400))?;
            let mut expiring = mem("m5", "team-a", "Acme email outage today", 500);
            expiring.expires_at = Some(1_000);
            remember(tx, &expiring)?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn round_trip_and_validation() {
        let (db, _t) = db("roundtrip");
        let mut m = MemoryRecord::new("m1", "agent1", "s", Kind::Episodic, "hello", 5);
        m.content_ref = Some("blob://1".into());
        m.expires_at = Some(99);
        m.embedding_model_id = Some("none".into());
        assert_eq!(db.update(|tx| remember(tx, &m)).unwrap(), 1);
        m.version = 1;
        assert_eq!(get(&db.read().unwrap(), "m1").unwrap().unwrap(), m);
        m.confidence = 1.5;
        assert!(db.update(|tx| remember(tx, &m)).is_err());
        assert!(Kind::parse("nonsense").is_err());
    }

    #[test]
    fn recall_is_scoped_ranked_and_deterministic() {
        let (db, _t) = db("recall");
        seed(&db);
        let r = db.read().unwrap();
        let ids = |q: &str, scope: &str, now: u64| -> Vec<String> {
            recall(&r, q, scope, 10, now).unwrap().hits.into_iter().map(|h| h.record.memory_id).collect()
        };
        // Both terms match m1 and m5; m5 is shorter so it ranks first while it is live.
        assert_eq!(ids("acme email", "team-a", 0), vec!["m5", "m1", "m2"]);
        // After m5 expires it disappears.
        assert_eq!(ids("acme email", "team-a", 1_000), vec!["m1", "m2"]);
        // Scopes never mix, even though m4 is the best lexical match.
        assert_eq!(ids("acme secret pricing", "team-b", 0), vec!["m4"]);
        assert!(!ids("acme secret pricing", "team-a", 0).contains(&"m4".to_string()));
        assert_eq!(ids("zebra", "team-a", 0), Vec::<String>::new());
        // No terms: most recent first.
        assert_eq!(ids("", "team-a", 2_000), vec!["m3", "m2", "m1"]);
        // Same inputs, same output, including scores.
        let a = recall(&r, "acme email", "team-a", 10, 0).unwrap();
        assert_eq!(a, recall(&r, "acme email", "team-a", 10, 0).unwrap());
        assert_eq!(a.scanned, 5);
        assert!(!a.scan_truncated);
        assert_eq!(recall(&r, "acme", "team-a", 1, 0).unwrap().hits.len(), 1);
    }

    #[test]
    fn forgotten_memories_are_not_recalled() {
        let (db, _t) = db("forget");
        seed(&db);
        assert!(db.update(|tx| forget(tx, "m1")).unwrap());
        let hits = recall(&db.read().unwrap(), "phone", "team-a", 10, 0).unwrap().hits;
        assert!(hits.is_empty());
    }

    #[test]
    fn context_respects_budget_and_keeps_provenance() {
        let (db, _t) = db("context");
        seed(&db);
        db.update(|tx| {
            // Same content as m2 under another ID: must be deduplicated.
            remember(
                tx,
                &MemoryRecord::new("m2-copy", "agent1", "team-a", Kind::Semantic, "acme renewal is due in MARCH", 150),
            )
        })
        .unwrap();
        let r = db.read().unwrap();
        let req = ContextRequest { query: "acme".into(), scope: "team-a".into(), now_ms: 2_000, max_items: 10 };

        let big = context(&r, &req, 1_000).unwrap();
        let ids: Vec<_> = big.items.iter().map(|i| i.memory_id.as_str()).collect();
        assert_eq!(ids, vec!["m2", "m1"]);
        assert_eq!(big.duplicates_removed, 1);
        assert_eq!(big.omitted_for_budget, 0);
        assert!(big.tokens_are_estimates);
        assert!(big.items.iter().all(|i| !i.truncated));
        assert_eq!(big.items[0].source_refs, vec!["doc://m2".to_string()]);
        assert_eq!(big.estimated_tokens_used, big.items.iter().map(|i| i.estimated_tokens).sum::<usize>());

        // m2 costs 7 tokens, m1 costs 11.
        for budget in 0..30 {
            let c = context(&r, &req, budget).unwrap();
            assert!(c.estimated_tokens_used <= budget, "budget {budget}");
            assert_eq!(c.items.len() + c.omitted_for_budget, 2, "budget {budget}");
        }
        let tight = context(&r, &req, 16).unwrap();
        assert_eq!(tight.items.len(), 2);
        assert!(!tight.items[0].truncated && tight.items[1].truncated);
        assert_eq!(tight.items[1].content.chars().count(), 36);
        let tiny = context(&r, &req, 9).unwrap();
        assert_eq!((tiny.items.len(), tiny.omitted_for_budget), (1, 1));
    }

    /// Three "topics" as directions in a 3-dimensional space, standing in for a model.
    const MODEL: &str = "test-topics-3";
    const CONTACT: [f32; 3] = [1.0, 0.0, 0.0];
    const DATES: [f32; 3] = [0.0, 1.0, 0.0];
    const OFFICE: [f32; 3] = [0.0, 0.0, 1.0];

    fn embedded(id: &str, scope: &str, content: &str, at: u64) -> MemoryRecord {
        let mut m = MemoryRecord::new(id, "agent1", scope, Kind::Semantic, content, at);
        m.embedding_model_id = Some(MODEL.to_string());
        m
    }

    fn hybrid_ids(db: &Db, index: &SearchIndex, query: &str, v: [f32; 3], scope: &str, now: u64) -> Vec<String> {
        let r = db.read().unwrap();
        recall_hybrid(&r, index, query, &v, scope, 10, now)
            .unwrap()
            .hits
            .into_iter()
            .map(|h| h.record.memory_id)
            .collect()
    }

    #[test]
    fn hybrid_recall_finds_by_meaning_and_rechecks_every_candidate() {
        let (db, _t) = db("hybrid");
        // Nothing writes the old search outbox any more.
        db.update(|tx| remember(tx, &MemoryRecord::new("plain", "agent1", "team-a", Kind::Semantic, "lunch menu", 1)))
            .unwrap();
        assert_eq!(db.read().unwrap().stream_head(driply_search::OUTBOX_STREAM).unwrap(), 0);
        db.update(|tx| {
            remember_embedded(
                tx,
                &embedded("m1", "team-a", "Customer Acme prefers email over phone calls", 100),
                &CONTACT,
                1,
            )?;
            remember_embedded(tx, &embedded("m2", "team-a", "Acme renewal is due in March", 200), &DATES, 1)?;
            remember_embedded(tx, &embedded("m3", "team-a", "The office coffee machine is broken", 300), &OFFICE, 1)?;
            remember_embedded(tx, &embedded("m4", "team-b", "Acme secret: reach the CFO by email", 400), &CONTACT, 1)?;
            let mut expiring = embedded("m5", "team-a", "Call Acme today only", 500);
            expiring.expires_at = Some(1_000);
            remember_embedded(tx, &expiring, &CONTACT, 1)?;
            let mut other_model = embedded("m6", "team-a", "Write to them by post", 600);
            other_model.embedding_model_id = Some("another-model".into());
            remember_embedded(tx, &other_model, &CONTACT, 1)?;
            Ok(())
        })
        .unwrap();
        assert_eq!(embedding_of(&db.read().unwrap(), "m1").unwrap(), Some(CONTACT.to_vec()));
        let index = SearchIndex::open(&db, memory_index_config(MODEL, 3)).unwrap();
        index.sync(&db).unwrap();
        assert_eq!(index.status(&db).unwrap().vector.unwrap().stats.entries, 5, "m6 has another model");

        // No shared word: plain recall finds nothing, the vector finds the contact
        // memory. m4 (other scope), m5 (expired) and m6 (other model) never appear.
        let r = db.read().unwrap();
        assert!(recall(&r, "how can we contact our client", "team-a", 10, 2_000).unwrap().hits.is_empty());
        let found = hybrid_ids(&db, &index, "how can we contact our client", CONTACT, "team-a", 2_000);
        assert_eq!(found.first().map(String::as_str), Some("m1"));
        assert!(!found.iter().any(|id| id == "m4" || id == "m5" || id == "m6"), "{found:?}");
        // While m5 is live it is a candidate too.
        assert!(hybrid_ids(&db, &index, "", CONTACT, "team-a", 0).contains(&"m5".to_string()));
        // Words and meaning together: "renewal" (keyword) and the DATES direction agree.
        let both = recall_hybrid(&r, &index, "renewal", &DATES, "team-a", 10, 2_000).unwrap();
        assert_eq!(both.hits[0].record.memory_id, "m2");
        assert_eq!(both.ranks[0], Ranks { keyword: Some(1), vector: Some(1), recent: None });
        assert_eq!(both.index_lag.map(|l| l.events_behind), Some(0));
        drop(r);

        // Changes the index has not applied yet: a forgotten memory is gone at once; a
        // memory replaced without an embedding is no longer a vector candidate; a new one
        // is found by its words and reported as lag.
        db.update(|tx| forget(tx, "m1")).unwrap();
        db.update(|tx| remember(tx, &MemoryRecord::new("m3", "agent1", "team-a", Kind::Semantic, "fixed now", 700)))
            .unwrap();
        db.update(|tx| remember_embedded(tx, &embedded("m7", "team-a", "Acme prefers chat", 800), &CONTACT, 9))
            .unwrap();
        let r = db.read().unwrap();
        let lagging = recall_hybrid(&r, &index, "chat", &CONTACT, "team-a", 10, 2_000).unwrap();
        let ids: Vec<&str> = lagging.hits.iter().map(|h| h.record.memory_id.as_str()).collect();
        assert_eq!(ids.first(), Some(&"m7"), "found by its word before the index has it");
        assert!(!ids.contains(&"m1"), "{ids:?}");
        assert_eq!(lagging.index_lag.map(|l| l.events_behind), Some(3));
        assert!(!hybrid_ids(&db, &index, "", OFFICE, "team-a", 2_000).contains(&"m3".to_string()));
        drop(r);
        index.sync(&db).unwrap();
        assert_eq!(index.status(&db).unwrap().vector.unwrap().stats.entries, 4, "m1 and m3 left, m7 came");
        assert_eq!(hybrid_ids(&db, &index, "", CONTACT, "team-a", 2_000).first().map(String::as_str), Some("m7"));
        assert_eq!(db.read().unwrap().stream_head(driply_search::OUTBOX_STREAM).unwrap(), 0);

        // Misuse is refused.
        let r = db.read().unwrap();
        assert!(recall_hybrid(&r, &index, "x", &[1.0, 0.0], "team-a", 5, 0).is_err());
        let mut no_model = embedded("bad", "team-a", "x", 1);
        no_model.embedding_model_id = None;
        assert!(db.update(|tx| remember_embedded(tx, &no_model, &CONTACT, 1)).is_err());
        assert!(db.update(|tx| remember_embedded(tx, &embedded("bad", "team-a", "x", 1), &[f32::NAN], 1)).is_err());
    }

    #[test]
    fn writes_made_without_the_memory_functions_reach_the_vector_index_through_the_feed() {
        let (db, _t) = db("feed");
        db.update(|tx| remember_embedded(tx, &embedded("m1", "s", "alpha", 1), &CONTACT, 0)).unwrap();
        let index = SearchIndex::open(&db, memory_index_config(MODEL, 3)).unwrap();
        index.sync(&db).unwrap();
        assert!(hybrid_ids(&db, &index, "", CONTACT, "s", 0).contains(&"m1".to_string()));
        // A raw delete and a raw put of an embedded memory, past every memory function.
        let raw = db.read().unwrap().get(COLLECTION, "m1").unwrap().unwrap().value;
        db.update(|tx| {
            tx.delete(COLLECTION, "m1")?;
            tx.put(COLLECTION, "m2", &raw)
        })
        .unwrap();
        let report = index.sync(&db).unwrap();
        assert_eq!((report.upserts, report.deletes, report.rebuilt_parts), (1, 1, 0));
        assert_eq!(index.status(&db).unwrap().vector.unwrap().stats.docs, 1);
        assert_eq!(hybrid_ids(&db, &index, "", CONTACT, "s", 0), ["m2"]);
    }

    #[test]
    fn recent_candidates_and_hybrid_context() {
        let (db, _t) = db("recent");
        db.update(|tx| {
            remember_embedded(tx, &embedded("old", "s", "Acme prefers email", 100), &CONTACT, 0)?;
            remember_embedded(tx, &embedded("dates", "s", "Renewal due in March", 200), &DATES, 0)?;
            remember_embedded(tx, &embedded("new", "s", "Coffee machine fixed", 900), &OFFICE, 0)?;
            remember(tx, &MemoryRecord::new("other", "a", "t", Kind::Semantic, "Acme newest elsewhere", 999))
        })
        .unwrap();
        let index = SearchIndex::open(&db, memory_index_config(MODEL, 3)).unwrap();
        index.sync(&db).unwrap();
        let r = db.read().unwrap();
        // Recent only: the newest memory of the scope comes in although no word matches.
        let recent = Retrieval { vector: None, recent: 1 };
        let got = recall_with(&r, "acme", "s", 10, 0, &recent).unwrap();
        let ids: Vec<_> = got.hits.iter().map(|h| h.record.memory_id.as_str()).collect();
        assert_eq!(ids, ["new", "old"], "keyword rank 1 and recent rank 1 tie; newer first");
        assert_eq!(got.ranks[0], Ranks { keyword: None, vector: None, recent: Some(1) });
        assert!(got.index_lag.is_none());
        // The default retrieval is plain recall, scores included.
        assert_eq!(
            recall_with(&r, "acme", "s", 10, 0, &Retrieval::default()).unwrap(),
            recall(&r, "acme", "s", 10, 0).unwrap()
        );

        // Context with all three sources, deterministic, budgeted, with provenance.
        let req = ContextRequest { query: "email".into(), scope: "s".into(), now_ms: 0, max_items: 10 };
        let all = Retrieval { vector: Some((&index, &DATES)), recent: 1 };
        let c = context_with(&r, &req, 1_000, &all).unwrap();
        let ids: Vec<_> = c.items.iter().map(|i| i.memory_id.as_str()).collect();
        assert_eq!(ids.len(), 3, "{ids:?}");
        assert!(ids.contains(&"old") && ids.contains(&"dates") && ids.contains(&"new"), "{ids:?}");
        assert!(!ids.contains(&"other"), "other scope never appears");
        assert_eq!(c.index_lag.map(|l| l.is_caught_up()), Some(true));
        assert_eq!(c, context_with(&r, &req, 1_000, &all).unwrap());
        assert_eq!(context(&r, &req, 1_000).unwrap().items.len(), 1, "keyword-only context is unchanged");
        let tight = context_with(&r, &req, 9, &all).unwrap();
        assert!(tight.estimated_tokens_used <= 9);
        assert_eq!(tight.items.len() + tight.omitted_for_budget, 3);
    }

    #[test]
    fn consolidation_keeps_evidence_links_and_scope() {
        let (db, _t) = db("consolidate");
        db.update(|tx| {
            let mut a = MemoryRecord::new("a", "agent", "s", Kind::Episodic, "Acme called about invoices", 1);
            a.source_refs = vec!["call://1".into()];
            remember(tx, &a)?;
            let mut b = MemoryRecord::new("b", "agent", "s", Kind::Episodic, "Acme emailed about invoices", 2);
            b.source_refs = vec!["mail://7".into(), "call://1".into()];
            remember_embedded(tx, &MemoryRecord { embedding_model_id: Some(MODEL.into()), ..b }, &CONTACT, 0)?;
            remember(tx, &MemoryRecord::new("x", "agent", "elsewhere", Kind::Episodic, "Acme", 3))
        })
        .unwrap();
        let mut summary = MemoryRecord::new("sum", "agent", "s", Kind::Semantic, "Acme asks about invoices", 10);
        summary.source_refs = vec!["note://summary-run-1".into()];
        let done = db.update(|tx| consolidate(tx, &summary, &["a", "b"], true, None, 10)).unwrap();
        assert_eq!(done.source_refs, ["note://summary-run-1", "memory:a", "memory:b", "call://1", "mail://7"]);
        assert_eq!(done.retired, ["a", "b"]);
        let r = db.read().unwrap();
        let stored = get(&r, "sum").unwrap().unwrap();
        assert_eq!(stored.source_refs, done.source_refs);
        // Retired sources stay as evidence but are no longer recalled; the summary is.
        assert_eq!(get(&r, "a").unwrap().unwrap().expires_at, Some(10));
        assert_eq!(embedding_of(&r, "b").unwrap(), Some(CONTACT.to_vec()), "the embedding is kept");
        let ids: Vec<_> =
            recall(&r, "invoices", "s", 10, 10).unwrap().hits.into_iter().map(|h| h.record.memory_id).collect();
        assert_eq!(ids, ["sum"]);
        let c =
            context(&r, &ContextRequest { query: "invoices".into(), scope: "s".into(), now_ms: 10, max_items: 5 }, 100)
                .unwrap();
        assert_eq!(c.items[0].source_refs, done.source_refs, "provenance retained after consolidation");
        drop(r);
        // Refused: another scope, a missing or expired source, itself, no sources.
        let other = MemoryRecord::new("s2", "agent", "s", Kind::Semantic, "x", 11);
        assert!(db.update(|tx| consolidate(tx, &other, &["x"], false, None, 11)).is_err());
        assert!(db.update(|tx| consolidate(tx, &other, &["missing"], false, None, 11)).is_err());
        assert!(db.update(|tx| consolidate(tx, &other, &["a"], false, None, 11)).is_err());
        assert!(db.update(|tx| consolidate(tx, &other, &["s2"], false, None, 11)).is_err());
        assert!(db.update(|tx| consolidate(tx, &other, &[], false, None, 11)).is_err());
        assert!(get(&db.read().unwrap(), "s2").unwrap().is_none(), "a refused consolidation writes nothing");
    }

    #[test]
    fn thai_memories_are_recalled_by_their_words() {
        let (db, _t) = db("thai");
        db.update(|tx| {
            remember(tx, &MemoryRecord::new("t1", "a", "s", Kind::Semantic, "ลูกค้าต้องการใบกำกับภาษีภายในวันที่ ๑๕", 1))?;
            remember(tx, &MemoryRecord::new("t2", "a", "s", Kind::Semantic, "ประชุมทีมทุกวันจันทร์", 2))?;
            Ok(())
        })
        .unwrap();
        let r = db.read().unwrap();
        let ids = |q: &str| -> Vec<String> {
            recall(&r, q, "s", 10, 0).unwrap().hits.into_iter().map(|h| h.record.memory_id).collect()
        };
        assert_eq!(ids("ใบกำกับภาษี"), ["t1"]);
        assert_eq!(ids("15"), ["t1"]);
        assert_eq!(ids("ประชุม"), ["t2"]);
    }
}
