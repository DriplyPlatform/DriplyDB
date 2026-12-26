//! Search on a server node.
//!
//! Each node keeps its own search indexes, in memory, one per workspace and kind of
//! query (which collections, documents or memories, which embedding model). An index is
//! built on the first search that needs it and is then kept in step with the workspace's
//! database through its change feed, caught up before every search (strict).
//!
//! The indexes are read-only followers ([`SearchConfig::read_only`]): they never write to
//! the workspace database. Every write to a replica is a replicated command, so a local
//! write would make this replica differ from the others. They are rebuilt after a
//! restart, or after the replica installs a snapshot (the database is then another one).
//!
//! A hit is the record as it is in the database when the answer is built, read again
//! by its ID; the index only finds candidates (driply-search re-checks every one).

use driply_core::{Db, Read as _, Record, Value};
use driply_core::{Error, Result};
use driply_search::{
    Access, ChunkRef, KeywordEngine, SearchConfig, SearchIndex, SearchRequest, VectorConfig, VectorEngine,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Indexes a node keeps at once. The least recently used goes when another is needed.
pub const MAX_INDEXES: usize = 32;
pub const MAX_LIMIT: usize = 100;
/// How deep pages go: offset + limit.
pub const MAX_DEPTH: usize = 1000;
pub const MAX_TEXT_BYTES: usize = 4096;
pub const MAX_DIMENSIONS: usize = 8192;
pub const MAX_COLLECTIONS: usize = 16;
pub const MAX_PRINCIPALS: usize = 256;

/// One search, checked. Built from the wire request by [`Query::new`].
#[derive(Debug, Clone)]
pub struct Query {
    pub collections: Vec<String>,
    pub text: Option<String>,
    pub vector: Option<Vec<f32>>,
    pub model: String,
    pub limit: usize,
    /// Hits skipped (paging).
    pub offset: usize,
    pub principals: Vec<String>,
    pub memories: bool,
}

impl Query {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        collections: Vec<String>,
        text: String,
        vector: Vec<f32>,
        model: String,
        limit: u32,
        principals: Vec<String>,
        memories: bool,
        offset: u32,
    ) -> Result<Query> {
        let offset = offset as usize;
        if offset >= MAX_DEPTH {
            return Err(Error::invalid(format!("search pages go {MAX_DEPTH} hits deep")));
        }
        let text = (!text.trim().is_empty()).then_some(text);
        let vector = (!vector.is_empty()).then_some(vector);
        if text.is_none() && vector.is_none() {
            return Err(Error::invalid("a search needs words, a vector, or both"));
        }
        if text.as_ref().is_some_and(|t| t.len() > MAX_TEXT_BYTES) {
            return Err(Error::invalid(format!("search words are limited to {MAX_TEXT_BYTES} bytes")));
        }
        if let Some(v) = &vector {
            if v.len() > MAX_DIMENSIONS || v.iter().any(|x| !x.is_finite()) {
                return Err(Error::invalid(format!("the vector must be at most {MAX_DIMENSIONS} finite numbers")));
            }
            if model.is_empty() {
                return Err(Error::invalid("a vector search names its embedding model"));
            }
        }
        let mut collections = collections;
        collections.sort();
        collections.dedup();
        if memories {
            collections = vec![driply_memory::COLLECTION.to_string()];
        } else {
            if collections.is_empty() || collections.len() > MAX_COLLECTIONS {
                return Err(Error::invalid(format!("search 1 to {MAX_COLLECTIONS} collections")));
            }
            if collections.iter().any(|c| c.starts_with('_')) {
                return Err(Error::invalid("collection names starting with '_' are reserved"));
            }
        }
        if principals.len() > MAX_PRINCIPALS {
            return Err(Error::invalid(format!("at most {MAX_PRINCIPALS} principals")));
        }
        Ok(Query {
            collections,
            text,
            vector,
            model,
            limit: (limit as usize).clamp(1, MAX_LIMIT).min(MAX_DEPTH - offset),
            offset,
            principals,
            memories,
        })
    }

    /// Which index answers this query: queries with the same key share one.
    fn key(&self) -> String {
        let dims = self.vector.as_ref().map_or(0, Vec::len);
        let model = if dims > 0 { self.model.as_str() } else { "" };
        let words = if self.text.is_some() { "words" } else { "" };
        let kind = if self.memories { "memories" } else { "documents" };
        format!("{kind}|{}|{words}|{model}|{dims}", self.collections.join(","))
    }

    fn config(&self) -> SearchConfig {
        let mut config = SearchConfig::new(self.collections.clone());
        config.keyword = if self.text.is_some() { KeywordEngine::Basic } else { KeywordEngine::None };
        config.vector = self.vector.as_ref().map(|v| VectorConfig {
            engine: VectorEngine::Exact,
            model: self.model.clone(),
            dimensions: v.len(),
        });
        if self.memories {
            config.name = "memory".to_string();
            config.decode = driply_memory::memory_document;
        }
        config.dir = None;
        config.feed_consumer = false;
        config.enable_change_feed = false;
        config.read_only = true;
        config
    }
}

/// One hit: the record as it is now.
#[derive(Debug, Clone)]
pub struct Found {
    pub collection: String,
    pub record: Record,
    pub score: f32,
    pub keyword_rank: Option<usize>,
    pub vector_rank: Option<usize>,
    pub chunk: Option<ChunkRef>,
}

struct Entry {
    /// The database the index follows. A replica that installs a snapshot opens another
    /// one; the index is then rebuilt.
    db: Arc<Db>,
    index: Arc<SearchIndex>,
    last_used: Instant,
}

/// The search indexes of one node.
#[derive(Default)]
pub struct Indexes {
    map: Mutex<HashMap<(u64, String), Entry>>,
}

impl Indexes {
    /// Run `query` against workspace `workspace`, whose database on this replica is `db`.
    /// Blocking: the first search of a kind builds its index from every record.
    /// Returns the page and whether another may follow.
    pub fn search(&self, workspace: u64, db: Arc<Db>, query: &Query, now_ms: u64) -> Result<(Vec<Found>, bool)> {
        let depth = query.offset + query.limit;
        let index = self.index(workspace, &db, query)?;
        let mut request = SearchRequest {
            text: query.text.clone(),
            vector: query.vector.clone(),
            // One more than the page needs, to know whether another follows.
            ..SearchRequest::keyword("", depth + 1)
        }
        .strict();
        request.limit = depth + 1;
        let access =
            if query.principals.is_empty() { Access::all() } else { Access::principals(query.principals.clone()) };
        let response = index.search(&db, &request, &access)?;
        let tx = db.read()?;
        let mut out = Vec::with_capacity(query.limit);
        let mut seen = 0;
        for hit in response.hits {
            let Some(record) = tx.get(&hit.collection, &hit.document.id)? else { continue };
            if query.memories && expired(&record.value, now_ms) {
                continue;
            }
            seen += 1;
            if seen <= query.offset || seen > depth {
                continue;
            }
            out.push(Found {
                collection: hit.collection,
                record,
                score: hit.score,
                keyword_rank: hit.keyword_rank,
                vector_rank: hit.vector_rank,
                chunk: hit.chunk,
            });
        }
        let more = seen > depth && depth < MAX_DEPTH;
        Ok((out, more))
    }

    /// Indexes this node holds now.
    pub fn len(&self) -> usize {
        self.map.lock().map_or(0, |m| m.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn index(&self, workspace: u64, db: &Arc<Db>, query: &Query) -> Result<Arc<SearchIndex>> {
        let key = (workspace, query.key());
        let mut map = self.map.lock().map_err(|_| Error::Io("the search index table was poisoned".into()))?;
        if let Some(entry) = map.get_mut(&key) {
            if Arc::ptr_eq(&entry.db, db) {
                entry.last_used = Instant::now();
                return Ok(entry.index.clone());
            }
        }
        if !map.contains_key(&key) && map.len() >= MAX_INDEXES {
            if let Some(oldest) = map.iter().min_by_key(|(_, e)| e.last_used).map(|(k, _)| k.clone()) {
                map.remove(&oldest);
            }
        }
        // Opening reads the database only; the first strict search fills the index.
        let index = Arc::new(SearchIndex::open(db, query.config())?);
        map.insert(key, Entry { db: db.clone(), index: index.clone(), last_used: Instant::now() });
        Ok(index)
    }
}

fn expired(value: &Value, now_ms: u64) -> bool {
    matches!(value.get("expires_at"), Some(Value::Int(t)) if *t >= 0 && (*t as u64) <= now_ms)
}
