//! Search on a server node.
//!
//! Each node keeps its own search indexes, in memory, one per workspace and [`Kind`] of
//! search (documents or memories, which collections, words, which embedding model). An
//! index with words and vectors also answers searches by words alone or a vector alone
//! on the same collections. Indexes follow the workspace's database through its change
//! feed and are caught up before every search (strict).
//!
//! Warm indexes: the first time the leader builds a kind, it records the kind in the
//! workspace ([`KINDS`], a replicated record, so every replica knows it). Every node,
//! followers included, builds the recorded kinds when it starts and keeps them caught up
//! ([`Indexes::warm`], about once a second). A node that becomes leader is then ready,
//! instead of building an index from every record on its first search.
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
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The collection recording a workspace's search kinds (written only by the server).
pub const KINDS: &str = "_kinds";
/// Search kinds a workspace may record, and indexes a node keeps for one workspace (its
/// own least recently used goes when it needs another).
pub const MAX_KINDS: usize = 8;

/// Indexes a node keeps at once, over all workspaces. When full, a search that needs a
/// new index replaces the least recently used; keeping recorded kinds warm never does.
pub const MAX_INDEXES: usize = 64;
pub const MAX_LIMIT: usize = 100;
/// How deep pages go: offset + limit.
pub const MAX_DEPTH: usize = 1000;
pub const MAX_TEXT_BYTES: usize = 4096;
pub const MAX_DIMENSIONS: usize = 8192;
/// How long a node keeps an index whose kind is not recorded after its last search.
pub const UNRECORDED_IDLE: Duration = Duration::from_secs(60);
/// The longest embedding model name a prepared kind may give.
pub const MAX_MODEL_BYTES: usize = 256;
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

    /// The kind of index this query needs.
    pub fn kind(&self) -> Kind {
        let dims = self.vector.as_ref().map_or(0, Vec::len);
        Kind {
            memories: self.memories,
            collections: self.collections.clone(),
            words: self.text.is_some(),
            model: if dims > 0 { self.model.clone() } else { String::new() },
            dims,
        }
    }
}

/// A kind of search index: what it holds. Searches of one kind share an index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kind {
    pub memories: bool,
    /// Sorted, without duplicates.
    pub collections: Vec<String>,
    pub words: bool,
    /// Empty when `dims` is 0 (no vectors).
    pub model: String,
    pub dims: usize,
}

impl Kind {
    /// The kind a client asks to prepare ([`Indexes::warm`] then keeps it built), checked
    /// as a search's would be.
    pub fn new(collections: Vec<String>, words: bool, model: String, dims: usize, memories: bool) -> Result<Kind> {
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
        if dims > MAX_DIMENSIONS || (dims == 0) != model.is_empty() || model.len() > MAX_MODEL_BYTES {
            return Err(Error::invalid(format!(
                "vectors need a model name (at most {MAX_MODEL_BYTES} bytes) and 1 to {MAX_DIMENSIONS} dimensions"
            )));
        }
        if !words && dims == 0 {
            return Err(Error::invalid("a search kind needs words, vectors, or both"));
        }
        let kind = Kind { memories, collections, words, model, dims };
        debug_assert!(kind.valid());
        Ok(kind)
    }

    fn key(&self) -> String {
        let words = if self.words { "words" } else { "" };
        let kind = if self.memories { "memories" } else { "documents" };
        format!("{kind}|{}|{words}|{}|{}", self.collections.join(","), self.model, self.dims)
    }

    /// The record ID of this kind in [`KINDS`]: a hash of what it holds.
    pub fn id(&self) -> String {
        // FNV-1a, 64 bits: stable across builds and platforms.
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in self.key().bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        format!("{h:016x}")
    }

    /// Whether an index of this kind can answer searches of `other`: the same documents,
    /// with words if `other` needs them, and the same vectors if `other` needs them.
    pub fn covers(&self, other: &Kind) -> bool {
        self.memories == other.memories
            && self.collections == other.collections
            && (self.words || !other.words)
            && (other.dims == 0 || (self.dims == other.dims && self.model == other.model))
    }

    /// Checked, when read back from the database.
    pub fn valid(&self) -> bool {
        let names = self.collections.len() <= MAX_COLLECTIONS
            && !self.collections.is_empty()
            && self.collections.windows(2).all(|w| w[0] < w[1]);
        let memory = !self.memories || self.collections == [driply_memory::COLLECTION];
        let user = self.memories || self.collections.iter().all(|c| !c.starts_with('_'));
        let vectors = (self.dims == 0) == self.model.is_empty() && self.dims <= MAX_DIMENSIONS;
        names && memory && user && vectors && (self.words || self.dims > 0)
    }

    fn config(&self) -> SearchConfig {
        let mut config = SearchConfig::new(self.collections.clone());
        config.keyword = if self.words { KeywordEngine::Basic } else { KeywordEngine::None };
        config.vector = (self.dims > 0).then(|| VectorConfig {
            engine: VectorEngine::Exact,
            model: self.model.clone(),
            dimensions: self.dims,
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
    kind: Kind,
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
    /// Returns the page, whether another may follow, and the kind of a new index this
    /// search had to build (for the leader to record, see [`Indexes::warm`]).
    pub fn search(
        &self,
        workspace: u64,
        db: Arc<Db>,
        query: &Query,
        now_ms: u64,
    ) -> Result<(Vec<Found>, bool, Option<Kind>)> {
        let depth = query.offset + query.limit;
        let (index, built) = self.index(workspace, &db, &query.kind())?;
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
        Ok((out, more, built.then(|| query.kind())))
    }

    /// Indexes this node holds now.
    pub fn len(&self) -> usize {
        self.map.lock().map_or(0, |m| m.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Build (if needed) and catch up the index of every kind `workspace` records, on
    /// this replica's database `db`. Blocking. Kinds that cannot be read are skipped.
    pub fn warm(&self, workspace: u64, db: &Arc<Db>) -> Result<usize> {
        let mut warmed = 0;
        let recorded = recorded_kinds(db)?;
        // An index whose kind is not recorded (dropped, or never recorded because the
        // workspace's kinds were full) is let go once no search has used it for a while.
        {
            let mut map = self.map.lock().map_err(|_| Error::Io("the search index table was poisoned".into()))?;
            map.retain(|(w, key), e| {
                *w != workspace || e.last_used.elapsed() < UNRECORDED_IDLE || recorded.iter().any(|k| k.key() == *key)
            });
        }
        for kind in recorded {
            // Never by pushing out another index: with the table full, a recorded kind
            // waits for its first search.
            let Some((index, _)) = self.index_within(workspace, db, &kind, false)? else { continue };
            index.sync(db)?;
            warmed += 1;
        }
        Ok(warmed)
    }

    /// The index for `kind`: one of that kind, or one that covers it, else a new one.
    /// The flag says whether it was built now.
    fn index(&self, workspace: u64, db: &Arc<Db>, kind: &Kind) -> Result<(Arc<SearchIndex>, bool)> {
        Ok(self.index_within(workspace, db, kind, true)?.expect("a new index may push another out"))
    }

    /// [`Indexes::index`]; `None` when a new one is needed, the table is full and `evict`
    /// is false.
    fn index_within(
        &self,
        workspace: u64,
        db: &Arc<Db>,
        kind: &Kind,
        evict: bool,
    ) -> Result<Option<(Arc<SearchIndex>, bool)>> {
        let key = (workspace, kind.key());
        let mut map = self.map.lock().map_err(|_| Error::Io("the search index table was poisoned".into()))?;
        if let Some(entry) = map.get_mut(&key) {
            if Arc::ptr_eq(&entry.db, db) {
                entry.last_used = Instant::now();
                return Ok(Some((entry.index.clone(), false)));
            }
        }
        let covering = map
            .iter_mut()
            .filter(|((w, _), e)| *w == workspace && Arc::ptr_eq(&e.db, db) && e.kind.covers(kind))
            .min_by_key(|(_, e)| (e.kind.words, e.kind.dims));
        if let Some((_, entry)) = covering {
            entry.last_used = Instant::now();
            return Ok(Some((entry.index.clone(), false)));
        }
        if !map.contains_key(&key) {
            // A workspace makes room among its own indexes first, so one tenant's many
            // kinds of search do not push out another's.
            let own = map.keys().filter(|(w, _)| *w == workspace).count();
            let full = own >= MAX_KINDS || map.len() >= MAX_INDEXES;
            if full && !evict {
                return Ok(None);
            }
            let oldest = if own >= MAX_KINDS {
                map.iter().filter(|((w, _), _)| *w == workspace).min_by_key(|(_, e)| e.last_used)
            } else if map.len() >= MAX_INDEXES {
                map.iter().min_by_key(|(_, e)| e.last_used)
            } else {
                None
            };
            if let Some(oldest) = oldest.map(|(k, _)| k.clone()) {
                map.remove(&oldest);
            }
        }
        // Opening reads the database only; the first strict search fills the index.
        let index = Arc::new(SearchIndex::open(db, kind.config())?);
        map.insert(key, Entry { kind: kind.clone(), db: db.clone(), index: index.clone(), last_used: Instant::now() });
        Ok(Some((index, true)))
    }
}

/// The search kinds recorded in a workspace's database.
pub fn recorded_kinds(db: &Db) -> Result<Vec<Kind>> {
    let tx = db.read()?;
    let rows = tx.scan(KINDS, None, MAX_KINDS)?;
    Ok(rows
        .into_iter()
        .filter_map(|r| match r.value {
            Value::Str(json) => serde_json::from_str::<Kind>(&json).ok().filter(Kind::valid),
            _ => None,
        })
        .collect())
}

/// Whether `kind`, or a kind that covers it, is recorded in the workspace already.
pub fn is_recorded(db: &Db, kind: &Kind) -> Result<bool> {
    Ok(recorded_kinds(db)?.iter().any(|k| k.covers(kind)))
}

fn expired(value: &Value, now_ms: u64) -> bool {
    matches!(value.get("expires_at"), Some(Value::Int(t)) if *t >= 0 && (*t as u64) <= now_ms)
}
