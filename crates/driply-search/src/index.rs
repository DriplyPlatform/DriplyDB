//! [`SearchIndex`]: the index worker (follow the core change feed, keep watermarks,
//! rebuild) and the query path (candidates, rank fusion, re-check against the database).

use crate::doc::{content_revision, Access, Document, META_COLLECTION, OUTBOX_STREAM};
use crate::fusion::reciprocal_rank_fusion;
use crate::keyword::BasicKeywordIndex;
use crate::part::{Candidate, DocInput, Filter, IndexPart, KeywordIndex, PartStats, VectorIndex, Watermark};
use crate::snapshot::{IndexKey, Storage};
use crate::vector::ExactVectorIndex;
use driply_core::{Change, DatabaseId, Db, FeedBatch, FeedPosition, FeedRead, FeedRetention, Read, StreamRead};
use driply_types::{validate_id, validate_name, Error, Result, Value};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Which keyword index to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeywordEngine {
    /// No keyword search.
    None,
    /// The built-in in-memory index. Refilled from the database on every start.
    Basic,
    /// Tantivy. Needs the `tantivy` feature.
    Tantivy,
}

/// Which nearest-neighbour algorithm to use. The default is `Exact` (owner decision,
/// 15 December 2026) until USearch's recall is measured with real embeddings (ADR 0008).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VectorEngine {
    /// Compare with every vector. Exact, pure Rust.
    #[default]
    Exact,
    /// USearch (approximate). Needs the `usearch` feature.
    Usearch,
    /// Compare with every vector, held as signed bytes (ADR 0014): about a quarter of the
    /// memory of `Exact`, scores approximate. Pure Rust.
    ExactInt8,
    /// Compare with every vector, held as one bit per dimension (ADR 0014): a thirty-second
    /// of the memory, much lower recall. Pure Rust.
    ExactBinary,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorConfig {
    pub engine: VectorEngine,
    /// Only chunks embedded with this model are indexed. Others are left out of
    /// vector search (they stay in keyword search).
    pub model: String,
    pub dimensions: usize,
}

/// What may be written to disk (ADR 0008).
///
/// There is deliberately no setting that writes a readable index next to an encrypted
/// database (owner decision, 16 December 2026): the index of an encrypted database is
/// always sealed or kept in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protection {
    /// Plaintext database: ordinary index files. Encrypted database: the index is held
    /// in memory and saved only as sealed snapshots.
    Auto,
    /// Keep nothing on disk even when a directory is configured.
    MemoryOnly,
}

#[derive(Debug, Clone)]
pub struct SearchConfig {
    /// Names this index inside the database (its meta record and its change feed
    /// consumer `search:<name>`), so several indexes can follow one database.
    pub name: String,
    /// Collections whose documents are indexed.
    pub collections: Vec<String>,
    /// Directory for the index files. `None` keeps everything in memory.
    pub dir: Option<PathBuf>,
    pub protection: Protection,
    pub keyword: KeywordEngine,
    pub vector: Option<VectorConfig>,
    /// Changes read from the feed per step (whole commits are never split).
    pub batch_size: usize,
    /// While catching up, an index whose save rewrites everything (vector snapshots,
    /// sealed keyword snapshots) is saved once per this many feed changes.
    pub snapshot_every_events: u64,
    /// Once caught up, such an index is saved at most this often. [`SearchIndex::flush`]
    /// saves at once.
    pub snapshot_min_interval: Duration,
    /// Register the index as a change feed consumer (`search:<name>`) and acknowledge
    /// what it has saved, so that the feed keeps the commits it still needs (up to the
    /// feed's `max_commits`; ADR 0011). Without it the index rebuilds whenever the feed
    /// was trimmed past it. [`SearchIndex::release`] unregisters an index no longer used.
    pub feed_consumer: bool,
    /// Turn the database's change feed on (default retention) when it is off. This sets
    /// feature flag bit 1, so builds older than ADR 0011 refuse the file from then on.
    /// When false and the feed is off, opening the index fails.
    pub enable_change_feed: bool,
    /// Memory Tantivy may use while indexing.
    pub writer_heap_bytes: usize,
    /// Create snapshot files readable by their owner only (threat model T31).
    pub owner_only: bool,
    /// Check the checksums of plain Tantivy files when opening (the crate's own
    /// snapshot files are always checked). Reads the whole keyword index once; a
    /// damaged index is discarded and refilled instead of being trusted.
    pub verify_on_open: bool,
    /// Turns a stored record into the [`Document`] that is indexed and re-checked. The
    /// default, [`Document::from_value`], reads records in the document shape (as
    /// [`crate::put_document`] writes them). Another shape (for example agent memories,
    /// see `driply-memory`) supplies its own. Any write to an indexed collection reaches
    /// the index through the change feed. The revision is always recomputed from the
    /// decoded content ([`crate::content_revision`]). A record the decoder refuses is
    /// left out of the index.
    pub decode: Decoder,
    /// Never write to the database: the index only follows it. For a database whose
    /// writes all come from elsewhere, such as a server replica whose every write is a
    /// replicated command (a local write would make the replicas differ). The change
    /// feed must already be on; the index is kept in memory under an identity made at
    /// open (so it is rebuilt at every open), and it registers no feed consumer.
    pub read_only: bool,
}

/// See [`SearchConfig::decode`].
pub type Decoder = fn(id: &str, value: &Value) -> Result<Document>;

impl SearchConfig {
    /// Keyword search (Tantivy when compiled in, otherwise the built-in index) over
    /// the given collections, in memory. Set `dir` to keep the index on disk.
    pub fn new<I, S>(collections: I) -> SearchConfig
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        SearchConfig {
            name: "default".to_string(),
            collections: collections.into_iter().map(Into::into).collect(),
            dir: None,
            protection: Protection::Auto,
            keyword: if cfg!(feature = "tantivy") { KeywordEngine::Tantivy } else { KeywordEngine::Basic },
            vector: None,
            batch_size: 1000,
            snapshot_every_events: 100_000,
            snapshot_min_interval: Duration::from_secs(30),
            feed_consumer: true,
            enable_change_feed: true,
            writer_heap_bytes: 128 * 1024 * 1024,
            owner_only: true,
            verify_on_open: true,
            decode: Document::from_value,
            read_only: false,
        }
    }

    /// Text that changes whenever data indexed under the old configuration would be
    /// wrong for the new one. `v2`: words are cut by [`crate::analyze`] (Thai segmentation,
    /// Thai digits). `v3`: watermarks are change feed positions and revisions are
    /// content fingerprints. An index written by an older version is refilled once.
    fn fingerprint(&self) -> String {
        let mut collections = self.collections.clone();
        collections.sort();
        let vector = self.vector.as_ref().map_or(String::new(), |v| format!("{}:{}", v.model, v.dimensions));
        format!("v3|{}|{}", collections.join(","), vector)
    }

    fn consumer_name(&self) -> String {
        format!("search:{}", self.name)
    }
}

/// How far behind the database the searchable index is. Returned with every search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Lag {
    /// Change feed commits the index has not applied yet (commits to any collection,
    /// so a commit that touched only other collections counts too until the next
    /// sync). While `rebuilding`, the database's newest commit number, which says
    /// little; rely on `rebuilding` then.
    pub events_behind: u64,
    /// An index has never been filled, is being refilled, or is at a position that is
    /// not in this database's history (the database was restored or lost commits):
    /// results are incomplete until the next sync.
    pub rebuilding: bool,
    /// Always `None` since indexes follow the change feed: feed commits carry no time.
    /// Kept so that callers built against the outbox rounds still compile.
    pub oldest_pending_ms: Option<u64>,
}

impl Lag {
    pub fn is_caught_up(&self) -> bool {
        self.events_behind == 0 && !self.rebuilding
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartStatus {
    pub engine: &'static str,
    pub searchable: Watermark,
    pub durable: Watermark,
    pub stats: PartStats,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// Number of the newest change feed commit in the database.
    pub head: u64,
    pub keyword: Option<PartStatus>,
    pub vector: Option<PartStatus>,
    pub lag: Lag,
    /// What is on disk: "memory", "plain" or "sealed".
    pub storage: &'static str,
}

/// What one [`SearchIndex::sync`] or [`SearchIndex::rebuild`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SyncReport {
    /// Feed changes read (to any collection).
    pub events: u64,
    pub upserts: u64,
    pub deletes: u64,
    /// Records in an indexed collection that are not documents; left out.
    pub skipped: u64,
    /// Index parts refilled from the records (0, 1 or 2).
    pub rebuilt_parts: u32,
    pub lag: Lag,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchRequest {
    /// Words to look for. Plain words, not a query language.
    pub text: Option<String>,
    /// Query embedding, from the same model as the index.
    pub vector: Option<Vec<f32>>,
    pub limit: usize,
    /// Restrict to these collections (must be among the indexed ones).
    pub collections: Option<Vec<String>>,
    /// Candidates fetched from each index per requested hit, to leave room for the
    /// ones the re-check drops.
    pub oversample: usize,
    /// The constant in reciprocal rank fusion. 60 is the usual value.
    pub rrf_k: f32,
    /// Catch the index up before searching, in this call.
    pub strict: bool,
}

impl SearchRequest {
    fn base(limit: usize) -> SearchRequest {
        SearchRequest { text: None, vector: None, limit, collections: None, oversample: 3, rrf_k: 60.0, strict: false }
    }
    pub fn keyword(text: &str, limit: usize) -> SearchRequest {
        SearchRequest { text: Some(text.to_string()), ..Self::base(limit) }
    }
    pub fn vector(vector: Vec<f32>, limit: usize) -> SearchRequest {
        SearchRequest { vector: Some(vector), ..Self::base(limit) }
    }
    /// Keyword and vector results combined by reciprocal rank fusion.
    pub fn hybrid(text: &str, vector: Vec<f32>, limit: usize) -> SearchRequest {
        SearchRequest { text: Some(text.to_string()), vector: Some(vector), ..Self::base(limit) }
    }
    pub fn strict(mut self) -> SearchRequest {
        self.strict = true;
        self
    }
    pub fn in_collections<I, S>(mut self, collections: I) -> SearchRequest
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.collections = Some(collections.into_iter().map(Into::into).collect());
        self
    }
}

/// The chunk that matched, as byte offsets into the document's text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkRef {
    pub index: u32,
    pub start: u32,
    pub end: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub collection: String,
    /// The document as it is in the database now, not as it was indexed.
    pub document: Document,
    /// BM25 for a keyword search, cosine similarity for a vector search, the fused
    /// score for a hybrid one. Comparable only within one response.
    pub score: f32,
    /// Position (from 1) among the keyword candidates, when the keyword index found it.
    pub keyword_rank: Option<usize>,
    pub vector_rank: Option<usize>,
    /// Best-matching chunk: the one the vector index matched, or, for a document found
    /// only by its words, the chunk holding the most distinct query words (ties to the
    /// earliest). None when the document has no chunks.
    pub chunk: Option<ChunkRef>,
}

/// Counts for the operator. They describe documents the caller was NOT given,
/// so do not pass them on to an end user: a non-zero `dropped_forbidden` tells them
/// that something they may not read matched their query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Diagnostics {
    pub keyword_candidates: usize,
    pub vector_candidates: usize,
    /// Indexed, but no longer in the database.
    pub dropped_deleted: usize,
    /// Changed in the database since it was indexed.
    pub dropped_stale: usize,
    /// The caller may not read it (the index-side filter already removes most).
    pub dropped_forbidden: usize,
    /// Times the candidate lists were fetched (more than 1 when too many were dropped).
    pub rounds: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchResponse {
    pub hits: Vec<Hit>,
    pub lag: Lag,
    pub diagnostics: Diagnostics,
}

struct SyncState {
    last_persist: Instant,
    events_since_persist: u64,
    acked: Option<u64>,
}

/// A keyword index, a vector index, or both, kept in step with one database.
///
/// All methods take `&self`: searches run while the worker indexes. Only one
/// `sync`/`rebuild`/`flush` runs at a time.
pub struct SearchIndex {
    config: SearchConfig,
    database: DatabaseId,
    storage_kind: &'static str,
    keyword: Option<Box<dyn KeywordIndex>>,
    vector: Option<Box<dyn VectorIndex>>,
    sync: Mutex<SyncState>,
    /// Set by the first sync: from then on every part's position is known to be in this
    /// database's history, and the lag needs only cheap checks.
    positions_checked: AtomicBool,
}

fn poisoned<T>(_: T) -> Error {
    Error::Io("the search index worker lock was poisoned by a panic in another thread".into())
}

/// The identity and sealing key of the index called `name`, created on first use.
fn meta_record(db: &Db, name: &str) -> Result<(String, IndexKey)> {
    let parse = |v: &Value| -> Option<(String, IndexKey)> {
        let id = v.get("id")?.as_str()?.to_string();
        let Value::Bytes(key) = v.get("key")? else { return None };
        Some((id, IndexKey::new(key.as_slice().try_into().ok()?)))
    };
    if let Some(found) = db.get(META_COLLECTION, name)?.and_then(|r| parse(&r.value)) {
        return Ok(found);
    }
    db.update(|tx| {
        if let Some(found) = tx.get(META_COLLECTION, name)?.and_then(|r| parse(&r.value)) {
            return Ok(found);
        }
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
        let id: String = id.iter().map(|b| format!("{b:02x}")).collect();
        let key = IndexKey::generate()?;
        let value = Value::map([("id", Value::Str(id.clone())), ("key", Value::Bytes(key.expose().to_vec()))]);
        tx.put(META_COLLECTION, name, &value)?;
        Ok((id, key))
    })
}

/// Make sure the database keeps a change feed (ADR 0011), turning it on if the
/// configuration allows. Returns the database's id.
fn feed_ready(db: &Db, config: &SearchConfig) -> Result<DatabaseId> {
    if !db.read()?.feed_enabled()? {
        if !config.enable_change_feed {
            return Err(Error::invalid(
                "a search index follows the database's change feed, which is off: enable it (Db::enable_change_feed) \
                 or set SearchConfig::enable_change_feed",
            ));
        }
        match db.enable_change_feed(FeedRetention::default()) {
            // Someone else turned it on in the meantime: just as good.
            Ok(_) | Err(Error::Conflict(_)) => {}
            Err(e) => return Err(e),
        }
    }
    db.read()?.database_id()?.ok_or_else(|| Error::corrupt("the change feed is on but the database has no id"))
}

/// Delete what is left in the outbox stream of the first two rounds. Its events are
/// not needed: an index written by those rounds has another identity (fingerprint v2)
/// and is refilled from the records once. Returns how many events were deleted.
fn drain_outbox(db: &Db) -> Result<u64> {
    let tx = db.read()?;
    let head = tx.stream_head(OUTBOX_STREAM)?;
    if head == 0 || tx.events(OUTBOX_STREAM, 0, 1)?.is_empty() {
        return Ok(0);
    }
    drop(tx);
    db.update(|tx| {
        let mut total = 0;
        loop {
            match tx.trim(OUTBOX_STREAM, head, true)? {
                0 => return Ok(total),
                n => total += n as u64,
            }
        }
    })
}

impl SearchIndex {
    /// Open the index described by `config` for `db`, creating it if needed. Index
    /// data that is missing, damaged or belongs to another database or configuration
    /// is not an error: the next [`SearchIndex::sync`] refills it.
    pub fn open(db: &Db, config: SearchConfig) -> Result<SearchIndex> {
        let (storage, identity, database) = Self::prepare(db, &config)?;
        let keyword: Option<Box<dyn KeywordIndex>> = match config.keyword {
            KeywordEngine::None => None,
            KeywordEngine::Basic => Some(Box::new(BasicKeywordIndex::new())),
            KeywordEngine::Tantivy => {
                #[cfg(feature = "tantivy")]
                {
                    Some(Box::new(crate::tantivy_index::TantivyKeywordIndex::open(
                        storage.clone(),
                        &identity,
                        config.writer_heap_bytes,
                        config.verify_on_open,
                    )?))
                }
                #[cfg(not(feature = "tantivy"))]
                {
                    return Err(Error::invalid("this build has no Tantivy support (cargo feature `tantivy`)"));
                }
            }
        };
        let vector: Option<Box<dyn VectorIndex>> = match &config.vector {
            None => None,
            Some(v) => match v.engine {
                VectorEngine::Exact => {
                    Some(Box::new(ExactVectorIndex::open(storage.clone(), &identity, v.dimensions)?))
                }
                VectorEngine::ExactInt8 => {
                    Some(Box::new(crate::vector::Int8VectorIndex::open(storage.clone(), &identity, v.dimensions)?))
                }
                VectorEngine::ExactBinary => {
                    Some(Box::new(crate::vector::BinaryVectorIndex::open(storage.clone(), &identity, v.dimensions)?))
                }
                VectorEngine::Usearch => {
                    #[cfg(feature = "usearch")]
                    {
                        Some(Box::new(crate::vector::UsearchVectorIndex::open(
                            storage.clone(),
                            &identity,
                            v.dimensions,
                        )?))
                    }
                    #[cfg(not(feature = "usearch"))]
                    {
                        return Err(Error::invalid("this build has no USearch support (cargo feature `usearch`)"));
                    }
                }
            },
        };
        Self::assemble(config, database, &storage, keyword, vector)
    }

    /// Like [`SearchIndex::open`], with index implementations supplied by the caller.
    /// `make` receives where to keep data and the identity to store with it; an
    /// implementation must come back empty at [`Watermark::EMPTY`] when what it finds was
    /// stored under another identity.
    pub fn open_with(
        db: &Db,
        config: SearchConfig,
        make: impl FnOnce(&Storage, &str) -> Result<(Option<Box<dyn KeywordIndex>>, Option<Box<dyn VectorIndex>>)>,
    ) -> Result<SearchIndex> {
        let (storage, identity, database) = Self::prepare(db, &config)?;
        let (keyword, vector) = make(&storage, &identity)?;
        Self::assemble(config, database, &storage, keyword, vector)
    }

    fn prepare(db: &Db, config: &SearchConfig) -> Result<(Storage, String, DatabaseId)> {
        validate_id("search index name", &config.name)?;
        validate_id("feed consumer", &config.consumer_name())?;
        if config.collections.is_empty() {
            return Err(Error::invalid("a search index needs at least one collection"));
        }
        for c in &config.collections {
            validate_name("collection", c)?;
            if c.starts_with("_search") {
                return Err(Error::invalid("collections starting with _search cannot be indexed"));
            }
        }
        if config.batch_size == 0 {
            return Err(Error::invalid("batch_size must be at least 1"));
        }
        if let Some(v) = &config.vector {
            if v.model.is_empty() {
                return Err(Error::invalid("the vector index needs the name of its embedding model"));
            }
            if v.dimensions == 0 {
                return Err(Error::invalid("the vector index needs at least one dimension"));
            }
        }
        // Checked before anything is written, so a refused configuration leaves the
        // database as it was (the change feed off if it was off).
        if config.keyword == KeywordEngine::None && config.vector.is_none() {
            return Err(Error::invalid("a search index needs a keyword index, a vector index, or both"));
        }
        if config.read_only {
            if !db.read()?.feed_enabled()? {
                return Err(Error::invalid("a read-only search index needs the database's change feed on"));
            }
            let database = db
                .read()?
                .database_id()?
                .ok_or_else(|| Error::corrupt("the change feed is on but the database has no id"))?;
            let mut id = [0u8; 16];
            getrandom::fill(&mut id).map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
            let id: String = id.iter().map(|b| format!("{b:02x}")).collect();
            return Ok((Storage::Memory, format!("{id}|{database}|{}", config.fingerprint()), database));
        }
        let database = feed_ready(db, config)?;
        drain_outbox(db)?;
        let (id, key) = meta_record(db, &config.name)?;
        let encrypted = db.info()?.encrypted;
        let storage = match (&config.dir, config.protection) {
            (None, _) | (_, Protection::MemoryOnly) => Storage::Memory,
            (Some(dir), Protection::Auto) if encrypted => {
                Storage::Sealed { dir: dir.clone(), key, owner_only: config.owner_only }
            }
            (Some(dir), Protection::Auto) => Storage::Plain { dir: dir.clone(), owner_only: config.owner_only },
        };
        if let Some(dir) = storage.dir() {
            std::fs::create_dir_all(dir)?;
        }
        // The database id is part of the identity: an index written for another database
        // is discarded on open, and its feed positions are never compared with ours.
        Ok((storage, format!("{id}|{database}|{}", config.fingerprint()), database))
    }

    fn assemble(
        config: SearchConfig,
        database: DatabaseId,
        storage: &Storage,
        keyword: Option<Box<dyn KeywordIndex>>,
        vector: Option<Box<dyn VectorIndex>>,
    ) -> Result<SearchIndex> {
        if keyword.is_none() && vector.is_none() {
            return Err(Error::invalid("a search index needs a keyword index, a vector index, or both"));
        }
        if let (Some(v), Some(cfg)) = (&vector, &config.vector) {
            if v.dimensions() != cfg.dimensions {
                return Err(Error::invalid("the vector index does not have the configured dimensions"));
            }
        }
        Ok(SearchIndex {
            storage_kind: match storage {
                Storage::Memory => "memory",
                Storage::Plain { .. } => "plain",
                Storage::Sealed { .. } => "sealed",
            },
            config,
            database,
            keyword,
            vector,
            sync: Mutex::new(SyncState { last_persist: Instant::now(), events_since_persist: 0, acked: None }),
            positions_checked: AtomicBool::new(false),
        })
    }

    pub fn config(&self) -> &SearchConfig {
        &self.config
    }

    fn parts(&self) -> Vec<&dyn IndexPart> {
        let mut parts: Vec<&dyn IndexPart> = Vec::with_capacity(2);
        if let Some(k) = &self.keyword {
            parts.push(k.as_ref());
        }
        if let Some(v) = &self.vector {
            parts.push(v.as_ref());
        }
        parts
    }

    /// The feed position a part is at, or `None` when it has nothing to continue from
    /// (never filled, or interrupted while refilling).
    fn position(&self, w: Watermark) -> Option<FeedPosition> {
        match w {
            Watermark::At { seq, token } if seq > 0 => Some(FeedPosition { database: self.database, seq, token }),
            _ => None,
        }
    }

    /// A stored record as the index sees it, with its revision recomputed from content.
    fn decode(&self, id: &str, value: &Value) -> Result<Document> {
        let mut doc = (self.config.decode)(id, value)?;
        doc.revision = content_revision(&doc);
        Ok(doc)
    }

    fn lag_in<T: Read + ?Sized>(&self, tx: &T) -> Result<(u64, Lag)> {
        if !tx.feed_enabled()? {
            // Someone turned the feed off: nothing can be followed until sync turns it on.
            return Ok((0, Lag { events_behind: 0, rebuilding: true, oldest_pending_ms: None }));
        }
        let head = tx.feed_head()?;
        let mut lowest = head.seq;
        let mut rebuilding = head.database != self.database;
        let checked = self.positions_checked.load(Ordering::Acquire);
        for part in self.parts() {
            match self.position(part.state()) {
                None => rebuilding = true,
                // Ahead of the database, or at its newest commit number with another
                // token: the database went back in time. As good as empty until rebuilt.
                Some(p) if p.seq > head.seq || (p.seq == head.seq && p.token != head.token) => rebuilding = true,
                // Until the first sync, the position as found on disk is checked against
                // the feed in full (a database restored and written past it, or trimmed).
                Some(p) if !checked && !matches!(tx.feed_read(&p, 1)?, FeedBatch::Changes { .. }) => rebuilding = true,
                Some(p) => lowest = lowest.min(p.seq),
            }
        }
        if rebuilding {
            return Ok((head.seq, Lag { events_behind: head.seq, rebuilding: true, oldest_pending_ms: None }));
        }
        Ok((head.seq, Lag { events_behind: head.seq - lowest, rebuilding: false, oldest_pending_ms: None }))
    }

    /// Where the index stands against the database right now.
    pub fn status(&self, db: &Db) -> Result<Status> {
        let (head, lag) = self.lag_in(&db.read()?)?;
        let describe = |p: &dyn IndexPart| PartStatus {
            engine: p.engine(),
            searchable: p.state(),
            durable: p.durable_state(),
            stats: p.stats(),
        };
        Ok(Status {
            head,
            keyword: self.keyword.as_ref().map(|k| describe(k.as_ref())),
            vector: self.vector.as_ref().map(|v| describe(v.as_ref())),
            lag,
            storage: self.storage_kind,
        })
    }

    fn input<'a>(&self, collection: &'a str, doc: &'a Document) -> DocInput<'a> {
        let model_matches = self.config.vector.as_ref().is_some_and(|v| {
            doc.embedding_model.as_deref() == Some(v.model.as_str()) && doc.dimensions() == v.dimensions
        });
        DocInput {
            collection,
            id: &doc.id,
            revision: doc.revision,
            acl: &doc.acl,
            text: &doc.text,
            chunks: if model_matches { &doc.chunks } else { &[] },
        }
    }

    /// Apply every committed change the indexes have not seen yet, read from the
    /// database's change feed. Parts that cannot continue from where they are (never
    /// filled, interrupted while refilling, lost or damaged, behind a trimmed feed, or at
    /// a position that is not in this database's history because it was restored from
    /// an older copy or lost commits) are refilled from the records first.
    ///
    /// Safe to call at any time and after any interruption.
    pub fn sync(&self, db: &Db) -> Result<SyncReport> {
        let mut state = self.sync.lock().map_err(poisoned)?;
        let mut report = SyncReport::default();
        let parts = self.parts();
        feed_ready(db, &self.config)?;

        let mut to_rebuild: Vec<&dyn IndexPart> = Vec::new();
        {
            let tx = db.read()?;
            for part in &parts {
                let can_continue = match self.position(part.state()) {
                    None => false,
                    Some(p) => matches!(tx.feed_read(&p, 1)?, FeedBatch::Changes { .. }),
                };
                if !can_continue {
                    to_rebuild.push(*part);
                }
            }
        }
        if !to_rebuild.is_empty() {
            self.rebuild_parts(db, &to_rebuild, &mut report)?;
        }

        let mut moved_away = false;
        loop {
            let tx = db.read()?;
            let Some(lowest) = parts.iter().filter_map(|p| self.position(p.state())).min_by_key(|p| p.seq) else {
                return Err(Error::Io("a search index part is still marked as rebuilding after its refill".into()));
            };
            let (commits, last) = match tx.feed_read(&lowest, self.config.batch_size)? {
                FeedBatch::Changes { commits, last, .. } => (commits, last),
                FeedBatch::FellBehind { .. } | FeedBatch::Diverged { .. } => {
                    // Trimmed or rewound underneath us (another process, a forced trim).
                    drop(tx);
                    if moved_away {
                        return Err(Error::conflict(
                            "the change feed moved away from the search index twice in one sync; try again",
                        ));
                    }
                    moved_away = true;
                    self.rebuild_parts(db, &parts, &mut report)?;
                    continue;
                }
            };
            if commits.is_empty() {
                break;
            }
            // Several changes to one record in a batch need only its final state, which
            // is read from the same transaction as the feed.
            let mut changed: BTreeMap<(String, String), u64> = BTreeMap::new();
            let mut read = 0u64;
            for commit in &commits {
                for change in &commit.changes {
                    read += 1;
                    match change {
                        Change::RecordPut { collection, id, .. } | Change::RecordDeleted { collection, id, .. }
                            if self.config.collections.contains(collection) =>
                        {
                            changed.insert((collection.clone(), id.clone()), commit.seq);
                        }
                        _ => {}
                    }
                }
            }
            report.events += read;
            for ((collection, id), seq) in &changed {
                let current = match tx.get(collection, id)? {
                    None => None,
                    Some(rec) => match self.decode(id, &rec.value) {
                        Ok(doc) => Some(doc),
                        Err(_) => {
                            report.skipped += 1;
                            None
                        }
                    },
                };
                match &current {
                    Some(_) => report.upserts += 1,
                    None => report.deletes += 1,
                }
                for part in &parts {
                    if part.state().seq().is_some_and(|w| w >= *seq) {
                        continue; // this part already has the change
                    }
                    match &current {
                        Some(doc) => part.upsert(&self.input(collection, doc))?,
                        None => part.delete(collection, id)?,
                    }
                }
            }
            drop(tx);
            state.events_since_persist += read;
            let snapshot_due = state.events_since_persist >= self.config.snapshot_every_events;
            for part in &parts {
                if part.state().seq().is_some_and(|w| w < last.seq) {
                    part.commit(Watermark::at(last.seq, last.token), snapshot_due || part.persist_is_cheap())?;
                }
            }
            if snapshot_due {
                state.events_since_persist = 0;
                state.last_persist = Instant::now();
            }
        }

        if state.last_persist.elapsed() >= self.config.snapshot_min_interval {
            self.persist_parts(&mut state)?;
        }
        self.acknowledge(db, &mut state)?;
        self.positions_checked.store(true, Ordering::Release);
        report.lag = self.lag_in(&db.read()?)?.1;
        Ok(report)
    }

    /// Save every part whose latest state is not on disk yet.
    fn persist_parts(&self, state: &mut SyncState) -> Result<()> {
        for part in self.parts() {
            if part.durable_state() != part.state() {
                part.commit(part.state(), true)?;
            }
        }
        state.events_since_persist = 0;
        state.last_persist = Instant::now();
        Ok(())
    }

    /// Tell the change feed how far this index has durably got, so it keeps the commits
    /// the index would need after a restart (and may trim the rest).
    fn acknowledge(&self, db: &Db, state: &mut SyncState) -> Result<()> {
        if !self.config.feed_consumer || self.config.read_only {
            return Ok(());
        }
        let positions: Option<Vec<FeedPosition>> =
            self.parts().iter().map(|p| self.position(p.durable_state())).collect();
        let Some(durable) = positions.and_then(|p| p.into_iter().min_by_key(|p| p.seq)) else {
            return Ok(());
        };
        if state.acked == Some(durable.seq) {
            return Ok(());
        }
        let name = self.config.consumer_name();
        let result = db.update(|tx| match tx.feed_consumer(&name)? {
            Some(c) if !c.fell_behind => tx.feed_ack(&name, &durable),
            _ => tx.feed_register(&name, &durable),
        });
        match result {
            Ok(()) => state.acked = Some(durable.seq),
            // The saved position is no longer in the feed (trimmed past, or the database
            // went back in time). The next sync refills the index and registers again.
            Err(Error::Conflict(_)) => state.acked = None,
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Save everything now, whatever the snapshot interval says, and acknowledge it.
    pub fn flush(&self, db: &Db) -> Result<()> {
        let mut state = self.sync.lock().map_err(poisoned)?;
        self.persist_parts(&mut state)?;
        self.acknowledge(db, &mut state)
    }

    /// Unregister this index as a change feed consumer, so that the feed no longer keeps
    /// commits for it. For an index that will not be used again (its files can then be
    /// deleted); the next `sync` of this index registers it again. Returns whether it
    /// was registered.
    pub fn release(&self, db: &Db) -> Result<bool> {
        let mut state = self.sync.lock().map_err(poisoned)?;
        state.acked = None;
        if self.config.read_only {
            return Ok(false);
        }
        let name = self.config.consumer_name();
        db.update(|tx| tx.feed_unregister(&name))
    }

    /// Throw the index contents away and refill them from the records.
    pub fn rebuild(&self, db: &Db) -> Result<SyncReport> {
        let mut report = SyncReport::default();
        {
            let _state = self.sync.lock().map_err(poisoned)?;
            feed_ready(db, &self.config)?;
            self.rebuild_parts(db, &self.parts(), &mut report)?;
        }
        let after = self.sync(db)?;
        report.events = after.events;
        report.lag = after.lag;
        Ok(report)
    }

    fn rebuild_parts(&self, db: &Db, parts: &[&dyn IndexPart], report: &mut SyncReport) -> Result<()> {
        // The feed position is read BEFORE the records. A change committed while the scan
        // runs is either seen by the scan, or is in the feed after this position and is
        // replayed afterwards, or both; applying it twice is harmless.
        let head = db.read()?.feed_head()?;
        for part in parts {
            part.clear()?;
        }
        for collection in &self.config.collections {
            let mut after: Option<String> = None;
            loop {
                // A fresh snapshot per page, so a long rebuild does not pin old pages
                // of the database.
                let page = db.read()?.scan(collection, after.as_deref(), self.config.batch_size.min(1000))?;
                let Some(last) = page.last() else { break };
                after = Some(last.id.clone());
                for rec in &page {
                    match self.decode(&rec.id, &rec.value) {
                        Ok(doc) => {
                            report.upserts += 1;
                            for part in parts {
                                part.upsert(&self.input(collection, &doc))?;
                            }
                        }
                        Err(_) => report.skipped += 1,
                    }
                }
            }
        }
        for part in parts {
            part.commit(Watermark::at(head.seq, head.token), true)?;
        }
        report.rebuilt_parts += parts.len() as u32;
        Ok(())
    }

    /// Search, then re-check every candidate against the database.
    ///
    /// A hit is returned only if, in one snapshot of the database taken for this call,
    /// the document exists, has the revision that was indexed, and `access` permits
    /// it. The returned document is the one read from that snapshot.
    pub fn search(&self, db: &Db, request: &SearchRequest, access: &Access) -> Result<SearchResponse> {
        if request.strict {
            self.sync(db)?;
        }
        // The snapshot comes first: anything indexed after it has a revision the
        // snapshot does not know and is dropped by the re-check.
        let tx = db.read()?;
        self.search_with(&tx, request, access)
    }

    /// Like [`SearchIndex::search`], but every candidate is re-checked in the caller's
    /// transaction `tx` (read or write), so the hits agree with everything else the
    /// caller reads in it. Used by the DriplyQL `search` stage and by memory recall.
    /// `strict` is refused here: catching up needs the database, not a transaction;
    /// call [`SearchIndex::sync`] first instead.
    pub fn search_in<T: Read + ?Sized>(
        &self,
        tx: &T,
        request: &SearchRequest,
        access: &Access,
    ) -> Result<SearchResponse> {
        if request.strict {
            return Err(Error::invalid("a strict search needs the database: call sync first, or use search"));
        }
        self.search_with(tx, request, access)
    }

    fn search_with<T: Read + ?Sized>(
        &self,
        tx: &T,
        request: &SearchRequest,
        access: &Access,
    ) -> Result<SearchResponse> {
        let text = request.text.as_deref().filter(|t| !t.trim().is_empty());
        // The query's words, to point a hit found only by its words at its best chunk.
        let query_words: std::collections::BTreeSet<String> =
            text.map(|t| crate::text::tokenize(t).collect()).unwrap_or_default();
        let keyword = match (text, &self.keyword) {
            (Some(text), Some(index)) => Some((text, index)),
            (Some(_), None) => return Err(Error::invalid("this search index has no keyword index")),
            (None, _) => None,
        };
        let vector = match (&request.vector, &self.vector) {
            (Some(v), Some(index)) => Some((v, index)),
            (Some(_), None) => return Err(Error::invalid("this search index has no vector index")),
            (None, _) => None,
        };
        if keyword.is_none() && vector.is_none() {
            return Err(Error::invalid("a search needs some text, a vector, or both"));
        }
        if !request.rrf_k.is_finite() || request.rrf_k < 0.0 {
            return Err(Error::invalid("rrf_k must be zero or more"));
        }
        if let Some(wanted) = &request.collections {
            if let Some(unknown) = wanted.iter().find(|c| !self.config.collections.contains(c)) {
                return Err(Error::invalid(format!("collection {unknown:?} is not covered by this search index")));
            }
        }
        let collections: Vec<String> = self
            .config
            .collections
            .iter()
            .filter(|c| request.collections.as_ref().is_none_or(|wanted| wanted.contains(c)))
            .filter(|c| access.permits_collection(c))
            .cloned()
            .collect();

        let (_, lag) = self.lag_in(tx)?;
        let mut diagnostics = Diagnostics::default();
        if collections.is_empty() || request.limit == 0 {
            return Ok(SearchResponse { hits: Vec::new(), lag, diagnostics });
        }
        let filter = Filter { collections: &collections, principals: access.principals.as_deref() };

        type Key = (String, String);
        let mut verdicts: HashMap<(Key, u64), Option<Document>> = HashMap::new();
        let mut fetch = request.limit.saturating_mul(request.oversample.max(1)).max(10);
        let ceiling = request.limit.saturating_mul(64).clamp(1000, 100_000);
        let mut vector_seen_before: Option<usize> = None;
        loop {
            diagnostics.rounds += 1;
            let keyword_hits = match &keyword {
                Some((text, index)) => index.search(text, &filter, fetch)?,
                None => Vec::new(),
            };
            let vector_chunks = match &vector {
                Some((v, index)) => index.search(v, &filter, fetch)?,
                None => Vec::new(),
            };
            diagnostics.keyword_candidates = keyword_hits.len();
            diagnostics.vector_candidates = vector_chunks.len();
            // A short list means the index has nothing more, except that an
            // approximate vector index can come up short by itself: believe it only
            // once asking for more did not produce more.
            let vector_done = match &vector {
                Some((_, index)) if !index.is_exact() => {
                    vector_chunks.len() < fetch && vector_seen_before == Some(vector_chunks.len())
                }
                _ => vector_chunks.len() < fetch,
            };
            vector_seen_before = Some(vector_chunks.len());
            let exhausted = keyword_hits.len() < fetch && vector_done;
            // Several chunks of one document may match: keep the best (the first).
            let mut vector_hits: Vec<Candidate> = Vec::with_capacity(vector_chunks.len());
            for c in vector_chunks {
                if !vector_hits.iter().any(|h| h.collection == c.collection && h.id == c.id) {
                    vector_hits.push(c);
                }
            }

            let key_of = |c: &Candidate| (c.collection.clone(), c.id.clone());
            // If an index returns a document twice, its best-ranked entry counts.
            let by_key = |list: &[Candidate]| -> HashMap<Key, Candidate> {
                let mut map = HashMap::new();
                for c in list {
                    map.entry(key_of(c)).or_insert_with(|| c.clone());
                }
                map
            };
            let (from_keyword, from_vector) = (by_key(&keyword_hits), by_key(&vector_hits));
            let mut lists: Vec<Vec<Key>> = Vec::new();
            if keyword.is_some() {
                lists.push(keyword_hits.iter().map(key_of).collect());
            }
            if vector.is_some() {
                lists.push(vector_hits.iter().map(key_of).collect());
            }
            let fused = reciprocal_rank_fusion(&lists, request.rrf_k);
            let single_list = lists.len() == 1;

            let mut hits = Vec::new();
            let (mut deleted, mut stale, mut forbidden) = (0, 0, 0);
            for f in fused {
                let k = from_keyword.get(&f.key);
                let v = from_vector.get(&f.key);
                let (collection, id) = &f.key;
                // Both indexes must have seen the same revision, and it must be the
                // current one.
                let revision = match (k, v) {
                    (Some(a), Some(b)) if a.revision != b.revision => {
                        stale += 1;
                        continue;
                    }
                    (Some(a), _) => a.revision,
                    (None, Some(b)) => b.revision,
                    (None, None) => continue,
                };
                let verdict = match verdicts.get(&(f.key.clone(), revision)) {
                    Some(seen) => seen.clone(),
                    None => {
                        let checked = match tx.get(collection, id)? {
                            None => {
                                deleted += 1;
                                None
                            }
                            Some(rec) => match self.decode(id, &rec.value) {
                                Err(_) => {
                                    deleted += 1; // no longer a document
                                    None
                                }
                                Ok(doc) if doc.revision != revision => {
                                    stale += 1;
                                    None
                                }
                                Ok(doc) if !access.permits(collection, &doc.acl) => {
                                    forbidden += 1;
                                    None
                                }
                                Ok(doc) => Some(doc),
                            },
                        };
                        verdicts.insert((f.key.clone(), revision), checked.clone());
                        checked
                    }
                };
                let Some(document) = verdict else { continue };
                let chunk = v
                    .and_then(|c| c.chunk)
                    .and_then(|n| {
                        document.chunks.get(n as usize).map(|c| ChunkRef { index: n, start: c.start, end: c.end })
                    })
                    .or_else(|| if k.is_some() { keyword_chunk(&document, &query_words) } else { None });
                let (mut keyword_rank, mut vector_rank) = (None, None);
                let mut ranks = f.ranks.iter();
                if keyword.is_some() {
                    keyword_rank = ranks.next().copied().flatten();
                }
                if vector.is_some() {
                    vector_rank = ranks.next().copied().flatten();
                }
                let score = match (single_list, k, v) {
                    (true, Some(c), _) | (true, None, Some(c)) => c.score,
                    _ => f.score,
                };
                hits.push(Hit { collection: collection.clone(), document, score, keyword_rank, vector_rank, chunk });
                if hits.len() == request.limit {
                    break;
                }
            }
            diagnostics.dropped_deleted += deleted;
            diagnostics.dropped_stale += stale;
            diagnostics.dropped_forbidden += forbidden;
            if hits.len() == request.limit || exhausted || fetch >= ceiling {
                return Ok(SearchResponse { hits, lag, diagnostics });
            }
            // Too many candidates were dropped: ask the indexes for more.
            fetch = fetch.saturating_mul(4).min(ceiling);
        }
    }
}

/// The chunk of `document` holding the most distinct words of the query, the earliest of
/// equals; None without chunks or when no chunk holds any of them.
fn keyword_chunk(document: &Document, query: &std::collections::BTreeSet<String>) -> Option<ChunkRef> {
    if query.is_empty() {
        return None;
    }
    let mut best: Option<(usize, ChunkRef)> = None;
    for (i, c) in document.chunks.iter().enumerate() {
        let Some(text) = document.text.get(c.start as usize..c.end as usize) else { continue };
        let found: std::collections::BTreeSet<String> =
            crate::text::tokenize(text).filter(|w| query.contains(w)).collect();
        if !found.is_empty() && best.as_ref().is_none_or(|(n, _)| found.len() > *n) {
            best = Some((found.len(), ChunkRef { index: i as u32, start: c.start, end: c.end }));
        }
    }
    best.map(|(_, c)| c)
}

#[cfg(test)]
mod default_engine {
    #[test]
    fn exact_is_the_default_vector_engine() {
        assert_eq!(super::VectorEngine::default(), super::VectorEngine::Exact);
    }
}
