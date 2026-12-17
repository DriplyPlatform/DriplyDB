//! Shared helpers for the driply-search integration tests.
#![allow(dead_code)]

use driply_core::{Db, Durability, Encryption, Options, Read};
use driply_search::{
    delete_document, put_document, Access, Document, HashEmbedder, KeywordEngine, SearchConfig, SearchIndex,
    SearchRequest, VectorConfig, VectorEngine,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

pub const DIMS: usize = 32;
pub const COLLECTION: &str = "docs";

/// A scratch directory holding one database file and one index directory, removed
/// when dropped.
pub struct Temp(pub PathBuf);

impl Temp {
    pub fn new(name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-search-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Temp(p)
    }
    pub fn db_path(&self) -> PathBuf {
        self.0.join("data.drip")
    }
    pub fn index_dir(&self) -> PathBuf {
        self.0.join("index")
    }
    pub fn db(&self) -> Db {
        open_db(&self.db_path(), false)
    }
    pub fn encrypted_db(&self) -> Db {
        open_db(&self.db_path(), true)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn open_db(path: &Path, encrypted: bool) -> Db {
    open_db_with(path, encrypted, Durability::NoSync)
}

/// Durable commits, for tests that kill the process: redb drops commits made without
/// sync when the process dies, and the test would have nothing to check.
pub fn open_durable_db(path: &Path, encrypted: bool) -> Db {
    open_db_with(path, encrypted, Durability::Durable)
}

fn open_db_with(path: &Path, encrypted: bool, durability: Durability) -> Db {
    let options =
        Options { durability, encryption: encrypted.then(|| Encryption::raw_key([0x5A; 32])), ..Options::default() };
    Db::open(path, options).unwrap()
}

/// Every combination of engines this build has.
pub fn engines() -> Vec<(KeywordEngine, VectorEngine)> {
    let mut keyword = vec![KeywordEngine::Basic];
    if cfg!(feature = "tantivy") {
        keyword.push(KeywordEngine::Tantivy);
    }
    // The quantized engines (ADR 0014) share all the bookkeeping with `Exact`.
    let mut vector = vec![VectorEngine::Exact, VectorEngine::ExactInt8, VectorEngine::ExactBinary];
    if cfg!(feature = "usearch") {
        vector.push(VectorEngine::Usearch);
    }
    keyword.into_iter().flat_map(|k| vector.iter().map(move |v| (k, *v))).collect()
}

pub fn embedder() -> HashEmbedder {
    HashEmbedder::new(DIMS)
}

/// Keyword and vector index over `docs`, saving at once (no snapshot delay).
pub fn config(keyword: KeywordEngine, vector: VectorEngine, dir: Option<PathBuf>) -> SearchConfig {
    let mut c = SearchConfig::new([COLLECTION]);
    c.keyword = keyword;
    c.vector = Some(VectorConfig { engine: vector, model: embedder().model_id_owned(), dimensions: DIMS });
    c.dir = dir;
    c.snapshot_min_interval = Duration::ZERO;
    c.writer_heap_bytes = 50_000_000;
    c
}

pub trait ModelId {
    fn model_id_owned(&self) -> String;
}
impl ModelId for HashEmbedder {
    fn model_id_owned(&self) -> String {
        use driply_search::Embedder;
        self.model_id().to_string()
    }
}

/// A document with embedded chunks.
pub fn doc(id: &str, text: &str, acl: &[&str]) -> Document {
    let mut d = Document::new(id, text).with_acl(acl.iter().copied());
    d.chunk_and_embed(&embedder(), 64, 8).unwrap();
    d
}

pub fn put(db: &Db, d: &Document) -> u64 {
    db.update(|tx| put_document(tx, COLLECTION, d, 1_000)).unwrap()
}

pub fn remove(db: &Db, id: &str) -> bool {
    db.update(|tx| delete_document(tx, COLLECTION, id, 1_000)).unwrap()
}

pub fn ids(index: &SearchIndex, db: &Db, request: &SearchRequest, access: &Access) -> Vec<String> {
    index.search(db, request, access).unwrap().hits.into_iter().map(|h| h.document.id).collect()
}

pub fn keyword_ids(index: &SearchIndex, db: &Db, text: &str, access: &Access) -> Vec<String> {
    ids(index, db, &SearchRequest::keyword(text, 50), access)
}

pub fn vector_ids(index: &SearchIndex, db: &Db, text: &str, access: &Access) -> Vec<String> {
    ids(index, db, &SearchRequest::vector(embedder().embed_one(text), 50), access)
}

/// Every document of the collection, read from the database.
pub fn all_documents(db: &Db) -> Vec<Document> {
    let tx = db.read().unwrap();
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = tx.scan(COLLECTION, after.as_deref(), 1000).unwrap();
        let Some(last) = page.last() else { break };
        after = Some(last.id.clone());
        out.extend(page.iter().map(|r| Document::from_value(&r.id, &r.value).unwrap()));
    }
    out
}

/// The index, once synced, holds exactly the database's documents: the same number,
/// and each one is found through a word only it contains (see `unique_word`) and
/// through its own vector.
pub fn assert_index_matches_db(index: &SearchIndex, db: &Db, context: &str) {
    let report = index.sync(db).unwrap();
    assert!(report.lag.is_caught_up(), "{context}: not caught up: {report:?}");
    let docs = all_documents(db);
    let status = index.status(db).unwrap();
    if let Some(k) = status.keyword {
        assert_eq!(k.stats.docs, docs.len() as u64, "{context}: keyword index document count");
    }
    if let Some(v) = status.vector {
        assert_eq!(v.stats.docs, docs.len() as u64, "{context}: vector index document count");
        assert_eq!(
            v.stats.entries,
            docs.iter().map(|d| d.chunks.len() as u64).sum::<u64>(),
            "{context}: vector index chunk count"
        );
    }
    for d in &docs {
        let word = d.text.split_whitespace().next().unwrap();
        if status.keyword.is_some() {
            let found = keyword_ids(index, db, word, &Access::all());
            assert_eq!(found, std::slice::from_ref(&d.id), "{context}: keyword search for {word:?}");
        }
        if let Some(v) = status.vector {
            // Searching with a chunk's own vector must return its document with a
            // similarity of 1: the index holds this vector, for this document. An exact
            // index must rank it in the top five. An approximate one is allowed to miss
            // it there (that is what approximate means), so it is asked for everything.
            let limit = if v.engine == "exact" { 5 } else { docs.len() + 10 };
            let response = index.search(db, &SearchRequest::vector(d.chunks[0].vector.clone(), limit), &Access::all());
            let hits = response.unwrap().hits;
            let own = hits.iter().find(|h| h.document.id == d.id);
            let own = own.unwrap_or_else(|| panic!("{context}: vector search for {} ({} hits)", d.id, hits.len()));
            // int8 codes (ADR 0014) give back a little under 1 for the vector itself.
            let min = if v.engine == "exact-int8" { 0.99 } else { 0.999 };
            assert!(own.score > min, "{context}: {} is indexed with another vector (similarity {})", d.id, own.score);
        }
    }
}

/// Text whose first word occurs in no other document or version, followed by two
/// words every such text shares and fourteen that are its own.
///
/// Most of the words differ on purpose. Texts that share almost every word get almost
/// identical embeddings, and USearch does not reliably return near-identical vectors:
/// measured on a fresh index of 200 such vectors, 143 were not found by their own
/// vector even when everything was asked for (ADR 0008, "Not covered"). An earlier
/// version of this helper shared eight words of nine, and the kill test then failed
/// now and then for that reason, not because of anything recovery did.
pub fn unique_text(id: &str, version: u64) -> String {
    let mut text = format!("uniq{id}v{version} shared rivers");
    let mut x = version.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
    for b in id.bytes() {
        x = (x ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01B3);
    }
    for _ in 0..14 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        text.push_str(&format!(" w{}", x % 1_000_000));
    }
    text
}

/// Every byte of every file under `dir`.
pub fn all_bytes(dir: &Path) -> Vec<u8> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else { return out };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(all_bytes(&p));
        } else {
            out.extend(std::fs::read(&p).unwrap_or_default());
        }
    }
    out
}

pub fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}
