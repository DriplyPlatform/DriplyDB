//! Vector index: one entry per chunk, cosine similarity.
//!
//! [`VectorStore`] does everything that does not depend on the search algorithm: which
//! chunk keys belong to which document, its revision and ACL, the watermark, and the
//! snapshot file. The algorithm sits behind [`VectorEngineImpl`]: [`ExactEngine`]
//! compares the query with every vector; the USearch engine (feature `usearch`) uses
//! an approximate graph index.
//!
//! The whole index is held in memory. Saving writes one snapshot file with everything
//! in it, replaced atomically, so the vectors and the watermark can never disagree.

use crate::bytes::{Reader, Writer};
use crate::doc::acl_permits;
use crate::part::{doc_key, split_key, Candidate, DocInput, Filter, IndexPart, PartStats, VectorIndex, Watermark};
use crate::snapshot::{self, Storage};
use driply_types::{Error, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

const SNAPSHOT_KIND: &str = "vector";
const SNAPSHOT_FILE: &str = "vector.snap";

/// The nearest-neighbour algorithm under a [`VectorStore`].
pub trait VectorEngineImpl: Send + Sync + Sized {
    const NAME: &'static str;
    /// Whether a search always returns the true nearest neighbours.
    const EXACT: bool;
    fn create(dimensions: usize) -> Result<Self>;
    fn add(&mut self, key: u64, vector: &[f32]) -> Result<()>;
    fn remove(&mut self, key: u64) -> Result<()>;
    /// Up to `limit` keys accepted by `keep`, most similar first, with their cosine
    /// similarity.
    fn search(&self, query: &[f32], limit: usize, keep: &(dyn Fn(u64) -> bool + Sync)) -> Result<Vec<(u64, f32)>>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn save(&self) -> Result<Vec<u8>>;
    fn load(dimensions: usize, bytes: &[u8]) -> Result<Self>;
}

struct VDoc {
    revision: u64,
    acl: Vec<String>,
    keys: Vec<u64>,
}

struct Inner<E> {
    engine: E,
    docs: HashMap<Arc<str>, VDoc>,
    by_key: HashMap<u64, (Arc<str>, u32)>,
    next_key: u64,
    state: Watermark,
    durable: Watermark,
}

impl<E: VectorEngineImpl> Inner<E> {
    fn fresh(dimensions: usize) -> Result<Self> {
        Ok(Inner {
            engine: E::create(dimensions)?,
            docs: HashMap::new(),
            by_key: HashMap::new(),
            next_key: 1,
            state: Watermark::EMPTY,
            durable: Watermark::EMPTY,
        })
    }

    fn remove(&mut self, key: &str) -> Result<()> {
        if let Some(doc) = self.docs.remove(key) {
            for k in doc.keys {
                self.by_key.remove(&k);
                self.engine.remove(k)?;
            }
        }
        Ok(())
    }

    fn encode(&self, identity: &str, dimensions: usize) -> Result<Vec<u8>> {
        let mut w = Writer::default();
        w.str(identity);
        let (tag, seq, token) = self.state.encode();
        w.u8(tag);
        w.u64(seq);
        w.u64(token);
        w.u32(dimensions as u32);
        w.u64(self.next_key);
        w.u64(self.docs.len() as u64);
        for (key, doc) in &self.docs {
            w.str(key);
            w.u64(doc.revision);
            w.u64(doc.acl.len() as u64);
            for a in &doc.acl {
                w.str(a);
            }
            w.u64(doc.keys.len() as u64);
            for k in &doc.keys {
                w.u64(*k);
            }
        }
        w.bytes(&self.engine.save()?);
        Ok(w.0)
    }

    fn decode(body: &[u8], identity: &str, dimensions: usize) -> Result<Self> {
        let bad = |why: &str| Error::corrupt(format!("vector index snapshot: {why}"));
        let mut r = Reader::new(body);
        if r.str()? != identity {
            return Err(bad("belongs to another index or configuration"));
        }
        let (tag, seq, token) = (r.u8()?, r.u64()?, r.u64()?);
        let state = Watermark::decode(tag, seq, token).ok_or_else(|| bad("unknown state"))?;
        if r.u32()? as usize != dimensions {
            return Err(bad("wrong number of dimensions"));
        }
        let next_key = r.u64()?;
        let mut docs = HashMap::new();
        let mut by_key = HashMap::new();
        for _ in 0..r.count(32)? {
            let key: Arc<str> = r.str()?.into();
            let revision = r.u64()?;
            let acl = (0..r.count(8)?).map(|_| r.str()).collect::<Result<Vec<_>>>()?;
            let keys = (0..r.count(8)?).map(|_| r.u64()).collect::<Result<Vec<_>>>()?;
            for (n, k) in keys.iter().enumerate() {
                if *k >= next_key || by_key.insert(*k, (key.clone(), n as u32)).is_some() {
                    return Err(bad("inconsistent chunk keys"));
                }
            }
            docs.insert(key, VDoc { revision, acl, keys });
        }
        let engine = E::load(dimensions, r.bytes()?)?;
        if !r.at_end() || engine.len() != by_key.len() {
            return Err(bad("vector count does not match the document table"));
        }
        Ok(Inner { engine, docs, by_key, next_key, state, durable: state })
    }
}

/// A vector index over any [`VectorEngineImpl`].
pub struct VectorStore<E: VectorEngineImpl> {
    storage: Storage,
    identity: String,
    dimensions: usize,
    inner: RwLock<Inner<E>>,
}

/// Exact search: always finds the true nearest neighbours, in time proportional to the
/// number of vectors. Pure Rust.
pub type ExactVectorIndex = VectorStore<ExactEngine>;
/// Exact search over int8-quantized vectors (ADR 0014): a quarter of the memory, approximate scores.
pub type Int8VectorIndex = VectorStore<crate::quantized::Int8Engine>;
/// Exact search over one-bit vectors (ADR 0014): a thirty-second of the memory, low recall.
pub type BinaryVectorIndex = VectorStore<crate::quantized::BinaryEngine>;
/// Approximate search with USearch (HNSW graph).
#[cfg(feature = "usearch")]
pub type UsearchVectorIndex = VectorStore<crate::usearch_engine::UsearchEngine>;

fn poisoned<T>(_: T) -> Error {
    Error::Io("a search index lock was poisoned by a panic in another thread".into())
}

impl<E: VectorEngineImpl> VectorStore<E> {
    /// Open the index kept in `storage`, or start an empty one. `identity` names the
    /// index and its configuration: a snapshot written under another identity, with
    /// other dimensions, damaged, or sealed with another key is ignored and the index
    /// starts empty. That is always safe: the worker then replays or rebuilds.
    pub fn open(storage: Storage, identity: &str, dimensions: usize) -> Result<Self> {
        if dimensions == 0 || dimensions > 65_536 {
            return Err(Error::invalid("vector dimensions must be between 1 and 65536"));
        }
        let loaded = match Self::path_in(&storage) {
            None => None,
            Some(path) => match snapshot::read(&path, SNAPSHOT_KIND, storage.key()) {
                Ok(Some(body)) => Inner::<E>::decode(&body, identity, dimensions).ok(),
                Ok(None) | Err(Error::Corruption(_)) => None,
                Err(e) => return Err(e),
            },
        };
        let inner = match loaded {
            Some(inner) => inner,
            None => Inner::fresh(dimensions)?,
        };
        Ok(VectorStore { storage, identity: identity.to_string(), dimensions, inner: RwLock::new(inner) })
    }

    fn path_in(storage: &Storage) -> Option<PathBuf> {
        storage.dir().map(|d| d.join(SNAPSHOT_FILE))
    }

    /// Number of vectors (chunks) held.
    pub fn len(&self) -> usize {
        self.inner.read().map(|i| i.engine.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<E: VectorEngineImpl> IndexPart for VectorStore<E> {
    fn engine(&self) -> &'static str {
        E::NAME
    }

    fn upsert(&self, doc: &DocInput<'_>) -> Result<()> {
        let key = doc_key(doc.collection, doc.id);
        let mut inner = self.inner.write().map_err(poisoned)?;
        if inner.docs.get(key.as_str()).is_some_and(|d| d.revision == doc.revision && d.keys.len() == doc.chunks.len())
        {
            return Ok(()); // the same write, seen again
        }
        inner.remove(&key)?;
        // Vectors of another size cannot be compared with this index's; leave them out.
        if doc.chunks.is_empty() || doc.chunks.iter().any(|c| c.vector.len() != self.dimensions) {
            return Ok(());
        }
        let key: Arc<str> = key.into();
        let mut keys = Vec::with_capacity(doc.chunks.len());
        for (n, chunk) in doc.chunks.iter().enumerate() {
            let k = inner.next_key;
            inner.next_key += 1;
            inner.engine.add(k, &chunk.vector)?;
            inner.by_key.insert(k, (key.clone(), n as u32));
            keys.push(k);
        }
        inner.docs.insert(key, VDoc { revision: doc.revision, acl: doc.acl.to_vec(), keys });
        Ok(())
    }

    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        self.inner.write().map_err(poisoned)?.remove(&doc_key(collection, id))
    }

    fn clear(&self) -> Result<()> {
        let mut inner = self.inner.write().map_err(poisoned)?;
        *inner = Inner::fresh(self.dimensions)?;
        inner.state = Watermark::Rebuilding;
        if let Some(path) = Self::path_in(&self.storage) {
            snapshot::write(&path, SNAPSHOT_KIND, &inner.encode(&self.identity, self.dimensions)?, &self.storage)?;
        }
        inner.durable = Watermark::Rebuilding;
        Ok(())
    }

    fn commit(&self, state: Watermark, persist: bool) -> Result<()> {
        self.inner.write().map_err(poisoned)?.state = state;
        if !persist {
            return Ok(());
        }
        if let Some(path) = Self::path_in(&self.storage) {
            // Encoding copies the whole index. It runs under the read lock, so
            // searches continue; the worker is the only writer and it is here.
            let body = self.inner.read().map_err(poisoned)?.encode(&self.identity, self.dimensions)?;
            snapshot::write(&path, SNAPSHOT_KIND, &body, &self.storage)?;
        }
        self.inner.write().map_err(poisoned)?.durable = state;
        Ok(())
    }

    fn state(&self) -> Watermark {
        self.inner.read().map(|i| i.state).unwrap_or(Watermark::Rebuilding)
    }

    fn durable_state(&self) -> Watermark {
        self.inner.read().map(|i| i.durable).unwrap_or(Watermark::Rebuilding)
    }

    fn persist_is_cheap(&self) -> bool {
        matches!(self.storage, Storage::Memory)
    }

    fn stats(&self) -> PartStats {
        let (docs, entries) = self.inner.read().map(|i| (i.docs.len() as u64, i.engine.len() as u64)).unwrap_or((0, 0));
        PartStats { docs, entries, disk_bytes: Self::path_in(&self.storage).map_or(0, |p| snapshot::file_len(&p)) }
    }
}

impl<E: VectorEngineImpl> VectorIndex for VectorStore<E> {
    fn dimensions(&self) -> usize {
        self.dimensions
    }

    fn is_exact(&self) -> bool {
        E::EXACT
    }

    fn search(&self, vector: &[f32], filter: &Filter<'_>, limit: usize) -> Result<Vec<Candidate>> {
        if vector.len() != self.dimensions {
            return Err(Error::invalid(format!(
                "the query vector has {} dimensions, the index has {}",
                vector.len(),
                self.dimensions
            )));
        }
        if vector.iter().any(|x| !x.is_finite()) {
            return Err(Error::invalid("the query vector must contain finite numbers only"));
        }
        let inner = self.inner.read().map_err(poisoned)?;
        let keep = |k: u64| -> bool {
            let Some((key, _)) = inner.by_key.get(&k) else { return false };
            let Some(doc) = inner.docs.get(key) else { return false };
            let (collection, _) = split_key(key);
            filter.collections.iter().any(|c| c == collection) && acl_permits(filter.principals, &doc.acl)
        };
        let found = inner.engine.search(vector, limit, &keep)?;
        Ok(found
            .into_iter()
            .filter_map(|(k, score)| {
                let (key, chunk) = inner.by_key.get(&k)?;
                let doc = inner.docs.get(key)?;
                let (collection, id) = split_key(key);
                Some(Candidate {
                    collection: collection.to_string(),
                    id: id.to_string(),
                    revision: doc.revision,
                    score,
                    chunk: Some(*chunk),
                })
            })
            .collect())
    }
}

// ---------------------------------------------------------------------------
// Exact engine
// ---------------------------------------------------------------------------

/// Brute force: vectors are stored scaled to length 1 in one flat array, and a search
/// is a dot product with each of them.
pub struct ExactEngine {
    dimensions: usize,
    vectors: Vec<f32>,
    /// Key of each slot; `FREE` marks a reusable one.
    keys: Vec<u64>,
    slot_of: HashMap<u64, usize>,
    free: Vec<usize>,
}

const FREE: u64 = u64::MAX;

fn dot(a: &[f32], b: &[f32]) -> f32 {
    // Eight independent sums let the compiler use SIMD without changing results
    // between runs.
    let mut acc = [0f32; 8];
    let ((ca, ra), (cb, rb)) = (a.as_chunks::<8>(), b.as_chunks::<8>());
    let tail: f32 = ra.iter().zip(rb).map(|(x, y)| x * y).sum();
    for (x, y) in ca.iter().zip(cb) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    acc.iter().sum::<f32>() + tail
}

fn normalized(v: &[f32]) -> Vec<f32> {
    let norm = dot(v, v).sqrt();
    if norm > 0.0 {
        v.iter().map(|x| x / norm).collect()
    } else {
        v.to_vec()
    }
}

impl ExactEngine {
    fn scan(
        &self,
        query: &[f32],
        slots: std::ops::Range<usize>,
        keep: &(dyn Fn(u64) -> bool + Sync),
    ) -> Vec<(f32, u64)> {
        let d = self.dimensions;
        slots
            .filter(|s| self.keys[*s] != FREE && keep(self.keys[*s]))
            .map(|s| (dot(query, &self.vectors[s * d..(s + 1) * d]), self.keys[s]))
            .collect()
    }
}

impl VectorEngineImpl for ExactEngine {
    const NAME: &'static str = "exact";
    const EXACT: bool = true;

    fn create(dimensions: usize) -> Result<Self> {
        Ok(ExactEngine { dimensions, vectors: Vec::new(), keys: Vec::new(), slot_of: HashMap::new(), free: Vec::new() })
    }

    fn add(&mut self, key: u64, vector: &[f32]) -> Result<()> {
        if key == FREE || vector.len() != self.dimensions {
            return Err(Error::invalid("vector key or size not accepted by the exact index"));
        }
        self.remove(key)?;
        let v = normalized(vector);
        let slot = match self.free.pop() {
            Some(s) => {
                self.vectors[s * self.dimensions..(s + 1) * self.dimensions].copy_from_slice(&v);
                self.keys[s] = key;
                s
            }
            None => {
                self.vectors.extend_from_slice(&v);
                self.keys.push(key);
                self.keys.len() - 1
            }
        };
        self.slot_of.insert(key, slot);
        Ok(())
    }

    fn remove(&mut self, key: u64) -> Result<()> {
        if let Some(slot) = self.slot_of.remove(&key) {
            self.keys[slot] = FREE;
            self.free.push(slot);
        }
        Ok(())
    }

    fn search(&self, query: &[f32], limit: usize, keep: &(dyn Fn(u64) -> bool + Sync)) -> Result<Vec<(u64, f32)>> {
        let query = normalized(query);
        let slots = self.keys.len();
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get()).min(8);
        // Below this much arithmetic, starting threads costs more than it saves.
        let mut scored = if threads < 2 || slots * self.dimensions < 4_000_000 {
            self.scan(&query, 0..slots, keep)
        } else {
            let per = slots.div_ceil(threads);
            std::thread::scope(|scope| {
                let handles: Vec<_> = (0..threads)
                    .map(|t| {
                        let range = (t * per).min(slots)..((t + 1) * per).min(slots);
                        let query = &query;
                        scope.spawn(move || self.scan(query, range, keep))
                    })
                    .collect();
                let mut all = Vec::new();
                for h in handles {
                    all.extend(h.join().map_err(|_| Error::Io("a vector search thread panicked".into()))?);
                }
                Ok::<_, Error>(all)
            })?
        };
        // Ties broken by key so the order never depends on thread timing.
        scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        scored.truncate(limit);
        Ok(scored.into_iter().map(|(s, k)| (k, s)).collect())
    }

    fn len(&self) -> usize {
        self.slot_of.len()
    }

    fn save(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(8 + self.slot_of.len() * (8 + self.dimensions * 4));
        out.extend_from_slice(&(self.slot_of.len() as u64).to_le_bytes());
        for (slot, key) in self.keys.iter().enumerate() {
            if *key != FREE {
                out.extend_from_slice(&key.to_le_bytes());
                for x in &self.vectors[slot * self.dimensions..(slot + 1) * self.dimensions] {
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
        }
        Ok(out)
    }

    fn load(dimensions: usize, bytes: &[u8]) -> Result<Self> {
        let bad = || Error::corrupt("exact vector index data is damaged");
        let mut r = Reader::new(bytes);
        let n = r.count(8 + dimensions * 4)?;
        let mut e = ExactEngine::create(dimensions)?;
        e.vectors.reserve(n * dimensions);
        for _ in 0..n {
            let key = r.u64()?;
            let raw = r.take(dimensions * 4)?;
            if key == FREE || e.slot_of.insert(key, e.keys.len()).is_some() {
                return Err(bad());
            }
            e.keys.push(key);
            e.vectors.extend(raw.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)));
        }
        if !r.at_end() {
            return Err(bad());
        }
        Ok(e)
    }
}
