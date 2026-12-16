//! USearch (Apache-2.0) as the nearest-neighbour engine: an HNSW graph, approximate,
//! much faster than comparing with every vector once there are many. Compiles C++.

use crate::vector::VectorEngineImpl;
use driply_types::{Error, Result};
use usearch::{Index, IndexOptions, MetricKind, ScalarKind};

pub struct UsearchEngine {
    index: Index,
}

fn failed(what: &str, e: impl std::fmt::Display) -> Error {
    Error::Io(format!("usearch {what} failed: {e}"))
}

/// How many candidates a query explores. 256 found 98.6% of the true ten nearest on
/// 22,306 real bge-m3 embeddings, against 93.3% with the earlier 64, for about 3 ms
/// more per query (docs/bench/search-real-embeddings.md). It is a query-time setting:
/// saved indexes are not affected.
const EXPANSION_SEARCH: usize = 256;

fn options(dimensions: usize) -> IndexOptions {
    IndexOptions {
        dimensions,
        metric: MetricKind::Cos,
        // Full 32-bit floats: no loss against the stored embeddings. Half precision
        // would halve the memory; it is a tuning choice left for later (ADR 0008).
        quantization: ScalarKind::F32,
        connectivity: 16,
        expansion_add: 128,
        expansion_search: EXPANSION_SEARCH,
        multi: false,
    }
}

impl VectorEngineImpl for UsearchEngine {
    const NAME: &'static str = "usearch";
    const EXACT: bool = false;

    fn create(dimensions: usize) -> Result<Self> {
        let index = Index::new(&options(dimensions)).map_err(|e| failed("create", e))?;
        index.reserve(1024).map_err(|e| failed("reserve", e))?;
        Ok(UsearchEngine { index })
    }

    fn add(&mut self, key: u64, vector: &[f32]) -> Result<()> {
        if self.index.size() + 1 >= self.index.capacity() {
            let want = (self.index.capacity() * 2).max(1024);
            self.index.reserve(want).map_err(|e| failed("reserve", e))?;
        }
        self.index.add(key, vector).map_err(|e| failed("add", e))
    }

    fn remove(&mut self, key: u64) -> Result<()> {
        self.index.remove(key).map(|_| ()).map_err(|e| failed("remove", e))
    }

    fn search(&self, query: &[f32], limit: usize, keep: &(dyn Fn(u64) -> bool + Sync)) -> Result<Vec<(u64, f32)>> {
        if limit == 0 || self.index.size() == 0 {
            return Ok(Vec::new());
        }
        let found = self.index.filtered_search(query, limit, keep).map_err(|e| failed("search", e))?;
        // Cosine distance is 1 - similarity.
        Ok(found.keys.into_iter().zip(found.distances).map(|(k, d)| (k, 1.0 - d)).collect())
    }

    fn len(&self) -> usize {
        self.index.size()
    }

    fn save(&self) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; self.index.serialized_length()];
        self.index.save_to_buffer(&mut buf).map_err(|e| failed("save", e))?;
        Ok(buf)
    }

    fn load(dimensions: usize, bytes: &[u8]) -> Result<Self> {
        let index = Index::new(&options(dimensions)).map_err(|e| failed("create", e))?;
        // The bytes were authenticated (sealed) or checksummed (plain) by the snapshot
        // layer before they get here.
        index.load_from_buffer(bytes).map_err(|e| Error::corrupt(format!("usearch could not load the index: {e}")))?;
        if index.dimensions() != dimensions {
            return Err(Error::corrupt("usearch index has the wrong number of dimensions"));
        }
        // Loading may bring back the settings the file was saved with.
        index.change_expansion_search(EXPANSION_SEARCH);
        Ok(UsearchEngine { index })
    }
}
