//! driply-search: keyword, vector and hybrid search over documents stored in a Driply
//! database (DRIP-005, DRIP-006, ADR 0008).
//!
//! The database stays the only source of truth. A search index is derived data:
//!
//! * Any write to an indexed collection ([`put_document`] or a plain `put`) is recorded
//!   by the database's change feed (ADR 0011) in the same transaction.
//! * [`SearchIndex::sync`] (or the background [`Worker`]) follows the feed, applies
//!   each change to the indexes, and records how far it got (the watermark, a feed
//!   position) together with the index data. Applying a change twice is harmless.
//! * If an index is lost, damaged, from another database, behind a trimmed feed, or
//!   ahead of a database restored from an older copy, it is rebuilt from the records.
//!   Nothing in the database depends on it.
//! * [`SearchIndex::search`] asks the indexes for candidates and then reads every
//!   candidate back from the database before returning it: a deleted record, a record
//!   whose text changed since it was indexed, or one the caller may not read is
//!   dropped, however stale the index is.
//!
//! Engines are optional cargo features. With none enabled the crate still works, with
//! a small in-memory keyword index and an exact (brute-force) vector index, and needs
//! no C or C++ compiler. `tantivy` adds an on-disk keyword index; `usearch` adds an
//! approximate vector index (C++).
//!
//! Stored text is data. Nothing here interprets or executes it.

#![forbid(unsafe_code)]

mod bytes;
mod doc;
mod fusion;
mod index;
mod keyword;
mod part;
#[cfg(feature = "ql")]
mod ql;
mod quantized;
mod snapshot;
#[cfg(feature = "tantivy")]
mod tantivy_index;
mod text;
#[cfg(feature = "usearch")]
mod usearch_engine;
mod vector;
mod worker;

#[allow(deprecated)]
pub use doc::note_change;
pub use doc::{
    chunk_text, content_revision, delete_document, get_document, put_document, Access, Chunk, Document, Embedder,
    HashEmbedder, META_COLLECTION, OUTBOX_STREAM, PUBLIC,
};
pub use fusion::{reciprocal_rank_fusion, Fused};
pub use index::{
    ChunkRef, Decoder, Diagnostics, Hit, KeywordEngine, Lag, PartStatus, Protection, SearchConfig, SearchIndex,
    SearchRequest, SearchResponse, Status, SyncReport, VectorConfig, VectorEngine,
};
pub use keyword::BasicKeywordIndex;
pub use part::{Candidate, DocInput, Filter, IndexPart, KeywordIndex, PartStats, VectorIndex, Watermark};
#[cfg(feature = "ql")]
pub use ql::QlSearch;
pub use quantized::{binary_code, binary_score, int8_code, int8_score, BinaryEngine, Int8Engine};
pub use snapshot::{IndexKey, Storage};
#[cfg(feature = "tantivy")]
pub use tantivy_index::TantivyKeywordIndex;
pub use text::{analyze, tokenize, Token, MAX_WORD_CHARS, TOKENIZER};
#[doc(hidden)]
pub use text::{analyze_with, Segmentation, BIGRAM_MARK};
#[cfg(feature = "usearch")]
pub use vector::UsearchVectorIndex;
pub use vector::{BinaryVectorIndex, ExactEngine, ExactVectorIndex, Int8VectorIndex, VectorEngineImpl, VectorStore};
pub use worker::Worker;

pub use driply_types::{Error, Result};
