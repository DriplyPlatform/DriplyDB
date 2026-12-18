//! The small traits every index implementation sits behind.

use crate::doc::Chunk;
use driply_types::Result;

/// How far an index has followed the database's change feed (ADR 0008, ADR 0011).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Watermark {
    /// The index was emptied and is being refilled from the records. Its contents are
    /// incomplete. If the process stops here, the next run starts the refill again.
    Rebuilding,
    /// Every change up to and including feed commit `seq` is applied. `token` is the
    /// feed's token of that commit, so that a database that went back in time (restored
    /// from an older copy, or lost commits) is noticed even if it was written again
    /// since. [`Watermark::EMPTY`] (`seq` 0) is a new, empty index.
    At { seq: u64, token: u64 },
}

impl Watermark {
    /// A new, empty index: it is filled from the records before it follows the feed.
    pub const EMPTY: Watermark = Watermark::At { seq: 0, token: 0 };

    pub fn at(seq: u64, token: u64) -> Watermark {
        Watermark::At { seq, token }
    }
    pub fn seq(&self) -> Option<u64> {
        match self {
            Watermark::Rebuilding => None,
            Watermark::At { seq, .. } => Some(*seq),
        }
    }
    pub fn token(&self) -> Option<u64> {
        match self {
            Watermark::Rebuilding => None,
            Watermark::At { token, .. } => Some(*token),
        }
    }
    pub(crate) fn encode(&self) -> (u8, u64, u64) {
        match self {
            Watermark::Rebuilding => (0, 0, 0),
            Watermark::At { seq, token } => (1, *seq, *token),
        }
    }
    pub(crate) fn decode(tag: u8, seq: u64, token: u64) -> Option<Watermark> {
        match tag {
            0 => Some(Watermark::Rebuilding),
            1 => Some(Watermark::At { seq, token }),
            _ => None,
        }
    }
}

/// What the worker hands an index for one document.
#[derive(Debug, Clone, Copy)]
pub struct DocInput<'a> {
    pub collection: &'a str,
    pub id: &'a str,
    pub revision: u64,
    pub acl: &'a [String],
    pub text: &'a str,
    /// Empty when the document has no embeddings or they come from another model than
    /// the index is configured for.
    pub chunks: &'a [Chunk],
}

/// Restrictions an index applies while searching, so that fewer candidates have to be
/// thrown away afterwards. It is an optimisation: the database re-check is what
/// decides whether a hit may be returned.
#[derive(Debug, Clone, Copy)]
pub struct Filter<'a> {
    /// Only these collections. Never empty when a search is run.
    pub collections: &'a [String],
    /// `None`: no ACL restriction. `Some`: documents whose ACL names one of these or
    /// is public.
    pub principals: Option<&'a [String]>,
}

/// A hit as an index sees it, before the database re-check.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub collection: String,
    pub id: String,
    /// Revision of the document when it was indexed.
    pub revision: u64,
    /// Higher is better. BM25 for keyword indexes, cosine similarity for vector ones.
    pub score: f32,
    /// Best-matching chunk, for vector indexes.
    pub chunk: Option<u32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartStats {
    /// Documents in the index.
    pub docs: u64,
    /// Indexed units: documents for a keyword index, chunks for a vector index.
    pub entries: u64,
    /// Bytes this index occupies on disk right now.
    pub disk_bytes: u64,
}

/// What the index worker needs from any index, keyword or vector.
///
/// Changes may become searchable at once or only at [`IndexPart::commit`]; they are
/// never guaranteed to survive a restart before a commit with `persist` set.
pub trait IndexPart: Send + Sync {
    /// Short name of the implementation, for status output.
    fn engine(&self) -> &'static str;
    /// Insert the document or replace the indexed copy of it.
    fn upsert(&self, doc: &DocInput<'_>) -> Result<()>;
    /// Remove the document. Removing one that is not indexed is not an error.
    fn delete(&self, collection: &str, id: &str) -> Result<()>;
    /// Empty the index and record, durably, that it is [`Watermark::Rebuilding`].
    fn clear(&self) -> Result<()>;
    /// Make every change so far searchable and record `state` with it. With `persist`
    /// the data and the state must also be on disk, together, when this returns (for
    /// an in-memory index there is nothing to do).
    fn commit(&self, state: Watermark, persist: bool) -> Result<()>;
    /// State of what is searchable now.
    fn state(&self) -> Watermark;
    /// State a restart would find.
    fn durable_state(&self) -> Watermark;
    /// False when persisting rewrites the whole index, so the worker should not do it
    /// after every batch.
    fn persist_is_cheap(&self) -> bool;
    fn stats(&self) -> PartStats;
}

pub trait KeywordIndex: IndexPart {
    /// Best `limit` documents for the words in `text`, best first. `text` is plain
    /// words, not a query language.
    fn search(&self, text: &str, filter: &Filter<'_>, limit: usize) -> Result<Vec<Candidate>>;
}

pub trait VectorIndex: IndexPart {
    fn dimensions(&self) -> usize;
    /// False for an approximate index. Such an index may return fewer results than
    /// asked for although more exist, so a short answer does not prove there is
    /// nothing else; the search then asks again for more before it gives up.
    fn is_exact(&self) -> bool {
        true
    }
    /// Nearest `limit` chunks to `vector` by cosine similarity, best first. A document
    /// may appear more than once, through different chunks.
    fn search(&self, vector: &[f32], filter: &Filter<'_>, limit: usize) -> Result<Vec<Candidate>>;
}

/// `collection/id`. Collection names cannot contain `/`, so the first one splits it.
pub(crate) fn doc_key(collection: &str, id: &str) -> String {
    format!("{collection}/{id}")
}

pub(crate) fn split_key(key: &str) -> (&str, &str) {
    key.split_once('/').unwrap_or((key, ""))
}
