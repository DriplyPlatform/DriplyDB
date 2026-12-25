//! The document and chunk schema (ADR 0008), the write helpers, the content revision the
//! re-check compares, and the caller's access description.

use crate::text::tokenize;
use driply_core::{Read, WriteTxn};
use driply_types::{validate_id, validate_name, Error, Result, Value};

/// Stream that carried one event per document change before indexes followed the core
/// change feed (ADR 0008, third round). Nothing writes it any more; opening a
/// [`crate::SearchIndex`] on a database that still has events in it deletes them once.
pub const OUTBOX_STREAM: &str = "_search_outbox";
/// Collection holding one small record per search index (its identity and, for an
/// encrypted database, the key that seals its files).
pub const META_COLLECTION: &str = "_search_meta";
/// ACL entry meaning "anyone who may read the collection".
pub const PUBLIC: &str = "*";

/// One piece of a document's text with its embedding. `start..end` are byte offsets
/// into [`Document::text`].
#[derive(Debug, Clone, PartialEq)]
pub struct Chunk {
    pub start: u32,
    pub end: u32,
    pub vector: Vec<f32>,
}

/// A searchable document. It is stored as one ordinary record in a collection the
/// application chooses, so it shares transactions, quota, backup and encryption with
/// everything else. Chunks and their embeddings live inside the record: a document
/// and its chunks can never disagree, and re-checking a search hit is one read.
#[derive(Debug, Clone, PartialEq)]
pub struct Document {
    /// Record ID within the collection.
    pub id: String,
    pub canonical_uri: Option<String>,
    /// Supplied by the caller (Grephi owns canonicalisation and hashing). Not interpreted.
    pub content_hash: Option<String>,
    pub language: Option<String>,
    /// Principals allowed to read this document. [`PUBLIC`] admits anyone who may read
    /// the collection. Empty means nobody except a caller with [`Access::all`].
    pub acl: Vec<String>,
    /// The text that is searched. May be empty when only `text_ref` is kept.
    pub text: String,
    /// Optional pointer to the full content stored elsewhere.
    pub text_ref: Option<String>,
    pub fetched_at: Option<u64>,
    /// Model that produced the chunk vectors. Required when `chunks` is not empty.
    pub embedding_model: Option<String>,
    pub chunks: Vec<Chunk>,
    /// Free-form application data, carried untouched and not searched.
    pub metadata: Value,
    /// [`content_revision`] of what is indexed (text, ACL, model, chunks). Set by
    /// [`put_document`] and by the index when it reads a record; ignored on input. A
    /// search hit is returned only if the record's revision now equals the one indexed.
    pub revision: u64,
}

impl Document {
    pub fn new(id: &str, text: &str) -> Document {
        Document {
            id: id.to_string(),
            canonical_uri: None,
            content_hash: None,
            language: None,
            acl: Vec::new(),
            text: text.to_string(),
            text_ref: None,
            fetched_at: None,
            embedding_model: None,
            chunks: Vec::new(),
            metadata: Value::Null,
            revision: 0,
        }
    }

    pub fn with_acl<I, S>(mut self, principals: I) -> Document
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.acl = principals.into_iter().map(Into::into).collect();
        self
    }

    /// Number of dimensions of the chunk vectors; 0 without chunks.
    pub fn dimensions(&self) -> usize {
        self.chunks.first().map_or(0, |c| c.vector.len())
    }

    /// Split the text with [`chunk_text`] and embed every chunk. Replaces any chunks.
    pub fn chunk_and_embed(&mut self, embedder: &dyn Embedder, max_bytes: usize, overlap_bytes: usize) -> Result<()> {
        let spans = chunk_text(&self.text, max_bytes, overlap_bytes)?;
        let texts: Vec<&str> = spans.iter().map(|(s, e)| &self.text[*s..*e]).collect();
        let vectors = embedder.embed(&texts)?;
        if vectors.len() != spans.len() || vectors.iter().any(|v| v.len() != embedder.dimensions()) {
            return Err(Error::invalid("the embedder returned the wrong number or size of vectors"));
        }
        self.chunks = spans
            .into_iter()
            .zip(vectors)
            .map(|((s, e), vector)| Chunk { start: s as u32, end: e as u32, vector })
            .collect();
        self.embedding_model = Some(embedder.model_id().to_string());
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        validate_id("document id", &self.id)?;
        for p in &self.acl {
            validate_id("ACL entry", p)?;
        }
        if self.text.len() > u32::MAX as usize {
            return Err(Error::invalid("document text exceeds 4 GiB"));
        }
        if self.chunks.is_empty() {
            return Ok(());
        }
        if self.embedding_model.as_deref().is_none_or(str::is_empty) {
            return Err(Error::invalid("a document with chunks must name its embedding model"));
        }
        let dims = self.dimensions();
        if dims == 0 {
            return Err(Error::invalid("chunk vectors must not be empty"));
        }
        for c in &self.chunks {
            if c.vector.len() != dims {
                return Err(Error::invalid("all chunk vectors of a document must have the same size"));
            }
            if c.vector.iter().any(|x| !x.is_finite()) {
                return Err(Error::invalid("chunk vectors must contain finite numbers only"));
            }
            if c.start > c.end || c.end as usize > self.text.len() {
                return Err(Error::invalid("chunk offsets must lie inside the text"));
            }
        }
        Ok(())
    }

    /// The record value a document is stored as, for writing one without a local
    /// database, such as through driply-server's Put. [`put_document`] also sets the
    /// revision; an index recomputes it from the content in any case.
    pub fn to_value(&self) -> Value {
        let opt = |s: &Option<String>| s.clone().map_or(Value::Null, Value::Str);
        let chunks = self
            .chunks
            .iter()
            .map(|c| {
                let mut raw = Vec::with_capacity(c.vector.len() * 4);
                for x in &c.vector {
                    raw.extend_from_slice(&x.to_le_bytes());
                }
                Value::List(vec![Value::Int(c.start as i64), Value::Int(c.end as i64), Value::Bytes(raw)])
            })
            .collect();
        Value::map([
            ("rev", Value::Int(self.revision as i64)),
            ("uri", opt(&self.canonical_uri)),
            ("hash", opt(&self.content_hash)),
            ("lang", opt(&self.language)),
            ("acl", Value::List(self.acl.iter().cloned().map(Value::Str).collect())),
            ("text", Value::Str(self.text.clone())),
            ("text_ref", opt(&self.text_ref)),
            ("fetched_at", self.fetched_at.map_or(Value::Null, |t| Value::Int(t as i64))),
            ("model", opt(&self.embedding_model)),
            ("dims", Value::Int(self.dimensions() as i64)),
            ("chunks", Value::List(chunks)),
            ("meta", self.metadata.clone()),
        ])
    }

    /// Decode a stored record. A record that is not a document (written by something
    /// other than [`put_document`]) is `Corruption`; the index worker skips it.
    pub fn from_value(id: &str, value: &Value) -> Result<Document> {
        let bad = || Error::corrupt("record is not a search document");
        let opt = |f: &str| -> Result<Option<String>> {
            match value.get(f) {
                Some(Value::Null) | None => Ok(None),
                Some(Value::Str(s)) => Ok(Some(s.clone())),
                _ => Err(bad()),
            }
        };
        // Written by put_document; absent from a record written with a plain put.
        let revision = match value.get("rev") {
            None | Some(Value::Null) => 0,
            Some(Value::Int(r)) if *r >= 0 => *r as u64,
            _ => return Err(bad()),
        };
        let acl = match value.get("acl") {
            Some(Value::List(items)) => {
                items.iter().map(|v| v.as_str().map(str::to_string).ok_or_else(bad)).collect::<Result<Vec<_>>>()?
            }
            _ => return Err(bad()),
        };
        let text = value.get("text").and_then(Value::as_str).ok_or_else(bad)?.to_string();
        let dims = value.get("dims").and_then(Value::as_int).filter(|d| *d >= 0).ok_or_else(bad)? as usize;
        let chunks = match value.get("chunks") {
            Some(Value::List(items)) => items
                .iter()
                .map(|item| match item {
                    Value::List(parts) if parts.len() == 3 => {
                        let start = parts[0].as_int().and_then(|n| u32::try_from(n).ok()).ok_or_else(bad)?;
                        let end = parts[1].as_int().and_then(|n| u32::try_from(n).ok()).ok_or_else(bad)?;
                        let Value::Bytes(raw) = &parts[2] else { return Err(bad()) };
                        if dims == 0 || raw.len() != dims * 4 || start > end || end as usize > text.len() {
                            return Err(bad());
                        }
                        let vector = raw.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)).collect();
                        Ok(Chunk { start, end, vector })
                    }
                    _ => Err(bad()),
                })
                .collect::<Result<Vec<_>>>()?,
            _ => return Err(bad()),
        };
        let mut doc = Document {
            id: id.to_string(),
            canonical_uri: opt("uri")?,
            content_hash: opt("hash")?,
            language: opt("lang")?,
            acl,
            text,
            text_ref: opt("text_ref")?,
            fetched_at: match value.get("fetched_at") {
                Some(Value::Int(t)) if *t >= 0 => Some(*t as u64),
                Some(Value::Null) | None => None,
                _ => return Err(bad()),
            },
            embedding_model: opt("model")?,
            chunks,
            metadata: value.get("meta").cloned().unwrap_or(Value::Null),
            revision,
        };
        if doc.revision == 0 {
            doc.revision = content_revision(&doc);
        }
        Ok(doc)
    }
}

/// A 63-bit fingerprint of everything a search index holds for a document: text, ACL,
/// embedding model and chunks (offsets and vector bits). Never 0.
///
/// The index stores it with each entry, and a search returns a hit only if the record
/// read back now has the same fingerprint, so a document whose text changed since it
/// was indexed is never returned for its old words. It replaces the outbox sequence
/// number of the first two rounds: unlike a record version, it cannot repeat for other
/// content after a delete and re-create, except by a 64-bit hash collision (then a hit
/// may be ranked by its old content; it is still read back and permission-checked).
/// FNV-1a: stable across builds and platforms, because indexes on disk keep it.
pub fn content_revision(doc: &Document) -> u64 {
    struct Fnv(u64);
    impl Fnv {
        fn bytes(&mut self, b: &[u8]) {
            self.u64(b.len() as u64);
            for x in b {
                self.0 = (self.0 ^ u64::from(*x)).wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        fn u64(&mut self, n: u64) {
            for x in n.to_le_bytes() {
                self.0 = (self.0 ^ u64::from(x)).wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
    }
    let mut h = Fnv(0xcbf2_9ce4_8422_2325);
    h.bytes(doc.text.as_bytes());
    h.u64(doc.acl.len() as u64);
    for a in &doc.acl {
        h.bytes(a.as_bytes());
    }
    h.bytes(doc.embedding_model.as_deref().unwrap_or("").as_bytes());
    h.u64(doc.chunks.len() as u64);
    for c in &doc.chunks {
        h.u64(u64::from(c.start));
        h.u64(u64::from(c.end));
        h.u64(c.vector.len() as u64);
        for x in &c.vector {
            h.u64(u64::from(x.to_bits()));
        }
    }
    (h.0 & (i64::MAX as u64)).max(1)
}

fn check_collection(collection: &str) -> Result<()> {
    validate_name("collection", collection)?;
    if collection.starts_with("_search") {
        return Err(Error::invalid("collections starting with _search are reserved for the search index"));
    }
    Ok(())
}

/// Kept for source compatibility with the outbox rounds; does nothing now. Every write
/// reaches an index through the core change feed (ADR 0011), whoever makes it, so no
/// separate note is needed. Returns 0.
#[deprecated(note = "search indexes follow the core change feed; plain writes are indexed")]
pub fn note_change(_tx: &mut WriteTxn<'_>, collection: &str, id: &str, _now_ms: u64) -> Result<u64> {
    check_collection(collection)?;
    validate_id("record id", id)?;
    Ok(0)
}

/// Store or replace a document in the caller's transaction, after checking its shape.
/// Returns its revision ([`content_revision`]). Indexes pick the write up from the
/// change feed. `now_ms` is no longer used (kept for source compatibility).
pub fn put_document(tx: &mut WriteTxn<'_>, collection: &str, doc: &Document, _now_ms: u64) -> Result<u64> {
    check_collection(collection)?;
    doc.validate()?;
    let mut stored = doc.clone();
    stored.revision = content_revision(doc);
    tx.put(collection, &doc.id, &stored.to_value())?;
    Ok(stored.revision)
}

/// Delete a document. Returns whether it existed. After the transaction commits no
/// search can return the document, whether or not the index has caught up: every hit
/// is read back from the database first.
pub fn delete_document(tx: &mut WriteTxn<'_>, collection: &str, id: &str, _now_ms: u64) -> Result<bool> {
    check_collection(collection)?;
    validate_id("document id", id)?;
    tx.delete(collection, id)
}

pub fn get_document<T: Read + ?Sized>(tx: &T, collection: &str, id: &str) -> Result<Option<Document>> {
    match tx.get(collection, id)? {
        None => Ok(None),
        Some(rec) => Ok(Some(Document::from_value(&rec.id, &rec.value)?)),
    }
}

/// Who is asking. The embedding application (later: the server) fills this in after
/// authenticating the caller; this crate only enforces it. Inside one process it is
/// not a defence against the process itself (docs/threat-model.md, assumption 1).
#[derive(Debug, Clone, PartialEq)]
pub struct Access {
    /// `None`: may read every document. `Some`: may read a document only if its ACL
    /// names one of these principals or is [`PUBLIC`].
    pub principals: Option<Vec<String>>,
    /// `None`: every collection the index covers. `Some`: only these.
    pub collections: Option<Vec<String>>,
}

impl Access {
    /// Everything. For the trusted host itself and for administrative tools.
    pub fn all() -> Access {
        Access { principals: None, collections: None }
    }

    pub fn principals<I, S>(principals: I) -> Access
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Access { principals: Some(principals.into_iter().map(Into::into).collect()), collections: None }
    }

    pub fn in_collections<I, S>(mut self, collections: I) -> Access
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.collections = Some(collections.into_iter().map(Into::into).collect());
        self
    }

    pub fn permits_collection(&self, collection: &str) -> bool {
        self.collections.as_ref().is_none_or(|allowed| allowed.iter().any(|c| c == collection))
    }

    /// The authoritative rule. Index-side filters only save work; this decides.
    pub fn permits(&self, collection: &str, acl: &[String]) -> bool {
        self.permits_collection(collection) && acl_permits(self.principals.as_deref(), acl)
    }
}

pub(crate) fn acl_permits(principals: Option<&[String]>, acl: &[String]) -> bool {
    match principals {
        None => true,
        Some(who) => acl.iter().any(|entry| entry == PUBLIC || who.iter().any(|p| p == entry)),
    }
}

/// Split `text` into pieces of at most `max_bytes`, each overlapping the previous one
/// by about `overlap_bytes`. Pieces start and end on character boundaries and prefer
/// to end at white space. Returns byte ranges.
pub fn chunk_text(text: &str, max_bytes: usize, overlap_bytes: usize) -> Result<Vec<(usize, usize)>> {
    if max_bytes < 16 || overlap_bytes > max_bytes / 2 {
        return Err(Error::invalid("chunks need at least 16 bytes and an overlap of at most half their size"));
    }
    let mut spans = Vec::new();
    let mut start = 0;
    while start < text.len() {
        let mut end = (start + max_bytes).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        if end < text.len() {
            let window = &text[start..end];
            if let Some((at, ws)) = window.char_indices().rev().find(|(_, c)| c.is_whitespace()) {
                if at >= window.len() / 2 {
                    end = start + at + ws.len_utf8();
                }
            }
        }
        spans.push((start, end));
        if end == text.len() {
            break;
        }
        let mut next = end.saturating_sub(overlap_bytes).max(start + 1);
        while !text.is_char_boundary(next) {
            next += 1;
        }
        start = next;
    }
    Ok(spans)
}

/// Turns text into vectors. Driply ships no model: the application provides one.
pub trait Embedder: Send + Sync {
    /// Recorded in every document and compared with the index's configured model.
    fn model_id(&self) -> &str;
    fn dimensions(&self) -> usize;
    fn embed(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>>;
}

/// A deterministic embedder with no model behind it: every token is hashed to one of
/// `dimensions` slots with a sign, and the result is scaled to length 1. Texts that
/// share words get similar vectors; it knows nothing about meaning. It exists for
/// tests, benchmarks and trying the pipeline end to end.
#[derive(Debug, Clone)]
pub struct HashEmbedder {
    dimensions: usize,
    model_id: String,
}

impl HashEmbedder {
    pub fn new(dimensions: usize) -> HashEmbedder {
        HashEmbedder { dimensions: dimensions.max(1), model_id: format!("driply-hash-{}", dimensions.max(1)) }
    }

    pub fn embed_one(&self, text: &str) -> Vec<f32> {
        let mut v = vec![0f32; self.dimensions];
        for token in tokenize(text) {
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for b in token.as_bytes() {
                h = (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
            }
            let slot = (h % self.dimensions as u64) as usize;
            v[slot] += if (h >> 63) == 0 { 1.0 } else { -1.0 };
        }
        let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm > 0.0 {
            v.iter_mut().for_each(|x| *x /= norm);
        }
        v
    }
}

impl Embedder for HashEmbedder {
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn dimensions(&self) -> usize {
        self.dimensions
    }
    fn embed(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|t| self.embed_one(t)).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_document_survives_the_round_trip_through_a_record_value() {
        let mut d = Document::new("a/b", "héllo wörld, this is a longer text to split").with_acl(["alice", PUBLIC]);
        d.canonical_uri = Some("https://example.test/a".into());
        d.fetched_at = Some(7);
        d.metadata = Value::map([("k", Value::Int(1))]);
        d.chunk_and_embed(&HashEmbedder::new(8), 16, 4).unwrap();
        d.revision = content_revision(&d);
        assert!(d.chunks.len() > 1);
        let back = Document::from_value("a/b", &d.to_value()).unwrap();
        assert_eq!(back, d);
    }

    #[test]
    fn records_that_are_not_documents_are_refused_not_panicked() {
        for v in [
            Value::Null,
            Value::Int(3),
            Value::map([("rev", Value::Int(1))]),
            Value::map([("rev", Value::Int(-1)), ("acl", Value::List(vec![])), ("text", Value::from("x"))]),
            Value::map([("acl", Value::List(vec![])), ("text", Value::from("x"))]),
        ] {
            assert_eq!(Document::from_value("x", &v).unwrap_err().code(), "corruption");
        }
        // A chunk whose vector length disagrees with `dims`, or that points past the text.
        let mut d = Document::new("x", "short");
        d.chunk_and_embed(&HashEmbedder::new(4), 16, 0).unwrap();
        d.revision = 1;
        let Value::Map(mut m) = d.to_value() else { unreachable!() };
        m.insert("dims".into(), Value::Int(5));
        assert!(Document::from_value("x", &Value::Map(m.clone())).is_err());
        m.insert("dims".into(), Value::Int(4));
        m.insert("text".into(), Value::from("s"));
        assert!(Document::from_value("x", &Value::Map(m)).is_err());
    }

    #[test]
    fn chunks_cover_the_text_on_character_boundaries() {
        let text = "ก".repeat(50) + " " + &"é".repeat(40) + " plain ascii words follow here and go on for a while";
        for (max, overlap) in [(16, 0), (16, 8), (33, 5), (1000, 100)] {
            let spans = chunk_text(&text, max, overlap).unwrap();
            assert_eq!(spans.first().unwrap().0, 0);
            assert_eq!(spans.last().unwrap().1, text.len());
            for w in spans.windows(2) {
                assert!(w[1].0 <= w[0].1, "no gap between chunks");
                assert!(w[1].0 > w[0].0, "chunks advance");
            }
            for (s, e) in spans {
                assert!(e - s <= max && s < e);
                let _ = &text[s..e]; // panics if not on a boundary
            }
        }
        assert!(chunk_text("", 16, 0).unwrap().is_empty());
        assert!(chunk_text("x", 8, 0).is_err());
        assert!(chunk_text("x", 16, 9).is_err());
    }

    #[test]
    fn access_rules() {
        let acl = vec!["alice".to_string()];
        assert!(Access::all().permits("docs", &[]));
        assert!(Access::principals(["alice"]).permits("docs", &acl));
        assert!(!Access::principals(["bob"]).permits("docs", &acl));
        assert!(!Access::principals(["bob"]).permits("docs", &[]));
        assert!(Access::principals(["bob"]).permits("docs", &[PUBLIC.to_string()]));
        assert!(!Access::principals(["alice"]).in_collections(["other"]).permits("docs", &acl));
        assert!(!Access::principals(Vec::<String>::new()).permits("docs", &acl));
    }
}
