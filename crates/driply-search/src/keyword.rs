//! The built-in keyword index: BM25 over an in-memory inverted index.
//!
//! It keeps nothing on disk, so it is refilled from the database on every start. It is
//! the keyword index when Tantivy is not compiled in, and a simple reference for
//! testing the Tantivy one. It is meant for small collections.

use crate::doc::acl_permits;
use crate::part::{doc_key, split_key, Candidate, DocInput, Filter, IndexPart, KeywordIndex, PartStats, Watermark};
use crate::text::tokenize;
use driply_types::{Error, Result};
use std::collections::{BTreeSet, HashMap};
use std::sync::RwLock;

struct Entry {
    key: String,
    revision: u64,
    acl: Vec<String>,
    len: u32,
    terms: Vec<String>,
}

struct Inner {
    slots: Vec<Option<Entry>>,
    free: Vec<u32>,
    by_key: HashMap<String, u32>,
    /// term -> document slot -> occurrences
    postings: HashMap<String, HashMap<u32, u32>>,
    total_len: u64,
    state: Watermark,
}

impl Inner {
    fn remove(&mut self, key: &str) {
        let Some(slot) = self.by_key.remove(key) else { return };
        let Some(entry) = self.slots[slot as usize].take() else { return };
        for term in &entry.terms {
            if let Some(p) = self.postings.get_mut(term) {
                p.remove(&slot);
                if p.is_empty() {
                    self.postings.remove(term);
                }
            }
        }
        self.total_len -= u64::from(entry.len);
        self.free.push(slot);
    }
}

pub struct BasicKeywordIndex {
    inner: RwLock<Inner>,
}

impl BasicKeywordIndex {
    /// A new, empty index.
    pub fn new() -> BasicKeywordIndex {
        BasicKeywordIndex {
            inner: RwLock::new(Inner {
                slots: Vec::new(),
                free: Vec::new(),
                by_key: HashMap::new(),
                postings: HashMap::new(),
                total_len: 0,
                state: Watermark::EMPTY,
            }),
        }
    }
}

impl Default for BasicKeywordIndex {
    fn default() -> Self {
        Self::new()
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::Io("a search index lock was poisoned by a panic in another thread".into())
}

impl IndexPart for BasicKeywordIndex {
    fn engine(&self) -> &'static str {
        "basic"
    }

    fn upsert(&self, doc: &DocInput<'_>) -> Result<()> {
        let key = doc_key(doc.collection, doc.id);
        let mut counts: HashMap<String, u32> = HashMap::new();
        let mut len = 0u32;
        for token in tokenize(doc.text) {
            *counts.entry(token).or_insert(0) += 1;
            len = len.saturating_add(1);
        }
        let mut inner = self.inner.write().map_err(poisoned)?;
        inner.remove(&key);
        let slot = match inner.free.pop() {
            Some(s) => s,
            None => {
                inner.slots.push(None);
                u32::try_from(inner.slots.len() - 1).map_err(|_| {
                    Error::QuotaExhausted("the built-in keyword index holds at most 2^32 documents".into())
                })?
            }
        };
        let mut terms = Vec::with_capacity(counts.len());
        for (term, tf) in counts {
            inner.postings.entry(term.clone()).or_default().insert(slot, tf);
            terms.push(term);
        }
        inner.total_len += u64::from(len);
        inner.by_key.insert(key.clone(), slot);
        inner.slots[slot as usize] = Some(Entry { key, revision: doc.revision, acl: doc.acl.to_vec(), len, terms });
        Ok(())
    }

    fn delete(&self, collection: &str, id: &str) -> Result<()> {
        self.inner.write().map_err(poisoned)?.remove(&doc_key(collection, id));
        Ok(())
    }

    fn clear(&self) -> Result<()> {
        let mut inner = self.inner.write().map_err(poisoned)?;
        inner.slots.clear();
        inner.free.clear();
        inner.by_key.clear();
        inner.postings.clear();
        inner.total_len = 0;
        inner.state = Watermark::Rebuilding;
        Ok(())
    }

    fn commit(&self, state: Watermark, _persist: bool) -> Result<()> {
        self.inner.write().map_err(poisoned)?.state = state;
        Ok(())
    }

    fn state(&self) -> Watermark {
        self.inner.read().map(|i| i.state).unwrap_or(Watermark::Rebuilding)
    }

    /// Nothing survives a restart, so there is never anything durable to rely on.
    fn durable_state(&self) -> Watermark {
        self.state()
    }

    fn persist_is_cheap(&self) -> bool {
        true
    }

    fn stats(&self) -> PartStats {
        let docs = self.inner.read().map(|i| i.by_key.len() as u64).unwrap_or(0);
        PartStats { docs, entries: docs, disk_bytes: 0 }
    }
}

impl KeywordIndex for BasicKeywordIndex {
    fn search(&self, text: &str, filter: &Filter<'_>, limit: usize) -> Result<Vec<Candidate>> {
        const K1: f32 = 1.2;
        const B: f32 = 0.75;
        let inner = self.inner.read().map_err(poisoned)?;
        let n = inner.by_key.len() as f32;
        let avg_len = (inner.total_len as f32 / n.max(1.0)).max(1.0);
        let mut scores: HashMap<u32, f32> = HashMap::new();
        for term in tokenize(text).collect::<BTreeSet<_>>() {
            let Some(postings) = inner.postings.get(&term) else { continue };
            let df = postings.len() as f32;
            let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
            for (slot, tf) in postings {
                let Some(entry) = &inner.slots[*slot as usize] else { continue };
                let tf = *tf as f32;
                let norm = 1.0 - B + B * entry.len as f32 / avg_len;
                *scores.entry(*slot).or_insert(0.0) += idf * tf * (K1 + 1.0) / (tf + K1 * norm);
            }
        }
        let mut hits: Vec<(f32, &Entry)> = scores
            .into_iter()
            .filter_map(|(slot, score)| inner.slots[slot as usize].as_ref().map(|e| (score, e)))
            .filter(|(_, e)| {
                let (collection, _) = split_key(&e.key);
                filter.collections.iter().any(|c| c == collection) && acl_permits(filter.principals, &e.acl)
            })
            .collect();
        hits.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.key.cmp(&b.1.key)));
        hits.truncate(limit);
        Ok(hits
            .into_iter()
            .map(|(score, e)| {
                let (collection, id) = split_key(&e.key);
                Candidate {
                    collection: collection.to_string(),
                    id: id.to_string(),
                    revision: e.revision,
                    score,
                    chunk: None,
                }
            })
            .collect())
    }
}
