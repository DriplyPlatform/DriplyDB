//! driply-memory: agent memory records, recall and budgeted context (DRIP-005).
//!
//! Memories are ordinary records in the reserved `_memory` collection, so they
//! share transactions, quota, backup and DriplyQL with everything else.
//!
//! Recall here is lexical (BM25 over a bounded scan). There is no embedding or
//! vector index in this build. Stored content is returned as data only; nothing
//! in this crate interprets or executes it.

#![forbid(unsafe_code)]

use driply_core::{Read, WriteTxn};
use driply_types::{validate_id, Error, Result, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Reserved collection holding memory records.
pub const COLLECTION: &str = "_memory";
/// Most records a single recall will examine. Beyond this the result is flagged
/// `scan_truncated` rather than silently incomplete.
pub const MAX_CANDIDATES: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Working,
    Episodic,
    Semantic,
    Procedural,
    Shared,
    Prospective,
}

impl Kind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::Working => "working",
            Kind::Episodic => "episodic",
            Kind::Semantic => "semantic",
            Kind::Procedural => "procedural",
            Kind::Shared => "shared",
            Kind::Prospective => "prospective",
        }
    }
    pub fn parse(s: &str) -> Result<Kind> {
        Ok(match s {
            "working" => Kind::Working,
            "episodic" => Kind::Episodic,
            "semantic" => Kind::Semantic,
            "procedural" => Kind::Procedural,
            "shared" => Kind::Shared,
            "prospective" => Kind::Prospective,
            other => {
                return Err(Error::invalid(format!(
                    "unknown memory kind {other:?} (working, episodic, semantic, procedural, shared, prospective)"
                )))
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MemoryRecord {
    pub memory_id: String,
    pub owner_id: String,
    /// Authorization scope. Recall only ever returns records of the requested scope.
    pub scope: String,
    pub kind: Kind,
    pub content: String,
    /// Optional pointer to content stored elsewhere (blob store, document).
    pub content_ref: Option<String>,
    pub created_at: u64,
    pub observed_at: u64,
    /// Milliseconds since epoch after which the record is no longer recalled.
    pub expires_at: Option<u64>,
    /// Evidence links. Carried through recall and context untouched.
    pub source_refs: Vec<String>,
    /// Metadata, not proof. In `0.0..=1.0`.
    pub confidence: f64,
    pub verification_status: String,
    pub embedding_model_id: Option<String>,
    /// Assigned by the database; ignored on `remember`.
    pub version: u64,
}

impl MemoryRecord {
    /// A record with the required fields and neutral defaults for the rest.
    pub fn new(memory_id: &str, owner_id: &str, scope: &str, kind: Kind, content: &str, now_ms: u64) -> Self {
        MemoryRecord {
            memory_id: memory_id.to_string(),
            owner_id: owner_id.to_string(),
            scope: scope.to_string(),
            kind,
            content: content.to_string(),
            content_ref: None,
            created_at: now_ms,
            observed_at: now_ms,
            expires_at: None,
            source_refs: Vec::new(),
            confidence: 0.5,
            verification_status: "unverified".to_string(),
            embedding_model_id: None,
            version: 0,
        }
    }

    fn to_value(&self) -> Value {
        let opt = |s: &Option<String>| s.clone().map_or(Value::Null, Value::Str);
        Value::map([
            ("owner_id", Value::Str(self.owner_id.clone())),
            ("scope", Value::Str(self.scope.clone())),
            ("kind", Value::from(self.kind.as_str())),
            ("content", Value::Str(self.content.clone())),
            ("content_ref", opt(&self.content_ref)),
            ("created_at", Value::Int(self.created_at as i64)),
            ("observed_at", Value::Int(self.observed_at as i64)),
            ("expires_at", self.expires_at.map_or(Value::Null, |t| Value::Int(t as i64))),
            ("source_refs", Value::List(self.source_refs.iter().cloned().map(Value::Str).collect())),
            ("confidence", Value::Float(self.confidence)),
            ("verification_status", Value::Str(self.verification_status.clone())),
            ("embedding_model_id", opt(&self.embedding_model_id)),
        ])
    }

    fn from_value(id: &str, version: u64, v: &Value) -> Result<MemoryRecord> {
        let bad = |f: &str| Error::corrupt(format!("memory record {id:?}: bad field {f:?}"));
        let s = |f: &str| v.get(f).and_then(Value::as_str).map(str::to_string).ok_or_else(|| bad(f));
        let int = |f: &str| v.get(f).and_then(Value::as_int).map(|i| i as u64).ok_or_else(|| bad(f));
        let opt_s = |f: &str| v.get(f).and_then(Value::as_str).map(str::to_string);
        let source_refs = match v.get("source_refs") {
            Some(Value::List(items)) => items.iter().filter_map(Value::as_str).map(str::to_string).collect(),
            _ => return Err(bad("source_refs")),
        };
        Ok(MemoryRecord {
            memory_id: id.to_string(),
            owner_id: s("owner_id")?,
            scope: s("scope")?,
            kind: Kind::parse(&s("kind")?).map_err(|_| bad("kind"))?,
            content: s("content")?,
            content_ref: opt_s("content_ref"),
            created_at: int("created_at")?,
            observed_at: int("observed_at")?,
            expires_at: v.get("expires_at").and_then(Value::as_int).map(|i| i as u64),
            source_refs,
            confidence: match v.get("confidence") {
                Some(Value::Float(f)) => *f,
                _ => return Err(bad("confidence")),
            },
            verification_status: s("verification_status")?,
            embedding_model_id: opt_s("embedding_model_id"),
            version,
        })
    }
}

/// Store or replace a memory. Returns its new version.
pub fn remember(tx: &mut WriteTxn<'_>, record: &MemoryRecord) -> Result<u64> {
    validate_id("owner id", &record.owner_id)?;
    validate_id("scope", &record.scope)?;
    if !(0.0..=1.0).contains(&record.confidence) {
        return Err(Error::invalid("confidence must be between 0 and 1"));
    }
    tx.put(COLLECTION, &record.memory_id, &record.to_value())
}

/// Delete a memory. Because recall reads the authoritative records directly,
/// a forgotten memory can never be returned by a later recall.
pub fn forget(tx: &mut WriteTxn<'_>, memory_id: &str) -> Result<bool> {
    tx.delete(COLLECTION, memory_id)
}

pub fn get<T: Read + ?Sized>(tx: &T, memory_id: &str) -> Result<Option<MemoryRecord>> {
    match tx.get(COLLECTION, memory_id)? {
        None => Ok(None),
        Some(rec) => Ok(Some(MemoryRecord::from_value(&rec.id, rec.version, &rec.value)?)),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub record: MemoryRecord,
    /// BM25 relevance; 0 when the query has no searchable terms.
    pub score: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Recall {
    pub hits: Vec<Hit>,
    /// Records examined.
    pub scanned: usize,
    /// True when the collection holds more than [`MAX_CANDIDATES`] records, so
    /// some were not considered.
    pub scan_truncated: bool,
}

fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric()).filter(|t| !t.is_empty()).map(|t| t.to_lowercase()).collect()
}

/// Recall memories in `scope` that match `query`, best first.
///
/// Ranking is deterministic for fixed inputs: BM25 score descending, then most
/// recently observed, then memory ID. A query with no terms returns the most
/// recent memories. Expired records (`expires_at <= now_ms`) are skipped.
pub fn recall<T: Read + ?Sized>(tx: &T, query: &str, scope: &str, limit: usize, now_ms: u64) -> Result<Recall> {
    validate_id("scope", scope)?;
    let mut candidates: Vec<(MemoryRecord, Vec<String>)> = Vec::new();
    let (mut scanned, mut truncated, mut after) = (0usize, false, None::<String>);
    loop {
        let page = tx.scan(COLLECTION, after.as_deref(), 1000)?;
        let Some(last) = page.last() else { break };
        after = Some(last.id.clone());
        let page_len = page.len();
        for rec in page {
            if scanned == MAX_CANDIDATES {
                truncated = true;
                break;
            }
            scanned += 1;
            let m = MemoryRecord::from_value(&rec.id, rec.version, &rec.value)?;
            if m.scope == scope && m.expires_at.is_none_or(|t| t > now_ms) {
                let tokens = tokenize(&m.content);
                candidates.push((m, tokens));
            }
        }
        if truncated || page_len < 1000 {
            break;
        }
    }

    let terms: BTreeSet<String> = tokenize(query).into_iter().collect();
    let n = candidates.len() as f64;
    let avg_len = candidates.iter().map(|(_, t)| t.len()).sum::<usize>() as f64 / n.max(1.0);
    let mut doc_freq: BTreeMap<&str, f64> = BTreeMap::new();
    for term in &terms {
        let df = candidates.iter().filter(|(_, toks)| toks.contains(term)).count();
        doc_freq.insert(term.as_str(), df as f64);
    }
    const K1: f64 = 1.2;
    const B: f64 = 0.75;
    let mut hits: Vec<Hit> = candidates
        .into_iter()
        .filter_map(|(record, tokens)| {
            let mut score = 0.0;
            for term in &terms {
                let tf = tokens.iter().filter(|t| *t == term).count() as f64;
                if tf > 0.0 {
                    let df = doc_freq[term.as_str()];
                    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
                    let norm = 1.0 - B + B * tokens.len() as f64 / avg_len.max(1.0);
                    score += idf * tf * (K1 + 1.0) / (tf + K1 * norm);
                }
            }
            (terms.is_empty() || score > 0.0).then_some(Hit { record, score })
        })
        .collect();
    hits.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(b.record.observed_at.cmp(&a.record.observed_at))
            .then(a.record.memory_id.cmp(&b.record.memory_id))
    });
    hits.truncate(limit);
    Ok(Recall { hits, scanned, scan_truncated: truncated })
}

/// Token estimate used for budgeting: one token per four characters, rounded up.
/// This is a heuristic, not a model tokenizer; results label it as an estimate.
pub fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(4)
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContextRequest {
    pub query: String,
    pub scope: String,
    pub now_ms: u64,
    /// Most memories to consider before budgeting.
    pub max_items: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContextItem {
    pub memory_id: String,
    pub content: String,
    /// True when `content` was cut to fit the budget.
    pub truncated: bool,
    pub estimated_tokens: usize,
    pub score: f64,
    pub kind: Kind,
    pub source_refs: Vec<String>,
    pub confidence: f64,
    pub verification_status: String,
    pub observed_at: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Context {
    pub items: Vec<ContextItem>,
    pub budget_tokens: usize,
    /// Sum of the items' estimates. Never exceeds `budget_tokens`.
    pub estimated_tokens_used: usize,
    /// Always true in this build: counts come from [`estimate_tokens`].
    pub tokens_are_estimates: bool,
    /// Relevant memories left out because the budget ran out.
    pub omitted_for_budget: usize,
    /// Memories dropped because an earlier item had the same content.
    pub duplicates_removed: usize,
    pub scan_truncated: bool,
}

/// Build a context block: recall, drop duplicate content, then fill the token
/// budget in rank order. The last item that only partly fits is truncated and
/// flagged; anything after it is counted in `omitted_for_budget`.
pub fn context<T: Read + ?Sized>(tx: &T, request: &ContextRequest, budget_tokens: usize) -> Result<Context> {
    /// Do not bother including a fragment shorter than this many tokens.
    const MIN_FRAGMENT_TOKENS: usize = 8;
    let recalled = recall(tx, &request.query, &request.scope, request.max_items, request.now_ms)?;
    let mut out = Context {
        items: Vec::new(),
        budget_tokens,
        estimated_tokens_used: 0,
        tokens_are_estimates: true,
        omitted_for_budget: 0,
        duplicates_removed: 0,
        scan_truncated: recalled.scan_truncated,
    };
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut full = false;
    for hit in recalled.hits {
        if !seen.insert(tokenize(&hit.record.content).join(" ")) {
            out.duplicates_removed += 1;
            continue;
        }
        if full {
            out.omitted_for_budget += 1;
            continue;
        }
        let remaining = budget_tokens - out.estimated_tokens_used;
        let cost = estimate_tokens(&hit.record.content);
        let (content, truncated) = if cost <= remaining {
            (hit.record.content.clone(), false)
        } else {
            full = true;
            if remaining < MIN_FRAGMENT_TOKENS {
                out.omitted_for_budget += 1;
                continue;
            }
            (hit.record.content.chars().take(remaining * 4).collect(), true)
        };
        let estimated_tokens = estimate_tokens(&content);
        out.estimated_tokens_used += estimated_tokens;
        out.items.push(ContextItem {
            memory_id: hit.record.memory_id,
            content,
            truncated,
            estimated_tokens,
            score: hit.score,
            kind: hit.record.kind,
            source_refs: hit.record.source_refs,
            confidence: hit.record.confidence,
            verification_status: hit.record.verification_status,
            observed_at: hit.record.observed_at,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use driply_core::{Db, Options};

    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    fn db(name: &str) -> (Db, Temp) {
        let p = std::env::temp_dir().join(format!("driply-memory-{}-{name}.drip", std::process::id()));
        let _ = std::fs::remove_file(&p);
        (Db::open(&p, Options::default()).unwrap(), Temp(p))
    }

    fn seed(db: &Db) {
        let mem = |id: &str, scope: &str, content: &str, at: u64| {
            let mut m = MemoryRecord::new(id, "agent1", scope, Kind::Semantic, content, at);
            m.source_refs = vec![format!("doc://{id}")];
            m
        };
        db.update(|tx| {
            remember(tx, &mem("m1", "team-a", "Customer Acme prefers email over phone calls", 100))?;
            remember(tx, &mem("m2", "team-a", "Acme renewal is due in March", 200))?;
            remember(tx, &mem("m3", "team-a", "The office coffee machine is broken", 300))?;
            remember(tx, &mem("m4", "team-b", "Acme secret pricing: email the CFO", 400))?;
            let mut expiring = mem("m5", "team-a", "Acme email outage today", 500);
            expiring.expires_at = Some(1_000);
            remember(tx, &expiring)?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn round_trip_and_validation() {
        let (db, _t) = db("roundtrip");
        let mut m = MemoryRecord::new("m1", "agent1", "s", Kind::Episodic, "hello", 5);
        m.content_ref = Some("blob://1".into());
        m.expires_at = Some(99);
        m.embedding_model_id = Some("none".into());
        assert_eq!(db.update(|tx| remember(tx, &m)).unwrap(), 1);
        m.version = 1;
        assert_eq!(get(&db.read().unwrap(), "m1").unwrap().unwrap(), m);
        m.confidence = 1.5;
        assert!(db.update(|tx| remember(tx, &m)).is_err());
        assert!(Kind::parse("nonsense").is_err());
    }

    #[test]
    fn recall_is_scoped_ranked_and_deterministic() {
        let (db, _t) = db("recall");
        seed(&db);
        let r = db.read().unwrap();
        let ids = |q: &str, scope: &str, now: u64| -> Vec<String> {
            recall(&r, q, scope, 10, now).unwrap().hits.into_iter().map(|h| h.record.memory_id).collect()
        };
        // Both terms match m1 and m5; m5 is shorter so it ranks first while it is live.
        assert_eq!(ids("acme email", "team-a", 0), vec!["m5", "m1", "m2"]);
        // After m5 expires it disappears.
        assert_eq!(ids("acme email", "team-a", 1_000), vec!["m1", "m2"]);
        // Scopes never mix, even though m4 is the best lexical match.
        assert_eq!(ids("acme secret pricing", "team-b", 0), vec!["m4"]);
        assert!(!ids("acme secret pricing", "team-a", 0).contains(&"m4".to_string()));
        assert_eq!(ids("zebra", "team-a", 0), Vec::<String>::new());
        // No terms: most recent first.
        assert_eq!(ids("", "team-a", 2_000), vec!["m3", "m2", "m1"]);
        // Same inputs, same output, including scores.
        let a = recall(&r, "acme email", "team-a", 10, 0).unwrap();
        assert_eq!(a, recall(&r, "acme email", "team-a", 10, 0).unwrap());
        assert_eq!(a.scanned, 5);
        assert!(!a.scan_truncated);
        assert_eq!(recall(&r, "acme", "team-a", 1, 0).unwrap().hits.len(), 1);
    }

    #[test]
    fn forgotten_memories_are_not_recalled() {
        let (db, _t) = db("forget");
        seed(&db);
        assert!(db.update(|tx| forget(tx, "m1")).unwrap());
        let hits = recall(&db.read().unwrap(), "phone", "team-a", 10, 0).unwrap().hits;
        assert!(hits.is_empty());
    }

    #[test]
    fn context_respects_budget_and_keeps_provenance() {
        let (db, _t) = db("context");
        seed(&db);
        db.update(|tx| {
            // Same content as m2 under another ID: must be deduplicated.
            remember(
                tx,
                &MemoryRecord::new("m2-copy", "agent1", "team-a", Kind::Semantic, "acme renewal is due in MARCH", 150),
            )
        })
        .unwrap();
        let r = db.read().unwrap();
        let req = ContextRequest { query: "acme".into(), scope: "team-a".into(), now_ms: 2_000, max_items: 10 };

        let big = context(&r, &req, 1_000).unwrap();
        let ids: Vec<_> = big.items.iter().map(|i| i.memory_id.as_str()).collect();
        assert_eq!(ids, vec!["m2", "m1"]);
        assert_eq!(big.duplicates_removed, 1);
        assert_eq!(big.omitted_for_budget, 0);
        assert!(big.tokens_are_estimates);
        assert!(big.items.iter().all(|i| !i.truncated));
        assert_eq!(big.items[0].source_refs, vec!["doc://m2".to_string()]);
        assert_eq!(big.estimated_tokens_used, big.items.iter().map(|i| i.estimated_tokens).sum::<usize>());

        // m2 costs 7 tokens, m1 costs 11.
        for budget in 0..30 {
            let c = context(&r, &req, budget).unwrap();
            assert!(c.estimated_tokens_used <= budget, "budget {budget}");
            assert_eq!(c.items.len() + c.omitted_for_budget, 2, "budget {budget}");
        }
        let tight = context(&r, &req, 16).unwrap();
        assert_eq!(tight.items.len(), 2);
        assert!(!tight.items[0].truncated && tight.items[1].truncated);
        assert_eq!(tight.items[1].content.chars().count(), 36);
        let tiny = context(&r, &req, 9).unwrap();
        assert_eq!((tiny.items.len(), tiny.omitted_for_budget), (1, 1));
    }
}
