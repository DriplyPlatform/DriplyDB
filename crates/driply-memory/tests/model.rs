//! Agent memory against an independent model (DRIP-005, DRIP-008).
//!
//! The model holds memories in a `BTreeMap` and answers `recall` and `context` from
//! the documented behaviour, written separately from the crate: BM25 from its
//! published definition, tokenizing by walking characters, ranking by score then
//! recency then ID, and budgeting from the description of how the budget is filled.
//! Random histories of `remember`, `forget`, replacement, reopening and queries must
//! agree with it exactly on every backend.
//!
//! What this can and cannot show: scoping, expiry, forgetting, replacement, versions,
//! tie-breaking, truncation and budget accounting are checked against behaviour that
//! was not copied from the code. The BM25 arithmetic is the textbook formula, so it
//! confirms the code implements that formula, not that BM25 is a good ranking. Scores
//! are compared bit for bit, which holds only because both sides add terms in the same
//! (sorted) order.

use driply_core::{BackendKind, Db, Durability, Options};
use driply_memory::{context, forget, get, recall, remember, ContextRequest, Kind, MemoryRecord, MAX_CANDIDATES};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const WORDS: [&str; 14] =
    ["acme", "email", "phone", "renewal", "march", "Acme", "EMAIL", "café", "日本語", "x1", "the", "and", "Zebra", "q"];
const SEPARATORS: [&str; 5] = [" ", ", ", "-", ". ", " ! "];
const SCOPES: [&str; 3] = ["s1", "s2", "team-x"];
const IDS: [&str; 24] = [
    "m01", "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11", "m12", "m13", "m14", "m15", "m16",
    "m17", "m18", "m19", "m20", "m21", "m22", "m23", "m24",
];
const KINDS: [Kind; 6] =
    [Kind::Working, Kind::Episodic, Kind::Semantic, Kind::Procedural, Kind::Shared, Kind::Prospective];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn phrase(rng: &mut Rng, max_words: usize) -> String {
    let mut out = String::new();
    for i in 0..rng.below(max_words + 1) {
        if i > 0 {
            out.push_str(SEPARATORS[rng.below(SEPARATORS.len())]);
        }
        out.push_str(WORDS[rng.below(WORDS.len())]);
    }
    out
}

/// Different text, same words: these must count as duplicates in a context block.
const DUPLICATES: [&str; 4] = ["Acme email", "acme, EMAIL!", "the march renewal", "The  MARCH - renewal."];

fn random_record(rng: &mut Rng, id: &str) -> MemoryRecord {
    let mut m = MemoryRecord::new(
        id,
        "agent1",
        SCOPES[rng.below(SCOPES.len())],
        KINDS[rng.below(6)],
        &if rng.below(4) == 0 { DUPLICATES[rng.below(4)].to_string() } else { phrase(rng, 9) },
        0,
    );
    m.created_at = rng.below(50) as u64;
    m.observed_at = rng.below(20) as u64; // few values, so recency ties are common
    m.expires_at = (rng.below(3) == 0).then(|| 10 + rng.below(50) as u64);
    m.source_refs = (0..rng.below(3)).map(|i| format!("doc://{}/{i}\"é", rng.below(100))).collect();
    m.confidence = rng.below(5) as f64 / 4.0;
    m.verification_status = ["unverified", "verified", "disputed"][rng.below(3)].to_string();
    m.content_ref = (rng.below(4) == 0).then(|| format!("blob://{}", rng.below(9)));
    m.embedding_model_id = (rng.below(5) == 0).then(|| "none".to_string());
    m
}

// ------------------------------- the model --------------------------------

fn tokens(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    for c in text.chars() {
        if c.is_alphanumeric() {
            current.push(c);
        } else if !current.is_empty() {
            out.push(current.to_lowercase());
            current.clear();
        }
    }
    if !current.is_empty() {
        out.push(current.to_lowercase());
    }
    out
}

#[derive(Default)]
struct Model {
    records: BTreeMap<String, MemoryRecord>,
}

struct ModelHit {
    id: String,
    score: f64,
}

impl Model {
    fn remember(&mut self, r: &MemoryRecord) -> u64 {
        let version = self.records.get(&r.memory_id).map_or(0, |o| o.version) + 1;
        let mut stored = r.clone();
        stored.version = version;
        self.records.insert(r.memory_id.clone(), stored);
        version
    }

    fn recall(&self, query: &str, scope: &str, limit: usize, now: u64) -> Vec<ModelHit> {
        let live: Vec<&MemoryRecord> =
            self.records.values().filter(|r| r.scope == scope && r.expires_at.is_none_or(|t| t > now)).collect();
        let docs: Vec<Vec<String>> = live.iter().map(|r| tokens(&r.content)).collect();
        let mut terms = tokens(query);
        terms.sort();
        terms.dedup();
        let n = live.len() as f64;
        let total: usize = docs.iter().map(Vec::len).sum();
        // The crate floors the average document length at 1 token (`avg_len.max(1.0)`); textbook
        // BM25 does not. The source gives no reason for it. The model mirrors the behaviour, and
        // `average_length_floor_is_pinned` below makes sure a change to it is a conscious one.
        let avgdl = (total as f64 / n.max(1.0)).max(1.0);
        let mut hits: Vec<(ModelHit, u64)> = Vec::new();
        for (r, doc) in live.iter().zip(&docs) {
            let mut score = 0.0;
            for t in &terms {
                let tf = doc.iter().filter(|x| *x == t).count() as f64;
                if tf > 0.0 {
                    let df = docs.iter().filter(|d| d.contains(t)).count() as f64;
                    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
                    score += idf * tf * (1.2 + 1.0) / (tf + 1.2 * (1.0 - 0.75 + 0.75 * doc.len() as f64 / avgdl));
                }
            }
            if terms.is_empty() || score > 0.0 {
                hits.push((ModelHit { id: r.memory_id.clone(), score }, r.observed_at));
            }
        }
        hits.sort_by(|(a, ao), (b, bo)| b.score.total_cmp(&a.score).then(bo.cmp(ao)).then(a.id.cmp(&b.id)));
        hits.into_iter().map(|(h, _)| h).take(limit).collect()
    }
}

/// A context block as the documentation describes it.
#[derive(Debug, PartialEq)]
struct ModelContext {
    items: Vec<(String, String, bool, usize)>, // id, content, truncated, tokens
    used: usize,
    omitted: usize,
    duplicates: usize,
}

fn model_context(m: &Model, hits: &[ModelHit], budget: usize) -> ModelContext {
    let est = |s: &str| s.chars().count().div_ceil(4);
    let mut out = ModelContext { items: Vec::new(), used: 0, omitted: 0, duplicates: 0 };
    let mut seen: Vec<String> = Vec::new();
    let mut full = false;
    for h in hits {
        let content = &m.records[&h.id].content;
        let key = tokens(content).join(" ");
        if seen.contains(&key) {
            out.duplicates += 1;
            continue;
        }
        seen.push(key);
        if full {
            out.omitted += 1;
            continue;
        }
        let remaining = budget - out.used;
        let (text, truncated) = if est(content) <= remaining {
            (content.clone(), false)
        } else {
            full = true;
            if remaining < 8 {
                out.omitted += 1;
                continue;
            }
            (content.chars().take(remaining * 4).collect::<String>(), true)
        };
        let t = est(&text);
        out.used += t;
        out.items.push((h.id.clone(), text, truncated, t));
    }
    out
}

// -------------------------------- the test --------------------------------

struct Temp(PathBuf, BackendKind);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
}
fn temp(kind: BackendKind, tag: &str) -> Temp {
    static N: AtomicUsize = AtomicUsize::new(0);
    let p = std::env::temp_dir().join(format!(
        "driply-memmodel-{}-{}-{tag}-{}.drip",
        std::process::id(),
        kind.as_str(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let t = Temp(p, kind);
    let _ = std::fs::remove_file(&t.0);
    t
}

fn run(kind: BackendKind, seed: u64, steps: usize) {
    let t = temp(kind, &format!("s{seed}"));
    let options = Options { backend: kind, durability: fast(kind), ..Options::default() };
    let mut db = Db::open(&t.0, options.clone()).unwrap();
    let mut model = Model::default();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut seen = [0usize; 7]; // remember, replace, forget, recall with hits, context, truncated, duplicate removed

    for step in 0..steps {
        let ctx = format!("{} seed={seed} step={step}", kind.as_str());
        match rng.below(20) {
            0..=7 => {
                let id = IDS[rng.below(IDS.len())];
                let r = random_record(&mut rng, id);
                let replaced = model.records.contains_key(id);
                let version = db.update(|tx| remember(tx, &r)).unwrap();
                assert_eq!(version, model.remember(&r), "{ctx}: remember {id}");
                seen[0] += 1;
                seen[1] += usize::from(replaced);
                assert_eq!(
                    get(&db.read().unwrap(), id).unwrap().as_ref(),
                    model.records.get(id),
                    "{ctx}: round trip of {id}"
                );
            }
            8..=10 => {
                let id = IDS[rng.below(IDS.len())];
                let existed = model.records.remove(id).is_some();
                assert_eq!(db.update(|tx| forget(tx, id)).unwrap(), existed, "{ctx}: forget {id}");
                assert!(get(&db.read().unwrap(), id).unwrap().is_none(), "{ctx}: {id} survived forget");
                seen[2] += 1;
            }
            11 => {
                drop(db);
                db = Db::open(&t.0, Options { create: false, ..options.clone() }).unwrap();
                for id in IDS {
                    assert_eq!(
                        get(&db.read().unwrap(), id).unwrap().as_ref(),
                        model.records.get(id),
                        "{ctx}: {id} after reopen"
                    );
                }
            }
            12..=15 => {
                let query = phrase(&mut rng, 3);
                let scope = SCOPES[rng.below(SCOPES.len())];
                let (limit, now) = (1 + rng.below(12), rng.below(70) as u64);
                let got = recall(&db.read().unwrap(), &query, scope, limit, now).unwrap();
                let want = model.recall(&query, scope, limit, now);
                let got_pairs: Vec<(String, f64)> =
                    got.hits.iter().map(|h| (h.record.memory_id.clone(), h.score)).collect();
                let want_pairs: Vec<(String, f64)> = want.iter().map(|h| (h.id.clone(), h.score)).collect();
                assert_eq!(got_pairs, want_pairs, "{ctx}: recall {query:?} in {scope} limit {limit} at {now}");
                for h in &got.hits {
                    assert_eq!(
                        &h.record, &model.records[&h.record.memory_id],
                        "{ctx}: recalled record differs from stored"
                    );
                    assert_eq!(h.record.scope, scope, "{ctx}: a record from another scope was recalled");
                    assert!(h.record.expires_at.is_none_or(|e| e > now), "{ctx}: an expired record was recalled");
                }
                assert!(!got.scan_truncated && got.scanned == model.records.len(), "{ctx}: scan accounting");
                seen[3] += usize::from(!got.hits.is_empty());
            }
            _ => {
                let query = phrase(&mut rng, 3);
                let scope = SCOPES[rng.below(SCOPES.len())];
                let (max_items, now, budget) = (1 + rng.below(12), rng.below(70) as u64, rng.below(80));
                let req = ContextRequest { query: query.clone(), scope: scope.into(), now_ms: now, max_items };
                let got = context(&db.read().unwrap(), &req, budget).unwrap();
                let want = model_context(&model, &model.recall(&query, scope, max_items, now), budget);
                let got_items: Vec<_> = got
                    .items
                    .iter()
                    .map(|i| (i.memory_id.clone(), i.content.clone(), i.truncated, i.estimated_tokens))
                    .collect();
                assert_eq!(got_items, want.items, "{ctx}: context items for {query:?} budget {budget}");
                assert_eq!(
                    (got.estimated_tokens_used, got.omitted_for_budget, got.duplicates_removed),
                    (want.used, want.omitted, want.duplicates),
                    "{ctx}: context accounting for {query:?} budget {budget}"
                );
                assert!(
                    got.estimated_tokens_used <= budget && got.tokens_are_estimates && !got.scan_truncated,
                    "{ctx}"
                );
                for item in &got.items {
                    let m = &model.records[&item.memory_id];
                    assert_eq!(
                        (&item.source_refs, item.confidence, &item.verification_status, item.observed_at, item.kind),
                        (&m.source_refs, m.confidence, &m.verification_status, m.observed_at, m.kind),
                        "{ctx}: provenance of {} was altered",
                        item.memory_id
                    );
                }
                seen[4] += 1;
                seen[5] += usize::from(got.items.iter().any(|i| i.truncated));
                seen[6] += usize::from(got.duplicates_removed > 0);
            }
        }
    }
    assert!(seen.iter().all(|&n| n > 0), "{} seed={seed}: some case never ran: {seen:?}", kind.as_str());
}

#[test]
fn memory_matches_the_model_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in [1, 2, 3, 4, 0xC0DE] {
            run(kind, seed, 400);
        }
    }
}

#[test]
fn invalid_memories_are_refused_and_change_nothing() {
    for kind in BackendKind::available() {
        let t = temp(kind, "invalid");
        let db = Db::open(&t.0, Options { backend: kind, durability: fast(kind), ..Options::default() }).unwrap();
        let good = MemoryRecord::new("ok", "agent1", "s1", Kind::Semantic, "fine", 1);
        db.update(|tx| remember(tx, &good)).unwrap();
        for bad_confidence in [1.0000001, -0.0000001, f64::NAN, f64::INFINITY, -1.0] {
            let mut m = MemoryRecord::new("bad", "agent1", "s1", Kind::Semantic, "x", 1);
            m.confidence = bad_confidence;
            let err = db.update(|tx| remember(tx, &m)).unwrap_err();
            assert_eq!(err.code(), "invalid_input", "{}: confidence {bad_confidence}", kind.as_str());
        }
        for (owner, scope) in [("", "s1"), ("agent1", "")] {
            let m = MemoryRecord::new("bad", owner, scope, Kind::Semantic, "x", 1);
            assert!(db.update(|tx| remember(tx, &m)).is_err(), "{}: owner {owner:?} scope {scope:?}", kind.as_str());
        }
        assert!(get(&db.read().unwrap(), "bad").unwrap().is_none(), "{}: a refused memory was stored", kind.as_str());
        assert_eq!(recall(&db.read().unwrap(), "", "s1", 10, 0).unwrap().hits.len(), 1);
        // The boundary values themselves are valid.
        for ok_confidence in [0.0, 1.0] {
            let mut m = MemoryRecord::new("edge", "agent1", "s1", Kind::Semantic, "x", 1);
            m.confidence = ok_confidence;
            db.update(|tx| remember(tx, &m)).unwrap();
        }
    }
}

/// A recall reads at most `MAX_CANDIDATES` records and says so when it stopped early.
#[test]
fn recall_reports_when_it_could_not_read_everything() {
    let kind = BackendKind::available()[0];
    for (count, truncated) in [(MAX_CANDIDATES, false), (MAX_CANDIDATES + 1, true)] {
        let t = temp(kind, &format!("trunc{count}"));
        let db = Db::open(&t.0, Options { backend: kind, durability: fast(kind), ..Options::default() }).unwrap();
        db.update(|tx| {
            for i in 0..count {
                remember(tx, &MemoryRecord::new(&format!("m{i:06}"), "agent1", "s1", Kind::Working, "word", i as u64))?;
            }
            Ok(())
        })
        .unwrap();
        let r = recall(&db.read().unwrap(), "word", "s1", 5, 0).unwrap();
        assert_eq!((r.scanned, r.scan_truncated), (MAX_CANDIDATES, truncated), "{count} records");
        assert_eq!(r.hits.len(), 5);
        let c = context(
            &db.read().unwrap(),
            &ContextRequest { query: "word".into(), scope: "s1".into(), now_ms: 0, max_items: 3 },
            100,
        )
        .unwrap();
        assert_eq!(c.scan_truncated, truncated, "context must pass the truncation flag on");
    }
}

/// In a corpus where most memories are empty the average length is under one token.
/// The crate then scores as if it were one (a deviation from textbook BM25 that the
/// source does not explain). This test pins that, so changing it shows up here.
#[test]
fn average_length_floor_is_pinned() {
    let kind = BackendKind::available()[0];
    let t = temp(kind, "floor");
    let db = Db::open(&t.0, Options { backend: kind, durability: fast(kind), ..Options::default() }).unwrap();
    db.update(|tx| {
        remember(tx, &MemoryRecord::new("a", "agent1", "s1", Kind::Working, "acme", 1))?;
        remember(tx, &MemoryRecord::new("b", "agent1", "s1", Kind::Working, "", 1))?;
        remember(tx, &MemoryRecord::new("c", "agent1", "s1", Kind::Working, "", 1))?;
        Ok(())
    })
    .unwrap();
    let score = recall(&db.read().unwrap(), "acme", "s1", 5, 0).unwrap().hits[0].score;
    // n = 3, df = 1, tf = 1, document length 1, average length 1/3 (floored to 1).
    let idf = (1.0 + (3.0 - 1.0 + 0.5) / (1.0 + 0.5f64)).ln();
    let with_floor = idf * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 * 1.0));
    let textbook = idf * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 * 1.0 / (1.0 / 3.0)));
    assert_eq!(score, with_floor, "the floored formula");
    assert_ne!(score, textbook, "this corpus must tell the two formulas apart");
}

/// Fast commits for tests. LMDB refuses `NoSync` (threat model T32), so it runs durable.
fn fast(kind: BackendKind) -> Durability {
    if kind.as_str() == "lmdb" {
        Durability::Durable
    } else {
        Durability::NoSync
    }
}
