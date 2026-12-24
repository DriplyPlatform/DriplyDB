//! Nothing is disclosed that the database would not disclose right now: deleted,
//! changed and no-longer-permitted documents never come back from a search, however
//! stale or wrong the index is (DRIP-005 "stale index deletion", DRIP-006 "ACL
//! re-check before disclosure").

mod common;
use common::*;
use driply_core::Db;
use driply_search::{
    put_document, Access, Candidate, DocInput, Filter, IndexPart, KeywordEngine, KeywordIndex, PartStats, SearchConfig,
    SearchIndex, SearchRequest, VectorEngine, VectorIndex, Watermark,
};
use std::sync::Mutex;

fn each_engine(name: &str, test: impl Fn(&Db, SearchIndex, &str)) {
    for (keyword, vector) in engines() {
        let temp = Temp::new(name);
        let db = temp.db();
        let index = SearchIndex::open(&db, config(keyword, vector, Some(temp.index_dir()))).unwrap();
        test(&db, index, &format!("{name} {keyword:?}/{vector:?}"));
    }
}

/// The three ways of asking, so every test covers keyword, vector and hybrid.
fn requests(text: &str) -> Vec<SearchRequest> {
    let v = embedder().embed_one(text);
    vec![SearchRequest::keyword(text, 20), SearchRequest::vector(v.clone(), 20), SearchRequest::hybrid(text, v, 20)]
}

#[test]
fn a_caller_only_gets_documents_its_principals_or_public_allow() {
    each_engine("acl", |db, index, label| {
        put(db, &doc("public", "quarterly report public summary", &["*"]));
        put(db, &doc("alice", "quarterly report for alice only", &["alice"]));
        put(db, &doc("team", "quarterly report for the team", &["alice", "bob"]));
        put(db, &doc("nobody", "quarterly report with an empty list", &[]));
        index.sync(db).unwrap();
        for request in requests("quarterly report") {
            let seen = |access: &Access| {
                let mut found = ids(&index, db, &request, access);
                found.sort();
                found
            };
            assert_eq!(seen(&Access::all()), ["alice", "nobody", "public", "team"], "{label}");
            assert_eq!(seen(&Access::principals(["alice"])), ["alice", "public", "team"], "{label}");
            assert_eq!(seen(&Access::principals(["bob"])), ["public", "team"], "{label}");
            assert_eq!(seen(&Access::principals(["carol"])), ["public"], "{label}");
            assert_eq!(seen(&Access::principals(Vec::<String>::new())), ["public"], "{label}");
            assert!(seen(&Access::principals(["alice"]).in_collections(["other"])).is_empty(), "{label}");
            // The index-side filter already kept the forbidden ones out of the
            // candidates, so the re-check had nothing to drop.
            let r = index.search(db, &request, &Access::principals(["carol"])).unwrap();
            assert_eq!(r.diagnostics.dropped_forbidden, 0, "{label}");
        }
    });
}

#[test]
fn a_stale_index_never_discloses_revoked_deleted_or_changed_documents() {
    each_engine("stale", |db, index, label| {
        put(db, &doc("revoked", "confidential merger plans alpha", &["alice", "bob"]));
        put(db, &doc("deleted", "confidential merger plans beta", &["bob"]));
        put(db, &doc("changed", "confidential merger plans gamma", &["bob"]));
        put(db, &doc("kept", "confidential merger plans delta", &["bob"]));
        index.sync(db).unwrap();
        let bob = Access::principals(["bob"]);
        for request in requests("confidential merger plans") {
            assert_eq!(ids(&index, db, &request, &bob).len(), 4, "{label}: all four while permitted");
        }

        // The database moves on; the index does not (no sync).
        put(db, &doc("revoked", "confidential merger plans alpha", &["alice"])); // bob removed
        assert!(remove(db, "deleted"));
        put(db, &doc("changed", "nothing to see here any more", &["bob"]));

        for request in requests("confidential merger plans") {
            let r = index.search(db, &request, &bob).unwrap();
            let found: Vec<&str> = r.hits.iter().map(|h| h.document.id.as_str()).collect();
            assert_eq!(found, ["kept"], "{label}: only the untouched document may come back");
            assert_eq!(r.lag.events_behind, 3, "{label}: and the response says the index is behind");
            assert_eq!(r.diagnostics.dropped_deleted, 1, "{label}");
            assert!(r.diagnostics.dropped_stale >= 2, "{label}: changed and revoked have new revisions");
        }
        // Alice still may read "revoked", but its indexed revision is old, so even she
        // does not get it from the stale index. A strict search catches up first.
        let alice = Access::principals(["alice"]);
        assert!(keyword_ids(&index, db, "merger", &alice).is_empty(), "{label}");
        let strict = index.search(db, &SearchRequest::keyword("merger", 20).strict(), &alice).unwrap();
        assert_eq!(strict.hits.iter().map(|h| h.document.id.as_str()).collect::<Vec<_>>(), ["revoked"], "{label}");
        // After catching up bob sees the changed document under its new words only.
        assert_eq!(keyword_ids(&index, db, "nothing", &bob), ["changed"], "{label}");
        let mut after = keyword_ids(&index, db, "confidential", &bob);
        after.sort();
        assert_eq!(after, ["kept"], "{label}");
    });
}

#[test]
fn the_returned_document_is_the_current_one_from_the_database() {
    each_engine("current", |db, index, label| {
        let mut d = doc("a", "the indexed words", &["*"]);
        d.canonical_uri = Some("https://example.test/a".into());
        let revision = put(db, &d);
        index.sync(db).unwrap();
        let hit = &index.search(db, &SearchRequest::keyword("indexed", 1), &Access::all()).unwrap().hits[0];
        assert_eq!(hit.document.text, "the indexed words", "{label}");
        assert_eq!(hit.document.canonical_uri.as_deref(), Some("https://example.test/a"), "{label}");
        assert_eq!((hit.collection.as_str(), hit.document.revision), (COLLECTION, revision), "{label}");
    });
}

#[test]
fn when_many_candidates_are_dropped_the_search_asks_for_more() {
    each_engine("oversample", |db, index, label| {
        // 200 documents match; then 190 of them are deleted behind the index's back.
        db.update(|tx| {
            for i in 0..200 {
                // Every text differs a little, as real documents do. (Hundreds of
                // identical vectors are a known weak spot of graph indexes.)
                let text = format!("needle in every haystack number{i} batch{}", i % 9);
                put_document(tx, COLLECTION, &doc(&format!("d{i:03}"), &text, &["*"]), 1)?;
            }
            Ok(())
        })
        .unwrap();
        index.sync(db).unwrap();
        for i in 0..190 {
            remove(db, &format!("d{i:03}"));
        }
        let r = index.search(db, &SearchRequest::keyword("needle", 10), &Access::all()).unwrap();
        assert_eq!(r.hits.len(), 10, "{label}: the ten survivors are found despite 190 dead candidates");
        assert!(r.hits.iter().all(|h| h.document.id.as_str() >= "d190"), "{label}");
        assert!(r.diagnostics.rounds > 1, "{label}");
        let r = index.search(
            db,
            &SearchRequest::vector(embedder().embed_one("needle in every haystack"), 10),
            &Access::all(),
        );
        let r = r.unwrap();
        assert_eq!(r.hits.len(), 10, "{label}: {:?}", r.diagnostics);
    });
}

/// An index that ignores every filter and returns whatever it was told to, including
/// documents that do not exist and revisions that were never written. It stands for
/// a buggy, corrupted or hostile index implementation.
struct Lying {
    canned: Vec<Candidate>,
    state: Mutex<Watermark>,
}

impl IndexPart for Lying {
    fn engine(&self) -> &'static str {
        "lying"
    }
    fn upsert(&self, _: &DocInput<'_>) -> driply_search::Result<()> {
        Ok(())
    }
    fn delete(&self, _: &str, _: &str) -> driply_search::Result<()> {
        Ok(())
    }
    fn clear(&self) -> driply_search::Result<()> {
        Ok(())
    }
    fn commit(&self, state: Watermark, _: bool) -> driply_search::Result<()> {
        *self.state.lock().unwrap() = state;
        Ok(())
    }
    fn state(&self) -> Watermark {
        *self.state.lock().unwrap()
    }
    fn durable_state(&self) -> Watermark {
        self.state()
    }
    fn persist_is_cheap(&self) -> bool {
        true
    }
    fn stats(&self) -> PartStats {
        PartStats::default()
    }
}
impl KeywordIndex for Lying {
    fn search(&self, _: &str, _: &Filter<'_>, limit: usize) -> driply_search::Result<Vec<Candidate>> {
        Ok(self.canned.iter().take(limit).cloned().collect())
    }
}
impl VectorIndex for Lying {
    fn dimensions(&self) -> usize {
        DIMS
    }
    fn search(&self, _: &[f32], _: &Filter<'_>, limit: usize) -> driply_search::Result<Vec<Candidate>> {
        Ok(self.canned.iter().take(limit).cloned().collect())
    }
}

#[test]
fn the_database_recheck_holds_even_when_the_index_lies() {
    let temp = Temp::new("lying");
    let db = temp.db();
    let allowed = put(&db, &doc("allowed", "anything", &["carol"]));
    let secret = put(&db, &doc("secret", "anything", &["alice"]));
    let elsewhere = db.update(|tx| put_document(tx, "private", &doc("elsewhere", "anything", &["*"]), 1)).unwrap();
    let future = put(&db, &doc("future", "anything", &["carol"]));
    let candidate = |collection: &str, id: &str, revision: u64, score: f32| Candidate {
        collection: collection.into(),
        id: id.into(),
        revision,
        score,
        chunk: Some(7), // also a chunk number that does not exist
    };
    let canned = vec![
        candidate(COLLECTION, "secret", secret, 9.0), // exists, right revision, not carol's
        candidate(COLLECTION, "ghost", 1, 8.0),       // never existed
        candidate(COLLECTION, "future", future + 50, 7.0), // a revision that was never written
        candidate("private", "elsewhere", elsewhere, 6.0), // a collection carol may not read
        candidate(COLLECTION, "allowed", allowed, 5.0), // the only legitimate hit
    ];
    let mut cfg = SearchConfig::new([COLLECTION, "private"]);
    cfg.vector = config(KeywordEngine::Basic, VectorEngine::Exact, None).vector;
    let index = SearchIndex::open_with(&db, cfg, |_, _| {
        let lying = || Lying { canned: canned.clone(), state: Mutex::new(Watermark::EMPTY) };
        Ok((Some(Box::new(lying()) as Box<dyn KeywordIndex>), Some(Box::new(lying()) as Box<dyn VectorIndex>)))
    })
    .unwrap();
    index.sync(&db).unwrap();

    let carol = Access::principals(["carol"]).in_collections([COLLECTION]);
    for request in requests("anything") {
        let r = index.search(&db, &request, &carol).unwrap();
        let found: Vec<&str> = r.hits.iter().map(|h| h.document.id.as_str()).collect();
        assert_eq!(found, ["allowed"], "only the permitted, existing, current document is returned");
        // A chunk number the document does not have is not passed on; a real chunk that
        // holds the query's words may be named instead.
        let hit = &r.hits[0];
        if let Some(c) = hit.chunk {
            assert_ne!(c.index, 7, "a chunk number the document does not have is not passed on");
            let real = &hit.document.chunks[c.index as usize];
            assert_eq!((c.start, c.end), (real.start, real.end));
        }
        assert!(r.diagnostics.dropped_forbidden >= 1 && r.diagnostics.dropped_deleted >= 1);
    }
    // With full access the same lies yield exactly the documents that exist at the
    // revision claimed.
    let mut found = ids(&index, &db, &SearchRequest::keyword("anything", 20), &Access::all());
    found.sort();
    assert_eq!(found, ["allowed", "elsewhere", "secret"], "\"future\" exists, but not at the revision claimed");
}

#[test]
fn an_index_built_for_one_database_is_not_used_for_another() {
    // Cross-workspace isolation: database B is opened with the index directory that
    // database A filled. Nothing of A may show up, even though both use the same
    // collection name and document ids.
    for (keyword, vector) in engines() {
        let temp_a = Temp::new("iso-a");
        let temp_b = Temp::new("iso-b");
        let shared_dir = temp_a.index_dir();
        let db_a = temp_a.db();
        put(&db_a, &doc("x", "tenant a private ledger", &["*"]));
        let index_a = SearchIndex::open(&db_a, config(keyword, vector, Some(shared_dir.clone()))).unwrap();
        index_a.sync(&db_a).unwrap();
        index_a.flush(&db_a).unwrap();
        drop(index_a);

        let db_b = temp_b.db();
        put(&db_b, &doc("x", "tenant b public notes", &["*"]));
        let index_b = SearchIndex::open(&db_b, config(keyword, vector, Some(shared_dir))).unwrap();
        // Before any sync the foreign data is already gone: the index starts empty.
        assert!(keyword_ids(&index_b, &db_b, "ledger", &Access::all()).is_empty(), "{keyword:?}/{vector:?}");
        assert!(keyword_ids(&index_b, &db_b, "tenant", &Access::all()).is_empty(), "{keyword:?}/{vector:?}");
        index_b.sync(&db_b).unwrap();
        assert!(keyword_ids(&index_b, &db_b, "ledger", &Access::all()).is_empty(), "{keyword:?}/{vector:?}");
        assert_eq!(keyword_ids(&index_b, &db_b, "notes", &Access::all()), ["x"], "{keyword:?}/{vector:?}");
        assert_index_matches_db(&index_b, &db_b, "tenant b");
    }
}
