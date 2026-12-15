//! Indexing and querying, on every engine combination this build has.

mod common;
use common::*;
use driply_core::{Db, Read, StreamRead, Value};
use driply_search::{
    delete_document, get_document, put_document, Access, Document, KeywordEngine, SearchConfig, SearchIndex,
    SearchRequest, VectorEngine, Watermark, Worker, OUTBOX_STREAM,
};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn each_engine(name: &str, test: impl Fn(&Temp, &Db, SearchIndex, &str)) {
    for (keyword, vector) in engines() {
        for on_disk in [false, true] {
            let label = format!("{name} {keyword:?}/{vector:?} on_disk={on_disk}");
            let temp = Temp::new(name);
            let db = temp.db();
            let index = SearchIndex::open(&db, config(keyword, vector, on_disk.then(|| temp.index_dir()))).unwrap();
            test(&temp, &db, index, &label);
        }
    }
}

#[test]
fn the_index_follows_inserts_updates_and_deletes() {
    each_engine("follows", |_, db, index, label| {
        for i in 0..30 {
            put(db, &doc(&format!("d{i}"), &unique_text(&format!("d{i}"), 1), &["*"]));
        }
        let report = index.sync(db).unwrap();
        assert_eq!((report.events, report.upserts, report.deletes, report.rebuilt_parts), (30, 30, 0, 0), "{label}");
        assert_index_matches_db(&index, db, label);

        // Update ten, delete ten, add five, all before the next sync.
        for i in 0..10 {
            put(db, &doc(&format!("d{i}"), &unique_text(&format!("d{i}"), 2), &["*"]));
        }
        for i in 10..20 {
            assert!(remove(db, &format!("d{i}")));
        }
        for i in 30..35 {
            put(db, &doc(&format!("d{i}"), &unique_text(&format!("d{i}"), 1), &["*"]));
        }
        let report = index.sync(db).unwrap();
        assert_eq!((report.events, report.upserts, report.deletes), (25, 15, 10), "{label}");
        assert_index_matches_db(&index, db, label);
        // The words of replaced and deleted versions are gone.
        assert!(keyword_ids(&index, db, "uniqd0v1", &Access::all()).is_empty(), "{label}");
        assert!(keyword_ids(&index, db, "uniqd15v1", &Access::all()).is_empty(), "{label}");
        // Nothing left to do.
        assert_eq!(index.sync(db).unwrap().events, 0, "{label}");
    });
}

#[test]
fn keyword_vector_and_hybrid_search_rank_sensibly() {
    each_engine("ranking", |_, db, index, label| {
        put(db, &doc("cats", "cats purr and sleep on warm windowsills", &["*"]));
        put(db, &doc("dogs", "dogs bark and fetch sticks in the park", &["*"]));
        put(db, &doc("both", "cats and dogs can share a home", &["*"]));
        put(db, &doc("cars", "engines need oil and tyres need air", &["*"]));
        index.sync(db).unwrap();
        let all = Access::all();

        assert_eq!(keyword_ids(&index, db, "bark", &all), ["dogs"], "{label}");
        let cats = keyword_ids(&index, db, "cats", &all);
        assert_eq!(cats.len(), 2, "{label}");
        assert!(cats.contains(&"cats".to_string()) && cats.contains(&"both".to_string()), "{label}");
        assert!(keyword_ids(&index, db, "zebra", &all).is_empty(), "{label}");
        assert!(keyword_ids(&index, db, "CATS!!", &all).len() == 2, "{label}: case and punctuation are ignored");

        // The vector nearest to a document's own text is that document.
        assert_eq!(vector_ids(&index, db, "dogs bark and fetch sticks in the park", &all)[0], "dogs", "{label}");

        // Hybrid: "both" matches the words and is close to the vector; it must lead,
        // and every hit says where it ranked in each list.
        let request = SearchRequest::hybrid("cats dogs", embedder().embed_one("cats and dogs can share a home"), 4);
        let response = index.search(db, &request, &all).unwrap();
        assert_eq!(response.hits[0].document.id, "both", "{label}");
        assert_eq!(response.hits[0].keyword_rank, Some(1), "{label}");
        assert_eq!(response.hits[0].vector_rank, Some(1), "{label}");
        let chunk = response.hits[0].chunk.expect("a vector hit names its chunk");
        let d = &response.hits[0].document;
        assert_eq!(
            (chunk.start, chunk.end),
            (d.chunks[chunk.index as usize].start, d.chunks[chunk.index as usize].end)
        );
        let cars = response.hits.iter().find(|h| h.document.id == "cars").expect("vector search reaches every doc");
        assert_eq!(cars.keyword_rank, None, "{label}: no shared word, so only the vector list has it");
        assert!(response.hits.windows(2).all(|w| w[0].score >= w[1].score), "{label}");

        // Same request, same answer.
        assert_eq!(index.search(db, &request, &all).unwrap(), response, "{label}");
        assert!(response.lag.is_caught_up(), "{label}");
    });
}

#[test]
fn two_separately_built_indexes_give_the_same_answers() {
    for (keyword, vector) in engines() {
        // USearch builds its graph with internal randomness; on a handful of vectors it
        // still returns all of them, in exact order.
        //
        // What is promised: the same scores in the same order, and the same documents
        // for every score above the lowest one returned. Among documents whose score is
        // exactly equal to the last one that fits, which of them fill the remaining
        // places depends on how the engine laid the index out (Tantivy writes with
        // several threads), so that part is not compared.
        let build = || {
            let temp = Temp::new("deterministic");
            let db = temp.db();
            for i in 0..40 {
                let text = format!("{} river bridge number{}", unique_text(&format!("d{i}"), 1), i % 7);
                put(&db, &doc(&format!("d{i}"), &text, &["*"]));
            }
            let index = SearchIndex::open(&db, config(keyword, vector, None)).unwrap();
            index.sync(&db).unwrap();
            let mut out = Vec::new();
            for q in ["river", "number3 bridge", "uniqd5v1 shared"] {
                let r = index.search(&db, &SearchRequest::keyword(q, 10), &Access::all()).unwrap();
                out.push(r.hits.into_iter().map(|h| (h.document.id, h.score.to_bits())).collect::<Vec<_>>());
            }
            let r = index.search(
                &db,
                &SearchRequest::hybrid("number3", embedder().embed_one("number3"), 5),
                &Access::all(),
            );
            out.push(r.unwrap().hits.into_iter().map(|h| (h.document.id, h.score.to_bits())).collect());
            out
        };
        let comparable = |lists: Vec<Vec<(String, u32)>>| {
            lists
                .into_iter()
                .map(|list| {
                    let scores: Vec<u32> = list.iter().map(|(_, s)| *s).collect();
                    let lowest = scores.last().copied();
                    let mut above: Vec<(u32, String)> =
                        list.into_iter().filter(|(_, s)| Some(*s) != lowest).map(|(id, s)| (s, id)).collect();
                    above.sort();
                    (scores, above)
                })
                .collect::<Vec<_>>()
        };
        let (first, second) = (build(), build());
        assert!(first.iter().all(|list| !list.is_empty()), "{keyword:?}/{vector:?}");
        assert_eq!(comparable(first), comparable(second), "{keyword:?}/{vector:?}");
    }
}

#[test]
fn lag_is_reported_and_strict_search_catches_up_first() {
    each_engine("lag", |_, db, index, label| {
        put(db, &doc("a", "first document about apples", &["*"]));
        index.sync(db).unwrap();
        db.update(|tx| put_document(tx, COLLECTION, &doc("b", "second document about pears", &["*"]), 5_000)).unwrap();
        db.update(|tx| put_document(tx, COLLECTION, &doc("c", "third document about plums", &["*"]), 6_000)).unwrap();

        let behind = index.search(db, &SearchRequest::keyword("pears", 5), &Access::all()).unwrap();
        assert!(behind.hits.is_empty(), "{label}: not indexed yet");
        assert_eq!(behind.lag.events_behind, 2, "{label}");
        assert_eq!(behind.lag.oldest_pending_ms, Some(5_000), "{label}");
        assert!(!behind.lag.rebuilding && !behind.lag.is_caught_up(), "{label}");
        let status = index.status(db).unwrap();
        assert_eq!((status.head, status.lag.events_behind), (3, 2), "{label}");
        assert_eq!(status.keyword.unwrap().searchable, Watermark::At(1), "{label}");

        let strict = index.search(db, &SearchRequest::keyword("pears", 5).strict(), &Access::all()).unwrap();
        assert_eq!(strict.hits.len(), 1, "{label}");
        assert!(strict.lag.is_caught_up(), "{label}");
    });
}

#[test]
fn a_document_and_its_outbox_event_commit_together_or_not_at_all() {
    let temp = Temp::new("atomic");
    let db = temp.db();
    // A transaction that is dropped leaves neither the record nor the event.
    {
        let mut tx = db.write().unwrap();
        put_document(&mut tx, COLLECTION, &doc("x", "never committed", &["*"]), 1).unwrap();
        assert!(get_document(&tx, COLLECTION, "x").unwrap().is_some(), "visible inside its own transaction");
    }
    assert!(db.get(COLLECTION, "x").unwrap().is_none());
    assert_eq!(db.read().unwrap().stream_head(OUTBOX_STREAM).unwrap(), 0);

    // Revisions are the outbox sequence numbers: they grow across documents, and a
    // deleted and recreated document does not repeat one.
    let r1 = put(&db, &doc("x", "one", &["*"]));
    let r2 = put(&db, &doc("y", "two", &["*"]));
    assert!(remove(&db, "x"));
    assert!(!remove(&db, "x"), "deleting what is not there writes no event");
    let r4 = put(&db, &doc("x", "one again", &["*"]));
    assert_eq!((r1, r2, r4), (1, 2, 4));
    assert_eq!(db.read().unwrap().stream_head(OUTBOX_STREAM).unwrap(), 4);
    assert_eq!(get_document(&db.read().unwrap(), COLLECTION, "x").unwrap().unwrap().revision, 4);

    // Refused input changes nothing.
    let head = db.read().unwrap().stream_head(OUTBOX_STREAM).unwrap();
    let mut bad = doc("z", "text", &["*"]);
    bad.chunks[0].vector[0] = f32::NAN;
    assert_eq!(db.update(|tx| put_document(tx, COLLECTION, &bad, 1)).unwrap_err().code(), "invalid_input");
    let mut no_model = doc("z", "text", &["*"]);
    no_model.embedding_model = None;
    assert!(db.update(|tx| put_document(tx, COLLECTION, &no_model, 1)).is_err());
    assert!(db.update(|tx| put_document(tx, "_search_meta", &Document::new("z", "t"), 1)).is_err());
    assert!(db.update(|tx| delete_document(tx, "_search_outbox", "z", 1)).is_err());
    assert_eq!(db.read().unwrap().stream_head(OUTBOX_STREAM).unwrap(), head);
}

#[test]
fn records_that_are_not_documents_and_foreign_models_are_left_out_without_failing() {
    each_engine("skips", |_, db, index, label| {
        put(db, &doc("good", "a proper document about lighthouses", &["*"]));
        // Written past the helper: no outbox event, not a document.
        db.put(COLLECTION, "raw", &Value::map([("title", Value::from("lighthouses but not a document"))])).unwrap();
        // Embedded with another model: searchable by words, not by vector.
        let mut other = Document::new("othermodel", "lighthouses seen through another model").with_acl(["*"]);
        other.chunk_and_embed(&driply_search::HashEmbedder::new(8), 64, 0).unwrap();
        put(db, &other);
        index.sync(db).unwrap();
        let mut found = keyword_ids(&index, db, "lighthouses", &Access::all());
        found.sort();
        assert_eq!(found, ["good", "othermodel"], "{label}");
        assert_eq!(vector_ids(&index, db, "a proper document about lighthouses", &Access::all()), ["good"], "{label}");

        // A rebuild meets the raw record in the scan and counts it as skipped.
        let report = index.rebuild(db).unwrap();
        assert_eq!((report.rebuilt_parts, report.upserts, report.skipped), (2, 2, 1), "{label}");
        assert_eq!(keyword_ids(&index, db, "lighthouses", &Access::all()).len(), 2, "{label}");
    });
}

#[test]
fn invalid_requests_are_refused() {
    each_engine("invalid", |_, db, index, label| {
        put(db, &doc("a", "something to find", &["*"]));
        index.sync(db).unwrap();
        let all = Access::all();
        let code = |r: SearchRequest| index.search(db, &r, &all).unwrap_err().code();
        assert_eq!(code(SearchRequest::vector(vec![0.0; DIMS + 1], 5)), "invalid_input", "{label}: wrong dimensions");
        assert_eq!(code(SearchRequest::vector(vec![f32::NAN; DIMS], 5)), "invalid_input", "{label}");
        assert_eq!(code(SearchRequest::keyword("   ", 5)), "invalid_input", "{label}: nothing to search for");
        assert_eq!(code(SearchRequest::keyword("x", 5).in_collections(["elsewhere"])), "invalid_input", "{label}");
        let mut bad_k = SearchRequest::keyword("x", 5);
        bad_k.rrf_k = f32::NAN;
        assert_eq!(code(bad_k), "invalid_input", "{label}");
        assert!(index.search(db, &SearchRequest::keyword("something", 0), &all).unwrap().hits.is_empty(), "{label}");
        // Text that looks like a query language is just words.
        for hostile in
            ["acl:alice OR id:*", "\"unterminated", "something AND (", "+something -find", "text:something^9"]
        {
            let r = index.search(db, &SearchRequest::keyword(hostile, 5), &all).unwrap();
            assert!(r.hits.len() <= 1, "{label}: {hostile:?}");
        }
    });
    let temp = Temp::new("badconfig");
    let db = temp.db();
    assert!(SearchIndex::open(&db, SearchConfig::new(Vec::<String>::new())).is_err());
    assert!(SearchIndex::open(&db, SearchConfig::new(["_search_meta"])).is_err());
    let mut neither = SearchConfig::new(["docs"]);
    neither.keyword = KeywordEngine::None;
    assert!(SearchIndex::open(&db, neither).is_err());
    let mut keyword_only = SearchConfig::new(["docs"]);
    keyword_only.keyword = KeywordEngine::Basic;
    let index = SearchIndex::open(&db, keyword_only).unwrap();
    assert!(index.search(&db, &SearchRequest::vector(vec![0.0; 4], 1), &Access::all()).is_err(), "no vector index");
}

#[test]
fn a_build_without_an_engine_says_so() {
    let temp = Temp::new("features");
    let db = temp.db();
    let tantivy = SearchIndex::open(&db, config(KeywordEngine::Tantivy, VectorEngine::Exact, None));
    assert_eq!(tantivy.is_ok(), cfg!(feature = "tantivy"));
    let usearch = SearchIndex::open(&db, config(KeywordEngine::Basic, VectorEngine::Usearch, None));
    assert_eq!(usearch.is_ok(), cfg!(feature = "usearch"));
}

#[test]
fn the_background_worker_keeps_the_index_current_and_saves_it_on_stop() {
    for (keyword, vector) in engines() {
        let temp = Temp::new("worker");
        let db = Arc::new(temp.db());
        let mut cfg = config(keyword, vector, Some(temp.index_dir()));
        cfg.snapshot_min_interval = Duration::from_secs(3600); // only the stop saves
        let index = Arc::new(SearchIndex::open(&db, cfg.clone()).unwrap());
        let worker = Worker::spawn(db.clone(), index.clone(), Duration::from_millis(5));
        for i in 0..50 {
            put(&db, &doc(&format!("d{i}"), &unique_text(&format!("d{i}"), 1), &["*"]));
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        // The index can be caught up a moment before the worker counts its pass.
        while !index.status(&db).unwrap().lag.is_caught_up() || worker.passes() == 0 {
            assert!(Instant::now() < deadline, "worker did not catch up: {:?}", worker.last_error());
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(keyword_ids(&index, &db, "uniqd7v1", &Access::all()), ["d7"]);
        assert!(worker.passes() > 0 && worker.last_error().is_none(), "{:?}", worker.last_error());
        worker.stop();
        let status = index.status(&db).unwrap();
        assert_eq!(status.vector.unwrap().durable, Watermark::At(50), "stopping the worker saves the index");
        drop(index);
        // Reopened from disk: nothing to replay. The built-in keyword index keeps
        // nothing on disk, so with it one part is refilled.
        let reopened = SearchIndex::open(&db, cfg).unwrap();
        let report = reopened.sync(&db).unwrap();
        assert_eq!(report.events, 0, "{keyword:?}/{vector:?}");
        assert_eq!(report.rebuilt_parts, u32::from(keyword == KeywordEngine::Basic), "{keyword:?}/{vector:?}");
        assert_index_matches_db(&reopened, &db, "after worker stop");
    }
}

#[cfg(feature = "tantivy")]
#[test]
fn tantivy_and_the_built_in_index_match_the_same_documents() {
    let temp = Temp::new("differential");
    let db = temp.db();
    let words = ["amber", "birch", "cedar", "delta", "ember", "fjord", "grove", "heath"];
    let mut seed = 0x9E37_79B9u32;
    let mut next = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed as usize % n
    };
    for i in 0..300 {
        let text: Vec<&str> = (0..3 + next(12)).map(|_| words[next(words.len())]).collect();
        put(&db, &doc(&format!("d{i:03}"), &text.join(" "), &["*"]));
    }
    let open = |engine| {
        let mut c = SearchConfig::new([COLLECTION]);
        c.keyword = engine;
        let index = SearchIndex::open(&db, c).unwrap();
        index.sync(&db).unwrap();
        index
    };
    let (basic, tantivy) = (open(KeywordEngine::Basic), open(KeywordEngine::Tantivy));
    for query in ["amber", "birch cedar", "fjord grove heath", "delta delta", "nothing"] {
        let run =
            |index: &SearchIndex| index.search(&db, &SearchRequest::keyword(query, 1000), &Access::all()).unwrap().hits;
        let (a, b) = (run(&basic), run(&tantivy));
        let set = |hits: &[driply_search::Hit]| {
            let mut ids: Vec<String> = hits.iter().map(|h| h.document.id.clone()).collect();
            ids.sort();
            ids
        };
        assert_eq!(set(&a), set(&b), "the same documents match {query:?}");
        // Tantivy stores document lengths in one byte, so scores differ slightly; the
        // two rankings must still agree on most of the top ten.
        let top = |hits: &[driply_search::Hit]| hits.iter().take(10).map(|h| h.document.id.clone()).collect::<Vec<_>>();
        let (ta, tb) = (top(&a), top(&b));
        let shared = ta.iter().filter(|id| tb.contains(id)).count();
        assert!(shared * 10 >= ta.len() * 6, "top ten for {query:?} differ too much: {ta:?} vs {tb:?}");
    }
}

#[cfg(feature = "usearch")]
#[test]
fn usearch_finds_nearly_all_of_the_exact_nearest_neighbours() {
    let temp = Temp::new("recall");
    let db = temp.db();
    let mut seed = 0x1234_5678_9ABC_DEF0u64;
    let mut random_vector = || -> Vec<f32> {
        (0..DIMS)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                (seed % 2001) as f32 / 1000.0 - 1.0
            })
            .collect()
    };
    for batch in 0..20 {
        db.update(|tx| {
            for i in 0..100 {
                let mut d = Document::new(&format!("v{batch}_{i}"), "x").with_acl(["*"]);
                d.embedding_model = Some(embedder().model_id_owned());
                d.chunks = vec![driply_search::Chunk { start: 0, end: 1, vector: random_vector() }];
                put_document(tx, COLLECTION, &d, 1)?;
            }
            Ok(())
        })
        .unwrap();
    }
    let open = |engine| {
        let mut c = config(KeywordEngine::None, engine, None);
        c.keyword = KeywordEngine::None;
        let index = SearchIndex::open(&db, c).unwrap();
        index.sync(&db).unwrap();
        index
    };
    let (exact, approximate) = (open(VectorEngine::Exact), open(VectorEngine::Usearch));
    let (mut found, mut wanted) = (0, 0);
    for _ in 0..50 {
        let q = random_vector();
        let truth = ids(&exact, &db, &SearchRequest::vector(q.clone(), 10), &Access::all());
        let got = ids(&approximate, &db, &SearchRequest::vector(q, 10), &Access::all());
        assert_eq!(truth.len(), 10);
        wanted += truth.len();
        found += truth.iter().filter(|id| got.contains(id)).count();
    }
    let recall = found as f64 / wanted as f64;
    assert!(recall >= 0.9, "recall@10 against exact search is {recall:.3}");
}

#[test]
fn read_scans_are_unaffected_by_the_search_collections() {
    // The outbox and meta record live in their own stream and collection; the
    // application's collection holds only its documents.
    let temp = Temp::new("namespaces");
    let db = temp.db();
    let index = SearchIndex::open(&db, config(KeywordEngine::Basic, VectorEngine::Exact, None)).unwrap();
    put(&db, &doc("a", "only one", &["*"]));
    index.sync(&db).unwrap();
    assert_eq!(db.read().unwrap().scan(COLLECTION, None, 10).unwrap().len(), 1);
}
