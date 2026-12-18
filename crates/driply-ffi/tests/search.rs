//! Search indexes, documents and fused memory recall through the C ABI (minor
//! version 2), called the way a C program would call them.

mod common;

use common::*;
use driply_ffi::*;
use serde_json::{json, Value as Json};

#[track_caller]
fn search_open(db: u64, config: &str) -> u64 {
    let mut index = 0;
    // SAFETY: valid pointers for the length of the call.
    ok(unsafe { driply_search_open(db, s(config), &mut index) });
    index
}

#[track_caller]
fn sync(index: u64) -> Json {
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_search_sync(index, &mut buf) });
    take(&mut buf)
}

#[track_caller]
fn search(index: u64, target: u64, request: Json) -> Json {
    let mut buf = empty_buf();
    let request = request.to_string();
    // SAFETY: as above.
    ok(unsafe { driply_search(index, target, s(&request), &mut buf) });
    take(&mut buf)
}

fn ids(answer: &Json) -> Vec<String> {
    answer["hits"].as_array().unwrap().iter().map(|h| h["id"].as_str().unwrap().to_string()).collect()
}

#[track_caller]
fn put_doc(target: u64, doc: Json) -> u64 {
    let mut revision = 0;
    let doc = doc.to_string();
    // SAFETY: as above.
    ok(unsafe { driply_document_put(target, s("docs"), s(&doc), &mut revision) });
    revision
}

fn doc(id: &str, text: &str, acl: &[&str], vector: [f32; 3]) -> Json {
    json!({"id": id, "text": text, "acl": acl, "model": "topics-3",
           "chunks": [{"start": 0, "end": text.len(), "vector": vector}], "meta": {"source": "test"}})
}

#[test]
fn documents_are_indexed_from_the_change_feed_and_searched_with_rechecks() {
    let tmp = Tmp::new("search");
    let db = open(&tmp.file("a.drip"));
    let index = search_open(db, r#"{"collections":["docs"],"vector":{"model":"topics-3","dimensions":3}}"#);
    let r1 = put_doc(db, doc("cats", "cats purr on warm windowsills", &["*"], [1.0, 0.0, 0.0]));
    put_doc(db, doc("dogs", "dogs bark in the park", &["*"], [0.0, 1.0, 0.0]));
    put_doc(db, doc("secret", "cats plotting a secret plan", &["hr"], [0.9, 0.1, 0.0]));
    assert!(r1 > 0);

    // Read back as written, with its revision and vectors.
    let (mut buf, mut found) = (empty_buf(), 0);
    // SAFETY: as above.
    ok(unsafe { driply_document_get(db, s("docs"), s("cats"), &mut buf, &mut found) });
    assert_eq!(found, 1);
    let got = take(&mut buf);
    assert_eq!(
        (got["revision"].as_u64(), &got["meta"], &got["chunks"][0]["vector"]),
        (Some(r1), &json!({"source": "test"}), &json!([1.0, 0.0, 0.0]))
    );

    // Nothing is searchable before the first sync, and the answer says so.
    let before = search(index, 0, json!({"text": "cats"}));
    assert!(ids(&before).is_empty());
    assert_eq!(before["lag"]["rebuilding"], true);
    let report = sync(index);
    assert_eq!((report["upserts"].as_u64(), report["lag"]["caught_up"].as_bool()), (Some(3), Some(true)));

    // Keyword, vector, hybrid; access by principal; the documents come back without vectors.
    let guest = json!({"principals": ["guest"]});
    assert_eq!(ids(&search(index, 0, json!({"text": "cats", "access": guest}))), ["cats"]);
    let mut both = ids(&search(index, 0, json!({"text": "cats"})));
    both.sort();
    assert_eq!(both, ["cats", "secret"]);
    let near = search(index, 0, json!({"vector": [0.0, 1.0, 0.0], "limit": 1}));
    assert_eq!(ids(&near), ["dogs"]);
    assert_eq!(near["hits"][0]["chunk"], json!({"index": 0, "start": 0, "end": 21}));
    assert!(near["hits"][0]["document"]["chunks"][0].get("vector").is_none());
    let hybrid = search(index, 0, json!({"text": "park", "vector": [0.0, 1.0, 0.0], "access": guest}));
    assert_eq!(hybrid["hits"][0]["id"], "dogs");
    assert_eq!(
        (hybrid["hits"][0]["keyword_rank"].as_u64(), hybrid["hits"][0]["vector_rank"].as_u64()),
        (Some(1), Some(1))
    );

    // A delete and a change are effective at once; the lag says the index is behind.
    let mut existed = 0;
    // SAFETY: as above.
    ok(unsafe { driply_document_delete(db, s("docs"), s("dogs"), &mut existed) });
    assert_eq!(existed, 1);
    put_doc(db, doc("cats", "nothing feline here any more", &["*"], [0.0, 0.0, 1.0]));
    let stale = search(index, 0, json!({"text": "cats park", "access": guest}));
    assert!(ids(&stale).is_empty(), "{stale}");
    assert_eq!(stale["lag"]["events_behind"], 2);
    // A strict search catches up first.
    assert_eq!(ids(&search(index, 0, json!({"text": "feline", "strict": true}))), ["cats"]);

    // Inside a transaction: the re-check sees the transaction's own writes.
    let txn = begin(db);
    // SAFETY: as above.
    ok(unsafe { driply_document_delete(txn, s("docs"), s("cats"), &mut existed) });
    assert!(ids(&search(index, txn, json!({"text": "feline"}))).is_empty());
    assert_eq!(ids(&search(index, db, json!({"text": "feline"}))), ["cats"], "outside it is still there");
    ok(driply_txn_abort(txn));

    // Status, rebuild.
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_search_status(index, &mut buf) });
    let status = take(&mut buf);
    assert_eq!((status["storage"].as_str(), status["keyword"]["docs"].as_u64()), (Some("memory"), Some(2)));
    assert_eq!(status["vector"]["searchable"], status["head"]);
    // SAFETY: as above; a null output is allowed for sync and rebuild.
    ok(unsafe { driply_search_rebuild(index, std::ptr::null_mut()) });
    ok(unsafe { driply_search_sync(index, std::ptr::null_mut()) });
    ok(driply_search_close(index));
    ok(driply_close(db));
}

#[test]
fn an_index_on_an_encrypted_database_writes_only_sealed_snapshots() {
    let tmp = Tmp::new("search-sealed");
    let key = [7u8; 32];
    let db = open_with(&tmp.file("a.drip"), None, DRIPLY_KEY_RAW, b(&key)).unwrap();
    let dir = tmp.file("index");
    // The basic keyword index lives in memory only; the vector index writes snapshots,
    // which hold document ids (here the secret word) and vectors.
    let config = json!({"collections": ["docs"], "dir": dir, "vector": {"model": "m", "dimensions": 2}}).to_string();
    let index = search_open(db, &config);
    put_doc(
        db,
        json!({"id": "zanzibarword", "text": "zanzibarword hidden", "acl": ["*"], "model": "m",
                       "chunks": [{"start": 0, "end": 12, "vector": [0.5, 0.25]}]}),
    );
    sync(index);
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_search_status(index, &mut buf) });
    assert_eq!(take(&mut buf)["storage"], "sealed");
    ok(driply_search_flush(index));
    ok(driply_search_close(index));
    let files: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().collect();
    assert!(!files.is_empty(), "the flush wrote the index snapshots");
    for entry in files {
        let bytes = std::fs::read(entry.path()).unwrap_or_default();
        assert!(!bytes.windows(12).any(|w| w == b"zanzibarword"), "readable text in {:?}", entry.path());
    }
    ok(driply_close(db));
}

#[test]
fn embedded_memories_are_recalled_by_meaning_recency_and_words_and_fill_a_context() {
    let tmp = Tmp::new("memory-fused");
    let db = open(&tmp.file("a.drip"));
    let memory = |id: &str, scope: &str, content: &str, at: u64| {
        json!({"memory_id": id, "owner_id": "agent", "scope": scope, "kind": "semantic", "content": content,
               "observed_at": at, "embedding_model_id": "topics-3", "source_refs": [format!("doc://{id}")]})
        .to_string()
    };
    let mut version = 0;
    // SAFETY: as above.
    unsafe {
        ok(driply_memory_put_embedded(
            db,
            s(&memory("contact", "s", "Acme prefers email", 100)),
            s("[1,0,0]"),
            &mut version,
        ));
        assert_eq!(version, 1);
        ok(driply_memory_put_embedded(
            db,
            s(&memory("dates", "s", "Renewal is due in March", 200)),
            s("[0,1,0]"),
            &mut version,
        ));
        ok(driply_memory_put_embedded(
            db,
            s(&memory("office", "s", "Coffee machine fixed", 900)),
            s("[0,0,1]"),
            &mut version,
        ));
        ok(driply_memory_put_embedded(db, s(&memory("other", "t", "Acme elsewhere", 950)), s("[1,0,0]"), &mut version));
    }
    let index = search_open(db, r#"{"memory":{"model":"topics-3","dimensions":3}}"#);
    sync(index);

    let recall = |index: u64, request: Json| -> Json {
        let mut buf = empty_buf();
        let request = request.to_string();
        // SAFETY: as above.
        ok(unsafe { driply_memory_recall_with(db, index, s(&request), &mut buf) });
        take(&mut buf)
    };
    let hit_ids = |r: &Json| -> Vec<String> {
        r["hits"].as_array().unwrap().iter().map(|h| h["record"]["memory_id"].as_str().unwrap().to_string()).collect()
    };
    // By meaning only: no shared word.
    let r = recall(
        index,
        json!({"query": "how do we reach the client", "scope": "s", "vector": [1, 0, 0], "now_ms": 1000}),
    );
    assert_eq!(hit_ids(&r)[0], "contact");
    assert!(!hit_ids(&r).contains(&"other".to_string()), "other scope");
    assert_eq!(r["ranks"][0], json!({"keyword": null, "vector": 1, "recent": null}));
    assert_eq!(r["index_lag"]["caught_up"], true);
    // Recent only, no index.
    let r = recall(0, json!({"query": "acme", "scope": "s", "recent": 1, "now_ms": 1000}));
    assert_eq!(hit_ids(&r), ["office", "contact"]);
    assert!(r["index_lag"].is_null());
    // Plain keyword recall through the same function equals driply_memory_recall.
    let r = recall(0, json!({"query": "acme", "scope": "s", "now_ms": 1000}));
    assert_eq!(hit_ids(&r), ["contact"]);
    assert_eq!(r["ranks"], json!([{"keyword": 1, "vector": null, "recent": null}]));

    // Context from all three sources, with provenance and a budget.
    let request = json!({"query": "email", "scope": "s", "budget_tokens": 1000, "vector": [0, 1, 0], "recent": 1, "now_ms": 1000}).to_string();
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_memory_context(db, index, s(&request), &mut buf) });
    let c = take(&mut buf);
    let items: Vec<&str> = c["items"].as_array().unwrap().iter().map(|i| i["memory_id"].as_str().unwrap()).collect();
    assert_eq!(items.len(), 3, "{c}");
    assert!(items.contains(&"contact") && items.contains(&"dates") && items.contains(&"office"));
    assert_eq!(c["tokens_are_estimates"], true);
    assert!(c["items"][0]["source_refs"][0].as_str().unwrap().starts_with("doc://"));
    // Inside a transaction, with the same index.
    let txn = begin(db);
    let mut existed = 0;
    // SAFETY: as above.
    ok(unsafe { driply_memory_forget(txn, s("contact"), &mut existed) });
    let mut buf = empty_buf();
    let request = json!({"query": "", "scope": "s", "vector": [1, 0, 0], "now_ms": 1000}).to_string();
    // SAFETY: as above.
    ok(unsafe { driply_memory_recall_with(txn, index, s(&request), &mut buf) });
    assert!(!hit_ids(&take(&mut buf)).contains(&"contact".to_string()), "forgotten inside the transaction");
    ok(driply_txn_abort(txn));
    ok(driply_search_close(index));
    ok(driply_close(db));
}
