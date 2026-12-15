//! Normal use of the C ABI, called the way a C program would call it.

mod common;

use common::*;
use driply_ffi::*;
use serde_json::json;
use std::ffi::CStr;

#[test]
fn the_library_reports_its_versions() {
    assert_eq!(driply_abi_version(), 1);
    // SAFETY: a static zero-terminated string.
    let version = unsafe { CStr::from_ptr(driply_version()) }.to_str().unwrap();
    assert_eq!(version, env!("CARGO_PKG_VERSION"));
    assert_eq!(name_of(DRIPLY_CONFLICT), "conflict");
    assert_eq!(name_of(DRIPLY_INTERNAL), "internal");
    assert_eq!(name_of(12345), "unknown");
}

#[test]
fn put_get_delete_and_reopen() {
    let tmp = Tmp::new("crud");
    let path = tmp.file("a.drip");
    let db = open(&path);
    assert_eq!(put(db, "people", "ada", r#"{"name":"Ada","age":36}"#), 1);
    assert_eq!(put(db, "people", "ada", r#"{"name":"Ada","age":37}"#), 2);
    assert_eq!(
        get(db, "people", "ada").unwrap(),
        json!({"id": "ada", "version": 2, "value": {"name": "Ada", "age": 37}})
    );
    assert!(get(db, "people", "nobody").is_none());
    assert!(get(db, "no_such_collection", "x").is_none());

    let mut existed = -1;
    // SAFETY: arguments point at live memory for the length of each call.
    unsafe {
        ok(driply_delete(db, s("people"), s("nobody"), &mut existed));
        assert_eq!(existed, 0);
        put(db, "people", "bob", "1");
        ok(driply_delete(db, s("people"), s("bob"), &mut existed));
        assert_eq!(existed, 1);
        ok(driply_delete(db, s("people"), s("bob"), std::ptr::null_mut()));
    }
    ok(driply_close(db));

    // What was committed is still there after closing and opening again.
    let db = open(&path);
    assert_eq!(get(db, "people", "ada").unwrap()["version"], 2);
    assert!(get(db, "people", "bob").is_none());
    ok(driply_close(db));
}

#[test]
fn every_value_type_round_trips_through_the_boundary() {
    let tmp = Tmp::new("values");
    let db = open(&tmp.file("a.drip"));
    let value = json!({
        "null": null, "t": true, "int": -9007199254740993i64, "float": 1.5, "whole": 2.0,
        "text": "héllo \u{1F600}", "bytes": {"$bytes": "00ff10"}, "nan": {"$float": "nan"},
        "inf": {"$float": "-inf"}, "list": [1, [2, {"k": []}]], "empty": {}
    });
    put(db, "c", "v", &value.to_string());
    assert_eq!(get(db, "c", "v").unwrap()["value"], value);
    // The whole float came back as a float, not as the integer 2.
    assert!(get(db, "c", "v").unwrap()["value"]["whole"].is_f64());
    ok(driply_close(db));
}

#[test]
fn compare_and_set_reports_conflict_and_changes_nothing() {
    let tmp = Tmp::new("cas");
    let db = open(&tmp.file("a.drip"));
    let mut version = 0;
    // SAFETY: as above.
    unsafe {
        ok(driply_put_if(db, s("c"), s("k"), 0, s("1"), &mut version));
        assert_eq!(version, 1);
        ok(driply_put_if(db, s("c"), s("k"), 1, s("2"), &mut version));
        assert_eq!(version, 2);
        let message = expect_err(driply_put_if(db, s("c"), s("k"), 1, s("3"), &mut version), DRIPLY_CONFLICT);
        assert!(message.contains("version 2"), "{message}");
        expect_err(driply_put_if(db, s("c"), s("k"), 0, s("3"), std::ptr::null_mut()), DRIPLY_CONFLICT);
    }
    assert_eq!(get(db, "c", "k").unwrap()["value"], 2);
    // A success clears the error kept for this thread.
    assert_eq!(last_error(), (DRIPLY_OK, String::new()));
    ok(driply_close(db));
}

#[test]
fn a_transaction_applies_several_operations_together_or_not_at_all() {
    let tmp = Tmp::new("txn");
    let db = open(&tmp.file("a.drip"));
    put(db, "accounts", "a", "100");
    put(db, "accounts", "b", "0");

    // Commit: both changes and an event appear together.
    let txn = begin(db);
    put(txn, "accounts", "a", "60");
    put(txn, "accounts", "b", "40");
    // SAFETY: as above.
    ok(unsafe {
        driply_stream_append(
            txn,
            s("ledger"),
            s("t1"),
            s(r#"{"moved":40}"#),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    });
    // Inside the transaction its own writes are visible.
    assert_eq!(get(txn, "accounts", "b").unwrap()["value"], 40);
    ok(driply_txn_commit(txn));
    assert_eq!(get(db, "accounts", "a").unwrap()["value"], 60);
    assert_eq!(get(db, "accounts", "b").unwrap()["value"], 40);

    // Abort: nothing is kept.
    let txn = begin(db);
    put(txn, "accounts", "a", "0");
    put(txn, "accounts", "new", "1");
    ok(driply_txn_abort(txn));
    assert_eq!(get(db, "accounts", "a").unwrap()["value"], 60);
    assert!(get(db, "accounts", "new").is_none());

    // A failed step leaves the transaction open; aborting it undoes the earlier steps.
    let txn = begin(db);
    put(txn, "accounts", "a", "1");
    // SAFETY: as above.
    let code = unsafe { driply_put_if(txn, s("accounts"), s("b"), 99, s("1"), std::ptr::null_mut()) };
    expect_err(code, DRIPLY_CONFLICT);
    ok(driply_txn_abort(txn));
    assert_eq!(get(db, "accounts", "a").unwrap()["value"], 60);
    ok(driply_close(db));
}

#[test]
fn uncommitted_writes_are_invisible_outside_and_the_handle_works_from_any_thread() {
    let tmp = Tmp::new("txn-threads");
    let db = open(&tmp.file("a.drip"));
    let txn = begin(db);
    put(txn, "c", "k", "1");
    // Another thread reads the database: it must not see the uncommitted record,
    // and it must not be blocked by the open transaction.
    std::thread::spawn(move || assert!(get(db, "c", "k").is_none())).join().unwrap();
    // A different thread continues and commits the transaction.
    std::thread::spawn(move || {
        put(txn, "c", "k2", "2");
        ok(driply_txn_commit(txn));
    })
    .join()
    .unwrap();
    assert_eq!(get(db, "c", "k").unwrap()["value"], 1);
    assert_eq!(get(db, "c", "k2").unwrap()["value"], 2);
    ok(driply_close(db));
}

#[test]
fn a_second_writer_waits_for_the_open_transaction() {
    let tmp = Tmp::new("txn-wait");
    let db = open(&tmp.file("a.drip"));
    let txn = begin(db);
    put(txn, "c", "k", r#""first""#);
    let waiter = std::thread::spawn(move || put(db, "c", "k", r#""second""#));
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(!waiter.is_finished(), "the plain put must wait for the transaction");
    ok(driply_txn_commit(txn));
    assert_eq!(waiter.join().unwrap(), 2, "it ran after the commit, so it wrote version 2");
    assert_eq!(get(db, "c", "k").unwrap()["value"], "second");
    ok(driply_close(db));
}

#[test]
fn an_idle_transaction_times_out_with_cancelled() {
    let tmp = Tmp::new("txn-idle");
    let db = open(&tmp.file("a.drip"));
    let mut txn = 0;
    // SAFETY: as above.
    ok(unsafe { driply_txn_begin(db, 50, &mut txn) });
    put(txn, "c", "k", "1");
    std::thread::sleep(std::time::Duration::from_millis(500));
    // SAFETY: as above.
    let code = unsafe { driply_put(txn, s("c"), s("k2"), s("2"), std::ptr::null_mut()) };
    let message = expect_err(code, DRIPLY_CANCELLED);
    assert!(message.contains("rolled back"), "{message}");
    expect_err(driply_txn_commit(txn), DRIPLY_CANCELLED);
    assert!(get(db, "c", "k").is_none());
    put(db, "c", "after", "1"); // the writer slot is free again
    ok(driply_close(db));
}

#[test]
fn many_threads_share_one_database_handle() {
    let tmp = Tmp::new("threads");
    let db = open_with(&tmp.file("a.drip"), Some(r#"{"durability":"nosync"}"#), DRIPLY_KEY_NONE, NONE).unwrap();
    let workers: Vec<_> = (0..8)
        .map(|w| {
            std::thread::spawn(move || {
                for i in 0..25 {
                    put(db, "c", &format!("w{w}-{i:02}"), &i.to_string());
                    assert_eq!(get(db, "c", &format!("w{w}-{i:02}")).unwrap()["value"], i);
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_query(db, s("from c | count"), NONE, NONE, &mut buf) });
    assert_eq!(take(&mut buf)["count"], 200);
    ok(driply_close(db));
}

#[test]
fn scan_pages_through_a_collection_in_id_order() {
    let tmp = Tmp::new("scan");
    let db = open(&tmp.file("a.drip"));
    let txn = begin(db);
    for i in 0..7 {
        put(txn, "c", &format!("k{i}"), &i.to_string());
    }
    ok(driply_txn_commit(txn));
    let (mut seen, mut after, mut buf) = (Vec::new(), None::<String>, empty_buf());
    loop {
        // SAFETY: as above.
        ok(unsafe { driply_scan(db, s("c"), after.as_deref().map_or(NONE, s), 3, &mut buf) });
        let page = take(&mut buf);
        let records = page["records"].as_array().unwrap();
        if records.is_empty() {
            break;
        }
        assert!(records.len() <= 3);
        seen.extend(records.iter().map(|r| r["id"].as_str().unwrap().to_string()));
        after = seen.last().cloned();
    }
    assert_eq!(seen, ["k0", "k1", "k2", "k3", "k4", "k5", "k6"]);
    // SAFETY: as above.
    ok(unsafe { driply_scan(db, s("missing"), NONE, 10, &mut buf) });
    assert_eq!(take(&mut buf), json!({"records": []}));
    ok(driply_close(db));
}

#[test]
fn queries_take_parameters_as_values_never_as_query_text() {
    let tmp = Tmp::new("query");
    let db = open(&tmp.file("a.drip"));
    put(db, "people", "ada", r#"{"name":"Ada","age":36,"city":"London"}"#);
    put(db, "people", "bob", r#"{"name":"Bob","age":25,"city":"Paris"}"#);
    put(db, "people", "cy", r#"{"name":"Cy","age":41,"city":"London"}"#);
    let mut buf = empty_buf();
    let count = s("from people | count");
    // SAFETY: as above.
    unsafe {
        ok(driply_query(
            db,
            s("from people | filter city == $city | filter age > $min | sort age desc | select name, age"),
            s(r#"{"city":"London","min":30}"#),
            NONE,
            &mut buf,
        ));
        let out = take(&mut buf);
        assert_eq!(out["count"], json!(null));
        assert_eq!(out["scanned"], 3);
        assert_eq!(
            out["rows"],
            json!([
                {"id": "cy", "version": 1, "fields": {"name": "Cy", "age": 41}},
                {"id": "ada", "version": 1, "fields": {"name": "Ada", "age": 36}},
            ])
        );

        // Text that looks like query syntax is just a value when it is a parameter.
        let q = s("from people | filter city == $c | count");
        ok(driply_query(db, q, s(r#"{"c":"London | count"}"#), NONE, &mut buf));
        assert_eq!(take(&mut buf)["count"], 0);

        // Errors keep their engine codes: a malformed query, a missing parameter,
        // a read bound, an authorization limit, a deadline.
        expect_err(driply_query(db, s("frm people"), NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
        assert!(buf.ptr.is_null());
        let q = s("from people | filter age > $min");
        expect_err(driply_query(db, q, NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_query(db, count, NONE, s(r#"{"max_scan_rows":2}"#), &mut buf), DRIPLY_QUOTA_EXHAUSTED);
        let only_other = s(r#"{"allowed_collections":["other"]}"#);
        expect_err(driply_query(db, count, NONE, only_other, &mut buf), DRIPLY_UNAUTHORIZED);
        expect_err(driply_query(db, count, NONE, s(r#"{"timeout_ms":0}"#), &mut buf), DRIPLY_CANCELLED);
        expect_err(driply_query(db, count, NONE, s(r#"{"max_rows":2}"#), &mut buf), DRIPLY_INVALID_INPUT);
    }
    ok(driply_close(db));
}

#[test]
fn streams_append_once_read_in_order_and_remember_consumers() {
    let tmp = Tmp::new("streams");
    let db = open(&tmp.file("a.drip"));
    let (mut seq, mut dup, mut buf, mut offset) = (0, -1, empty_buf(), 0);
    // SAFETY: as above.
    unsafe {
        for (i, id) in ["e1", "e2", "e3"].iter().enumerate() {
            ok(driply_stream_append(db, s("log"), s(id), s(&format!(r#"{{"n":{i}}}"#)), &mut seq, &mut dup));
            assert_eq!((seq, dup), (i as u64 + 1, 0));
        }
        // The same event ID again is a no-op that reports the original position.
        ok(driply_stream_append(db, s("log"), s("e2"), s(r#"{"n":"again"}"#), &mut seq, &mut dup));
        assert_eq!((seq, dup), (2, 1));

        ok(driply_stream_read(db, s("log"), NONE, 1, 10, &mut buf));
        assert_eq!(
            take(&mut buf),
            json!({"head": 3, "events": [
                {"seq": 2, "event_id": "e2", "payload": {"n": 1}},
                {"seq": 3, "event_id": "e3", "payload": {"n": 2}},
            ]})
        );

        // A consumer sees everything until it acknowledges.
        ok(driply_stream_read(db, s("log"), s("worker"), 0, 10, &mut buf));
        assert_eq!(take(&mut buf)["events"].as_array().unwrap().len(), 3);
        ok(driply_stream_ack(db, s("log"), s("worker"), 2, &mut offset));
        assert_eq!(offset, 2);
        ok(driply_stream_ack(db, s("log"), s("worker"), 1, &mut offset));
        assert_eq!(offset, 2, "an offset never moves backwards");
        ok(driply_stream_read(db, s("log"), s("worker"), 0, 10, &mut buf));
        assert_eq!(take(&mut buf)["events"][0]["seq"], 3);
        expect_err(driply_stream_ack(db, s("log"), s("worker"), 9, &mut offset), DRIPLY_INVALID_INPUT);

        ok(driply_stream_read(db, s("empty"), NONE, 0, 10, &mut buf));
        assert_eq!(take(&mut buf), json!({"head": 0, "events": []}));
    }
    ok(driply_close(db));
}

fn hit_ids(recalled: &serde_json::Value) -> Vec<String> {
    let hits = recalled["hits"].as_array().unwrap();
    hits.iter().map(|h| h["record"]["memory_id"].as_str().unwrap().to_string()).collect()
}

#[test]
fn memory_is_stored_recalled_by_scope_and_forgotten() {
    let tmp = Tmp::new("memory");
    let db = open(&tmp.file("a.drip"));
    let (mut version, mut buf, mut found, mut existed) = (0, empty_buf(), -1, -1);
    let record = |id: &str, scope: &str, content: &str| {
        json!({"memory_id": id, "owner_id": "agent-1", "scope": scope, "kind": "semantic", "content": content,
               "created_at": 1000, "observed_at": 1000})
        .to_string()
    };
    let none = std::ptr::null_mut();
    // SAFETY: as above.
    unsafe {
        ok(driply_memory_put(db, s(&record("m1", "team", "The deploy runs every Friday at noon")), &mut version));
        assert_eq!(version, 1);
        ok(driply_memory_put(db, s(&record("m2", "team", "Ada prefers tea over coffee")), none));
        ok(driply_memory_put(db, s(&record("m3", "private", "The deploy password hint is blue")), none));
        let expiring = json!({"memory_id": "m4", "owner_id": "agent-1", "scope": "team", "kind": "working",
            "content": "deploy freeze today", "expires_at": 2000, "confidence": 0.9, "source_refs": ["ticket-7"]});
        ok(driply_memory_put(db, s(&expiring.to_string()), none));

        ok(driply_memory_get(db, s("m4"), &mut buf, &mut found));
        let m4 = take(&mut buf);
        assert_eq!(found, 1);
        assert_eq!(
            (&m4["confidence"], &m4["source_refs"], &m4["version"]),
            (&json!(0.9), &json!(["ticket-7"]), &json!(1))
        );
        ok(driply_memory_get(db, s("nope"), &mut buf, &mut found));
        assert_eq!(found, 0);

        // Recall finds by words, only within the scope asked for.
        ok(driply_memory_recall(db, s("when is the deploy"), s("team"), 10, 1500, &mut buf));
        let recalled = take(&mut buf);
        let ids = hit_ids(&recalled);
        assert!(ids.contains(&"m1".to_string()) && ids.contains(&"m4".to_string()), "{ids:?}");
        assert!(!ids.contains(&"m3".to_string()), "a memory of another scope must never be recalled");
        assert!(recalled["hits"][0]["score"].as_f64().unwrap() > 0.0);
        assert_eq!(recalled["scan_truncated"], false);

        // After its expiry time m4 is skipped.
        ok(driply_memory_recall(db, s("deploy"), s("team"), 10, 2000, &mut buf));
        assert_eq!(hit_ids(&take(&mut buf)), ["m1"]);

        ok(driply_memory_forget(db, s("m1"), &mut existed));
        assert_eq!(existed, 1);
        ok(driply_memory_recall(db, s("deploy"), s("team"), 10, 2000, &mut buf));
        assert_eq!(take(&mut buf)["hits"], json!([]));

        expect_err(driply_memory_put(db, s(r#"{"memory_id":"x"}"#), &mut version), DRIPLY_INVALID_INPUT);
        let mut bad: serde_json::Value = serde_json::from_str(&record("m9", "team", "c")).unwrap();
        bad["confidence"] = json!(7);
        expect_err(driply_memory_put(db, s(&bad.to_string()), &mut version), DRIPLY_INVALID_INPUT);
    }
    ok(driply_close(db));
}

#[test]
fn checkpoints_and_leased_tasks_with_fencing_tokens() {
    let tmp = Tmp::new("state");
    let db = open(&tmp.file("a.drip"));
    let (mut version, mut buf, mut found) = (0, empty_buf(), -1);
    let null = s("null");
    // SAFETY: as above.
    unsafe {
        ok(driply_checkpoint_get(db, s("agent"), &mut buf, &mut found));
        assert_eq!(found, 0);
        ok(driply_checkpoint_put(db, s("agent"), 0, s(r#"{"step":1}"#), &mut version));
        assert_eq!(version, 1);
        expect_err(driply_checkpoint_put(db, s("agent"), 0, s(r#"{"step":9}"#), &mut version), DRIPLY_CONFLICT);
        ok(driply_checkpoint_put(db, s("agent"), 1, s(r#"{"step":2}"#), &mut version));
        ok(driply_checkpoint_get(db, s("agent"), &mut buf, &mut found));
        assert_eq!(take(&mut buf), json!({"agent": "agent", "version": 2, "payload": {"step": 2}}));

        ok(driply_task_create(db, s("job"), s(r#"{"send":"email"}"#), &mut buf));
        let task = take(&mut buf);
        assert_eq!(
            (&task["status"], &task["fencing_token"], &task["owner"]),
            (&json!("pending"), &json!(0), &json!(null))
        );
        expect_err(driply_task_create(db, s("job"), null, &mut buf), DRIPLY_CONFLICT);

        // Worker A leases, then its lease expires and worker B takes over.
        ok(driply_task_lease(db, s("job"), s("worker-a"), 1000, 10_000, s(r#""sending""#), &mut buf));
        let token_a = take(&mut buf)["fencing_token"].as_u64().unwrap();
        expect_err(driply_task_lease(db, s("job"), s("worker-b"), 1000, 10_500, null, &mut buf), DRIPLY_CONFLICT);
        ok(driply_task_lease(db, s("job"), s("worker-b"), 1000, 11_000, null, &mut buf));
        let leased = take(&mut buf);
        let token_b = leased["fencing_token"].as_u64().unwrap();
        assert!(token_b > token_a);
        assert_eq!(leased["lease_expires_ms"], 12_000);

        // A's stale token is refused; B's is accepted.
        let code = driply_task_finish(db, s("job"), token_a, s("completed"), null, &mut buf);
        let message = expect_err(code, DRIPLY_CONFLICT);
        assert!(message.contains("stale"), "{message}");
        ok(driply_task_finish(db, s("job"), token_b, s("uncertain"), s(r#""timeout""#), &mut buf));
        assert_eq!(take(&mut buf)["status"], "uncertain");
        ok(driply_task_reconcile(db, s("job"), s("completed"), s(r#""sent""#), &mut buf));
        assert_eq!(take(&mut buf)["status"], "completed");
        ok(driply_task_get(db, s("job"), &mut buf, &mut found));
        let done = take(&mut buf);
        assert_eq!((found, &done["outcome"], &done["owner"]), (1, &json!("sent"), &json!("worker-b")));
        ok(driply_task_get(db, s("none"), &mut buf, &mut found));
        assert_eq!(found, 0);
        expect_err(driply_task_finish(db, s("job"), token_b, s("done"), null, &mut buf), DRIPLY_INVALID_INPUT);

        // Lease and checkpoint in one transaction: both or neither.
        ok(driply_task_create(db, s("job2"), null, &mut buf));
        take(&mut buf);
        let txn = begin(db);
        ok(driply_task_lease(txn, s("job2"), s("w"), 1000, 0, null, &mut buf));
        take(&mut buf);
        ok(driply_checkpoint_put(txn, s("agent"), 2, s(r#"{"step":3}"#), std::ptr::null_mut()));
        ok(driply_txn_abort(txn));
        ok(driply_task_get(db, s("job2"), &mut buf, &mut found));
        assert_eq!(take(&mut buf)["status"], "pending");
    }
    ok(driply_close(db));
}

#[test]
fn info_and_backup() {
    let tmp = Tmp::new("backup");
    let db = open(&tmp.file("a.drip"));
    put(db, "people", "ada", "1");
    // SAFETY: as above.
    ok(unsafe { driply_stream_append(db, s("log"), s("e"), s("1"), std::ptr::null_mut(), std::ptr::null_mut()) });
    let (mut buf, mut pairs) = (empty_buf(), 0);
    let copy = tmp.file("copy.drip");
    // SAFETY: as above.
    unsafe {
        ok(driply_info(db, &mut buf));
        let info = take(&mut buf);
        assert_eq!(info["backend"], "redb");
        assert_eq!(info["encrypted"], false);
        assert_eq!(info["workspace"], 1);
        assert_eq!(info["collections"], json!(["people"]));
        assert_eq!(info["streams"], json!(["log"]));
        assert!(info["disk_bytes"].as_u64().unwrap() > 0);

        ok(driply_backup(db, s(&copy), &mut pairs));
        assert!(pairs > 0);
        // The copy is a snapshot: later writes do not reach it.
        put(db, "people", "bob", "2");
        expect_err(driply_backup(db, s(&copy), &mut pairs), DRIPLY_INVALID_INPUT);
    }
    ok(driply_close(db));
    let restored = open(&copy);
    assert_eq!(get(restored, "people", "ada").unwrap()["value"], 1);
    assert!(get(restored, "people", "bob").is_none());
    ok(driply_close(restored));
}

const FAST_KDF: &str = r#"{"kdf":{"memory_kib":64,"iterations":1,"parallelism":1}}"#;
const MARKER: &str = "plaintext-marker-1234567890";

#[test]
fn encryption_with_a_raw_key_and_with_a_passphrase() {
    let tmp = Tmp::new("crypt");
    let (key, other_key) = ([7u8; 32], [8u8; 32]);
    let path = tmp.file("raw.drip");
    let db = open_with(&path, None, DRIPLY_KEY_RAW, b(&key)).unwrap();
    put(db, "secrets", "k", &format!("\"{MARKER}\""));
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_info(db, &mut buf) });
    assert_eq!(take(&mut buf)["encrypted"], true);
    ok(driply_close(db));
    // The value is not readable in the file.
    let raw = std::fs::read(&path).unwrap();
    assert!(!raw.windows(MARKER.len()).any(|w| w == MARKER.as_bytes()));

    // A wrong key, no key, and a key of the wrong size are all refused.
    assert_eq!(open_with(&path, None, DRIPLY_KEY_RAW, b(&other_key)), Err(DRIPLY_UNAUTHORIZED));
    assert!(open_with(&path, None, DRIPLY_KEY_NONE, NONE).is_err());
    assert_eq!(open_with(&path, None, DRIPLY_KEY_RAW, b(&key[..31])), Err(DRIPLY_INVALID_INPUT));
    assert_eq!(open_with(&path, None, DRIPLY_KEY_NONE, b(&key)), Err(DRIPLY_INVALID_INPUT));
    assert_eq!(open_with(&path, None, 3, b(&key)), Err(DRIPLY_INVALID_INPUT));
    let db = open_with(&path, Some(FAST_KDF), DRIPLY_KEY_RAW, b(&key)).unwrap();
    assert_eq!(get(db, "secrets", "k").unwrap()["value"], MARKER);

    // A backup under a passphrase, and a deliberate plaintext copy.
    let (pass_copy, plain_copy) = (tmp.file("pass.drip"), tmp.file("plain.drip"));
    let none = std::ptr::null_mut();
    // SAFETY: as above.
    unsafe {
        ok(driply_backup_with_key(db, s(&pass_copy), DRIPLY_KEY_PASSPHRASE, s("correct horse"), none));
        ok(driply_backup_with_key(db, s(&plain_copy), DRIPLY_KEY_NONE, NONE, none));
    }
    ok(driply_close(db));
    assert_eq!(open_with(&pass_copy, None, DRIPLY_KEY_PASSPHRASE, s("wrong horse")), Err(DRIPLY_UNAUTHORIZED));
    assert_eq!(open_with(&pass_copy, None, DRIPLY_KEY_PASSPHRASE, s("")), Err(DRIPLY_INVALID_INPUT));
    let db = open_with(&pass_copy, None, DRIPLY_KEY_PASSPHRASE, s("correct horse")).unwrap();
    assert_eq!(get(db, "secrets", "k").unwrap()["value"], MARKER);
    ok(driply_close(db));
    let db = open(&plain_copy);
    assert_eq!(get(db, "secrets", "k").unwrap()["value"], MARKER);
    ok(driply_close(db));

    // A new passphrase database with a cheap key-derivation setting (tests only).
    let path = tmp.file("pass2.drip");
    let db = open_with(&path, Some(FAST_KDF), DRIPLY_KEY_PASSPHRASE, s("pw")).unwrap();
    put(db, "c", "k", "1");
    ok(driply_close(db));
    let db = open_with(&path, None, DRIPLY_KEY_PASSPHRASE, s("pw")).unwrap();
    assert_eq!(get(db, "c", "k").unwrap()["value"], 1);
    ok(driply_close(db));
}

#[test]
fn open_options_are_applied_and_checked() {
    let tmp = Tmp::new("options");
    let path = tmp.file("a.drip");
    // `create: false` on a missing file fails and leaves no usable handle.
    assert!(open_with(&path, Some(r#"{"create":false}"#), DRIPLY_KEY_NONE, NONE).is_err());
    let all = r#"{"create":true,"backend":"redb","durability":"durable","owner_only":true,"workspace":5,
                  "quota_bytes":300,"cache_bytes":1048576,"max_pending_writers":4,"verify_on_open":true,"kdf":null}"#;
    let db = open_with(&path, Some(all), DRIPLY_KEY_NONE, NONE).unwrap();
    put(db, "c", "small", "1");
    let big = format!("\"{}\"", "x".repeat(400));
    // SAFETY: as above.
    let code = unsafe { driply_put(db, s("c"), s("big"), s(&big), std::ptr::null_mut()) };
    expect_err(code, DRIPLY_QUOTA_EXHAUSTED);
    ok(driply_close(db));
    // The file belongs to workspace 5; asking for another one is refused.
    assert_eq!(open_with(&path, Some(r#"{"workspace":6}"#), DRIPLY_KEY_NONE, NONE), Err(DRIPLY_UNAUTHORIZED));
    let db = open_with(&path, Some(r#"{"workspace":5,"owner_only":false}"#), DRIPLY_KEY_NONE, NONE).unwrap();
    ok(driply_close(db));

    for bad in [
        r#"{"backend":"oracle"}"#,
        r#"{"durability":"maybe"}"#,
        r#"{"owner_only":"yes"}"#,
        r#"{"ownr_only":true}"#,
        r#"{"kdf":{"rounds":1}}"#,
        r#"{"workspace":-1}"#,
        "[]",
        "not json",
    ] {
        let result = open_with(&tmp.file("bad.drip"), Some(bad), DRIPLY_KEY_NONE, NONE);
        assert_eq!(result, Err(DRIPLY_INVALID_INPUT), "{bad}");
    }
    assert!(!std::path::Path::new(&tmp.file("bad.drip")).exists(), "refused options must not create a file");

    // A file that is not a database is refused and left alone.
    let junk = tmp.file("junk.drip");
    std::fs::write(&junk, b"this is not a database").unwrap();
    assert_eq!(open_with(&junk, None, DRIPLY_KEY_NONE, NONE), Err(DRIPLY_CORRUPTION));
    assert_eq!(std::fs::read(&junk).unwrap(), b"this is not a database");
}

#[cfg(feature = "sqlite")]
#[test]
fn the_optional_backends_are_reachable_through_the_options() {
    let tmp = Tmp::new("backends");
    #[allow(unused_mut)]
    let mut backends = vec!["sqlite"];
    #[cfg(feature = "lmdb")]
    backends.push("lmdb");
    for backend in backends {
        let path = tmp.file(&format!("{backend}.drip"));
        let options = format!(r#"{{"backend":"{backend}"}}"#);
        let db = open_with(&path, Some(&options), DRIPLY_KEY_NONE, NONE).unwrap();
        put(db, "c", "k", "1");
        let mut buf = empty_buf();
        // SAFETY: as above.
        ok(unsafe { driply_info(db, &mut buf) });
        assert_eq!(take(&mut buf)["backend"], backend);
        let txn = begin(db);
        put(txn, "c", "k2", "2");
        ok(driply_txn_commit(txn));
        ok(driply_close(db));
        // An existing file opens with the engine that wrote it, whatever the option says.
        let db = open(&path);
        assert_eq!(get(db, "c", "k2").unwrap()["value"], 2);
        ok(driply_close(db));
    }
}
