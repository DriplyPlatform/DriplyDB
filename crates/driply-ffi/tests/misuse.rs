//! Misuse of the C ABI. Every case here must come back as an error code with a
//! message. None may crash, hang, or change the database.

mod common;

use common::*;
use driply_ffi::*;

const NULL_U64: *mut u64 = std::ptr::null_mut();
const NULL_I32: *mut i32 = std::ptr::null_mut();
const NULL_BUF: *mut DriplyBuf = std::ptr::null_mut();

/// Call every function that takes a handle with `handle` and return the codes, so
/// one table covers "closed", "never existed", "zero" and "wrong kind".
fn every_data_call(handle: u64) -> Vec<(&'static str, i32)> {
    let (mut buf, mut found, mut n, mut flag) = (empty_buf(), 0, 0u64, 0);
    let (c, id, v) = (s("c"), s("k"), s("1"));
    let record = s(r#"{"memory_id":"m","owner_id":"o","scope":"s","kind":"working","content":"c"}"#);
    // SAFETY: every pointer is valid for the length of its call.
    let codes = unsafe {
        vec![
            ("put", driply_put(handle, c, id, v, &mut n)),
            ("put_if", driply_put_if(handle, c, id, 0, v, &mut n)),
            ("get", driply_get(handle, c, id, &mut buf, &mut found)),
            ("delete", driply_delete(handle, c, id, &mut flag)),
            ("scan", driply_scan(handle, c, NONE, 10, &mut buf)),
            ("query", driply_query(handle, s("from c | count"), NONE, NONE, &mut buf)),
            ("stream_append", driply_stream_append(handle, c, id, v, &mut n, &mut flag)),
            ("stream_read", driply_stream_read(handle, c, NONE, 0, 10, &mut buf)),
            ("stream_ack", driply_stream_ack(handle, c, id, 0, &mut n)),
            ("memory_put", driply_memory_put(handle, record, &mut n)),
            ("memory_get", driply_memory_get(handle, id, &mut buf, &mut found)),
            ("memory_forget", driply_memory_forget(handle, id, &mut flag)),
            ("memory_recall", driply_memory_recall(handle, s("q"), s("s"), 5, 0, &mut buf)),
            ("checkpoint_put", driply_checkpoint_put(handle, id, 0, v, &mut n)),
            ("checkpoint_get", driply_checkpoint_get(handle, id, &mut buf, &mut found)),
            ("task_create", driply_task_create(handle, id, v, &mut buf)),
            ("task_get", driply_task_get(handle, id, &mut buf, &mut found)),
            ("task_lease", driply_task_lease(handle, id, s("w"), 10, 0, v, &mut buf)),
            ("task_finish", driply_task_finish(handle, id, 1, s("failed"), v, &mut buf)),
            ("task_reconcile", driply_task_reconcile(handle, id, s("failed"), v, &mut buf)),
            ("index_list", driply_index_list(handle, c, &mut buf)),
            ("index_verify", driply_index_verify(handle, NONE, &mut buf)),
            ("explain", driply_explain(handle, s("from c | count"), NONE, NONE, &mut buf)),
            ("document_put", driply_document_put(handle, c, s(r#"{"id":"d","text":"t"}"#), &mut n)),
            ("document_get", driply_document_get(handle, c, id, &mut buf, &mut found)),
            ("document_delete", driply_document_delete(handle, c, id, &mut flag)),
            ("memory_put_embedded", driply_memory_put_embedded(handle, record, s("[1.0]"), &mut n)),
            ("memory_recall_with", driply_memory_recall_with(handle, 0, s(r#"{"scope":"s"}"#), &mut buf)),
            ("memory_context", driply_memory_context(handle, 0, s(r#"{"scope":"s","budget_tokens":5}"#), &mut buf)),
        ]
    };
    assert!(buf.ptr.is_null(), "a failed call must not hand out a buffer");
    codes
}

fn database_only_calls(handle: u64, tmp: &Tmp) -> Vec<(&'static str, i32)> {
    let (mut buf, mut n, mut txn, mut flag) = (empty_buf(), 0u64, 0u64, 0);
    let dest = tmp.file("never-written.drip");
    let source = tmp.file("rows.jsonl");
    std::fs::write(&source, "{\"id\":\"a\"}\n").unwrap();
    let import = serde_json::json!({"source": source, "collection": "c"}).to_string();
    // SAFETY: every pointer is valid for the length of its call.
    let codes = unsafe {
        vec![
            ("info", driply_info(handle, &mut buf)),
            ("backup", driply_backup(handle, s(&dest), &mut n)),
            ("backup_with_key", driply_backup_with_key(handle, s(&dest), DRIPLY_KEY_NONE, NONE, &mut n)),
            ("txn_begin", driply_txn_begin(handle, 0, &mut txn)),
            ("index_create", driply_index_create(handle, s("c"), s("i"), s("f"), NONE)),
            ("index_build", driply_index_build(handle, s("c"), s("i"))),
            ("index_drop", driply_index_drop(handle, s("c"), s("i"), &mut flag)),
            ("import", driply_import(handle, s(&import), None, std::ptr::null_mut(), &mut buf)),
            ("import_dry_run", driply_import_dry_run(handle, s(&import), &mut buf)),
            ("search_open", driply_search_open(handle, s(r#"{"collections":["c"]}"#), &mut txn)),
            ("close", driply_close(handle)),
        ]
    };
    assert!(buf.ptr.is_null() && txn == 0);
    assert!(!std::path::Path::new(&dest).exists());
    codes
}

#[track_caller]
fn all_invalid(codes: Vec<(&'static str, i32)>, why: &str) {
    for (name, code) in codes {
        assert_eq!(code, DRIPLY_INVALID_INPUT, "driply_{name} with {why} returned {}", name_of(code));
    }
}

#[test]
fn zero_unknown_and_closed_handles_are_errors_everywhere() {
    let tmp = Tmp::new("handles");
    for (handle, why) in [(0, "handle 0"), (u64::MAX, "a made-up handle"), (0xDEAD_BEEF_0000, "a made-up handle")] {
        all_invalid(every_data_call(handle), why);
        all_invalid(database_only_calls(handle, &tmp), why);
        expect_err(driply_txn_commit(handle), DRIPLY_INVALID_INPUT);
        expect_err(driply_txn_abort(handle), DRIPLY_INVALID_INPUT);
    }

    // Use after close, and closing twice.
    let db = open(&tmp.file("a.drip"));
    put(db, "c", "k", "1");
    ok(driply_close(db));
    let message = expect_err(driply_close(db), DRIPLY_INVALID_INPUT);
    assert!(message.contains("not open"), "{message}");
    all_invalid(every_data_call(db), "a closed database handle");
    all_invalid(database_only_calls(db, &tmp), "a closed database handle");

    // The file itself is fine and nothing above changed it.
    let db = open(&tmp.file("a.drip"));
    assert_eq!(get(db, "c", "k").unwrap()["version"], 1);
    ok(driply_close(db));
}

#[test]
fn a_handle_of_the_wrong_kind_is_an_error() {
    let tmp = Tmp::new("kinds");
    let db = open(&tmp.file("a.drip"));
    let txn = begin(db);

    // A transaction handle where a database is required.
    all_invalid(database_only_calls(txn, &tmp), "a transaction handle");
    let message = last_error().1;
    assert!(message.contains("is a transaction"), "{message}");
    // A database handle where a transaction is required.
    let message = expect_err(driply_txn_commit(db), DRIPLY_INVALID_INPUT);
    assert!(message.contains("is a database"), "{message}");
    expect_err(driply_txn_abort(db), DRIPLY_INVALID_INPUT);

    // Both handles still work after all that.
    put(txn, "c", "k", "1");
    ok(driply_txn_commit(txn));
    assert_eq!(get(db, "c", "k").unwrap()["value"], 1);

    // A finished transaction handle is dead, for commit, abort and data calls alike.
    expect_err(driply_txn_commit(txn), DRIPLY_INVALID_INPUT);
    expect_err(driply_txn_abort(txn), DRIPLY_INVALID_INPUT);
    all_invalid(every_data_call(txn), "a finished transaction handle");
    ok(driply_close(db));
}

#[test]
fn closing_with_an_open_transaction_is_refused_not_deadlocked() {
    let tmp = Tmp::new("close-open");
    let db = open(&tmp.file("a.drip"));
    let txn = begin(db);
    put(txn, "c", "k", "1");
    let message = expect_err(driply_close(db), DRIPLY_CONFLICT);
    assert!(message.contains("still open"), "{message}");
    // The database is still usable and the transaction can finish.
    ok(driply_txn_commit(txn));
    assert_eq!(get(db, "c", "k").unwrap()["value"], 1);
    ok(driply_close(db));
}

#[test]
fn null_pointers_are_errors() {
    let tmp = Tmp::new("null");
    let path = tmp.file("a.drip");
    let (mut db, mut buf, mut found) = (0u64, empty_buf(), 0);
    let null_with_len = DriplyStr { ptr: std::ptr::null(), len: 5 };
    // SAFETY: the null pointers are the point of the test; everything else is valid.
    unsafe {
        // Open: null output, null path, null path with a length.
        let code = driply_open(s(&path), NONE, DRIPLY_KEY_NONE, NONE, NULL_U64);
        assert!(expect_err(code, DRIPLY_INVALID_INPUT).contains("out_db"));
        assert!(!std::path::Path::new(&path).exists(), "nothing may be created when the output pointer is null");
        expect_err(driply_open(NONE, NONE, DRIPLY_KEY_NONE, NONE, &mut db), DRIPLY_INVALID_INPUT);
        expect_err(driply_open(null_with_len, NONE, DRIPLY_KEY_NONE, NONE, &mut db), DRIPLY_INVALID_INPUT);
        expect_err(driply_open(s(&path), null_with_len, DRIPLY_KEY_NONE, NONE, &mut db), DRIPLY_INVALID_INPUT);
        expect_err(driply_open(s(&path), NONE, DRIPLY_KEY_RAW, NONE, &mut db), DRIPLY_INVALID_INPUT);
        expect_err(driply_open(s(&path), NONE, DRIPLY_KEY_PASSPHRASE, null_with_len, &mut db), DRIPLY_INVALID_INPUT);
        assert_eq!(db, 0);

        let db = open(&path);
        // Required text missing.
        expect_err(driply_put(db, NONE, s("k"), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_put(db, s("c"), NONE, s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
        let code = driply_put(db, s("c"), s("k"), NONE, NULL_U64);
        assert!(expect_err(code, DRIPLY_INVALID_INPUT).contains("value_json"));
        expect_err(driply_put(db, s("c"), s("k"), null_with_len, NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_query(db, NONE, NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_backup(db, NONE, NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_put(db, NONE, NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_task_finish(db, s("t"), 1, NONE, s("1"), &mut buf), DRIPLY_INVALID_INPUT);

        // Required outputs missing: refused before the operation runs.
        expect_err(driply_get(db, s("c"), s("k"), NULL_BUF, &mut found), DRIPLY_INVALID_INPUT);
        expect_err(driply_get(db, s("c"), s("k"), &mut buf, NULL_I32), DRIPLY_INVALID_INPUT);
        expect_err(driply_info(db, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_scan(db, s("c"), NONE, 1, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_query(db, s("from c"), NONE, NONE, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_stream_read(db, s("c"), NONE, 0, 1, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_recall(db, s("q"), s("s"), 1, 0, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_get(db, s("m"), NULL_BUF, &mut found), DRIPLY_INVALID_INPUT);
        expect_err(driply_checkpoint_get(db, s("a"), &mut buf, NULL_I32), DRIPLY_INVALID_INPUT);
        expect_err(driply_task_get(db, s("t"), NULL_BUF, NULL_I32), DRIPLY_INVALID_INPUT);
        expect_err(driply_txn_begin(db, 0, NULL_U64), DRIPLY_INVALID_INPUT);
        // A task must not be created when its result cannot be returned.
        expect_err(driply_task_create(db, s("t"), s("1"), NULL_BUF), DRIPLY_INVALID_INPUT);
        ok(driply_task_get(db, s("t"), &mut buf, &mut found));
        assert_eq!(found, 0);
        // No transaction was left open by the refused begin.
        ok(driply_close(db));

        // Freeing nothing is fine.
        driply_buf_free(NULL_BUF);
        driply_buf_free(&mut buf);
    }
}

#[test]
fn invalid_utf8_is_an_error_in_every_text_argument() {
    let tmp = Tmp::new("utf8");
    let db = open(&tmp.file("a.drip"));
    let bad = b(&[b'a', 0xFF, 0xFE, b'z']);
    let cut = b(&"é".as_bytes()[..1]); // half of a two-byte character
    let (mut buf, mut found, mut handle) = (empty_buf(), 0, 0u64);
    // SAFETY: the buffers are valid; only their contents are wrong.
    unsafe {
        for text in [bad, cut] {
            expect_err(driply_open(text, NONE, DRIPLY_KEY_NONE, NONE, &mut handle), DRIPLY_INVALID_INPUT);
            expect_err(driply_open(s("x"), text, DRIPLY_KEY_NONE, NONE, &mut handle), DRIPLY_INVALID_INPUT);
            expect_err(driply_open(s("x"), NONE, DRIPLY_KEY_PASSPHRASE, text, &mut handle), DRIPLY_INVALID_INPUT);
            expect_err(driply_put(db, text, s("k"), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
            expect_err(driply_put(db, s("c"), text, s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
            let message = expect_err(driply_put(db, s("c"), s("k"), text, NULL_U64), DRIPLY_INVALID_INPUT);
            assert!(message.contains("UTF-8"), "{message}");
            expect_err(driply_get(db, s("c"), text, &mut buf, &mut found), DRIPLY_INVALID_INPUT);
            expect_err(driply_scan(db, s("c"), text, 1, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_query(db, text, NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_query(db, s("from c"), text, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_query(db, s("from c"), NONE, text, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_stream_append(db, s("st"), text, s("1"), NULL_U64, NULL_I32), DRIPLY_INVALID_INPUT);
            expect_err(driply_stream_read(db, s("st"), text, 0, 1, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_memory_put(db, text, NULL_U64), DRIPLY_INVALID_INPUT);
            expect_err(driply_memory_recall(db, text, s("s"), 1, 0, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_checkpoint_put(db, text, 0, s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
            expect_err(driply_task_lease(db, s("t"), text, 1, 0, s("1"), &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_backup(db, text, NULL_U64), DRIPLY_INVALID_INPUT);
        }
        // Valid UTF-8 that the engine refuses as an identifier keeps the engine's code.
        expect_err(driply_put(db, s("bad name!"), s("k"), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_put(db, s("c"), s(""), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_put(db, s("c"), s("line\nbreak"), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
        expect_err(driply_put(db, s("c"), s(&"k".repeat(513)), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
        // A zero byte inside text is not a terminator here; the engine refuses it as a control character.
        expect_err(driply_put(db, s("c"), s("a\0b"), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
    }
    // Nothing was stored by any of the refused calls.
    // SAFETY: as above.
    ok(unsafe { driply_info(db, &mut buf) });
    let info = take(&mut buf);
    assert_eq!((&info["collections"], &info["streams"]), (&serde_json::json!([]), &serde_json::json!([])));
    ok(driply_close(db));
}

#[test]
fn invalid_json_is_an_error() {
    let tmp = Tmp::new("json");
    let db = open(&tmp.file("a.drip"));
    let deep = format!("{}1{}", "[".repeat(5000), "]".repeat(5000));
    let just_too_deep = format!("{}1{}", "[".repeat(70), "]".repeat(70));
    let mut buf = empty_buf();
    for bad in [
        "",
        "{",
        "{\"a\":}",
        "nul",
        "1 2",
        "'single'",
        "NaN",
        "1e999",
        r#"{"$bytes":"xyz"}"#,
        r#"{"$float":1}"#,
        "\"unterminated",
        "\"bad \\escape\"",
        deep.as_str(),
        just_too_deep.as_str(),
    ] {
        // SAFETY: valid buffers with wrong contents.
        let code = unsafe { driply_put(db, s("c"), s("k"), s(bad), NULL_U64) };
        let shown: String = bad.chars().take(30).collect();
        assert_eq!(code, DRIPLY_INVALID_INPUT, "{shown:?} returned {}", name_of(code));
    }
    assert!(get(db, "c", "k").is_none());
    // SAFETY: as above.
    unsafe {
        // Parameters and options must be JSON objects.
        expect_err(driply_query(db, s("from c"), s("[1]"), NONE, &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_query(db, s("from c"), NONE, s("5"), &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_put(db, s("[]"), NULL_U64), DRIPLY_INVALID_INPUT);
        let unknown = s(r#"{"memory_id":"m","owner_id":"o","scope":"s","kind":"working","content":"c","colour":1}"#);
        assert!(expect_err(driply_memory_put(db, unknown, NULL_U64), DRIPLY_INVALID_INPUT).contains("colour"));
    }
    ok(driply_close(db));
}

#[test]
fn oversized_input_is_refused_before_it_is_read() {
    let tmp = Tmp::new("oversized");
    let db = open(&tmp.file("a.drip"));
    // These lengths are lies: the buffer behind them is a few bytes. The call must
    // refuse on the length alone and never read that far (the address sanitizer
    // run would catch a read past the end).
    let small = b"12345678";
    let (mut buf, mut handle) = (empty_buf(), 0u64);
    for len in [DRIPLY_MAX_INPUT_LEN + 1, isize::MAX as usize, usize::MAX] {
        let huge = DriplyStr { ptr: small.as_ptr(), len };
        // SAFETY: the library must not read `huge`; everything else is valid.
        unsafe {
            let message = expect_err(driply_put(db, s("c"), s("k"), huge, NULL_U64), DRIPLY_INVALID_INPUT);
            assert!(message.contains("DRIPLY_MAX_INPUT_LEN"), "{message}");
            expect_err(driply_put(db, huge, s("k"), s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
            expect_err(driply_put(db, s("c"), huge, s("1"), NULL_U64), DRIPLY_INVALID_INPUT);
            expect_err(driply_query(db, huge, NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_query(db, s("from c"), huge, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_open(huge, NONE, DRIPLY_KEY_NONE, NONE, &mut handle), DRIPLY_INVALID_INPUT);
            expect_err(driply_open(s("x"), NONE, DRIPLY_KEY_PASSPHRASE, huge, &mut handle), DRIPLY_INVALID_INPUT);
            expect_err(driply_open(s("x"), NONE, DRIPLY_KEY_RAW, huge, &mut handle), DRIPLY_INVALID_INPUT);
        }
    }
    assert!(get(db, "c", "k").is_none());

    // A genuinely large value within the limit works (2 MiB of text).
    let large = format!("\"{}\"", "x".repeat(2 * 1024 * 1024));
    put(db, "c", "large", &large);
    assert_eq!(get(db, "c", "large").unwrap()["value"].as_str().unwrap().len(), 2 * 1024 * 1024);
    ok(driply_close(db));
}

#[test]
fn handles_are_never_reused() {
    let tmp = Tmp::new("reuse");
    let first = open(&tmp.file("a.drip"));
    ok(driply_close(first));
    let second = open(&tmp.file("a.drip"));
    assert_ne!(first, second, "a stale handle must not come to mean a newer database");
    expect_err(driply_close(first), DRIPLY_INVALID_INPUT);
    ok(driply_close(second));
}

#[test]
fn closing_while_other_threads_are_calling_is_safe() {
    let tmp = Tmp::new("close-race");
    for round in 0..5 {
        let db =
            open_with(&tmp.file(&format!("{round}.drip")), Some(r#"{"durability":"nosync"}"#), DRIPLY_KEY_NONE, NONE)
                .unwrap();
        let workers: Vec<_> = (0..4)
            .map(|w| {
                std::thread::spawn(move || {
                    let mut failures = 0;
                    for i in 0..200 {
                        let (id, mut buf, mut found) = (format!("w{w}-{i}"), empty_buf(), 0);
                        // SAFETY: valid arguments; the handle may be closed under us, which is the test.
                        let code = unsafe { driply_put(db, s("c"), s(&id), s("1"), std::ptr::null_mut()) };
                        assert!(code == DRIPLY_OK || code == DRIPLY_INVALID_INPUT, "{}", name_of(code));
                        // SAFETY: as above.
                        let code = unsafe { driply_get(db, s("c"), s(&id), &mut buf, &mut found) };
                        assert!(code == DRIPLY_OK || code == DRIPLY_INVALID_INPUT, "{}", name_of(code));
                        // SAFETY: filled by the library or still empty.
                        unsafe { driply_buf_free(&mut buf) };
                        failures += i32::from(code != DRIPLY_OK);
                    }
                    failures
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(5));
        ok(driply_close(db));
        for worker in workers {
            worker.join().unwrap();
        }
        // The file is closed: it can be opened again at once and holds whole records only.
        let db = open(&tmp.file(&format!("{round}.drip")));
        ok(driply_close(db));
    }
}

/// The functions added in ABI minor version 1: null pointers, bad text, bad JSON,
/// oversized input and the mistakes particular to indexes and import.
#[test]
fn index_explain_and_import_refuse_bad_arguments() {
    let tmp = Tmp::new("minor1");
    let db = open(&tmp.file("a.drip"));
    put(db, "c", "a", r#"{"n":1}"#);
    let source = tmp.file("rows.jsonl");
    std::fs::write(&source, "{\"id\":\"x\",\"n\":1}\n").unwrap();
    let import = serde_json::json!({"source": source, "collection": "imported"}).to_string();
    let null_with_len = DriplyStr { ptr: std::ptr::null(), len: 5 };
    let (bad, cut) = (b(&[b'a', 0xFF, b'z']), b(&"é".as_bytes()[..1]));
    let small = b"12345678";
    let huge = DriplyStr { ptr: small.as_ptr(), len: usize::MAX };
    let mut buf = empty_buf();
    // SAFETY: the wrong pointers and lengths are the point of the test; the
    // library must refuse them without reading through them.
    unsafe {
        // Required outputs missing.
        expect_err(driply_index_list(db, NONE, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_index_verify(db, NONE, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_explain(db, s("from c"), NONE, NONE, NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_import(db, s(&import), None, std::ptr::null_mut(), NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_import_dry_run(db, s(&import), NULL_BUF), DRIPLY_INVALID_INPUT);
        // Nothing was imported when the report could not be returned.
        assert!(get(db, "imported", "x").is_none());

        // Required text missing, or a null pointer with a length.
        for missing in [NONE, null_with_len] {
            expect_err(driply_index_create(db, missing, s("i"), s("n"), NONE), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_create(db, s("c"), missing, s("n"), NONE), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_create(db, s("c"), s("i"), missing, NONE), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_build(db, missing, s("i")), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_drop(db, s("c"), missing, NULL_I32), DRIPLY_INVALID_INPUT);
            expect_err(driply_explain(db, missing, NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_import(db, missing, None, std::ptr::null_mut(), &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_import_dry_run(db, missing, &mut buf), DRIPLY_INVALID_INPUT);
        }
        expect_err(driply_index_create(db, s("c"), s("i"), s("n"), null_with_len), DRIPLY_INVALID_INPUT);
        expect_err(driply_index_list(db, null_with_len, &mut buf), DRIPLY_INVALID_INPUT);

        // Invalid UTF-8 and oversized input in every text argument.
        for wrong in [bad, cut, huge] {
            expect_err(driply_index_create(db, wrong, s("i"), s("n"), NONE), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_create(db, s("c"), wrong, s("n"), NONE), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_create(db, s("c"), s("i"), wrong, NONE), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_create(db, s("c"), s("i"), s("n"), wrong), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_build(db, s("c"), wrong), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_drop(db, wrong, s("i"), NULL_I32), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_list(db, wrong, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_index_verify(db, wrong, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_explain(db, wrong, NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_explain(db, s("from c"), wrong, NONE, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_explain(db, s("from c"), NONE, wrong, &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_import(db, wrong, None, std::ptr::null_mut(), &mut buf), DRIPLY_INVALID_INPUT);
            expect_err(driply_import_dry_run(db, wrong, &mut buf), DRIPLY_INVALID_INPUT);
        }

        // Invalid or misspelt JSON options.
        for options in ["", "{", "[1]", "5", r#"{"bild":false}"#, r#"{"build":"no"}"#] {
            expect_err(driply_index_create(db, s("c"), s("i"), s("n"), s(options)), DRIPLY_INVALID_INPUT);
        }
        expect_err(driply_explain(db, s("from c"), s("[1]"), NONE, &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_explain(db, s("from c"), NONE, s(r#"{"colour":1}"#), &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_explain(db, s("from c | nonsense"), NONE, NONE, &mut buf), DRIPLY_INVALID_INPUT);
        for options in [
            "{",
            "[]",
            r#"{"collection":"imported"}"#,
            r#"{"source":"x"}"#,
            r#"{"source":"x","collection":"imported","conflict":"maybe"}"#,
            r#"{"source":"x","collection":"imported","speed":"fast"}"#,
        ] {
            let message =
                expect_err(driply_import(db, s(options), None, std::ptr::null_mut(), &mut buf), DRIPLY_INVALID_INPUT);
            assert!(!message.is_empty());
            assert!(buf.ptr.is_null(), "no report for options that could not be read");
            expect_err(driply_import_dry_run(db, s(options), &mut buf), DRIPLY_INVALID_INPUT);
        }

        // Engine refusals keep the engine's codes.
        expect_err(driply_index_create(db, s("c"), s("bad name!"), s("n"), NONE), DRIPLY_INVALID_INPUT);
        expect_err(driply_index_create(db, s("c"), s("by_id"), s("id"), NONE), DRIPLY_INVALID_INPUT);
        expect_err(driply_index_build(db, s("c"), s("no_such_index")), DRIPLY_INVALID_INPUT);
        let missing_file =
            serde_json::json!({"source": tmp.file("absent.jsonl"), "collection": "imported"}).to_string();
        let code = driply_import(db, s(&missing_file), None, std::ptr::null_mut(), &mut buf);
        assert_ne!(code, DRIPLY_OK);
        driply_buf_free(&mut buf);
        let bad_collection = serde_json::json!({"source": source, "collection": "bad name!"}).to_string();
        let code = driply_import(db, s(&bad_collection), None, std::ptr::null_mut(), &mut buf);
        expect_err(code, DRIPLY_INVALID_INPUT);
        driply_buf_free(&mut buf);
    }
    // None of the refused calls declared an index or imported a row.
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_index_list(db, NONE, &mut buf) });
    assert_eq!(take(&mut buf), serde_json::json!({"indexes": []}));
    assert!(get(db, "imported", "x").is_none());
    ok(driply_close(db));
}

/// An import (or index build) waits for the single writer like any write. When the
/// same thread holds a transaction, the wait ends at that transaction's idle
/// timeout instead of hanging forever.
#[test]
fn an_import_behind_a_forgotten_transaction_waits_for_its_timeout_not_forever() {
    let tmp = Tmp::new("import-behind-txn");
    let db = open(&tmp.file("a.drip"));
    let source = tmp.file("rows.jsonl");
    std::fs::write(&source, "{\"id\":\"x\"}\n").unwrap();
    let import = serde_json::json!({"source": source, "collection": "c"}).to_string();
    let mut txn = 0;
    // SAFETY: valid arguments.
    ok(unsafe { driply_txn_begin(db, 300, &mut txn) });
    put(txn, "c", "from_txn", "1");
    let mut buf = empty_buf();
    let started = std::time::Instant::now();
    // SAFETY: valid arguments.
    ok(unsafe { driply_import(db, s(&import), None, std::ptr::null_mut(), &mut buf) });
    assert!(started.elapsed() >= std::time::Duration::from_millis(250));
    assert_eq!(take(&mut buf)["inserted"], 1);
    expect_err(driply_txn_commit(txn), DRIPLY_CANCELLED);
    assert!(get(db, "c", "from_txn").is_none() && get(db, "c", "x").is_some());
    ok(driply_close(db));
}

// ---------------------------------------------------------------------------
// Search, documents and fused memory recall (ABI minor version 2)
// ---------------------------------------------------------------------------

/// Every function that takes a search index handle.
fn every_search_call(handle: u64) -> Vec<(&'static str, i32)> {
    let mut buf = empty_buf();
    // SAFETY: every pointer is valid for the length of its call.
    let codes = unsafe {
        vec![
            ("search_sync", driply_search_sync(handle, &mut buf)),
            ("search_rebuild", driply_search_rebuild(handle, &mut buf)),
            ("search_status", driply_search_status(handle, &mut buf)),
            ("search_flush", driply_search_flush(handle)),
            ("search", driply_search(handle, 0, s(r#"{"text":"x"}"#), &mut buf)),
            ("search_close", driply_search_close(handle)),
        ]
    };
    assert!(buf.ptr.is_null(), "a failed call must not hand out a buffer");
    codes
}

#[track_caller]
fn search_open(db: u64, config: &str) -> u64 {
    let mut index = 0;
    // SAFETY: valid pointers.
    ok(unsafe { driply_search_open(db, s(config), &mut index) });
    assert_ne!(index, 0);
    index
}

#[test]
fn search_handles_zero_unknown_closed_and_of_the_wrong_kind_are_errors() {
    let tmp = Tmp::new("search-handles");
    for (handle, why) in [(0, "handle 0"), (u64::MAX, "a made-up handle")] {
        all_invalid(every_search_call(handle), why);
    }
    let db = open(&tmp.file("a.drip"));
    let txn = begin(db);
    // A database or transaction handle where a search index is required.
    all_invalid(every_search_call(db), "a database handle");
    assert!(last_error().1.contains("is a database"), "{}", last_error().1);
    all_invalid(every_search_call(txn), "a transaction handle");
    ok(driply_txn_abort(txn));

    // A search index handle where a database or transaction is required.
    let index = search_open(db, r#"{"collections":["c"]}"#);
    all_invalid(every_data_call(index), "a search index handle");
    assert!(last_error().1.contains("is a search index"), "{}", last_error().1);
    all_invalid(database_only_calls(index, &tmp), "a search index handle");

    // Closed: every call fails, closing twice too.
    ok(driply_search_close(index));
    all_invalid(every_search_call(index), "a closed search index handle");

    // An index whose database was closed reports that instead of crashing.
    let index = search_open(db, r#"{"collections":["c"]}"#);
    ok(driply_close(db));
    let mut buf = empty_buf();
    // SAFETY: valid pointers.
    let message = expect_err(unsafe { driply_search_sync(index, &mut buf) }, DRIPLY_INVALID_INPUT);
    assert!(message.contains("closed"), "{message}");
    expect_err(unsafe { driply_search(index, 0, s(r#"{"text":"x"}"#), &mut buf) }, DRIPLY_INVALID_INPUT);
    ok(driply_search_close(index));
}

#[test]
fn search_open_refuses_bad_configurations_and_bad_pointers() {
    let tmp = Tmp::new("search-open");
    let db = open(&tmp.file("a.drip"));
    let mut index = 9u64;
    let bad_utf8 = b(&[b'{', 0xFF, b'}']);
    // SAFETY: valid buffers; contents or null outputs are what is wrong.
    unsafe {
        let code = driply_search_open(db, s(r#"{"collections":["c"]}"#), std::ptr::null_mut());
        assert!(expect_err(code, DRIPLY_INVALID_INPUT).contains("out_index"));
        expect_err(driply_search_open(db, NONE, &mut index), DRIPLY_INVALID_INPUT);
        assert_eq!(index, 0, "the output handle is 0 after an error");
        expect_err(driply_search_open(db, bad_utf8, &mut index), DRIPLY_INVALID_INPUT);
        for config in [
            "",
            "[]",
            "{",
            "{}",
            r#"{"collections":[]}"#,
            r#"{"collections":"c"}"#,
            r#"{"collections":["c"],"colour":1}"#,
            r#"{"collections":["bad name"]}"#,
            r#"{"collections":["_search_meta"]}"#,
            r#"{"collections":["c"],"keyword":"tantivy"}"#,
            r#"{"collections":["c"],"keyword":"none"}"#,
            r#"{"collections":["c"],"vector":{"model":"m"}}"#,
            r#"{"collections":["c"],"vector":{"model":"m","dimensions":0}}"#,
            r#"{"collections":["c"],"vector":{"model":"","dimensions":3}}"#,
            r#"{"collections":["c"],"vector":{"model":"m","dimensions":3,"engine":"usearch"}}"#,
            r#"{"memory":{"model":"m","dimensions":3},"collections":["c"]}"#,
            r#"{"memory":{"model":"m","dimensions":3},"keyword":"basic"}"#,
            r#"{"memory":{"dimensions":3}}"#,
            r#"{"collections":["c"],"batch_size":0}"#,
            r#"{"collections":["c"],"name":""}"#,
        ] {
            let code = driply_search_open(db, s(config), &mut index);
            assert_eq!(code, DRIPLY_INVALID_INPUT, "{config} returned {}", name_of(code));
            assert_eq!(index, 0);
        }
        // An index may not turn the change feed on when told not to.
        let code = driply_search_open(db, s(r#"{"collections":["c"],"enable_change_feed":false}"#), &mut index);
        assert!(expect_err(code, DRIPLY_INVALID_INPUT).contains("change feed"));
    }
    ok(driply_close(db));
}

#[test]
fn search_documents_and_fused_recall_refuse_bad_arguments() {
    let tmp = Tmp::new("search-args");
    let db = open(&tmp.file("a.drip"));
    let other = open(&tmp.file("b.drip"));
    let docs = search_open(db, r#"{"collections":["docs"],"vector":{"model":"m","dimensions":3}}"#);
    let memory = search_open(db, r#"{"memory":{"model":"m","dimensions":3}}"#);
    let foreign = search_open(other, r#"{"memory":{"model":"m","dimensions":3}}"#);
    let (mut buf, mut found, mut n) = (empty_buf(), 0, 0u64);
    let bad_utf8 = b(&[b'{', 0xFF, b'}']);
    let record =
        r#"{"memory_id":"m","owner_id":"o","scope":"s","kind":"working","content":"c","embedding_model_id":"m"}"#;
    // SAFETY: valid buffers; contents or null outputs are what is wrong.
    unsafe {
        // driply_search
        expect_err(driply_search(docs, 0, s(r#"{"text":"x"}"#), NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(driply_search(docs, 0, NONE, &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_search(docs, 0, bad_utf8, &mut buf), DRIPLY_INVALID_INPUT);
        for request in [
            "{}",
            "[1]",
            r#"{"text":"x","colour":1}"#,
            r#"{"vector":["a","b","c"]}"#,
            r#"{"vector":[1,2]}"#,
            r#"{"vector":[1e300,0,0]}"#,
            r#"{"text":"x","access":{"principals":"alice"}}"#,
            r#"{"text":"x","collections":["notindexed"]}"#,
            r#"{"text":"x","limit":-1}"#,
        ] {
            let code = driply_search(docs, 0, s(request), &mut buf);
            assert_eq!(code, DRIPLY_INVALID_INPUT, "{request} returned {}", name_of(code));
        }
        let txn = begin(db);
        let message =
            expect_err(driply_search(docs, txn, s(r#"{"text":"x","strict":true}"#), &mut buf), DRIPLY_INVALID_INPUT);
        assert!(message.contains("strict"), "{message}");
        ok(driply_txn_abort(txn));
        let message = expect_err(driply_search(docs, other, s(r#"{"text":"x"}"#), &mut buf), DRIPLY_INVALID_INPUT);
        assert!(message.contains("another database"), "{message}");
        expect_err(driply_search(docs, docs, s(r#"{"text":"x"}"#), &mut buf), DRIPLY_INVALID_INPUT);

        // Documents
        expect_err(driply_document_put(db, NONE, s(r#"{"id":"d"}"#), &mut n), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_put(db, s("docs"), NONE, &mut n), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_put(db, s("docs"), bad_utf8, &mut n), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_put(db, bad_utf8, s(r#"{"id":"d"}"#), &mut n), DRIPLY_INVALID_INPUT);
        for doc in [
            "{}",
            r#"{"id":""}"#,
            r#"{"id":"d","colour":1}"#,
            r#"{"id":"d","text":"abc","chunks":[{"start":0,"end":3,"vector":[1,0,0]}]}"#,
            r#"{"id":"d","text":"abc","model":"m","chunks":[{"start":0,"end":9,"vector":[1,0,0]}]}"#,
            r#"{"id":"d","text":"abc","model":"m","chunks":[{"start":0,"end":3,"vector":[]}]}"#,
            r#"{"id":"d","text":"abc","model":"m","chunks":[{"start":0,"end":3}]}"#,
            r#"{"id":"d","text":"abc","model":"m","chunks":[[0,3]]}"#,
            r#"{"id":"d","acl":"*"}"#,
        ] {
            let code = driply_document_put(db, s("docs"), s(doc), &mut n);
            assert_eq!(code, DRIPLY_INVALID_INPUT, "{doc} returned {}", name_of(code));
        }
        expect_err(driply_document_put(db, s("_search_meta"), s(r#"{"id":"d"}"#), &mut n), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_get(db, s("docs"), s("d"), NULL_BUF, &mut found), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_get(db, s("docs"), s("d"), &mut buf, NULL_I32), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_get(db, s("docs"), NONE, &mut buf, &mut found), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_delete(db, s("docs"), bad_utf8, NULL_I32), DRIPLY_INVALID_INPUT);
        expect_err(driply_document_delete(db, s("_search_outbox"), s("d"), NULL_I32), DRIPLY_INVALID_INPUT);
        // A record that is not a document is reported as such, not returned.
        put(db, "docs", "raw", "1");
        expect_err(driply_document_get(db, s("docs"), s("raw"), &mut buf, &mut found), DRIPLY_CORRUPTION);

        // Embedded memories
        expect_err(driply_memory_put_embedded(db, NONE, s("[1]"), &mut n), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_put_embedded(db, s(record), NONE, &mut n), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_put_embedded(db, s(record), bad_utf8, &mut n), DRIPLY_INVALID_INPUT);
        for embedding in ["", "{}", "[]", r#"["x"]"#, "[1e300]", "1"] {
            let code = driply_memory_put_embedded(db, s(record), s(embedding), &mut n);
            assert_eq!(code, DRIPLY_INVALID_INPUT, "{embedding} returned {}", name_of(code));
        }
        let no_model = r#"{"memory_id":"m","owner_id":"o","scope":"s","kind":"working","content":"c"}"#;
        expect_err(driply_memory_put_embedded(db, s(no_model), s("[1,0,0]"), &mut n), DRIPLY_INVALID_INPUT);

        // Fused recall and context
        for (index, request) in [
            (0, "{}"),
            (0, r#"{"query":"x"}"#),
            (0, r#"{"scope":"s","vector":[1,0,0]}"#),
            (memory, r#"{"scope":"s"}"#),
            (memory, r#"{"scope":"s","vector":[1,0]}"#),
            (docs, r#"{"scope":"s","vector":[1,0,0]}"#),
            (foreign, r#"{"scope":"s","vector":[1,0,0]}"#),
            (db, r#"{"scope":"s","vector":[1,0,0]}"#),
            (memory, r#"{"scope":"s","vector":[1,0,0],"colour":1}"#),
            (0, r#"{"scope":"s","recent":-1}"#),
        ] {
            let code = driply_memory_recall_with(db, index, s(request), &mut buf);
            assert_eq!(code, DRIPLY_INVALID_INPUT, "recall {index} {request} returned {}", name_of(code));
            let with_budget = request.replacen('{', r#"{"budget_tokens":10,"#, 1);
            let with_budget = with_budget.replace(",}", "}");
            let code = driply_memory_context(db, index, s(&with_budget), &mut buf);
            assert_eq!(code, DRIPLY_INVALID_INPUT, "context {index} {with_budget} returned {}", name_of(code));
        }
        expect_err(driply_memory_context(db, 0, s(r#"{"scope":"s"}"#), &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_recall_with(db, 0, s(r#"{"scope":"s"}"#), NULL_BUF), DRIPLY_INVALID_INPUT);
        expect_err(
            driply_memory_context(db, 0, s(r#"{"scope":"s","budget_tokens":1}"#), NULL_BUF),
            DRIPLY_INVALID_INPUT,
        );
        expect_err(driply_memory_recall_with(db, 0, NONE, &mut buf), DRIPLY_INVALID_INPUT);
        expect_err(driply_memory_context(db, 0, bad_utf8, &mut buf), DRIPLY_INVALID_INPUT);
    }
    assert!(buf.ptr.is_null());
    // Nothing above stored a document or a memory.
    let mut buf = empty_buf();
    let mut found = 0;
    // SAFETY: valid pointers.
    ok(unsafe { driply_memory_get(db, s("m"), &mut buf, &mut found) });
    assert_eq!(found, 0);
    ok(unsafe { driply_document_get(db, s("docs"), s("d"), &mut buf, &mut found) });
    assert_eq!(found, 0);
    for h in [docs, memory, foreign] {
        ok(driply_search_close(h));
    }
    ok(driply_close(db));
    ok(driply_close(other));
}
