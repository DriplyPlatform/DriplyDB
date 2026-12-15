//! Normal use of the functions added in ABI minor version 1: secondary indexes,
//! `driply_explain` and data import. Called the way a C program would call them.

mod common;

use common::*;
use driply_ffi::*;
use serde_json::{json, Value as Json};
use std::ffi::c_void;

#[test]
fn the_minor_version_says_these_functions_exist() {
    assert_eq!(driply_abi_version(), 1);
    assert_eq!(driply_abi_minor(), 1);
    assert_eq!(DRIPLY_ABI_MINOR, 1);
}

fn list(target: u64, collection: Option<&str>) -> Json {
    let mut buf = empty_buf();
    // SAFETY: arguments point at live memory for the length of the call.
    ok(unsafe { driply_index_list(target, collection.map_or(NONE, s), &mut buf) });
    take(&mut buf)
}

fn verify(target: u64, collection: Option<&str>) -> Json {
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_index_verify(target, collection.map_or(NONE, s), &mut buf) });
    take(&mut buf)
}

fn explain(target: u64, query: &str, params: Option<&str>) -> String {
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_explain(target, s(query), params.map_or(NONE, s), NONE, &mut buf) });
    take(&mut buf)["plan"].as_str().unwrap().to_string()
}

fn create_index(db: u64, collection: &str, name: &str, field: &str, options: Option<&str>) -> i32 {
    // SAFETY: as above.
    unsafe { driply_index_create(db, s(collection), s(name), s(field), options.map_or(NONE, s)) }
}

#[test]
fn an_index_is_created_used_checked_and_dropped() {
    let tmp = Tmp::new("index");
    let db = open(&tmp.file("a.drip"));
    for i in 0..50 {
        put(db, "people", &format!("p{i:02}"), &format!(r#"{{"age":{},"name":"n{i}"}}"#, 20 + i % 10));
    }
    put(db, "pets", "rex", r#"{"kind":"dog"}"#);

    // Before: a scan.
    assert!(explain(db, "from people | filter age == $a", Some(r#"{"a":25}"#)).contains("ordered scan"));

    ok(create_index(db, "people", "by_age", "age", None));
    ok(create_index(db, "pets", "by_kind", "kind", Some(r#"{"build":true}"#)));
    assert_eq!(
        list(db, Some("people")),
        json!({"indexes": [{"collection": "people", "name": "by_age", "field": "age", "state": "ready"}]})
    );
    assert_eq!(list(db, None)["indexes"].as_array().unwrap().len(), 2);
    assert_eq!(list(db, Some("nothing_here")), json!({"indexes": []}));

    // Queries use it, and give the same answer.
    let plan = explain(db, "from people | filter age == $a", Some(r#"{"a":25}"#));
    assert!(plan.contains("index by_age"), "{plan}");
    let mut buf = empty_buf();
    // SAFETY: as above.
    ok(unsafe { driply_query(db, s("from people | filter age == 25 | count"), NONE, NONE, &mut buf) });
    assert_eq!(take(&mut buf)["count"], 5);

    // Writes keep it consistent; the check reads every record.
    put(db, "people", "p00", r#"{"age":99}"#);
    let report = verify(db, None);
    assert_eq!(report["ok"], true, "{report}");
    let people = &report["indexes"].as_array().unwrap().iter().find(|i| i["name"] == "by_age").unwrap();
    assert_eq!((people["records"].as_u64(), people["entries"].as_u64()), (Some(50), Some(50)));
    assert_eq!(people["consistent"], true);

    // A second index on the same field, or the same name: conflict.
    expect_err(create_index(db, "people", "again", "age", None), DRIPLY_CONFLICT);
    expect_err(create_index(db, "people", "by_age", "name", None), DRIPLY_CONFLICT);

    let mut existed = -1;
    // SAFETY: as above.
    unsafe {
        ok(driply_index_drop(db, s("people"), s("by_age"), &mut existed));
        assert_eq!(existed, 1);
        ok(driply_index_drop(db, s("people"), s("by_age"), &mut existed));
        assert_eq!(existed, 0);
        ok(driply_index_drop(db, s("people"), s("by_kind"), std::ptr::null_mut()));
    }
    assert_eq!(list(db, Some("people")), json!({"indexes": []}));
    assert!(explain(db, "from people | filter age == 25", None).contains("ordered scan"));
    ok(driply_close(db));
}

#[test]
fn an_index_declared_without_building_is_finished_later() {
    let tmp = Tmp::new("index-build");
    let path = tmp.file("a.drip");
    let db = open(&path);
    for i in 0..30 {
        put(db, "c", &format!("k{i:02}"), &format!(r#"{{"n":{i}}}"#));
    }
    ok(create_index(db, "c", "by_n", "n", Some(r#"{"build":false}"#)));
    assert_eq!(list(db, Some("c"))["indexes"][0]["state"], "building");
    // Writes already maintain it while it builds; queries do not use it yet.
    put(db, "c", "new", r#"{"n":100}"#);
    assert!(!explain(db, "from c | filter n == 3", None).contains("access: index"));
    ok(driply_close(db));

    // Reopened (as after a crash), the build continues and finishes.
    let db = open(&path);
    // SAFETY: as above.
    ok(unsafe { driply_index_build(db, s("c"), s("by_n")) });
    assert_eq!(list(db, Some("c"))["indexes"][0]["state"], "ready");
    assert_eq!(verify(db, Some("c"))["indexes"][0]["entries"], 31);
    // Building a ready index does nothing.
    // SAFETY: as above.
    ok(unsafe { driply_index_build(db, s("c"), s("by_n")) });
    ok(driply_close(db));
}

#[test]
fn listing_and_checking_work_inside_a_transaction() {
    let tmp = Tmp::new("index-txn");
    let db = open(&tmp.file("a.drip"));
    put(db, "c", "a", r#"{"n":1}"#);
    ok(create_index(db, "c", "by_n", "n", None));
    let txn = begin(db);
    put(txn, "c", "b", r#"{"n":2}"#);
    assert_eq!(list(txn, Some("c"))["indexes"][0]["name"], "by_n");
    // The transaction's own uncommitted write is maintained in the index.
    assert_eq!(verify(txn, Some("c"))["indexes"][0]["entries"], 2);
    assert!(explain(txn, "from c | filter n == 2", None).contains("index by_n"));
    ok(driply_txn_abort(txn));
    assert_eq!(verify(db, Some("c"))["indexes"][0]["entries"], 1);
    ok(driply_close(db));
}

#[test]
fn an_encrypted_database_needs_the_explicit_opt_in() {
    let tmp = Tmp::new("index-encrypted");
    let key = [7u8; 32];
    let db = open_with(&tmp.file("a.drip"), None, DRIPLY_KEY_RAW, b(&key)).unwrap();
    put(db, "c", "a", r#"{"email":"a@example.com"}"#);
    let message = expect_err(create_index(db, "c", "by_email", "email", None), DRIPLY_INVALID_INPUT);
    assert!(message.contains("reveal_values_in_encrypted_file"), "{message}");
    expect_err(
        create_index(db, "c", "by_email", "email", Some(r#"{"reveal_values_in_encrypted_file":false}"#)),
        DRIPLY_INVALID_INPUT,
    );
    // Only a JSON `true` counts: not 1, not "yes".
    for vague in [r#"{"reveal_values_in_encrypted_file":1}"#, r#"{"reveal_values_in_encrypted_file":"yes"}"#] {
        expect_err(create_index(db, "c", "by_email", "email", Some(vague)), DRIPLY_INVALID_INPUT);
    }
    assert_eq!(list(db, None), json!({"indexes": []}), "nothing was declared by the refused calls");
    ok(create_index(db, "c", "by_email", "email", Some(r#"{"reveal_values_in_encrypted_file":true}"#)));
    assert_eq!(list(db, None)["indexes"][0]["state"], "ready");
    ok(driply_close(db));
}

// --- import ------------------------------------------------------------------

/// Collects the progress reports `driply_import` sends.
extern "C" fn collect(user_data: *mut c_void, json: *const u8, len: usize) {
    // SAFETY: `user_data` is the `Vec<Json>` passed by `import` below, used on this
    // thread only; `json` points at `len` bytes plus a zero for this call.
    unsafe {
        let seen = &mut *user_data.cast::<Vec<Json>>();
        let bytes = std::slice::from_raw_parts(json, len + 1);
        assert_eq!(bytes[len], 0);
        seen.push(serde_json::from_slice(&bytes[..len]).unwrap());
    }
}

/// Run an import; returns the status, the report (if any) and the progress seen.
fn import(db: u64, options: &str) -> (i32, Option<Json>, Vec<Json>) {
    let mut seen: Vec<Json> = Vec::new();
    let mut buf = empty_buf();
    // SAFETY: `seen` outlives the call; the other arguments point at live memory.
    let code = unsafe { driply_import(db, s(options), Some(collect), (&mut seen as *mut Vec<Json>).cast(), &mut buf) };
    let report = (!buf.ptr.is_null()).then(|| take(&mut buf));
    (code, report, seen)
}

#[test]
fn json_lines_import_reports_progress_and_verifies() {
    let tmp = Tmp::new("import-jsonl");
    let source = tmp.file("in.jsonl");
    let lines: String = (0..25).map(|i| format!("{{\"id\":\"r{i:02}\",\"n\":{i}}}\n")).collect();
    std::fs::write(&source, lines).unwrap();
    let db = open(&tmp.file("a.drip"));

    let options = json!({"source": source, "collection": "rows", "batch_rows": 10}).to_string();
    let (code, report, seen) = import(db, &options);
    ok(code);
    let report = report.unwrap();
    assert_eq!((report["status"].as_str(), report["inserted"].as_u64()), (Some("complete"), Some(25)), "{report}");
    assert_eq!(report["verification"]["ok"], true);
    assert_eq!(seen.len(), 3, "one progress report per committed batch: {seen:?}");
    assert_eq!(seen.last().unwrap()["inserted"], 25);
    assert_eq!(get(db, "rows", "r07").unwrap()["value"], json!({"id": "r07", "n": 7}));

    // The same job again: nothing to do, nothing duplicated.
    let (code, report, _) = import(db, &options);
    ok(code);
    assert_eq!(report.unwrap()["status"], "already_complete");

    // Without a callback.
    let mut buf = empty_buf();
    let again = json!({"source": source, "collection": "copy", "format": "jsonl"}).to_string();
    // SAFETY: as above; a null callback is allowed.
    ok(unsafe { driply_import(db, s(&again), None, std::ptr::null_mut(), &mut buf) });
    assert_eq!(take(&mut buf)["inserted"], 25);
    ok(driply_close(db));
}

#[test]
fn a_failed_import_returns_its_report_and_resumes_or_restarts() {
    let tmp = Tmp::new("import-resume");
    let source = tmp.file("in.csv");
    let mut csv = String::from("id,age\n");
    for i in 0..30 {
        csv.push_str(&format!("k{i:02},{}\n", if i == 22 { "old".to_string() } else { i.to_string() }));
    }
    std::fs::write(&source, csv).unwrap();
    let db = open(&tmp.file("a.drip"));

    // Row 23 cannot be an int; with no tolerance the import stops there. The two
    // batches committed before stay, and the report says so.
    let strict = json!({"source": source, "collection": "c", "batch_rows": 10, "types": {"age": "int"}}).to_string();
    let (code, report, seen) = import(db, &strict);
    expect_err(code, DRIPLY_INVALID_INPUT);
    let report = report.expect("a failed import still reports what it committed");
    assert_eq!((report["status"].as_str(), report["inserted"].as_u64()), (Some("failed"), Some(20)), "{report}");
    assert_eq!(seen.len(), 2);
    assert!(get(db, "c", "k19").is_some() && get(db, "c", "k20").is_none());

    // The same job again with a tolerance for bad rows continues after row 20.
    let tolerant =
        json!({"source": source, "collection": "c", "batch_rows": 10, "types": {"age": "int"}, "max_errors": 5})
            .to_string();
    let (code, report, _) = import(db, &tolerant);
    ok(code);
    let report = report.unwrap();
    assert_eq!(report["resumed_after_row"], 20, "{report}");
    assert_eq!((report["inserted"].as_u64(), report["rejected"].as_u64()), (Some(29), Some(1)), "{report}");
    assert_eq!(report["rejects"][0]["row"], 23);
    assert_eq!(report["verification"]["ok"], true);
    assert!(get(db, "c", "k29").is_some() && get(db, "c", "k22").is_none());

    // `restart` starts over; the rows already there now need a conflict rule.
    let restart = json!({"source": source, "collection": "c", "batch_rows": 10, "types": {"age": "int"},
                         "max_errors": 5, "restart": true, "conflict": "skip"})
    .to_string();
    let (code, report, _) = import(db, &restart);
    ok(code);
    let report = report.unwrap();
    assert_eq!((report["inserted"].as_u64(), report["skipped"].as_u64()), (Some(0), Some(29)), "{report}");
    assert!(report.get("resumed_after_row").is_none());
    ok(driply_close(db));
}

#[test]
fn a_dry_run_reports_and_writes_nothing() {
    let tmp = Tmp::new("import-dry");
    let source = tmp.file("in.json");
    std::fs::write(&source, r#"[{"id":"a","n":1},{"id":"b","n":2},{"id":"c","n":3}]"#).unwrap();
    let db = open(&tmp.file("a.drip"));
    put(db, "c", "b", "0");
    let mut buf = empty_buf();
    let options = json!({"source": source, "collection": "c"}).to_string();
    // SAFETY: as above.
    ok(unsafe { driply_import_dry_run(db, s(&options), &mut buf) });
    let report = take(&mut buf);
    assert_eq!(report["status"], "dry_run");
    assert_eq!(report["conflicts"], 1);
    assert_eq!(report["would_fail"].as_array().unwrap().len(), 1, "{report}");
    assert!(get(db, "c", "a").is_none(), "a dry run writes nothing");
    ok(driply_close(db));
}
