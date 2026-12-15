//! Library tests of the importer (DRIP-018): round trips for every source,
//! interrupted imports, conflicts, the quota, rejected rows, dry run and verification.

mod common;

use common::{backends, dump, jsonl, jsonl_value, open, Dir};
use driply_core::{BackendKind, Db, Error, Options, Value};
use driply_import::{
    dry_run, import, ColumnType, Conflict, Format, IdMode, ImportOptions, Progress, Report, JOBS_COLLECTION,
};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

fn run(db: &Db, opts: &ImportOptions) -> Report {
    import(db, opts, &mut |_| {}).unwrap_or_else(|f| panic!("import failed: {}", f.error))
}

fn fail(db: &Db, opts: &ImportOptions) -> driply_import::Failure {
    import(db, opts, &mut |_| {}).expect_err("the import should have failed")
}

fn assert_verified(report: &Report) {
    let v = report.verification.as_ref().expect("verification ran");
    assert!(v.ok, "{v:?}");
}

/// Run an import that is cut off (by a panic in the progress callback, which runs
/// right after a commit) once `batches` batches are in. Returns the reopened database.
fn interrupted(path: &Path, backend: BackendKind, opts: &ImportOptions, batches: u64) -> Db {
    let db = open(path, backend);
    let result = catch_unwind(AssertUnwindSafe(|| {
        import(&db, opts, &mut |p: &Progress| {
            if p.batches == batches {
                panic!("simulated crash");
            }
        })
    }));
    assert!(result.is_err(), "the import finished before batch {batches}");
    drop(db);
    open(path, backend)
}

// ---------------------------------------------------------------------------
// Sources
// ---------------------------------------------------------------------------

#[test]
fn json_lines_round_trip_keeps_ids_types_and_nulls() {
    let dir = Dir::new("jsonl");
    let source = dir.write(
        "in.jsonl",
        "\u{feff}{\"id\":\"a\",\"n\":1,\"f\":1.5,\"t\":true,\"z\":null,\"s\":\"h\u{e9}llo\",\"l\":[1,[2]],\"m\":{\"k\":\"v\"}}\r\n\
         \n\
         {\"id\":7,\"big\":18446744073709551615,\"neg\":-9223372036854775808}\n\
         {\"id\":\"last\",\"when\":\"2026-12-15T10:00:00Z\"}",
    );
    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    let report = run(&db, &ImportOptions::new(&source, "things"));
    assert_eq!((report.status, report.rows_read, report.inserted, report.rejected), ("complete", 3, 3, 0));
    assert_eq!(report.format, "jsonl");
    assert_verified(&report);
    assert!(report.verification.unwrap().direct);

    let a = db.get("things", "a").unwrap().unwrap().value;
    assert_eq!(a.get("n"), Some(&Value::Int(1)));
    assert_eq!(a.get("f"), Some(&Value::Float(1.5)));
    assert_eq!(a.get("t"), Some(&Value::Bool(true)));
    assert_eq!(a.get("z"), Some(&Value::Null));
    assert_eq!(a.get("s"), Some(&Value::from("h\u{e9}llo")));
    assert_eq!(a.get("l"), Some(&Value::List(vec![Value::Int(1), Value::List(vec![Value::Int(2)])])));
    assert_eq!(a.get("m").and_then(|m| m.get("k")), Some(&Value::from("v")));
    // An integer ID becomes its decimal text; integers past 64 bits become floats.
    let seven = db.get("things", "7").unwrap().unwrap().value;
    assert_eq!(seven.get("neg"), Some(&Value::Int(i64::MIN)));
    assert_eq!(seven.get("big"), Some(&Value::Float(18446744073709551615.0)));
    assert_eq!(
        db.get("things", "last").unwrap().unwrap().value.get("when"),
        Some(&Value::from("2026-12-15T10:00:00Z"))
    );
}

#[test]
fn json_array_is_streamed_element_by_element() {
    let dir = Dir::new("jsonarray");
    let source = dir.write(
        "in.json",
        " [ {\"id\":\"a\",\"text\":\"brackets ]}[{ and \\\" quotes, in a string\"},\n\t{\"id\":\"b\",\"nested\":{\"x\":[{\"y\":[]}]}} ,{\"id\":\"c\"}\n]\n",
    );
    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    let report = run(&db, &ImportOptions::new(&source, "things"));
    assert_eq!((report.format, report.inserted), ("json", 3));
    assert_verified(&report);
    assert_eq!(
        db.get("things", "a").unwrap().unwrap().value.get("text"),
        Some(&Value::from("brackets ]}[{ and \" quotes, in a string"))
    );

    // Bare values (numbers, strings, literals) are records too when rows are numbered.
    let scalars = dir.write("scalars.json", "[1, \"two\", null, true, 2.5,[3]]");
    let mut opts = ImportOptions::new(&scalars, "scalars");
    opts.id = IdMode::Row;
    assert_eq!(run(&db, &opts).inserted, 6);
    assert_eq!(db.get("scalars", "000000000002").unwrap().unwrap().value, Value::from("two"));
    assert_eq!(db.get("scalars", "000000000005").unwrap().unwrap().value, Value::Float(2.5));

    // An empty array is a valid, empty import.
    let empty = dir.write("empty.json", "[]");
    assert_eq!(run(&db, &ImportOptions::new(&empty, "nothing")).rows_read, 0);
}

#[test]
fn a_broken_json_array_stops_the_import_with_an_error() {
    let dir = Dir::new("jsonbroken");
    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    for (name, text) in [
        ("unterminated", "[{\"id\":\"a\"},{\"id\":\"b\"}"),
        ("inside", "[{\"id\":\"a\"},{\"id\":\"b\""),
        ("garbage", "[{\"id\":\"a\"} {\"id\":\"b\"}]"),
        ("trailing", "[{\"id\":\"a\"}] extra"),
        ("comma", "[{\"id\":\"a\"},]"),
        ("notarray", "{\"id\":\"a\"}"),
        ("empty", ""),
    ] {
        let source = dir.write(&format!("{name}.json"), text);
        let mut opts = ImportOptions::new(&source, name);
        opts.format = Format::JsonArray;
        let failure = fail(&db, &opts);
        assert!(matches!(failure.error, Error::InvalidInput(_)), "{name}: {}", failure.error);
        assert!(failure.error.message().contains("malformed"), "{name}: {}", failure.error);
    }
}

#[test]
fn csv_quoting_delimiters_and_types() {
    let dir = Dir::new("csv");
    let source = dir.write(
        "in.csv",
        "\u{feff}id,name,age,price,active,zip,note\r\n\
         p1,\"Smith, Ann\",30,9.5,true,01234,\"said \"\"hi\"\"\"\r\n\
         p2,\"two\nlines\",,10,FALSE,98765,\r\n\
         \r\n\
         p3,plain,-4,1e3,true,00000,\"\"\n",
    );
    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    let report = run(&db, &ImportOptions::new(&source, "people"));
    assert_eq!((report.rows_read, report.inserted, report.rejected), (3, 3, 0));
    assert_verified(&report);
    let types: Vec<(&str, &str, &str)> =
        report.columns.iter().map(|c| (c.name.as_str(), c.column_type.as_str(), c.chosen)).collect();
    assert_eq!(
        types,
        [
            ("id", "string", "inferred"),
            ("name", "string", "inferred"),
            ("age", "int", "inferred"),
            ("price", "float", "inferred"),
            ("active", "bool", "inferred"),
            // Leading zeros would be lost as a number, so the column stays text.
            ("zip", "string", "inferred"),
            ("note", "string", "inferred"),
        ]
    );
    let p1 = db.get("people", "p1").unwrap().unwrap().value;
    assert_eq!(p1.get("name"), Some(&Value::from("Smith, Ann")));
    assert_eq!(p1.get("age"), Some(&Value::Int(30)));
    assert_eq!(p1.get("price"), Some(&Value::Float(9.5)));
    assert_eq!(p1.get("active"), Some(&Value::Bool(true)));
    assert_eq!(p1.get("zip"), Some(&Value::from("01234")));
    assert_eq!(p1.get("note"), Some(&Value::from("said \"hi\"")));
    let p2 = db.get("people", "p2").unwrap().unwrap().value;
    assert_eq!(p2.get("name"), Some(&Value::from("two\nlines")));
    assert_eq!(p2.get("age"), Some(&Value::Null), "an empty cell in a typed column is null");
    assert_eq!(p2.get("price"), Some(&Value::Float(10.0)));
    assert_eq!(p2.get("active"), Some(&Value::Bool(false)));
    assert_eq!(p2.get("note"), Some(&Value::from("")), "an empty cell in a text column is an empty string");
    assert_eq!(db.get("people", "p3").unwrap().unwrap().value.get("price"), Some(&Value::Float(1000.0)));
}

#[test]
fn csv_explicit_types_delimiter_null_token_and_no_header() {
    let dir = Dir::new("csvopts");
    let db = open(&dir.path("db.drip"), BackendKind::Redb);

    let source = dir.write("in.txt", "id;n;code;data;maybe\n a1;+7;12;{\"k\":[1,2]};NULL\nb2; 008 ;34;[];x\n");
    let mut opts = ImportOptions::new(&source, "typed");
    opts.format = Format::Csv;
    opts.csv.delimiter = Some(b';');
    opts.csv.null_token = Some("NULL".into());
    opts.types =
        vec![("n".into(), ColumnType::Int), ("code".into(), ColumnType::Str), ("data".into(), ColumnType::Json)];
    let report = run(&db, &opts);
    assert_eq!(report.inserted, 2);
    let a1 = db.get("typed", " a1").unwrap().unwrap().value;
    assert_eq!(a1.get("n"), Some(&Value::Int(7)));
    assert_eq!(a1.get("code"), Some(&Value::from("12")), "an explicit string type wins over guessing");
    assert_eq!(a1.get("data").and_then(|d| d.get("k")), Some(&Value::List(vec![Value::Int(1), Value::Int(2)])));
    assert_eq!(a1.get("maybe"), Some(&Value::Null));
    assert_eq!(db.get("typed", "b2").unwrap().unwrap().value.get("n"), Some(&Value::Int(8)));

    // Tab-separated, no header, no guessing: every column is text and rows are numbered.
    let tsv = dir.write("plain.tsv", "1\tx\n2\ty\n");
    let mut opts = ImportOptions::new(&tsv, "plain");
    opts.csv.header = false;
    opts.csv.infer_rows = 0;
    opts.id = IdMode::Row;
    assert_eq!(run(&db, &opts).inserted, 2);
    let first = db.get("plain", "000000000001").unwrap().unwrap().value;
    assert_eq!((first.get("col1"), first.get("col2")), (Some(&Value::from("1")), Some(&Value::from("x"))));

    // Mistakes in the options are refused before anything is read.
    let mut bad = ImportOptions::new(&source, "bad");
    bad.format = Format::Csv;
    bad.csv.delimiter = Some(b';');
    bad.types = vec![("nope".into(), ColumnType::Int)];
    assert!(fail(&db, &bad).error.message().contains("nope"));
    bad.types.clear();
    bad.id = IdMode::Field("missing".into());
    assert!(fail(&db, &bad).error.message().contains("no column \"missing\""));
    let dup = dir.write("dup.csv", "id,id\n1,2\n");
    assert!(fail(&db, &ImportOptions::new(&dup, "dup")).error.message().contains("twice"));
    let none = dir.write("none.csv", "");
    assert!(fail(&db, &ImportOptions::new(&none, "none")).error.message().contains("empty"));
}

#[test]
fn csv_rows_that_do_not_fit_are_rejected_with_a_reason() {
    let dir = Dir::new("csvreject");
    let mut text = String::from("id,age,name\n");
    for i in 1..=1200 {
        text.push_str(&format!("r{i},{i},n{i}\n"));
    }
    text.push_str("bad1,abc,x\n"); // age was guessed as int from the first 1000 rows
    text.push_str("bad2,5\n"); // too few fields
    text.push_str("bad3,5,x,extra\n"); // too many
    text.push_str("bad4,5,\"quoted\"tail\n"); // text after a closing quote
    text.push_str("bad5,5,\u{ff}\n");
    let mut bytes = text.into_bytes();
    bytes.extend_from_slice(b"bad6,6,\xff\xfe\n"); // not UTF-8
    bytes.extend_from_slice(b"good,7,fine\n");
    bytes.extend_from_slice(b"bad7,8,\"never closed\n");
    let source = dir.write("in.csv", bytes);
    let rejects = dir.path("rejects.jsonl");

    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    let mut opts = ImportOptions::new(&source, "rows");
    opts.max_errors = 100;
    opts.rejects_file = Some(rejects.clone());
    let report = run(&db, &opts);
    assert_eq!((report.rows_read, report.inserted, report.rejected), (1208, 1202, 6));
    assert_verified(&report);
    let reasons: Vec<&str> = report.rejects.iter().map(|r| r.reason.as_str()).collect();
    assert!(reasons[0].contains("\"abc\" is not a whole number") && reasons[0].contains("--types age=string"));
    assert_eq!(reasons[1], "expected 3 fields, found 2");
    assert_eq!(reasons[2], "expected 3 fields, found 4");
    assert_eq!(reasons[3], "text follows a closing quote");
    assert_eq!(reasons[4], "column \"name\" is not valid UTF-8");
    assert_eq!(reasons[5], "the file ends inside a quoted field");
    assert_eq!(report.rejects[0].row, 1201);
    assert!(db.get("rows", "good").unwrap().is_some());
    assert!(db.get("rows", "bad5").unwrap().is_some(), "U+00FF written as UTF-8 is fine");

    // The rejects file has one JSON line per rejected row.
    let lines: Vec<serde_json::Value> =
        std::fs::read_to_string(&rejects).unwrap().lines().skip(1).map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(lines.len(), 6);
    assert_eq!(lines[1]["row"], 1202);
    assert_eq!(lines[1]["reason"], "expected 3 fields, found 2");
    // Another job may not write into this job's rejects file...
    let mut other = opts.clone();
    other.job = Some("other".into());
    other.conflict = Conflict::Skip;
    assert!(fail(&db, &other).error.message().contains("does not belong to this import"));
    assert_eq!(std::fs::read_to_string(&rejects).unwrap().lines().count(), 7);
    // ...but starting this job over rewrites its own.
    let mut again = opts.clone();
    again.restart = true;
    again.conflict = Conflict::Skip;
    assert_eq!(run(&db, &again).skipped, 1202);
    assert_eq!(std::fs::read_to_string(&rejects).unwrap().lines().count(), 7);
}

#[cfg(feature = "sqlite")]
mod sqlite_source {
    use super::*;
    use rusqlite::Connection;

    fn make(path: &Path, sql: &str) {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(sql).unwrap();
    }

    #[test]
    fn a_table_becomes_a_collection_with_sqlite_types_kept() {
        let dir = Dir::new("sqlite");
        let source = dir.path("in.db");
        make(
            &source,
            "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, score REAL, photo BLOB, active INTEGER, extra TEXT, at TEXT);
             INSERT INTO people VALUES (1, 'ann', 1.5, x'00ff10', 1, '{\"k\":[1]}', '2026-12-15 10:00:00');
             INSERT INTO people VALUES (5, NULL, NULL, NULL, 0, '[]', NULL);
             INSERT INTO people VALUES (-3, 'text in a real column', 'not a number', 'text', 1, 'null', '');",
        );
        let db = open(&dir.path("db.drip"), BackendKind::Redb);
        let mut opts = ImportOptions::new(&source, "people");
        opts.types = vec![("active".into(), ColumnType::Bool), ("extra".into(), ColumnType::Json)];
        let report = run(&db, &opts);
        assert_eq!((report.format, report.inserted, report.table.as_deref()), ("sqlite", 3, Some("people")));
        assert_verified(&report);
        assert_eq!(report.columns[2].column_type, "REAL");
        assert_eq!(report.columns[4].chosen, "given");

        let ann = db.get("people", "1").unwrap().unwrap().value;
        assert_eq!(ann.get("id"), Some(&Value::Int(1)));
        assert_eq!(ann.get("name"), Some(&Value::from("ann")));
        assert_eq!(ann.get("score"), Some(&Value::Float(1.5)));
        assert_eq!(ann.get("photo"), Some(&Value::Bytes(vec![0, 255, 16])));
        assert_eq!(ann.get("active"), Some(&Value::Bool(true)));
        assert_eq!(ann.get("extra").and_then(|e| e.get("k")), Some(&Value::List(vec![Value::Int(1)])));
        assert_eq!(ann.get("at"), Some(&Value::from("2026-12-15 10:00:00")));
        let five = db.get("people", "5").unwrap().unwrap().value;
        assert_eq!((five.get("name"), five.get("photo")), (Some(&Value::Null), Some(&Value::Null)));
        // SQLite stores what it is given: text in a REAL or BLOB column stays text.
        let odd = db.get("people", "-3").unwrap().unwrap().value;
        assert_eq!(odd.get("score"), Some(&Value::from("not a number")));
        assert_eq!(odd.get("photo"), Some(&Value::from("text")));
    }

    #[test]
    fn the_record_id_can_come_from_the_key_the_rowid_a_column_or_the_row_number() {
        let dir = Dir::new("sqliteid");
        let source = dir.path("in.db");
        make(
            &source,
            "CREATE TABLE plain (code TEXT, n INTEGER);
             INSERT INTO plain VALUES ('x', 10), ('y', 20);
             CREATE TABLE pair (a TEXT, b INTEGER, v TEXT, PRIMARY KEY (a, b)) WITHOUT ROWID;
             INSERT INTO pair VALUES ('k', 2, 'second'), ('k', 1, 'first'), ('j', 9, 'zero');
             CREATE TABLE \"odd \"\"name\" (rowid TEXT, v TEXT);
             INSERT INTO \"odd \"\"name\" VALUES ('not the real rowid', 'v');
             CREATE VIEW peek AS SELECT * FROM plain;",
        );
        let db = open(&dir.path("db.drip"), BackendKind::Redb);
        let with = |table: &str, collection: &str, id: IdMode| {
            let mut o = ImportOptions::new(&source, collection);
            o.table = Some(table.into());
            o.id = id;
            o
        };
        // No primary key: the rowid.
        run(&db, &with("plain", "by_default", IdMode::Default));
        assert_eq!(db.get("by_default", "2").unwrap().unwrap().value.get("code"), Some(&Value::from("y")));
        run(&db, &with("plain", "by_field", IdMode::Field("code".into())));
        assert_eq!(db.get("by_field", "x").unwrap().unwrap().value.get("n"), Some(&Value::Int(10)));
        run(&db, &with("plain", "by_row", IdMode::Row));
        assert!(db.get("by_row", "000000000002").unwrap().is_some());
        // A composite key, in a table without a rowid.
        let report = run(&db, &with("pair", "pairs", IdMode::PrimaryKey));
        assert_verified(&report);
        let ids: Vec<String> = dump(&db, "pairs").into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, ["j/9", "k/1", "k/2"]);
        assert!(fail(&db, &with("pair", "x1", IdMode::Rowid)).error.message().contains("no rowid"));
        // A table with awkward characters in its name and a column called rowid.
        run(&db, &with("odd \"name", "odd", IdMode::Default));
        assert_eq!(db.get("odd", "1").unwrap().unwrap().value.get("rowid"), Some(&Value::from("not the real rowid")));

        // Only real tables are read, and the table must be named when there are several.
        assert!(fail(&db, &with("peek", "x2", IdMode::Default)).error.message().contains("is a view"));
        assert!(fail(&db, &with("missing", "x3", IdMode::Default)).error.message().contains("no table named"));
        assert!(fail(&db, &with("plain\"; DROP TABLE plain; --", "x4", IdMode::Default))
            .error
            .message()
            .contains("no table named"));
        let unnamed = ImportOptions::new(&source, "x5");
        assert!(fail(&db, &unnamed).error.message().contains("several tables"));
        assert_eq!(
            Connection::open(&source)
                .unwrap()
                .query_row("SELECT count(*) FROM plain", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    #[test]
    fn rows_sqlite_cannot_map_are_rejected_not_fatal() {
        let dir = Dir::new("sqlitereject");
        let source = dir.path("in.db");
        make(
            &source,
            "CREATE TABLE t (k, flag INTEGER, body TEXT);
             INSERT INTO t VALUES ('ok', 1, 'fine');
             INSERT INTO t VALUES ('bad-flag', 7, 'x');
             INSERT INTO t VALUES (2.5, 1, 'real key');
             INSERT INTO t VALUES (NULL, 1, 'null key');
             INSERT INTO t VALUES ('bad-text', 0, CAST(x'ff00fe' AS TEXT));
             INSERT INTO t VALUES ('ok2', 0, NULL);",
        );
        let db = open(&dir.path("db.drip"), BackendKind::Redb);
        let mut opts = ImportOptions::new(&source, "t");
        opts.id = IdMode::Field("k".into());
        opts.types = vec![("flag".into(), ColumnType::Bool)];
        opts.max_errors = 10;
        let report = run(&db, &opts);
        assert_eq!((report.inserted, report.rejected), (2, 4));
        assert_verified(&report);
        let reasons: Vec<&str> = report.rejects.iter().map(|r| r.reason.as_str()).collect();
        assert_eq!(reasons[0], "column \"flag\": a int cannot be read as bool");
        assert!(reasons[1].contains("must be a string or an integer, found float"));
        assert!(reasons[2].contains("found null"));
        assert_eq!(reasons[3], "column \"body\" is not valid UTF-8");
    }

    #[test]
    fn a_damaged_or_fake_sqlite_file_is_an_error() {
        let dir = Dir::new("sqlitebad");
        let db = open(&dir.path("db.drip"), BackendKind::Redb);
        let not_db = dir.write("fake.db", "this is not a database, just text that is long enough to look like one");
        assert!(matches!(fail(&db, &ImportOptions::new(&not_db, "c")).error, Error::Corruption(_)));
        let empty = dir.write("empty.sqlite", "");
        assert!(matches!(fail(&db, &ImportOptions::new(&empty, "c")).error, Error::Corruption(_)));

        // A real database with its pages after the first overwritten.
        let source = dir.path("real.db");
        let mut sql = String::from("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT);");
        for i in 0..2000 {
            sql.push_str(&format!("INSERT INTO t VALUES ({i}, 'row {i} with some padding text to fill pages');"));
        }
        make(&source, &sql);
        let mut bytes = std::fs::read(&source).unwrap();
        for b in &mut bytes[4096..] {
            *b = 0xA5;
        }
        let damaged = dir.write("damaged.db", &bytes);
        let failure = fail(&db, &ImportOptions::new(&damaged, "c"));
        assert!(matches!(failure.error, Error::Corruption(_) | Error::InvalidInput(_)), "{}", failure.error);
        // Truncated in the middle.
        let cut = dir.write("cut.db", &std::fs::read(&source).unwrap()[..10_000]);
        let failure = fail(&db, &ImportOptions::new(&cut, "c2"));
        assert!(matches!(failure.error, Error::Corruption(_) | Error::InvalidInput(_)), "{}", failure.error);
    }

    #[test]
    fn a_sqlite_value_over_the_record_limit_stops_the_import_with_a_clear_error() {
        let dir = Dir::new("sqlitebig");
        let source = dir.path("in.db");
        make(
            &source,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO t VALUES (1, 'small');
             INSERT INTO t VALUES (2, printf('%.*c', 3000000, 'x'));
             INSERT INTO t VALUES (3, 'small');",
        );
        let db = open(&dir.path("db.drip"), BackendKind::Redb);
        let mut opts = ImportOptions::new(&source, "t");
        opts.max_record_bytes = 1 << 20;
        opts.max_errors = 10;
        let outcome = import(&db, &opts, &mut |_| {});
        match outcome {
            // SQLite refuses to load the value at all: the import stops and says how to continue.
            Err(failure) => {
                assert!(failure.error.message().contains("--max-record-mib"), "{}", failure.error);
                assert!(dump(&db, "t").is_empty());
            }
            // (It is not a per-row reject: SQLite gives no way to skip just that row.)
            Ok(report) => panic!("expected the import to stop, got {:?}", (report.inserted, report.rejected)),
        }
        opts.max_record_bytes = 16 << 20;
        opts.restart = true;
        assert_eq!(run(&db, &opts).inserted, 3);
    }

    #[test]
    fn an_interrupted_sqlite_import_resumes_on_both_kinds_of_table() {
        let dir = Dir::new("sqliteresume");
        let source = dir.path("in.db");
        let mut sql = String::from(
            "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT); CREATE TABLE b (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID;",
        );
        for i in 0..500 {
            // Rowids with gaps and negative values; text keys out of insertion order.
            sql.push_str(&format!("INSERT INTO a VALUES ({}, 'v{i}');", (i * 37) - 5000));
            sql.push_str(&format!("INSERT INTO b VALUES ('k{:04}', 'v{i}');", (i * 7919) % 10_000));
        }
        make(&source, &sql);
        for table in ["a", "b"] {
            let mut opts = ImportOptions::new(&source, table);
            opts.table = Some(table.into());
            opts.batch_rows = 64;
            let whole = open(&dir.path(&format!("whole-{table}.drip")), BackendKind::Redb);
            run(&whole, &opts);

            let path = dir.path(&format!("cut-{table}.drip"));
            let db = interrupted(&path, BackendKind::Redb, &opts, 3);
            assert_eq!(dump(&db, table).len(), 192);
            let report = run(&db, &opts);
            assert_eq!((report.resumed_after_row, report.inserted), (Some(192), 500));
            assert_verified(&report);
            assert_eq!(dump(&db, table), dump(&whole, table));
        }
    }
}

// ---------------------------------------------------------------------------
// Interrupted imports
// ---------------------------------------------------------------------------

#[test]
fn an_import_cut_off_at_any_batch_resumes_without_duplicates_or_gaps() {
    let dir = Dir::new("resume");
    let rows = 1000u64;
    let csv: String = std::iter::once("id,n,text\n".to_string())
        .chain((1..=rows).map(|i| format!("c{i:05},{i},\"line\n{i}\"\n")))
        .collect();
    let array = format!(
        "[{}]",
        (1..=rows).map(|i| format!("{{\"id\":\"j{i:05}\",\"n\":{i}}}")).collect::<Vec<_>>().join(",\n")
    );
    let sources = [dir.write("in.jsonl", jsonl(rows)), dir.write("in.csv", csv), dir.write("in.json", array)];
    for backend in backends() {
        for source in &sources {
            let mut opts = ImportOptions::new(source, "data");
            opts.batch_rows = 90;
            let tag = format!("{}-{}", backend.as_str(), source.extension().unwrap().to_str().unwrap());
            let whole = open(&dir.path(&format!("whole-{tag}.drip")), backend);
            let expected_report = run(&whole, &opts);
            let expected = dump(&whole, "data");
            assert_eq!(expected.len() as u64, rows);

            let path = dir.path(&format!("cut-{tag}.drip"));
            // Cut off after 1, then 4 more, then 5 more batches; then let it finish.
            let mut done = 0;
            for cut in [1u64, 5, 10] {
                let db = interrupted(&path, backend, &opts, cut);
                done = cut * 90;
                assert_eq!(dump(&db, "data"), expected[..done as usize], "{tag} after batch {cut}");
                let checkpoint = db.get(JOBS_COLLECTION, "data").unwrap().unwrap().value;
                assert_eq!(checkpoint.get("rows_read"), Some(&Value::Int(done as i64)));
                assert_eq!(checkpoint.get("complete"), Some(&Value::Bool(false)));
            }
            let db = open(&path, backend);
            let report = run(&db, &opts);
            assert_eq!(report.resumed_after_row, Some(done), "{tag}");
            assert_eq!(
                (report.rows_read, report.inserted, report.batches),
                (rows, rows, expected_report.batches),
                "{tag}"
            );
            assert_verified(&report);
            assert_eq!(
                report.verification.as_ref().unwrap().target_checksum,
                expected_report.verification.as_ref().unwrap().target_checksum
            );
            assert_eq!(dump(&db, "data"), expected, "{tag}");

            // Running it once more changes nothing.
            let again = run(&db, &opts);
            assert_eq!((again.status, again.inserted), ("already_complete", rows));
            assert_eq!(dump(&db, "data"), expected);
        }
    }
}

#[test]
fn a_resume_refuses_a_changed_source_or_changed_options() {
    let dir = Dir::new("resumechanged");
    let source = dir.write("in.jsonl", jsonl(300));
    let path = dir.path("db.drip");
    let mut opts = ImportOptions::new(&source, "data");
    opts.batch_rows = 50;
    let db = interrupted(&path, BackendKind::Redb, &opts, 2);

    // Different options that change what the rows mean.
    let mut other = opts.clone();
    other.id = IdMode::Row;
    let failure = fail(&db, &other);
    assert!(failure.error.message().contains("was interrupted after 100 rows"), "{}", failure.error);
    // A different file under the same name.
    std::fs::write(&source, jsonl(301)).unwrap();
    assert!(fail(&db, &opts).error.message().contains("--restart"));
    assert_eq!(dump(&db, "data").len(), 100, "a refused resume writes nothing");

    // --restart starts over; the 100 rows already there now conflict, so say what to do with them.
    opts.restart = true;
    assert!(matches!(fail(&db, &opts).error, Error::Conflict(_)));
    opts.conflict = Conflict::Skip;
    let report = run(&db, &opts);
    assert_eq!((report.inserted, report.skipped, report.resumed_after_row), (201, 100, None));
    assert_verified(&report);
    assert!(!report.verification.unwrap().direct);

    // Settings that do not change the rows may differ between the two runs.
    let source2 = dir.write("two.jsonl", jsonl(300));
    let mut opts = ImportOptions::new(&source2, "second");
    opts.batch_rows = 50;
    let db2 = interrupted(&dir.path("db2.drip"), BackendKind::Redb, &opts, 2);
    opts.batch_rows = 7;
    opts.max_errors = 3;
    opts.conflict = Conflict::Overwrite;
    assert_eq!(run(&db2, &opts).inserted, 300);
}

// ---------------------------------------------------------------------------
// Conflicts, quota, rejected rows
// ---------------------------------------------------------------------------

#[test]
fn existing_records_fail_skip_or_overwrite_as_asked() {
    for backend in backends() {
        let dir = Dir::new(&format!("conflict-{}", backend.as_str()));
        let source = dir.write("in.jsonl", jsonl(200));
        let old = Value::map([("old", Value::Bool(true))]);
        let seed = |db: &Db| {
            db.put("data", "k000150", &old).unwrap();
            db.put("data", "other", &old).unwrap();
        };

        // fail (the default): stops at the conflict; earlier batches stay; nothing of the failing batch.
        let db = open(&dir.path("fail.drip"), backend);
        seed(&db);
        let mut opts = ImportOptions::new(&source, "data");
        opts.batch_rows = 60;
        let failure = fail(&db, &opts);
        assert!(matches!(failure.error, Error::Conflict(_)));
        assert!(failure.error.message().contains("data/k000150 already exists (source row 150)"), "{}", failure.error);
        assert!(failure.error.message().contains("120 source rows are committed"));
        assert_eq!((failure.report.status, failure.report.inserted), ("failed", 120));
        assert_eq!(dump(&db, "data").len(), 122);
        assert_eq!(db.get("data", "k000150").unwrap().unwrap().value, old);
        // The same job can be finished with another rule.
        opts.conflict = Conflict::Skip;
        let report = run(&db, &opts);
        assert_eq!((report.inserted, report.skipped, report.resumed_after_row), (199, 1, Some(120)));
        assert_verified(&report);
        assert_eq!(db.get("data", "k000150").unwrap().unwrap().value, old);

        // overwrite: replaced, and the record's version goes up.
        let db = open(&dir.path("over.drip"), backend);
        seed(&db);
        opts.conflict = Conflict::Overwrite;
        let report = run(&db, &opts);
        assert_eq!((report.inserted, report.overwritten, report.skipped), (199, 1, 0));
        assert_verified(&report);
        let replaced = db.get("data", "k000150").unwrap().unwrap();
        assert_eq!((replaced.version, replaced.value), (2, jsonl_value(150)));
        assert_eq!(db.get("data", "other").unwrap().unwrap().value, old);
        assert_eq!(dump(&db, "data").len(), 201);
    }
}

#[test]
fn duplicate_ids_inside_the_source_follow_the_same_rule() {
    let dir = Dir::new("dups");
    let source = dir.write("in.jsonl", "{\"id\":\"a\",\"v\":1}\n{\"id\":\"b\",\"v\":2}\n{\"id\":\"a\",\"v\":3}\n");
    let db = open(&dir.path("fail.drip"), BackendKind::Redb);
    let mut opts = ImportOptions::new(&source, "c");
    let failure = fail(&db, &opts);
    assert!(failure.error.message().contains("c/a already exists (source row 3)"));
    assert!(dump(&db, "c").is_empty(), "the batch with the duplicate was not committed");

    opts.conflict = Conflict::Skip;
    let report = run(&db, &opts);
    assert_eq!((report.inserted, report.skipped), (2, 1));
    assert_verified(&report);
    assert_eq!(db.get("c", "a").unwrap().unwrap().value.get("v"), Some(&Value::Int(1)));

    let db = open(&dir.path("over.drip"), BackendKind::Redb);
    opts.conflict = Conflict::Overwrite;
    let report = run(&db, &opts);
    assert_eq!((report.inserted, report.overwritten), (2, 1));
    assert_verified(&report);
    assert_eq!(db.get("c", "a").unwrap().unwrap().value.get("v"), Some(&Value::Int(3)));
}

#[test]
fn the_storage_quota_stops_the_import_cleanly_and_a_larger_one_lets_it_finish() {
    for backend in backends() {
        let dir = Dir::new(&format!("quota-{}", backend.as_str()));
        let source = dir.write("in.jsonl", jsonl(2000));
        let path = dir.path("db.drip");
        let mut opts = ImportOptions::new(&source, "data");
        opts.batch_rows = 100;

        let db = Db::open(&path, Options { backend, quota_bytes: Some(60_000), ..Default::default() }).unwrap();
        let failure = fail(&db, &opts);
        assert!(matches!(failure.error, Error::QuotaExhausted(_)), "{}", failure.error);
        assert_eq!(failure.error.code(), "quota_exhausted");
        let committed = failure.report.rows_read;
        assert!(committed > 0 && committed < 2000 && committed.is_multiple_of(100), "{committed}");
        assert!(failure.error.message().contains(&format!("{committed} source rows are committed")));
        assert_eq!(dump(&db, "data").len() as u64, committed, "only whole batches are in");
        assert!(db.info().unwrap().logical_bytes <= 60_000);
        // Trying again under the same quota fails the same way and adds nothing.
        assert!(matches!(fail(&db, &opts).error, Error::QuotaExhausted(_)));
        assert_eq!(dump(&db, "data").len() as u64, committed);
        drop(db);

        let db = Db::open(&path, Options { backend, quota_bytes: Some(10_000_000), ..Default::default() }).unwrap();
        let report = run(&db, &opts);
        assert_eq!((report.resumed_after_row, report.inserted), (Some(committed), 2000));
        assert_verified(&report);
    }
}

#[test]
fn rejected_rows_are_reported_and_limited() {
    let dir = Dir::new("rejects");
    let mut text = String::new();
    for i in 1..=300 {
        match i % 50 {
            0 => text.push_str("{\"id\": oops}\n"),
            25 => text.push_str(&format!("{{\"n\":{i}}}\n")),
            _ => text.push_str(&format!("{{\"id\":\"k{i:03}\",\"n\":{i}}}\n")),
        }
    }
    text.push_str("[1,2]\n{\"id\":\"\"}\n{\"id\":\"tab\\there\"}\n{\"id\":true}\n");
    let source = dir.write("in.jsonl", &text);
    let db = open(&dir.path("db.drip"), BackendKind::Redb);

    // The default tolerates none: the first bad row stops the import, with its reason.
    let mut opts = ImportOptions::new(&source, "data");
    opts.batch_rows = 40;
    let failure = fail(&db, &opts);
    assert!(matches!(failure.error, Error::InvalidInput(_)));
    assert!(failure.error.message().contains("1 rows were rejected, more than --max-errors 0 allows"));
    assert!(failure.error.message().contains("row 25: no field \"id\""), "{}", failure.error);
    assert_eq!((failure.report.rows_read, failure.report.rejected), (0, 1));
    assert_eq!(failure.report.rejects[0].row, 25);

    // With a limit of 5 it gets further, then stops; the rejects file keeps only committed batches.
    let rejects = dir.path("rejects.jsonl");
    opts.max_errors = 5;
    opts.rejects_file = Some(rejects.clone());
    opts.restart = true;
    let failure = fail(&db, &opts);
    assert!(failure.error.message().contains("6 rows were rejected"));
    assert_eq!(failure.report.rows_read, 120, "three batches of 40 were committed");
    let so_far = std::fs::read_to_string(&rejects).unwrap();
    assert!(so_far.starts_with("{\"driply_import_rejects\":\"data\""), "the first line says whose file it is");
    assert_eq!(so_far.lines().count(), 5, "the header, then rows 25, 50, 75 and 100");

    // Raising the limit continues the same job; every reject is listed exactly once.
    opts.restart = false;
    opts.max_errors = 100;
    let report = run(&db, &opts);
    assert_eq!((report.rows_read, report.inserted, report.rejected), (304, 288, 16));
    assert_verified(&report);
    let lines: Vec<serde_json::Value> =
        std::fs::read_to_string(&rejects).unwrap().lines().skip(1).map(|l| serde_json::from_str(l).unwrap()).collect();
    let rows: Vec<u64> = lines.iter().map(|l| l["row"].as_u64().unwrap()).collect();
    assert_eq!(rows, [25, 50, 75, 100, 125, 150, 175, 200, 225, 250, 275, 300, 301, 302, 303, 304]);
    assert!(lines[1]["reason"].as_str().unwrap().starts_with("invalid JSON"));
    assert!(lines[12]["reason"].as_str().unwrap().contains("is a list, not an object"));
    assert!(lines[13]["reason"].as_str().unwrap().contains("1..=512 bytes"));
    assert!(lines[14]["reason"].as_str().unwrap().contains("control characters"));
    assert!(lines[15]["reason"].as_str().unwrap().contains("found bool"));
    assert_eq!(lines[1]["byte_offset"].as_u64().unwrap(), text.find("{\"id\": oops}").unwrap() as u64);
}

// ---------------------------------------------------------------------------
// Dry run and verification
// ---------------------------------------------------------------------------

#[test]
fn a_dry_run_reports_everything_and_writes_nothing() {
    let dir = Dir::new("dryrun");
    let mut text = jsonl(100);
    text.push_str("not json\n{\"no\":\"id\"}\n");
    let source = dir.write("in.jsonl", &text);
    let opts = ImportOptions::new(&source, "data");

    // No database at all: nothing to conflict with.
    let report = dry_run(None, &opts, Some(1_000)).unwrap();
    assert_eq!((report.status, report.rows_read, report.inserted, report.rejected), ("dry_run", 102, 100, 2));
    assert_eq!(report.rejects.len(), 2);
    assert!(report.estimated_bytes > 5_000);
    assert_eq!(report.would_fail.len(), 2, "{:?}", report.would_fail);
    assert!(report.would_fail[0].contains("2 rows would be rejected"));
    assert!(report.would_fail[1].contains("quota"));

    // The estimate is the number of logical bytes a real import adds.
    let real = open(&dir.path("real.drip"), BackendKind::Redb);
    let mut tolerant = opts.clone();
    tolerant.max_errors = 2;
    let before = real.info().unwrap().logical_bytes;
    run(&real, &tolerant);
    let checkpoint = real.get(JOBS_COLLECTION, "data").unwrap().unwrap().value.encode().unwrap().len() as u64;
    let added = real.info().unwrap().logical_bytes - before;
    assert_eq!(report.estimated_bytes, added - checkpoint - "data".len() as u64 - 13 - 10);

    // An existing database: conflicts are counted, and it is left exactly as it was.
    let path = dir.path("db.drip");
    let db = open(&path, BackendKind::Redb);
    db.put("data", "k000007", &Value::Int(1)).unwrap();
    let mut opts = tolerant.clone();
    let report = dry_run(Some(&db), &opts, None).unwrap();
    assert_eq!((report.conflicts, report.inserted), (1, 99));
    assert_eq!(report.would_fail.len(), 1);
    assert!(report.would_fail[0].contains("already exists"));
    opts.conflict = Conflict::Overwrite;
    let report = dry_run(Some(&db), &opts, None).unwrap();
    assert_eq!((report.overwritten, report.would_fail.len()), (1, 0));
    assert_eq!(dump(&db, "data").len(), 1);
    assert_eq!(db.info().unwrap().collections, ["data"]);
    assert!(db.get(JOBS_COLLECTION, "data").unwrap().is_none());
    let json = report.to_json();
    assert_eq!(json["status"], "dry_run");
    assert_eq!(json["conflicts"], 1);
}

#[test]
fn verification_notices_a_changed_target_and_a_changed_source() {
    let dir = Dir::new("verify");
    let source = dir.write("in.jsonl", jsonl(300));
    let mut opts = ImportOptions::new(&source, "data");
    opts.batch_rows = 100;

    // Something else rewrites a record while the import runs.
    let db = open(&dir.path("changed.drip"), BackendKind::Redb);
    let failure = import(&db, &opts, &mut |p| {
        if p.batches == 1 {
            db.put("data", "k000050", &Value::Int(0)).unwrap();
        }
    })
    .unwrap_err();
    assert!(matches!(failure.error, Error::Conflict(_)));
    assert!(failure.error.message().starts_with("verification failed"));
    let v = failure.report.verification.clone().unwrap();
    assert!(!v.ok && v.target_records == v.expected_records && v.target_checksum != v.expected_checksum);
    // The job is not marked complete: once the cause is fixed, running it again verifies again.
    db.put("data", "k000050", &jsonl_value(50)).unwrap();
    assert_verified(&run(&db, &opts));

    // A record goes missing.
    let db = open(&dir.path("deleted.drip"), BackendKind::Redb);
    let failure = import(&db, &opts, &mut |p| {
        if p.batches == 2 {
            db.delete("data", "k000001").unwrap();
        }
    })
    .unwrap_err();
    let v = failure.report.verification.clone().unwrap();
    assert_eq!((v.target_records, v.expected_records), (299, 300));

    // The source file changes (same length) after its first rows were imported.
    let db = open(&dir.path("source.drip"), BackendKind::Redb);
    let failure = import(&db, &opts, &mut |p| {
        if p.batches == 2 {
            std::fs::write(&source, jsonl(300).replace("name 20\"", "NAME 20\"")).unwrap();
        }
    })
    .unwrap_err();
    let v = failure.report.verification.clone().unwrap();
    assert!(v.source_rows == v.imported_rows && v.source_checksum != v.imported_checksum, "{v:?}");

    // Without verification the report simply has none.
    std::fs::write(&source, jsonl(300)).unwrap();
    let db = open(&dir.path("noverify.drip"), BackendKind::Redb);
    opts.verify = false;
    let report = run(&db, &opts);
    assert!(report.verification.is_none() && report.status == "complete");
}

#[test]
fn imports_into_an_encrypted_database_and_a_second_file_into_the_same_collection() {
    let dir = Dir::new("encrypted");
    let first = dir.write("first.jsonl", jsonl(50));
    let second = dir.write("second.csv", "id,n\nextra1,1\nextra2,2\n");
    let enc = Some(driply_core::Encryption::raw_key([7; 32]));
    let path = dir.path("db.drip");
    let db = Db::open(&path, Options { encryption: enc.clone(), ..Default::default() }).unwrap();
    assert_verified(&run(&db, &ImportOptions::new(&first, "data")));
    // The finished job's checkpoint does not get in the way of a different source.
    let report = run(&db, &ImportOptions::new(&second, "data"));
    assert_eq!(report.inserted, 2);
    assert_verified(&report);
    assert_eq!(dump(&db, "data").len(), 52);
    drop(db);
    assert!(Db::open(&path, Options { create: false, ..Default::default() }).is_err(), "the file is encrypted");
}

// ---------------------------------------------------------------------------
// Hostile input and awkward paths
// ---------------------------------------------------------------------------

#[test]
fn oversized_and_deeply_nested_records_are_rejected_without_being_loaded() {
    let dir = Dir::new("big");
    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    let huge = "x".repeat(3 << 20);
    let deep_ok = format!("{}1{}", "[".repeat(60), "]".repeat(60));
    let deep_bad = format!("{}1{}", "[".repeat(70), "]".repeat(70));
    let deeper = format!("{}1{}", "[".repeat(100_000), "]".repeat(100_000));

    let jsonl = format!(
        "{{\"id\":\"a\"}}\n{{\"id\":\"huge\",\"v\":\"{huge}\"}}\n{{\"id\":\"b\",\"v\":{deep_ok}}}\n{{\"id\":\"c\",\"v\":{deep_bad}}}\n{{\"id\":\"d\",\"v\":{deeper}}}\n{{\"id\":\"{}\"}}\n{{\"id\":\"z\"}}\n",
        "i".repeat(600)
    );
    let array = format!("[{}]", jsonl.trim_end().replace('\n', ","));
    let csv = format!("id,v\na,1\nhuge,\"{huge}\"\nhuge2,{huge}\nz,2\n");
    for (name, text, expect_ok, expect_bad) in
        [("in.jsonl", &jsonl, 3, 4), ("in.json", &array, 3, 4), ("in.csv", &csv, 2, 2)]
    {
        let source = dir.write(name, text);
        let mut opts = ImportOptions::new(&source, name.replace('.', "_"));
        opts.max_record_bytes = 1 << 20;
        opts.max_errors = 10;
        let report = run(&db, &opts);
        assert_eq!((report.inserted, report.rejected), (expect_ok, expect_bad), "{name}: {:?}", report.rejects);
        assert_verified(&report);
        assert!(report.rejects[0].reason.contains("record limit of 1048576 bytes"), "{name}: {:?}", report.rejects[0]);
        assert!(db.get(&opts.collection, "z").unwrap().is_some(), "{name}: rows after the bad ones still arrive");
    }
    let report = dry_run(
        None,
        &{
            let mut o = ImportOptions::new(dir.path("in.jsonl"), "x");
            o.max_record_bytes = 1 << 20;
            o
        },
        None,
    )
    .unwrap();
    let reasons: Vec<&str> = report.rejects.iter().map(|r| r.reason.as_str()).collect();
    assert!(reasons[1].contains("nested too deeply"), "{reasons:?}");
    assert!(reasons[2].contains("recursion limit"), "{reasons:?}");
    assert!(reasons[3].contains("1..=512 bytes"), "{reasons:?}");
}

#[test]
fn awkward_paths_and_names_are_refused() {
    let dir = Dir::new("paths");
    let db = open(&dir.path("db.drip"), BackendKind::Redb);
    let good = dir.write("in.jsonl", jsonl(3));

    // Not a regular file: a directory, a missing file, a device.
    let mut opts = ImportOptions::new(&dir.0, "c");
    opts.format = Format::JsonLines;
    assert!(matches!(fail(&db, &opts).error, Error::Io(_) | Error::InvalidInput(_)));
    opts.source = dir.path("missing.jsonl");
    assert!(matches!(fail(&db, &opts).error, Error::Io(_)));
    opts.source = if cfg!(windows) { "NUL".into() } else { "/dev/zero".into() };
    let failure = fail(&db, &opts);
    assert!(matches!(failure.error, Error::Io(_) | Error::InvalidInput(_)), "{}", failure.error);
    opts.source = dir.path("..").join("..").join("no-such-dir").join("x.jsonl");
    assert!(matches!(fail(&db, &opts).error, Error::Io(_)));
    // A file name with no known extension needs an explicit format.
    let odd = dir.write("data.bin", jsonl(1));
    assert!(fail(&db, &ImportOptions::new(&odd, "c")).error.message().contains("--format"));

    // Collection and job names are checked before anything is read.
    for bad in ["", "../x", "a/b", "a b", "_import", "x\0y", &"n".repeat(65)] {
        let failure = fail(&db, &ImportOptions::new(&good, bad));
        assert!(matches!(failure.error, Error::InvalidInput(_)), "{bad:?}");
    }
    let mut opts = ImportOptions::new(&good, "c");
    opts.job = Some("bad\njob".into());
    assert!(matches!(fail(&db, &opts).error, Error::InvalidInput(_)));
    // The rejects file may not be the source, and an existing file is not replaced.
    opts.job = None;
    opts.rejects_file = Some(dir.path(".").join("in.jsonl"));
    assert!(fail(&db, &opts).error.message().contains("same file"));
    let precious = dir.write("precious.txt", "keep me");
    opts.rejects_file = Some(precious.clone());
    assert!(matches!(fail(&db, &opts).error, Error::Io(_)));
    assert_eq!(std::fs::read_to_string(&precious).unwrap(), "keep me");
    assert!(db.info().unwrap().collections.is_empty(), "none of the refused imports wrote anything");

    // Options that belong to another kind of source.
    let mut opts = ImportOptions::new(&good, "c");
    opts.id = IdMode::PrimaryKey;
    assert!(fail(&db, &opts).error.message().contains("only apply to SQLite"));
    opts.id = IdMode::Default;
    opts.table = Some("t".into());
    assert!(fail(&db, &opts).error.message().contains("--table"));
    opts.table = None;
    opts.types = vec![("n".into(), ColumnType::Int)];
    assert!(fail(&db, &opts).error.message().contains("--types"));

    // A SQLite "URI" is just a file name: it is not opened with URI options, and no file appears.
    let mut opts = ImportOptions::new(dir.path("file:made.db?mode=rwc"), "c");
    opts.format = Format::Sqlite;
    let failure = fail(&db, &opts);
    assert!(matches!(failure.error, Error::Io(_) | Error::InvalidInput(_)), "{}", failure.error);
    assert_eq!(
        std::fs::read_dir(&dir.0)
            .unwrap()
            .filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().contains("made"))
            .count(),
        0
    );
}
