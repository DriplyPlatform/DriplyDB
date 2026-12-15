//! End-to-end tests of `driply import` (DRIP-018), including killing the process in
//! the middle of an import and resuming it.
//!
//! The kill tests cover abrupt process termination, on every backend. They do not
//! simulate power loss: the operating system still flushes what the process handed it.

use driply_core::{Db, Encryption, Options, Read, Value};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

const BIN: &str = env!("CARGO_BIN_EXE_driply");

struct Dir(PathBuf);
impl Dir {
    fn new(name: &str) -> Dir {
        let p = std::env::temp_dir().join(format!("driply-cli-import-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
    fn path(&self, file: &str) -> PathBuf {
        self.0.join(file)
    }
    fn write(&self, file: &str, text: impl AsRef<[u8]>) -> PathBuf {
        let p = self.path(file);
        std::fs::write(&p, text).unwrap();
        p
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn driply(global: &[&str], db: &Path, args: &[&str]) -> Output {
    Command::new(BIN).args(global).arg(db).args(args).output().unwrap()
}

fn report(out: &Output) -> serde_json::Value {
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("stdout is not JSON ({e}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn s(p: &Path) -> &str {
    p.to_str().unwrap()
}

fn ids(db: &Db, collection: &str) -> Vec<String> {
    let r = db.read().unwrap();
    let mut out: Vec<String> = Vec::new();
    loop {
        let page = r.scan(collection, out.last().map(String::as_str), 5000).unwrap();
        if page.is_empty() {
            return out;
        }
        out.extend(page.into_iter().map(|rec| rec.id));
    }
}

fn id(i: u64) -> String {
    format!("k{i:06}")
}

#[derive(Clone, Copy)]
enum Kind {
    JsonLines,
    Csv,
    Sqlite,
}

/// A source with `rows` records whose IDs are `k000001`, `k000002`, ... in order.
fn make_source(dir: &Dir, kind: Kind, rows: u64) -> PathBuf {
    match kind {
        Kind::JsonLines => {
            let text: String =
                (1..=rows).map(|i| format!("{{\"id\":\"{}\",\"n\":{i},\"text\":\"row {i}\"}}\n", id(i))).collect();
            dir.write("source.jsonl", text)
        }
        Kind::Csv => {
            let text: String = std::iter::once("id,n,text\n".to_string())
                .chain((1..=rows).map(|i| format!("{},{i},\"row, {i}\"\n", id(i))))
                .collect();
            dir.write("source.csv", text)
        }
        Kind::Sqlite => {
            let path = dir.path("source.db");
            let mut conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE rows (id TEXT PRIMARY KEY, n INTEGER, text TEXT)").unwrap();
            let tx = conn.transaction().unwrap();
            for i in 1..=rows {
                tx.execute("INSERT INTO rows VALUES (?1, ?2, ?3)", (id(i), i as i64, format!("row {i}"))).unwrap();
            }
            tx.commit().unwrap();
            path
        }
    }
}

/// Kill `driply import` several times in the middle, check after every kill that the
/// database holds exactly a gap-free prefix of the source and that the checkpoint
/// agrees with it, then let the import finish and check the whole result.
fn kill_test(backend: &str, kind: Kind, encrypted: bool) {
    // Encryption is slow in a debug build; fewer rows keep that variant quick.
    let rows: u64 = if encrypted { 12_000 } else { 30_000 };
    const BATCH: u64 = 50;
    let dir = Dir::new(&format!("kill-{backend}-{}{}", kind as u8, if encrypted { "-enc" } else { "" }));
    let source = make_source(&dir, kind, rows);
    let db_path = dir.path("target.drip");
    let key_file = dir.write("key.hex", "09".repeat(32));
    let encryption = encrypted.then(|| Encryption::raw_key([9; 32]));
    let mut global = vec!["--backend", backend];
    if encrypted {
        global.extend(["--key-file", s(&key_file)]);
    }

    let mut previous = 0u64;
    for round in 0..4u64 {
        let mut child = Command::new(BIN)
            .args(&global)
            .arg(&db_path)
            .args(["import", s(&source), "data", "--batch-rows", &BATCH.to_string(), "--progress"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        // Let it report a varying number of committed batches, then kill it mid-flight.
        let mut acknowledged = previous;
        for _ in 0..(6 + round * 9) {
            let line = lines.next().expect("the import ended early").unwrap();
            assert!(line.starts_with("progress: "), "{line}");
            let rows = line.split("rows=").nth(1).unwrap().split(' ').next().unwrap();
            acknowledged = rows.parse().unwrap();
        }
        child.kill().unwrap();
        child.wait().unwrap();
        drop(lines);

        let db = Db::open(&db_path, Options { create: false, encryption: encryption.clone(), ..Default::default() })
            .expect("reopen after kill");
        let checkpoint = db.get("_import", "data").unwrap().expect("checkpoint").value;
        let committed = checkpoint.get("rows_read").and_then(Value::as_int).unwrap() as u64;
        let what = format!("{backend} round {round}");
        assert_eq!(committed % BATCH, 0, "{what}: only whole batches");
        // Nothing acknowledged is lost; the kill can leave batches that were committed
        // but whose progress line had not been read yet.
        assert!(committed >= acknowledged && committed > previous, "{what}: {committed} < {acknowledged}");
        assert!(committed < rows, "{what}: the import finished before it was killed");
        assert_eq!(checkpoint.get("inserted").and_then(Value::as_int), Some(committed as i64), "{what}");
        assert_eq!(checkpoint.get("complete"), Some(&Value::Bool(false)), "{what}");
        // The records are exactly the first `committed` rows: no duplicates, no gaps.
        let stored = ids(&db, "data");
        assert_eq!(stored.len() as u64, committed, "{what}");
        assert!(stored.iter().zip(1..).all(|(found, i)| *found == id(i)), "{what}");
        previous = committed;
    }

    // Let it finish, with a different batch size (allowed: it does not change the rows).
    let out = driply(&global, &db_path, &["import", s(&source), "data", "--batch-rows", "4000"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let r = report(&out);
    assert_eq!(r["status"], "complete");
    assert_eq!(r["resumed_after_row"], previous);
    assert_eq!((r["rows_read"].as_u64(), r["inserted"].as_u64()), (Some(rows), Some(rows)));
    assert_eq!((r["skipped"].as_u64(), r["overwritten"].as_u64(), r["rejected"].as_u64()), (Some(0), Some(0), Some(0)));
    assert_eq!(r["verification"]["ok"], true);
    assert_eq!(r["verification"]["direct"], true);
    assert_eq!(r["verification"]["source_checksum"], r["verification"]["target_checksum"]);
    assert_eq!(r["verification"]["target_records"], rows);

    let db = Db::open(&db_path, Options { create: false, encryption, ..Default::default() }).unwrap();
    let stored = ids(&db, "data");
    assert_eq!(stored.len() as u64, rows);
    assert!(stored.iter().zip(1..).all(|(found, i)| *found == id(i)));
    for i in [1, previous, previous + 1, rows] {
        let record = db.get("data", &id(i)).unwrap().unwrap();
        assert_eq!(record.version, 1, "row {i} was written once");
        assert_eq!(record.value.get("n"), Some(&Value::Int(i as i64)));
        assert!(record.value.get("text").and_then(Value::as_str).unwrap().ends_with(&i.to_string()));
    }
}

#[test]
fn a_killed_import_resumes_without_duplicates_or_gaps_redb() {
    kill_test("redb", Kind::JsonLines, false);
}

#[test]
fn a_killed_import_resumes_without_duplicates_or_gaps_sqlite() {
    kill_test("sqlite", Kind::JsonLines, false);
}

#[test]
fn a_killed_import_resumes_without_duplicates_or_gaps_lmdb() {
    kill_test("lmdb", Kind::JsonLines, false);
}

#[test]
fn a_killed_import_resumes_without_duplicates_or_gaps_redb_encrypted() {
    kill_test("redb", Kind::JsonLines, true);
}

#[test]
fn a_killed_csv_import_resumes_without_duplicates_or_gaps() {
    kill_test("redb", Kind::Csv, false);
}

#[test]
fn a_killed_sqlite_source_import_resumes_without_duplicates_or_gaps() {
    for backend in ["redb", "sqlite", "lmdb"] {
        kill_test(backend, Kind::Sqlite, false);
    }
}

#[test]
fn import_command_line_round_trip() {
    let dir = Dir::new("roundtrip");
    let db = dir.path("db.drip");
    let csv = dir.write("people.csv", "id,name,age\np1,\"Smith, Ann\",30\np2,Bob,\n");

    // A dry run reports and creates nothing, not even the database.
    let out = driply(&[], &db, &["import", s(&csv), "people", "--dry-run"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let r = report(&out);
    assert_eq!(
        (r["status"].as_str(), r["inserted"].as_u64(), r["conflicts"].as_u64()),
        (Some("dry_run"), Some(2), Some(0))
    );
    assert_eq!(r["columns"][2]["type"], "int");
    assert!(!db.exists(), "a dry run must not create the database");

    let out = driply(&[], &db, &["import", s(&csv), "people"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let r = report(&out);
    assert_eq!(
        (r["status"].as_str(), r["format"].as_str(), r["inserted"].as_u64()),
        (Some("complete"), Some("csv"), Some(2))
    );
    assert_eq!(r["verification"]["ok"], true);
    let got = report(&driply(&[], &db, &["get", "people", "p1"]));
    assert_eq!(got["value"], serde_json::json!({ "id": "p1", "name": "Smith, Ann", "age": 30 }));
    assert_eq!(report(&driply(&[], &db, &["get", "people", "p2"]))["value"]["age"], serde_json::Value::Null);
    // Running the finished import again changes nothing.
    assert_eq!(report(&driply(&[], &db, &["import", s(&csv), "people"]))["status"], "already_complete");

    // A second file with one clashing ID: fail by default, then skip, then overwrite.
    let more =
        dir.write("more.jsonl", "{\"id\":\"p2\",\"name\":\"Robert\"}\n{\"id\":\"p3\",\"name\":\"Cy\"}\nnot json\n");
    let out = driply(&[], &db, &["import", s(&more), "people", "--max-errors", "1", "--dry-run"]);
    assert_eq!(out.status.code(), Some(1), "a dry run that would fail exits with 1");
    assert_eq!(report(&out)["would_fail"].as_array().unwrap().len(), 1);
    assert!(stderr(&out).contains("already exists"));
    let out = driply(&[], &db, &["import", s(&more), "people", "--max-errors", "1"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).starts_with("error: conflict: people/p2 already exists"), "{}", stderr(&out));
    assert_eq!(report(&out)["status"], "failed");
    let rejects = dir.path("rejects.jsonl");
    let out = driply(
        &[],
        &db,
        &["import", s(&more), "people", "--max-errors", "1", "--conflict", "skip", "--rejects", s(&rejects)],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let r = report(&out);
    assert_eq!((r["inserted"].as_u64(), r["skipped"].as_u64(), r["rejected"].as_u64()), (Some(1), Some(1), Some(1)));
    assert_eq!(r["rejects"][0]["row"], 3);
    assert!(std::fs::read_to_string(&rejects).unwrap().contains("\"row\":3"));
    assert_eq!(report(&driply(&[], &db, &["get", "people", "p2"]))["value"]["name"], "Bob");
    let out = driply(
        &[],
        &db,
        &["import", s(&more), "people", "--max-errors", "1", "--conflict", "overwrite", "--restart", "--job", "again"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(report(&out)["overwritten"], 2);
    assert_eq!(report(&driply(&[], &db, &["get", "people", "p2"]))["value"]["name"], "Robert");
    assert_eq!(report(&driply(&[], &db, &["query", "from people | count"]))["count"], 3);

    // A SQLite table, a tab-separated file with explicit types, and a JSON array.
    let sqlite = dir.path("src.sqlite");
    rusqlite::Connection::open(&sqlite)
        .unwrap()
        .execute_batch("CREATE TABLE items (sku TEXT PRIMARY KEY, qty INTEGER, live INTEGER); INSERT INTO items VALUES ('a-1', 5, 1);")
        .unwrap();
    let out = driply(&[], &db, &["import", s(&sqlite), "items", "--types", "live=bool"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(report(&out)["table"], "items");
    assert_eq!(
        report(&driply(&[], &db, &["get", "items", "a-1"]))["value"],
        serde_json::json!({ "sku": "a-1", "qty": 5, "live": true })
    );
    let tsv = dir.write("codes.txt", "code\tzip\n7\t01234\n");
    let out = driply(
        &[],
        &db,
        &[
            "import",
            s(&tsv),
            "codes",
            "--format",
            "csv",
            "--delimiter",
            "tab",
            "--id",
            "field:code",
            "--types",
            "code=string",
        ],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        report(&driply(&[], &db, &["get", "codes", "7"]))["value"],
        serde_json::json!({ "code": "7", "zip": "01234" })
    );
    let array = dir.write("list.json", "[{\"k\":1},{\"k\":2}]");
    let out = driply(&[], &db, &["import", s(&array), "list", "--id", "row", "--no-verify"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let r = report(&out);
    assert_eq!((r["format"].as_str(), r["inserted"].as_u64()), (Some("json"), Some(2)));
    assert!(r.get("verification").is_none());
}

#[test]
fn import_errors_and_exit_codes() {
    let dir = Dir::new("errors");
    let db = dir.path("db.drip");
    let source = dir.write(
        "in.jsonl",
        (1..=500).map(|i| format!("{{\"id\":\"{}\",\"pad\":\"{}\"}}\n", id(i), "x".repeat(200))).collect::<String>(),
    );

    // Usage mistakes: exit status 2 and the usage text.
    for args in [
        vec!["import"],
        vec!["import", s(&source)],
        vec!["import", s(&source), "c", "extra"],
        vec!["import", s(&source), "c", "--conflict", "maybe"],
        vec!["import", s(&source), "c", "--nonsense"],
        vec!["import", s(&source), "c", "--batch-rows"],
        vec!["import", s(&source), "c", "--id", "column"],
        vec!["import", s(&source), "c", "--delimiter", "ab"],
        vec!["import", s(&source), "c", "--types", "a:int"],
    ] {
        let out = driply(&[], &db, &args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(stderr(&out).contains("usage: driply"), "{args:?}");
    }
    assert!(!db.exists(), "usage errors must not create the database");
    let out = driply(&[], &db, &["import", "--help"]);
    assert!(out.status.success() && String::from_utf8_lossy(&out.stdout).contains("--conflict"));

    // The quota: a clean error, whole batches kept, and a larger quota finishes the job.
    let out = driply(&[], &db, &["import", s(&source), "c", "--batch-rows", "100", "--quota-bytes", "50000"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).starts_with("error: quota_exhausted: "), "{}", stderr(&out));
    let committed = report(&out)["rows_read"].as_u64().unwrap();
    assert!(committed > 0 && committed < 500 && committed.is_multiple_of(100), "{committed}");
    let out = driply(&[], &db, &["import", s(&source), "c", "--batch-rows", "100", "--quota-bytes", "5000000"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(report(&out)["resumed_after_row"], committed);
    assert_eq!(report(&out)["verification"]["ok"], true);

    // Files that must not be mixed up.
    let out = driply(&[], &db, &["import", s(&db), "self", "--format", "jsonl"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("same file"));
    let out = driply(&[], &db, &["import", s(&source), "c2", "--rejects", s(&db)]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("same file"));
    let out = driply(&[], &db, &["import", s(&source), "c2", "--rejects", s(&source)]);
    assert_eq!(out.status.code(), Some(1));
    // Sources that are not there or not files, and names that are not collections.
    for (src, collection) in
        [(s(&dir.0), "c3"), ("no-such-file.csv", "c3"), (s(&source), "../c3"), (s(&source), "_import")]
    {
        let out = driply(&[], &db, &["import", src, collection, "--format", "jsonl"]);
        assert_eq!(out.status.code(), Some(1), "{src} {collection}");
        assert!(stderr(&out).starts_with("error: "), "{src} {collection}");
    }
    assert_eq!(report(&driply(&[], &db, &["info"]))["collections"], serde_json::json!(["_import", "c"]));
    assert_eq!(std::fs::read_to_string(&source).unwrap().lines().count(), 500, "the source is never written to");
}
