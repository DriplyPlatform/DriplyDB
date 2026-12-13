//! Golden database files (DRIP-002, DRIP-010 format freeze).
//!
//! `tests/fixtures/` holds one real database file per backend, written by format
//! version 1 and committed. Every build must open them (never modifying the
//! committed copy) and read back exactly what was written. If this fails after a
//! change, the on-disk format or a backend's file layout changed: write a
//! migration and add a new fixture generation. Do not regenerate the old ones.
//!
//! To create fixtures for a NEW format version (never overwrite an existing one):
//!   cargo test -p driply-core --test golden --all-features -- --ignored write_fixtures

use driply_core::{BackendKind, Db, Options, Read, StateRead, StreamRead, TaskStatus, Value};
use std::path::{Path, PathBuf};

/// Fixture generation name. A new on-disk format gets a new one.
const GENERATION: &str = "v1";

fn fixture(kind: BackendKind) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(format!("{GENERATION}-{}.drip", kind.as_str()))
}

fn big_doc() -> Value {
    Value::map([
        ("name", Value::Str("Zoë ☃ 日本語".into())),
        ("neg", Value::Int(i64::MIN)),
        ("pi", Value::Float(std::f64::consts::PI)),
        ("flag", Value::Bool(true)),
        ("nothing", Value::Null),
        ("blob", Value::Bytes((0..=255u8).collect())),
        ("list", Value::List(vec![Value::Int(1), Value::Str("two".into()), Value::List(vec![Value::Null])])),
        ("nested", Value::map([("deep", Value::map([("er", Value::Int(3))]))])),
    ])
}

/// The exact sequence of operations that produced the fixtures.
fn write_script(db: &Db) {
    db.put("people", "ada", &Value::map([("born", Value::Int(1815))])).unwrap();
    db.put("people", "ada", &Value::map([("born", Value::Int(1815)), ("field", Value::from("math"))])).unwrap();
    db.put("people", "grace", &Value::map([("born", Value::Int(1906))])).unwrap();
    db.put("people", "temp", &Value::from("to be deleted")).unwrap();
    db.delete("people", "temp").unwrap();
    db.put("docs", "everything", &big_doc()).unwrap();
    db.put("docs", "keys/with/slashes and spaces", &Value::Int(7)).unwrap();

    assert_eq!(db.checkpoint("planner", 0, &Value::from("step-1")).unwrap(), 1);
    assert_eq!(db.checkpoint("planner", 1, &Value::from("step-2")).unwrap(), 2);

    db.update(|tx| {
        tx.append("audit", "e1", &Value::from("first"))?;
        tx.append("audit", "e2", &Value::map([("n", Value::Int(2))]))?;
        tx.append("audit", "e3", &Value::from("third"))?;
        tx.ack("audit", "reader", 2)?;
        tx.task_create("job-1", &Value::from("do the thing"))?;
        tx.task_lease("job-1", "worker-a", 60_000, 1_000, &Value::from("about to run"))?;
        tx.task_finish("job-1", 1, TaskStatus::Completed, &Value::from("done"))?;
        tx.task_create("job-2", &Value::Null)?;
        Ok(())
    })
    .unwrap();
}

/// What every build must read back from a fixture.
fn check_contents(db: &Db, kind: BackendKind) {
    let ada = db.get("people", "ada").unwrap().unwrap();
    assert_eq!(ada.version, 2);
    assert_eq!(ada.value, Value::map([("born", Value::Int(1815)), ("field", Value::from("math"))]));
    assert_eq!(db.get("people", "grace").unwrap().unwrap().version, 1);
    assert_eq!(db.get("people", "temp").unwrap(), None, "deleted record must stay deleted");
    assert_eq!(db.get("docs", "everything").unwrap().unwrap().value, big_doc());
    assert_eq!(db.get("docs", "keys/with/slashes and spaces").unwrap().unwrap().value, Value::Int(7));

    let r = db.read().unwrap();
    let people: Vec<_> = r.scan("people", None, 10).unwrap().into_iter().map(|x| x.id).collect();
    assert_eq!(people, ["ada", "grace"]);

    let cp = r.checkpoint_get("planner").unwrap().unwrap();
    assert_eq!((cp.version, cp.payload), (2, Value::from("step-2")));

    let events = r.events("audit", 0, 10).unwrap();
    let seen: Vec<_> = events.iter().map(|e| (e.seq, e.event_id.as_str())).collect();
    assert_eq!(seen, [(1, "e1"), (2, "e2"), (3, "e3")]);
    assert_eq!(events[1].payload, Value::map([("n", Value::Int(2))]));
    assert_eq!(r.stream_head("audit").unwrap(), 3);
    assert_eq!(r.consumer_offset("audit", "reader").unwrap(), 2);

    let job = r.task("job-1").unwrap().unwrap();
    assert_eq!(job.status, TaskStatus::Completed);
    assert_eq!((job.fencing_token, job.owner.as_deref()), (1, Some("worker-a")));
    assert_eq!(
        (job.payload, job.intent, job.outcome),
        (Value::from("do the thing"), Value::from("about to run"), Value::from("done"))
    );
    assert_eq!(r.task("job-2").unwrap().unwrap().status, TaskStatus::Pending);

    let info = db.info().unwrap();
    assert_eq!(info.format_version, 1);
    assert_eq!(info.backend, kind.as_str());
    assert_eq!(info.collections, ["docs", "people"]);
    assert_eq!(info.streams, ["audit"]);
    assert!(info.logical_bytes > 0);
}

struct Scratch(PathBuf, BackendKind);
impl Scratch {
    /// A private copy, so opening (which may write) never touches the committed file.
    fn copy_of(kind: BackendKind) -> Scratch {
        let src = fixture(kind);
        assert!(src.exists(), "missing golden fixture {}: it must be committed with the repository", src.display());
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dst = std::env::temp_dir().join(format!("driply-golden-{}-{n}-{}.drip", std::process::id(), kind.as_str()));
        let s = Scratch(dst, kind);
        s.clean();
        std::fs::copy(&src, &s.0).unwrap();
        s
    }
    fn clean(&self) {
        let _ = std::fs::remove_file(&self.0);
        for side in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(side);
        }
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        self.clean();
    }
}

fn open_fixture_and_check(kind: BackendKind) {
    let scratch = Scratch::copy_of(kind);
    // `backend` is deliberately the wrong engine: an existing file must open with
    // the engine that wrote it, detected from its header.
    let wrong = BackendKind::available().into_iter().find(|k| *k != kind).unwrap_or(kind);
    let opts = Options { create: false, backend: wrong, max_size_bytes: 256 * 1024 * 1024, ..Options::default() };
    {
        let db = Db::open(&scratch.0, opts.clone()).expect("a fixture written by format v1 must open");
        assert_eq!(db.backend_kind(), kind);
        check_contents(&db, kind);
    }
    // Reopening after the first open (which may have written) still reads the same.
    let db = Db::open(&scratch.0, opts).unwrap();
    check_contents(&db, kind);
}

#[test]
fn v1_redb_fixture_opens() {
    open_fixture_and_check(BackendKind::Redb);
}

#[cfg(feature = "sqlite")]
#[test]
fn v1_sqlite_fixture_opens() {
    open_fixture_and_check(BackendKind::Sqlite);
}

#[cfg(feature = "lmdb")]
#[test]
fn v1_lmdb_fixture_opens() {
    open_fixture_and_check(BackendKind::Lmdb);
}

#[test]
fn a_fixture_with_a_flipped_header_byte_is_rejected_not_misread() {
    let scratch = Scratch::copy_of(BackendKind::Redb);
    let mut bytes = std::fs::read(&scratch.0).unwrap();
    bytes[0] ^= 0xFF; // the first byte of the redb magic number
    std::fs::write(&scratch.0, bytes).unwrap();
    let err = Db::open(&scratch.0, Options { create: false, ..Options::default() }).err().expect("must not open");
    assert_eq!(err.code(), "corruption");
}

/// Writes a fresh fixture for every available backend. Refuses to overwrite.
#[test]
#[ignore = "run only to create fixtures for a new format generation"]
fn write_fixtures() {
    for kind in BackendKind::available() {
        let path = fixture(kind);
        assert!(!path.exists(), "{} exists; fixtures are frozen. Use a new GENERATION.", path.display());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        {
            let db =
                Db::open(&path, Options { backend: kind, max_size_bytes: 256 * 1024 * 1024, ..Options::default() })
                    .unwrap();
            write_script(&db);
            check_contents(&db, kind);
        }
        for side in kind.sidecar_files(&path) {
            let _ = std::fs::remove_file(side); // keep only the main file
        }
        println!("wrote {} ({} bytes)", path.display(), std::fs::metadata(&path).unwrap().len());
    }
}
