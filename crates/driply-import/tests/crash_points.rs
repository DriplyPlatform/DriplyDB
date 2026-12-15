//! An import that dies at every possible storage step must resume to exactly the
//! result of an uninterrupted import (DRIP-018 "interrupted import").
//!
//! A wrapper around a real backend counts writes and commits and "kills the process"
//! at a chosen one: from then on every storage call fails, as if the process were
//! gone. Three kinds of death are tried: just before a commit becomes durable, just
//! after it became durable (the importer never learns that it succeeded), and in the
//! middle of a batch. After each, the database is reopened normally and must hold a
//! whole number of batches that matches its checkpoint; the same import is then run
//! again and must finish with the same records, the same checksum, and every rejected
//! row listed exactly once in the rejects file.
//!
//! This kills at the storage trait. It complements the CLI tests that kill the real
//! process at arbitrary moments; neither simulates power loss.

mod common;

use common::{dump, Dir};
use driply_core::{BackendKind, Db, Error, Options, Result, Value};
use driply_import::{import, ImportOptions, JOBS_COLLECTION};
use driply_storage::{open_backend, Backend, BackendOptions, KvRead, KvWrite};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Death {
    BeforeCommit(usize),
    AfterCommit(usize),
    AtPut(usize),
}

struct Plan {
    death: Death,
    dead: AtomicBool,
    commits: AtomicUsize,
    puts: AtomicUsize,
}

impl Plan {
    fn check(&self) -> Result<()> {
        if self.dead.load(Ordering::SeqCst) {
            return Err(Error::Io("the process is dead".into()));
        }
        Ok(())
    }
    fn die(&self) -> Error {
        self.dead.store(true, Ordering::SeqCst);
        Error::Io("the process died here".into())
    }
}

struct Mortal {
    inner: Box<dyn Backend>,
    plan: Arc<Plan>,
}

struct MortalWrite<'a> {
    inner: Box<dyn KvWrite + 'a>,
    plan: Arc<Plan>,
}

impl Backend for Mortal {
    fn kind(&self) -> BackendKind {
        self.inner.kind()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        self.plan.check()?;
        self.inner.read()
    }
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        self.plan.check()?;
        Ok(Box::new(MortalWrite { inner: self.inner.write()?, plan: self.plan.clone() }))
    }
    fn disk_bytes(&self) -> Result<u64> {
        self.inner.disk_bytes()
    }
}

impl KvRead for MortalWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.plan.check()?;
        self.inner.get(key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.plan.check()?;
        self.inner.scan(start, end, limit, reverse)
    }
}

impl KvWrite for MortalWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.plan.check()?;
        let n = self.plan.puts.fetch_add(1, Ordering::SeqCst) + 1;
        if self.plan.death == Death::AtPut(n) {
            return Err(self.plan.die());
        }
        self.inner.put(key, value)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.plan.check()?;
        self.inner.delete(key)
    }
    fn commit(self: Box<Self>) -> Result<()> {
        let this = *self;
        this.plan.check()?;
        let n = this.plan.commits.fetch_add(1, Ordering::SeqCst) + 1;
        if this.plan.death == Death::BeforeCommit(n) {
            return Err(this.plan.die()); // `inner` is dropped: nothing becomes durable
        }
        this.inner.commit()?;
        if this.plan.death == Death::AfterCommit(n) {
            return Err(this.plan.die()); // durable, but the importer is told it failed
        }
        Ok(())
    }
}

const ROWS: u64 = 230;
const BATCH: usize = 40;

/// 230 rows; every 23rd is unusable (10 rejects), so the rejects file is exercised too.
fn source_text() -> String {
    (1..=ROWS)
        .map(|i| if i % 23 == 0 { format!("{{\"n\":{i}}}\n") } else { format!("{{\"id\":\"k{i:04}\",\"n\":{i}}}\n") })
        .collect()
}

fn reject_rows(path: &Path) -> Vec<u64> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .skip(1) // the header line
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["row"].as_u64().unwrap())
        .collect()
}

/// Run the import on a backend that dies as planned. Returns whether it died, and how
/// many commits and puts it had made.
fn run_mortal(path: &Path, backend: BackendKind, opts: &ImportOptions, death: Death) -> (bool, usize, usize) {
    let plan =
        Arc::new(Plan { death, dead: AtomicBool::new(false), commits: AtomicUsize::new(0), puts: AtomicUsize::new(0) });
    let inner = open_backend(backend, path, BackendOptions::default()).unwrap();
    let db = Db::with_backend(Box::new(Mortal { inner, plan: plan.clone() }), &Options::default()).unwrap();
    let outcome = import(&db, opts, &mut |_| {});
    let died = plan.dead.load(Ordering::SeqCst);
    assert_eq!(outcome.is_err(), died, "{death:?}: the import must fail exactly when storage died");
    (died, plan.commits.load(Ordering::SeqCst), plan.puts.load(Ordering::SeqCst))
}

fn crash_everywhere(backend: BackendKind) {
    let dir = Dir::new(&format!("crash-{}", backend.as_str()));
    let source = dir.write("in.jsonl", source_text());
    let options = |rejects: &Path| {
        let mut o = ImportOptions::new(&source, "data");
        o.batch_rows = BATCH;
        o.max_errors = 100;
        o.rejects_file = Some(rejects.to_path_buf());
        o
    };

    // The uninterrupted result, and how many storage steps it takes.
    let whole_path = dir.path("whole.drip");
    drop(Db::open(&whole_path, Options { backend, ..Default::default() }).unwrap());
    let whole_rejects = dir.path("whole-rejects.jsonl");
    let (died, commits, puts) = run_mortal(&whole_path, backend, &options(&whole_rejects), Death::AtPut(usize::MAX));
    assert!(!died);
    let whole = Db::open(&whole_path, Options::default()).unwrap();
    let expected = dump(&whole, "data");
    let expected_rejects = reject_rows(&whole_rejects);
    assert_eq!((expected.len(), expected_rejects.len()), (220, 10));
    assert!(commits >= 7, "six batches and the final checkpoint: {commits}");

    let mut deaths: Vec<Death> = (1..=commits).flat_map(|n| [Death::BeforeCommit(n), Death::AfterCommit(n)]).collect();
    // Every put would take long with real fsyncs; take every 7th, plus the first and last few.
    deaths.extend((1..=puts).filter(|n| n % 7 == 0 || *n <= 3 || *n + 3 > puts).map(Death::AtPut));
    eprintln!("{}: {} crash points ({commits} commits, {puts} writes)", backend.as_str(), deaths.len());
    let mut resumed_midway = 0;
    for (case, death) in deaths.iter().enumerate() {
        let what = format!("{} {death:?}", backend.as_str());
        let path = dir.path(&format!("case-{case}.drip"));
        let rejects = dir.path(&format!("case-{case}-rejects.jsonl"));
        let opts = options(&rejects);
        drop(Db::open(&path, Options { backend, ..Default::default() }).unwrap());
        let (died, _, _) = run_mortal(&path, backend, &opts, *death);
        assert!(died, "{what}");

        // What survived: a whole number of batches, exactly what the checkpoint says.
        let db = Db::open(&path, Options::default()).unwrap();
        let stored = dump(&db, "data");
        let committed = match db.get(JOBS_COLLECTION, "data").unwrap() {
            Some(checkpoint) => {
                let field = |name: &str| checkpoint.value.get(name).and_then(Value::as_int).unwrap() as u64;
                assert_eq!(stored.len() as u64, field("inserted"), "{what}");
                assert_eq!(field("inserted") + field("rejected"), field("rows_read"), "{what}");
                field("rows_read")
            }
            None => 0,
        };
        assert!(committed % BATCH as u64 == 0 || committed == ROWS, "{what}: {committed} rows is not whole batches");
        let usable_before = |n: u64| (n - n / 23) as usize;
        assert_eq!(stored, expected[..usable_before(committed)], "{what}: not a gap-free prefix");
        resumed_midway += u32::from(committed > 0 && committed < ROWS);

        // The same import again finishes the job.
        let report = import(&db, &opts, &mut |_| {}).unwrap_or_else(|f| panic!("{what}: resume failed: {}", f.error));
        assert!(matches!(report.status, "complete" | "already_complete"), "{what}");
        assert_eq!((report.rows_read, report.inserted, report.rejected), (ROWS, 220, 10), "{what}");
        if report.status == "complete" {
            assert!(report.verification.as_ref().unwrap().ok, "{what}");
        }
        assert_eq!(dump(&db, "data"), expected, "{what}");
        assert!(
            dump(&db, "data").iter().all(|(id, _)| db.get("data", id).unwrap().unwrap().version == 1),
            "{what}: a row was written twice"
        );
        assert_eq!(reject_rows(&rejects), expected_rejects, "{what}: rejects file");
        drop(db);
        let _ = std::fs::remove_file(&path);
    }
    assert!(resumed_midway > 10, "the deaths must land in the middle of the import: {resumed_midway}");
}

#[test]
fn dying_at_any_storage_step_resumes_to_the_same_result_redb() {
    crash_everywhere(BackendKind::Redb);
}

#[test]
fn dying_at_any_storage_step_resumes_to_the_same_result_sqlite() {
    crash_everywhere(BackendKind::Sqlite);
}

#[test]
fn dying_at_any_storage_step_resumes_to_the_same_result_lmdb() {
    crash_everywhere(BackendKind::Lmdb);
}
