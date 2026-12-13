//! Fault injection at commit boundaries (DRIP-003, DRIP-002).
//!
//! A wrapper around a real backend fails operations on demand, so we can check what
//! callers can rely on when storage misbehaves:
//!   * a commit that fails leaves no trace (records, events, catalog names, quota);
//!   * a failure partway through a transaction leaves no partial writes;
//!   * a failed transaction never leaks its writer slot;
//!   * a commit that LANDS but whose acknowledgement is lost (the outcome is
//!     unknown to the caller) can be retried safely with the idempotent operations;
//!   * read failures come back as errors, not panics.
//!
//! This injects failures at the storage trait. It does not simulate power loss or a
//! torn write inside an engine; that needs real hardware (see the plan).

use driply_core::{BackendKind, Db, Error, Options, Result, StateRead, StreamRead, TaskStatus, Value};
use driply_storage::{open_backend, Backend, BackendOptions, KvRead, KvWrite};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// What to break. Shared between the test and the wrapper; nothing is armed until a
/// test says so, so opening the database is unaffected.
#[derive(Default)]
struct Plan {
    /// Fail the commit before anything becomes durable.
    fail_commit_before: AtomicBool,
    /// Make the commit durable, then report failure (acknowledgement lost).
    fail_commit_after: AtomicBool,
    /// Fail the Nth `put` (1-based) of a write transaction; 0 = never.
    fail_put_number: AtomicUsize,
    /// Fail every `read()` snapshot.
    fail_reads: AtomicBool,
    commits_seen: AtomicUsize,
}

fn injected(what: &str) -> Error {
    Error::Io(format!("injected fault: {what}"))
}

struct Faulty {
    inner: Box<dyn Backend>,
    plan: Arc<Plan>,
}

struct FaultyWrite<'a> {
    inner: Box<dyn KvWrite + 'a>,
    plan: Arc<Plan>,
    puts: usize,
}

impl Backend for Faulty {
    fn kind(&self) -> BackendKind {
        self.inner.kind()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        if self.plan.fail_reads.load(Ordering::SeqCst) {
            return Err(injected("read"));
        }
        self.inner.read()
    }
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        Ok(Box::new(FaultyWrite { inner: self.inner.write()?, plan: self.plan.clone(), puts: 0 }))
    }
    fn disk_bytes(&self) -> Result<u64> {
        self.inner.disk_bytes()
    }
}

impl KvRead for FaultyWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.inner.scan(start, end, limit, reverse)
    }
}

impl KvWrite for FaultyWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.puts += 1;
        if self.plan.fail_put_number.load(Ordering::SeqCst) == self.puts {
            return Err(injected("put"));
        }
        self.inner.put(key, value)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.inner.delete(key)
    }
    fn commit(self: Box<Self>) -> Result<()> {
        let this = *self;
        this.plan.commits_seen.fetch_add(1, Ordering::SeqCst);
        if this.plan.fail_commit_before.load(Ordering::SeqCst) {
            return Err(injected("commit before durability")); // inner dropped: discarded
        }
        this.inner.commit()?;
        if this.plan.fail_commit_after.load(Ordering::SeqCst) {
            return Err(injected("acknowledgement lost after commit"));
        }
        Ok(())
    }
}

/// Deletes the database files when dropped. Declared after `db` in `Fixture`, so the
/// database is released first (fields drop in declaration order).
struct Files(PathBuf, BackendKind);

impl Files {
    fn clean(&self) {
        let _ = std::fs::remove_file(&self.0);
        for side in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(side);
        }
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        self.clean();
    }
}

struct Fixture {
    db: Db,
    plan: Arc<Plan>,
    _files: Files,
}

impl Fixture {
    fn new(kind: BackendKind, name: &str, quota: Option<u64>, max_pending_writers: usize) -> Fixture {
        static N: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "driply-fault-{}-{}-{}-{name}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let files = Files(path.clone(), kind);
        files.clean();
        let options = Options {
            backend: kind,
            quota_bytes: quota,
            max_pending_writers,
            max_size_bytes: 256 * 1024 * 1024,
            ..Options::default()
        };
        let real = open_backend(
            kind,
            &path,
            BackendOptions {
                create: true,
                max_pending_writers,
                max_size_bytes: options.max_size_bytes,
                ..BackendOptions::default()
            },
        )
        .unwrap();
        let plan = Arc::new(Plan::default());
        let db = Db::with_backend(Box::new(Faulty { inner: real, plan: plan.clone() }), &options).unwrap();
        Fixture { db, plan, _files: files }
    }
    fn disarm(&self) {
        self.plan.fail_commit_before.store(false, Ordering::SeqCst);
        self.plan.fail_commit_after.store(false, Ordering::SeqCst);
        self.plan.fail_put_number.store(0, Ordering::SeqCst);
        self.plan.fail_reads.store(false, Ordering::SeqCst);
    }
}

fn doc(n: i64) -> Value {
    Value::map([("n", Value::Int(n))])
}

/// A transaction touching every kind of state: records in a new collection, a new
/// stream, an agent checkpoint and a task.
fn write_everything(db: &Db) -> Result<u64> {
    db.update(|tx| {
        tx.put("fresh_collection", "r1", &doc(1))?;
        tx.put("fresh_collection", "r2", &doc(2))?;
        let seq = tx.append("fresh_stream", "evt-1", &Value::from("hello"))?.seq;
        tx.checkpoint("fresh_agent", 0, &Value::from("cp"))?;
        tx.task_create("fresh_task", &Value::from("work"))?;
        Ok(seq)
    })
}

/// Everything a failed transaction might have leaked, as one comparable value.
fn observable_state(db: &Db) -> (u64, Vec<String>, Vec<String>, Option<u64>, u64, bool, bool) {
    let info = db.info().unwrap();
    let r = db.read().unwrap();
    (
        info.logical_bytes,
        info.collections,
        info.streams,
        db.get("fresh_collection", "r1").unwrap().map(|x| x.version),
        r.stream_head("fresh_stream").unwrap(),
        r.checkpoint_get("fresh_agent").unwrap().is_some(),
        r.task("fresh_task").unwrap().is_some(),
    )
}

fn each_backend(test: impl Fn(BackendKind)) {
    for kind in BackendKind::available() {
        test(kind);
    }
}

#[test]
fn failed_commit_leaves_no_trace_and_the_same_work_succeeds_afterwards() {
    each_backend(|kind| {
        let f = Fixture::new(kind, "commit-before", None, 64);
        f.db.put("base", "x", &doc(0)).unwrap();
        let before = observable_state(&f.db);

        f.plan.fail_commit_before.store(true, Ordering::SeqCst);
        let err = write_everything(&f.db).unwrap_err();
        assert_eq!(err.code(), "io", "{kind:?}");
        f.disarm();

        assert_eq!(observable_state(&f.db), before, "{kind:?}: a failed commit changed visible state");
        // No leftover sequence numbers, catalog ids or versions: identical work now
        // yields exactly what it would have on a clean database.
        assert_eq!(write_everything(&f.db).unwrap(), 1, "{kind:?}: event sequence skipped after a failed commit");
        let r = f.db.read().unwrap();
        assert_eq!(f.db.get("fresh_collection", "r1").unwrap().unwrap().version, 1);
        assert_eq!(r.stream_head("fresh_stream").unwrap(), 1);
        assert_eq!(r.checkpoint_get("fresh_agent").unwrap().unwrap().version, 1);
        assert_eq!(r.task("fresh_task").unwrap().unwrap().status, TaskStatus::Pending);
    });
}

#[test]
fn failure_partway_through_a_transaction_leaves_no_partial_writes() {
    each_backend(|kind| {
        let mut injected_failures = 0;
        for nth_put in 1..=6 {
            let f = Fixture::new(kind, "mid-txn", None, 64);
            f.db.put("base", "x", &doc(0)).unwrap();
            let before = observable_state(&f.db);
            f.plan.fail_put_number.store(nth_put, Ordering::SeqCst);
            let result = write_everything(&f.db);
            f.disarm();
            if result.is_ok() {
                continue; // fewer than nth_put writes in this transaction; nothing was injected
            }
            injected_failures += 1;
            assert_eq!(observable_state(&f.db), before, "{kind:?}: put #{nth_put} failed but state changed");
            assert!(write_everything(&f.db).is_ok(), "{kind:?}: database unusable after a mid-transaction failure");
        }
        assert!(
            injected_failures >= 5,
            "{kind:?}: only {injected_failures} failures were injected; the test is not exercising anything"
        );
    });
}

#[test]
fn failed_commits_do_not_consume_quota() {
    each_backend(|kind| {
        // Room for about two copies of the payload, not three.
        let f = Fixture::new(kind, "quota", Some(1_500), 64);
        let payload = Value::Bytes(vec![7u8; 500]);
        f.plan.fail_commit_before.store(true, Ordering::SeqCst);
        for i in 0..20 {
            assert!(f.db.put("q", &format!("k{i}"), &payload).is_err());
        }
        f.disarm();
        // Twenty failed attempts would have exhausted the quota if they were charged.
        f.db.put("q", "a", &payload).expect("quota was leaked by failed commits");
        f.db.put("q", "b", &payload).expect("quota was leaked by failed commits");
    });
}

#[test]
fn failed_transactions_release_the_writer_slot() {
    each_backend(|kind| {
        // Admission allows 2 writers; 30 failures in a row must not use up the slots.
        let f = Fixture::new(kind, "slots", None, 2);
        f.plan.fail_commit_before.store(true, Ordering::SeqCst);
        for _ in 0..30 {
            assert!(f.db.put("s", "k", &doc(1)).is_err());
        }
        f.disarm();
        f.db.put("s", "k", &doc(1)).expect("writer slot leaked by a failed commit");
        // A closure that returns an error before commit must release it too.
        for _ in 0..30 {
            let r: Result<()> = f.db.update(|_tx| Err(Error::invalid("caller gave up")));
            assert_eq!(r.unwrap_err().code(), "invalid_input");
        }
        f.db.put("s", "k2", &doc(2)).expect("writer slot leaked by an aborted transaction");
    });
}

#[test]
fn lost_acknowledgement_is_safe_to_retry_with_idempotent_operations() {
    each_backend(|kind| {
        let f = Fixture::new(kind, "lost-ack", None, 64);
        f.plan.fail_commit_after.store(true, Ordering::SeqCst);

        // The caller sees an error, but the commit is durable. This is the case an
        // application cannot distinguish from a failed commit.
        let appended = f.db.append("events", "evt-42", &Value::from("payload"));
        assert_eq!(appended.unwrap_err().code(), "io");
        let cp = f.db.checkpoint("agent", 0, &Value::from("state-1"));
        assert_eq!(cp.unwrap_err().code(), "io");
        f.disarm();

        // Retrying the append with the same event id is recognised, not applied twice.
        let retry = f.db.append("events", "evt-42", &Value::from("payload")).unwrap();
        assert!(retry.duplicate, "{kind:?}: retry after a lost acknowledgement created a second event");
        assert_eq!(retry.seq, 1);
        assert_eq!(f.db.read().unwrap().stream_head("events").unwrap(), 1);

        // The compare-and-set retry is refused, which tells the caller its first
        // attempt landed: it must re-read the checkpoint rather than apply it twice.
        let again = f.db.checkpoint("agent", 0, &Value::from("state-1"));
        assert_eq!(again.unwrap_err().code(), "conflict", "{kind:?}");
        let stored = f.db.read().unwrap().checkpoint_get("agent").unwrap().unwrap();
        assert_eq!((stored.version, stored.payload), (1, Value::from("state-1")));
    });
}

#[test]
fn read_failures_are_errors_not_panics_and_do_not_poison_the_database() {
    each_backend(|kind| {
        let f = Fixture::new(kind, "reads", None, 64);
        f.db.put("c", "a", &doc(1)).unwrap();
        f.plan.fail_reads.store(true, Ordering::SeqCst);
        assert_eq!(f.db.get("c", "a").unwrap_err().code(), "io");
        assert_eq!(f.db.info().unwrap_err().code(), "io");
        assert!(f.db.read().is_err());
        f.disarm();
        assert_eq!(f.db.get("c", "a").unwrap().unwrap().value, doc(1));
    });
}

#[test]
fn the_harness_itself_is_live() {
    // Guards against a silently inert fault plan: injected failures must reach commit.
    each_backend(|kind| {
        let f = Fixture::new(kind, "live", None, 64);
        let before = f.plan.commits_seen.load(Ordering::SeqCst);
        f.db.put("c", "a", &doc(1)).unwrap();
        assert_eq!(f.plan.commits_seen.load(Ordering::SeqCst), before + 1);
    });
}
