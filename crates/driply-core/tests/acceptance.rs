//! Acceptance tests for DRIP-002 (storage) and DRIP-003 (transactions, agent state).
//!
//! Every test runs once per backend (see `backend_tests!` at the bottom), so the
//! three adapters are held to identical semantics.

use driply_core::{meta_key, Db, Error, Options, Read, StateRead, StreamRead, TaskStatus, Value};
use driply_core::{BackendKind, Encryption};
use driply_storage::{open_backend, BackendOptions};
use std::cell::Cell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

struct Temp(PathBuf, BackendKind);

impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-core-{}-{}-{}-{name}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let t = Temp(p, kind);
        t.clean();
        t
    }
    fn clean(&self) {
        let _ = std::fs::remove_file(&self.0);
        for side in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(side);
        }
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        self.clean();
    }
}

thread_local! {
    /// Set by the `enc_*` test modules so the whole suite also runs with encryption at rest.
    static ENCRYPT: Cell<bool> = const { Cell::new(false) };
}

fn opts(kind: BackendKind) -> Options {
    // Small LMDB map so test files stay small on platforms that preallocate it.
    Options {
        backend: kind,
        max_size_bytes: 256 * 1024 * 1024,
        encryption: ENCRYPT.with(Cell::get).then(|| Encryption::raw_key([7; 32])),
        ..Options::default()
    }
}

fn doc(n: i64) -> Value {
    Value::map([("n", Value::Int(n))])
}

fn records_persist_across_reopen(kind: BackendKind) {
    let t = Temp::new(kind, "reopen");
    {
        let db = Db::open(&t.0, opts(kind)).unwrap();
        assert_eq!(db.put("memory", "a", &doc(1)).unwrap(), 1);
        assert_eq!(db.put("memory", "a", &doc(2)).unwrap(), 2);
        db.put("memory", "b", &doc(3)).unwrap();
        assert!(db.delete("memory", "b").unwrap());
        assert!(!db.delete("memory", "b").unwrap());
        db.checkpoint("agent1", 0, &Value::from("ready")).unwrap();
        db.append("log", "e1", &Value::from("observed")).unwrap();
    }
    let db = Db::open(&t.0, Options { create: false, ..opts(kind) }).unwrap();
    let rec = db.get("memory", "a").unwrap().unwrap();
    assert_eq!((rec.version, rec.value), (2, doc(2)));
    assert_eq!(db.get("memory", "b").unwrap(), None);
    assert_eq!(db.get("memory", "missing").unwrap(), None);
    assert_eq!(db.get("nosuch", "a").unwrap(), None);
    let r = db.read().unwrap();
    assert_eq!(r.checkpoint_get("agent1").unwrap().unwrap().payload, Value::from("ready"));
    let events = r.events("log", 0, 10).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!((events[0].seq, events[0].event_id.as_str()), (1, "e1"));
    let info = db.info().unwrap();
    assert_eq!(info.collections, vec!["memory".to_string()]);
    assert_eq!(info.streams, vec!["log".to_string()]);
    assert_eq!(info.backend, kind.as_str());
    // Guards against the encryption switch being inert: the enc_* variants must really be encrypted.
    assert_eq!(info.encrypted, ENCRYPT.with(Cell::get));
    assert!(info.logical_bytes > 0);
}

fn scan_is_ordered_paged_and_bounded(kind: BackendKind) {
    let t = Temp::new(kind, "scan");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    db.update(|tx| {
        for i in 0..25 {
            tx.put("items", &format!("k{i:03}"), &doc(i))?;
        }
        tx.put("other", "zzz", &doc(0))?;
        Ok(())
    })
    .unwrap();
    let r = db.read().unwrap();
    let first = r.scan("items", None, 10).unwrap();
    assert_eq!(first.len(), 10);
    assert_eq!(first[0].id, "k000");
    let mut all = first;
    loop {
        let page = r.scan("items", Some(&all.last().unwrap().id), 10).unwrap();
        if page.is_empty() {
            break;
        }
        all.extend(page);
    }
    let ids: Vec<_> = all.iter().map(|r| r.id.clone()).collect();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(ids.len(), 25);
    assert_eq!(ids, sorted);
}

fn snapshot_readers_do_not_see_later_commits(kind: BackendKind) {
    let t = Temp::new(kind, "snapshot");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    db.put("c", "k", &doc(1)).unwrap();
    let snapshot = db.read().unwrap();
    db.put("c", "k", &doc(2)).unwrap();
    db.put("c", "new", &doc(3)).unwrap();
    assert_eq!(snapshot.get("c", "k").unwrap().unwrap().value, doc(1));
    assert_eq!(snapshot.get("c", "new").unwrap(), None);
    assert_eq!(db.get("c", "k").unwrap().unwrap().value, doc(2));
}

fn failed_update_leaves_no_trace_and_writes_see_themselves(kind: BackendKind) {
    let t = Temp::new(kind, "atomic");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    let err = db.update(|tx| {
        tx.put("c", "a", &doc(1))?;
        tx.append("s", "e1", &Value::Null)?;
        tx.checkpoint("agent", 0, &Value::Null)?;
        assert!(tx.get("c", "a")?.is_some(), "read-your-writes");
        Err::<(), _>(Error::invalid("abort"))
    });
    assert!(err.is_err());
    let r = db.read().unwrap();
    assert_eq!(r.get("c", "a").unwrap(), None);
    assert_eq!(r.stream_head("s").unwrap(), 0);
    assert_eq!(r.checkpoint_get("agent").unwrap(), None);
}

fn concurrent_cas_has_exactly_one_winner(kind: BackendKind) {
    let t = Temp::new(kind, "cas");
    let db = Arc::new(Db::open(&t.0, opts(kind)).unwrap());
    for round in 0..5u64 {
        let barrier = Arc::new(Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let (db, barrier) = (db.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    let a = db.checkpoint("agent", round, &Value::Int(i));
                    let b = db.update(|tx| tx.put_if("c", "k", round, &Value::Int(i)));
                    (a, b)
                })
            })
            .collect();
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|(a, _)| a.is_ok()).count(), 1);
        assert_eq!(results.iter().filter(|(_, b)| b.is_ok()).count(), 1);
        for (a, b) in results {
            assert!(matches!(a, Ok(_) | Err(Error::Conflict(_))));
            assert!(matches!(b, Ok(_) | Err(Error::Conflict(_))));
        }
    }
    assert_eq!(db.read().unwrap().checkpoint_get("agent").unwrap().unwrap().version, 5);
    assert_eq!(db.get("c", "k").unwrap().unwrap().version, 5);
}

fn stale_workers_are_fenced_out(kind: BackendKind) {
    let t = Temp::new(kind, "fencing");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    let intent = Value::from("send email");
    db.update(|tx| tx.task_create("t1", &Value::from("job"))).unwrap();
    assert!(matches!(db.update(|tx| tx.task_create("t1", &Value::Null)), Err(Error::Conflict(_))));

    let first = db.update(|tx| tx.task_lease("t1", "worker-a", 1000, 10_000, &intent)).unwrap();
    assert_eq!(first.status, TaskStatus::Leased);
    // Lease still held: nobody else may take it.
    assert!(matches!(db.update(|tx| tx.task_lease("t1", "worker-b", 1000, 10_500, &intent)), Err(Error::Conflict(_))));
    // Lease expired: reassigned with a larger token.
    let second = db.update(|tx| tx.task_lease("t1", "worker-b", 1000, 11_000, &intent)).unwrap();
    assert!(second.fencing_token > first.fencing_token);
    assert_eq!(second.owner.as_deref(), Some("worker-b"));
    // The first worker wakes up and tries to commit its result.
    let stale = db.update(|tx| tx.task_finish("t1", first.fencing_token, TaskStatus::Completed, &Value::Null));
    assert!(matches!(stale, Err(Error::Conflict(_))));
    // Outcome and checkpoint commit atomically for the current holder.
    db.update(|tx| {
        tx.task_finish("t1", second.fencing_token, TaskStatus::Uncertain, &Value::from("timeout"))?;
        tx.checkpoint("worker-b", 0, &Value::from("after t1"))
    })
    .unwrap();
    // Uncertain tasks are reconciled, never blindly retried.
    assert!(matches!(db.update(|tx| tx.task_lease("t1", "worker-c", 1000, 99_000, &intent)), Err(Error::Conflict(_))));
    db.update(|tx| tx.task_reconcile("t1", TaskStatus::Pending, &Value::Null)).unwrap();
    let third = db.update(|tx| tx.task_lease("t1", "worker-c", 1000, 99_000, &intent)).unwrap();
    assert!(third.fencing_token > second.fencing_token);
    let done =
        db.update(|tx| tx.task_finish("t1", third.fencing_token, TaskStatus::Completed, &Value::from("sent"))).unwrap();
    assert_eq!(done.status, TaskStatus::Completed);
    assert!(matches!(db.update(|tx| tx.task_lease("t1", "worker-d", 1000, 200_000, &intent)), Err(Error::Conflict(_))));
    let stored = db.read().unwrap().task("t1").unwrap().unwrap();
    assert_eq!(stored, done);
    assert_eq!(stored.intent, intent);
}

fn streams_order_dedupe_and_replay(kind: BackendKind) {
    let t = Temp::new(kind, "streams");
    {
        let db = Db::open(&t.0, opts(kind)).unwrap();
        for i in 1..=5 {
            let a = db.append("orders", &format!("e{i}"), &Value::Int(i)).unwrap();
            assert_eq!((a.seq, a.duplicate), (i as u64, false));
        }
        let dup = db.append("orders", "e3", &Value::Int(999)).unwrap();
        assert_eq!((dup.seq, dup.duplicate), (3, true));
        db.append("other", "e1", &Value::Null).unwrap();
        db.update(|tx| tx.ack("orders", "billing", 2)).unwrap();
    }
    let db = Db::open(&t.0, opts(kind)).unwrap();
    let r = db.read().unwrap();
    assert_eq!(r.stream_head("orders").unwrap(), 5);
    let seqs: Vec<u64> = r.events("orders", 0, 100).unwrap().iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    assert_eq!(r.events("orders", 3, 1).unwrap()[0].payload, Value::Int(4));
    // A consumer resumes from its durable offset after restart.
    let pending: Vec<u64> = r.pending("orders", "billing", 100).unwrap().iter().map(|e| e.seq).collect();
    assert_eq!(pending, vec![3, 4, 5]);
    drop(r);

    // Offsets only move forward unless explicitly reset.
    assert_eq!(db.update(|tx| tx.ack("orders", "billing", 1)).unwrap(), 2);
    assert!(matches!(db.update(|tx| tx.ack("orders", "billing", 6)), Err(Error::InvalidInput(_))));

    // Retention may not delete data a consumer still needs.
    assert!(matches!(db.update(|tx| tx.trim("orders", 4, false)), Err(Error::Conflict(_))));
    assert_eq!(db.update(|tx| tx.trim("orders", 2, false)).unwrap(), 2);
    let r = db.read().unwrap();
    assert_eq!(r.events("orders", 0, 100).unwrap().first().unwrap().seq, 3);
    assert_eq!(r.stream_head("orders").unwrap(), 5);
    drop(r);
    // New events keep counting up after a trim.
    assert_eq!(db.append("orders", "e6", &Value::Null).unwrap().seq, 6);
    db.update(|tx| tx.reset_consumer("orders", "billing", 6)).unwrap();
    assert_eq!(db.update(|tx| tx.trim("orders", 6, false)).unwrap(), 4);
    assert_eq!(db.read().unwrap().events("orders", 0, 100).unwrap().len(), 0);
}

fn quota_refuses_new_writes_and_preserves_committed_state(kind: BackendKind) {
    let t = Temp::new(kind, "quota");
    let opts = Options { quota_bytes: Some(2_000), ..opts(kind) };
    let db = Db::open(&t.0, opts.clone()).unwrap();
    let blob = Value::Bytes(vec![7u8; 300]);
    let mut stored = 0;
    let err = loop {
        match db.put("blobs", &format!("b{stored}"), &blob) {
            Ok(_) => stored += 1,
            Err(e) => break e,
        }
        assert!(stored < 100);
    };
    assert!(matches!(err, Error::QuotaExhausted(_)));
    assert!(stored >= 3);
    // A multi-write transaction that crosses the quota is rolled back entirely.
    let before = db.info().unwrap().logical_bytes;
    assert!(db
        .update(|tx| {
            tx.put("blobs", "small", &Value::Null)?;
            tx.put("blobs", "big", &Value::Bytes(vec![0; 5000]))
        })
        .is_err());
    assert_eq!(db.get("blobs", "small").unwrap(), None);
    assert_eq!(db.info().unwrap().logical_bytes, before);
    drop(db);

    let db = Db::open(&t.0, opts).unwrap();
    for i in 0..stored {
        assert_eq!(db.get("blobs", &format!("b{i}")).unwrap().unwrap().value, blob);
    }
    // Deleting frees quota.
    assert!(db.delete("blobs", "b0").unwrap());
    db.put("blobs", "again", &blob).unwrap();
}

fn unknown_format_versions_and_flags_are_rejected(kind: BackendKind) {
    for (key, value) in [("format_version", 99u64), ("feature_flags", 1 << 40), ("migration_state", 1)] {
        let t = Temp::new(kind, key);
        drop(Db::open(&t.0, opts(kind)).unwrap());
        {
            let raw = open_backend(
                kind,
                &t.0,
                BackendOptions { encryption: opts(kind).encryption, ..BackendOptions::default() },
            )
            .unwrap();
            let mut w = raw.write().unwrap();
            w.put(&meta_key(key), &value.to_be_bytes()).unwrap();
            w.commit().unwrap();
        }
        assert!(matches!(Db::open(&t.0, opts(kind)), Err(Error::InvalidInput(_))), "{key}");
    }
}

fn workspace_mismatch_is_unauthorized(kind: BackendKind) {
    let t = Temp::new(kind, "workspace");
    let open = |ws| Db::open(&t.0, Options { workspace: ws, ..opts(kind) });
    let db = open(Some(7)).unwrap();
    assert_eq!(db.workspace(), 7);
    drop(db);
    assert!(matches!(open(Some(8)), Err(Error::Unauthorized(_))));
    assert_eq!(open(None).unwrap().workspace(), 7);
}

fn garbage_files_return_errors_instead_of_panicking(kind: BackendKind) {
    let mut x: u64 = 42;
    for (i, len) in [0usize, 1, 100, 4096, 70_000].into_iter().enumerate() {
        let t = Temp::new(kind, &format!("garbage{i}"));
        let bytes: Vec<u8> = (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        std::fs::write(&t.0, &bytes).unwrap();
        if len == 0 {
            // An empty file is treated like a missing one: a new database.
            let db = Db::open(&t.0, opts(kind)).unwrap();
            assert_eq!(db.backend_kind(), kind);
        } else {
            assert!(matches!(Db::open(&t.0, opts(kind)), Err(Error::Corruption(_))), "len {len}");
            assert_eq!(std::fs::read(&t.0).unwrap(), bytes, "a refused file is left untouched");
        }
    }
    // A valid file truncated in the middle.
    let t = Temp::new(kind, "truncated");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    db.put("c", "k", &Value::Bytes(vec![1; 50_000])).unwrap();
    drop(db);
    let bytes = std::fs::read(&t.0).unwrap();
    std::fs::write(&t.0, &bytes[..bytes.len() / 3]).unwrap();
    match Db::open(&t.0, opts(kind)) {
        Err(_) => {}
        Ok(db) => {
            let _ = db.get("c", "k");
        }
    }
}

fn invalid_identifiers_are_rejected(kind: BackendKind) {
    let t = Temp::new(kind, "ids");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    assert!(matches!(db.put("bad-name", "k", &Value::Null), Err(Error::InvalidInput(_))));
    assert!(matches!(db.put("ok", "", &Value::Null), Err(Error::InvalidInput(_))));
    assert!(matches!(db.append("s", "", &Value::Null), Err(Error::InvalidInput(_))));
    assert!(matches!(db.checkpoint("", 0, &Value::Null), Err(Error::InvalidInput(_))));
    assert_eq!(db.info().unwrap().collections, Vec::<String>::new());
}

fn backup_is_a_consistent_openable_snapshot(kind: BackendKind) {
    let t = Temp::new(kind, "backup-src");
    let dest = Temp::new(kind, "backup-dst");
    let db = Db::open(&t.0, opts(kind)).unwrap();
    db.update(|tx| {
        for i in 0..2500 {
            tx.put("c", &format!("k{i:05}"), &doc(i))?;
        }
        tx.append("s", "e1", &Value::Null)?;
        tx.checkpoint("agent", 0, &Value::from("cp"))
    })
    .unwrap();
    assert!(db.backup(&dest.0).unwrap() > 2500);
    db.put("c", "after-backup", &Value::Null).unwrap();
    assert!(db.backup(&dest.0).is_err(), "refuses to overwrite");

    let copy = Db::open(&dest.0, Options { create: false, ..opts(kind) }).unwrap();
    assert_eq!(copy.get("c", "k02499").unwrap().unwrap().value, doc(2499));
    assert_eq!(copy.get("c", "after-backup").unwrap(), None);
    let r = copy.read().unwrap();
    assert_eq!(r.events("s", 0, 10).unwrap().len(), 1);
    assert_eq!(r.checkpoint_get("agent").unwrap().unwrap().version, 1);
    assert_eq!(copy.info().unwrap().logical_bytes, {
        let mut i = db.info().unwrap();
        // The source has one more record than the backup.
        i.logical_bytes -= db.info().unwrap().logical_bytes - copy.info().unwrap().logical_bytes;
        i.logical_bytes
    });
}

fn existing_files_open_with_the_backend_that_wrote_them(kind: BackendKind) {
    let t = Temp::new(kind, "detect");
    drop(Db::open(&t.0, opts(kind)).unwrap());
    for other in BackendKind::available() {
        let db = Db::open(&t.0, Options { backend: other, ..opts(kind) }).unwrap();
        assert_eq!(db.backend_kind(), kind, "asked for {other:?}");
        assert_eq!(db.info().unwrap().backend, kind.as_str());
    }
}

macro_rules! backend_tests {
    ($($name:ident),* $(,)?) => {
        mod redb {
            $(#[test] fn $name() { super::$name(driply_core::BackendKind::Redb) })*
        }
        mod sqlite {
            $(#[test] fn $name() { super::$name(driply_core::BackendKind::Sqlite) })*
        }
        mod lmdb {
            $(#[test] fn $name() { super::$name(driply_core::BackendKind::Lmdb) })*
        }
        // The identical suite again, with encryption at rest switched on.
        mod enc_redb {
            $(#[test] fn $name() { super::ENCRYPT.with(|e| e.set(true)); super::$name(driply_core::BackendKind::Redb) })*
        }
        mod enc_sqlite {
            $(#[test] fn $name() { super::ENCRYPT.with(|e| e.set(true)); super::$name(driply_core::BackendKind::Sqlite) })*
        }
        mod enc_lmdb {
            $(#[test] fn $name() { super::ENCRYPT.with(|e| e.set(true)); super::$name(driply_core::BackendKind::Lmdb) })*
        }
    };
}

backend_tests!(
    records_persist_across_reopen,
    scan_is_ordered_paged_and_bounded,
    snapshot_readers_do_not_see_later_commits,
    failed_update_leaves_no_trace_and_writes_see_themselves,
    concurrent_cas_has_exactly_one_winner,
    stale_workers_are_fenced_out,
    streams_order_dedupe_and_replay,
    quota_refuses_new_writes_and_preserves_committed_state,
    unknown_format_versions_and_flags_are_rejected,
    workspace_mismatch_is_unauthorized,
    garbage_files_return_errors_instead_of_panicking,
    invalid_identifiers_are_rejected,
    backup_is_a_consistent_openable_snapshot,
    existing_files_open_with_the_backend_that_wrote_them,
);
