//! Change feed, restore detection and long-lived snapshots (ADR 0011).
//!
//! Every test runs on every backend, plaintext and encrypted:
//!   * a random model test: the feed holds exactly the committed transactions, in order, with
//!     no gap, nothing from an aborted transaction, and a replica built only from the feed
//!     (values read from the same snapshot) equals the database;
//!   * retention: registered consumers hold trimming back; `max_commits` drops them and marks
//!     them as fallen behind; disable and enable again;
//!   * restore detection: a database put back to an older copy (by `backup` or by copying the
//!     file) is reported as `Diverged` to a consumer that had read further, before and after
//!     new writes, while positions up to the copy stay valid;
//!   * a child process killed at random moments: the feed after reopening is exactly the
//!     first N transactions of the script, and the data is exactly what those N wrote;
//!   * snapshots: expiry, limits, use from other threads, closing with the database, backup;
//!   * the feed does not make anything readable in an encrypted file that was not already.

use driply_core::{
    BackendKind, Change, Db, Encryption, Error, FeedBatch, FeedCommit, FeedPosition, FeedRead, FeedRetention, Options,
    Read, StateRead, StreamRead, Value, WriteTxn, FEATURE_CHANGE_FEED,
};
use driply_storage::{open_engine, BackendOptions};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct Temp(PathBuf, BackendKind);

impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-feed-{}-{}-{}-{name}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let t = Temp(p, kind);
        t.clean();
        t
    }
    fn clean(&self) {
        remove_db(&self.0, self.1);
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        self.clean();
    }
}

fn remove_db(p: &Path, kind: BackendKind) {
    let _ = std::fs::remove_file(p);
    for side in kind.sidecar_files(p) {
        let _ = std::fs::remove_file(side);
    }
}

fn opts(kind: BackendKind, encrypted: bool) -> Options {
    Options {
        backend: kind,
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([9; 32])),
        ..Options::default()
    }
}

fn each_case(test: impl Fn(BackendKind, bool)) {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            test(kind, encrypted);
        }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn changes(batch: FeedBatch) -> (Vec<FeedCommit>, FeedPosition) {
    match batch {
        FeedBatch::Changes { commits, last, .. } => (commits, last),
        other => panic!("expected changes, got {other:?}"),
    }
}

/// Read everything after `from` in pages of `page` changes.
fn read_all(r: &impl Read, from: &FeedPosition, page: usize) -> (Vec<FeedCommit>, FeedPosition) {
    let mut out = Vec::new();
    let mut at = *from;
    loop {
        let (commits, last) = changes(r.feed_read(&at, page).unwrap());
        if commits.is_empty() {
            return (out, at);
        }
        out.extend(commits);
        at = last;
    }
}

/// The merge rule of the feed, written again from ADR 0011: later changes to the same
/// record, consumer offset, checkpoint or task replace the earlier one in its place.
fn merge(list: &mut Vec<Change>, c: Change) {
    let key = |c: &Change| match c {
        Change::RecordPut { collection, id, .. } | Change::RecordDeleted { collection, id, .. } => {
            Some((1, collection.clone(), id.clone()))
        }
        Change::ConsumerMoved { stream, consumer, .. } => Some((5, stream.clone(), consumer.clone())),
        Change::Checkpoint { agent, .. } => Some((6, String::new(), agent.clone())),
        Change::Task { id, .. } => Some((7, String::new(), id.clone())),
        _ => None,
    };
    if let Some(k) = key(&c) {
        if let Some(slot) = list.iter_mut().find(|x| key(x).as_ref() == Some(&k)) {
            *slot = c;
            return;
        }
    }
    list.push(c);
}

// ---- random model ------------------------------------------------------------------------

/// One random operation on `tx`; returns the change it must produce, if any. What existed
/// before is read inside the same transaction, which sees its own writes.
fn random_op(tx: &mut WriteTxn<'_>, rng: &mut Rng, clock: &mut u64) -> Option<Change> {
    let coll = ["a", "b"][rng.below(2) as usize];
    let id = format!("r{}", rng.below(8));
    let stream = ["s0", "s1"][rng.below(2) as usize];
    match rng.below(9) {
        0 | 1 => {
            let version = tx.put(coll, &id, &Value::Int(rng.next() as i64)).unwrap();
            Some(Change::RecordPut { collection: coll.into(), id, version })
        }
        2 => {
            let current = tx.get(coll, &id).unwrap().map_or(0, |r| r.version);
            let expected = if rng.below(2) == 0 { current } else { current + 1 };
            match tx.put_if(coll, &id, expected, &Value::from("cas")) {
                Ok(version) => Some(Change::RecordPut { collection: coll.into(), id, version }),
                Err(Error::Conflict(_)) => None,
                Err(e) => panic!("{e:?}"),
            }
        }
        3 => {
            let before = tx.get(coll, &id).unwrap();
            assert_eq!(tx.delete(coll, &id).unwrap(), before.is_some());
            before.map(|r| Change::RecordDeleted { collection: coll.into(), id, version: r.version })
        }
        4 => {
            let event_id = format!("e{}", rng.below(30));
            let a = tx.append(stream, &event_id, &Value::Int(1)).unwrap();
            (!a.duplicate).then(|| Change::EventAppended { stream: stream.into(), event_id, seq: a.seq })
        }
        5 => {
            let head = tx.stream_head(stream).unwrap();
            let before = tx.consumer_offset(stream, "c0").unwrap();
            let to = rng.below(head + 1);
            let now = tx.ack(stream, "c0", to).unwrap();
            (now > before).then(|| Change::ConsumerMoved { stream: stream.into(), consumer: "c0".into(), offset: now })
        }
        6 => {
            let head = tx.stream_head(stream).unwrap();
            let through = rng.below(head + 1);
            let doomed: Vec<u64> =
                tx.events(stream, 0, 10_000).unwrap().into_iter().map(|e| e.seq).filter(|s| *s <= through).collect();
            let n = tx.trim(stream, through, true).unwrap();
            assert_eq!(n, doomed.len());
            doomed.last().map(|&last| Change::EventsTrimmed { stream: stream.into(), through: last })
        }
        7 => {
            let agent = ["ag0", "ag1"][rng.below(2) as usize];
            let current = tx.checkpoint_get(agent).unwrap().map_or(0, |c| c.version);
            let expected = if rng.below(4) == 0 { current + 3 } else { current };
            match tx.checkpoint(agent, expected, &Value::Int(1)) {
                Ok(version) => Some(Change::Checkpoint { agent: agent.into(), version }),
                Err(Error::Conflict(_)) => None,
                Err(e) => panic!("{e:?}"),
            }
        }
        _ => {
            let task = format!("t{}", rng.below(4));
            *clock += 1_000;
            let result = if tx.task(&task).unwrap().is_none() {
                tx.task_create(&task, &Value::Null)
            } else {
                tx.task_lease(&task, "w", 500, *clock, &Value::Null)
            };
            match result {
                Ok(t) => Some(Change::Task { id: task, version: t.version }),
                Err(Error::Conflict(_)) => None,
                Err(e) => panic!("{e:?}"),
            }
        }
    }
}

/// Records and checkpoints, by name, as a replica following the feed would hold them.
type Replica = BTreeMap<(String, String), (u64, Value)>;

fn replica_of(r: &impl Read) -> Replica {
    let mut out = Replica::new();
    for coll in r.collections().unwrap() {
        for rec in r.scan(&coll, None, 10_000).unwrap() {
            out.insert((coll.clone(), rec.id), (rec.version, rec.value));
        }
    }
    for agent in ["ag0", "ag1"] {
        if let Some(c) = r.checkpoint_get(agent).unwrap() {
            out.insert(("@checkpoint".into(), agent.into()), (c.version, c.payload));
        }
    }
    out
}

/// Apply one commit to the replica, reading values from `r` (the snapshot the feed came from).
fn apply(replica: &mut Replica, r: &impl Read, commit: &FeedCommit) {
    for c in &commit.changes {
        match c {
            Change::RecordPut { collection, id, .. } | Change::RecordDeleted { collection, id, .. } => {
                let key = (collection.clone(), id.clone());
                // The value read can be newer than the change: a later commit changed it again
                // (that commit is in the feed too). Versions restart at 1 after a delete, so
                // they cannot be compared across commits; the commit seq can.
                match r.get(collection, id).unwrap() {
                    Some(rec) => {
                        replica.insert(key, (rec.version, rec.value));
                    }
                    None => {
                        replica.remove(&key);
                    }
                }
            }
            Change::Checkpoint { agent, .. } => {
                let cp = r.checkpoint_get(agent).unwrap().unwrap();
                replica.insert(("@checkpoint".into(), agent.clone()), (cp.version, cp.payload));
            }
            _ => {}
        }
    }
}

fn model_run(kind: BackendKind, encrypted: bool, seed: u64, keep: u64) {
    let t = Temp::new(kind, "model");
    let db = Db::open(&t.0, opts(kind, encrypted)).unwrap();
    let mut rng = Rng(seed);
    let mut clock = 0u64;
    // Some history before the feed exists: none of it may appear.
    for _ in 0..5 {
        let mut tx = db.write().unwrap();
        random_op(&mut tx, &mut rng, &mut clock);
        tx.commit().unwrap();
    }
    let start = db.enable_change_feed(FeedRetention { keep_commits: keep, max_commits: None }).unwrap();
    db.update(|t| t.feed_register("replica", &start)).unwrap();
    let mut expected: Vec<(u64, Vec<Change>)> = vec![(start.seq, vec![])];
    let mut replica = replica_of(&db.read().unwrap());
    let mut pos = start;
    let what = format!("{} encrypted={encrypted} seed={seed} keep={keep}", kind.as_str());

    for round in 0..300 {
        let mut tx = db.write().unwrap();
        let mut list = Vec::new();
        for _ in 0..=rng.below(5) {
            if let Some(c) = random_op(&mut tx, &mut rng, &mut clock) {
                merge(&mut list, c);
            }
        }
        if rng.below(6) == 0 {
            drop(tx); // aborted: nothing of it may appear
        } else {
            tx.commit().unwrap();
            if !list.is_empty() {
                let seq = expected.last().unwrap().0 + 1;
                expected.push((seq, list));
            }
        }
        // Consumer: read a page from a snapshot, check it, rebuild the replica from it.
        if rng.below(3) == 0 || round == 299 {
            let snap = db.snapshot("model reader", Duration::from_secs(60)).unwrap();
            let head = snap.feed_head().unwrap();
            assert_eq!(head.seq, expected.last().unwrap().0, "{what}: head");
            let (commits, last) = changes(snap.feed_read(&pos, 1 + rng.below(12) as usize).unwrap());
            for c in &commits {
                let want = expected.iter().find(|(s, _)| *s == c.seq).unwrap_or_else(|| panic!("{what}: {c:?}"));
                assert_eq!(c.changes, want.1, "{what}: commit {}", c.seq);
                apply(&mut replica, &snap, c);
            }
            let seqs: Vec<u64> = commits.iter().map(|c| c.seq).collect();
            let want: Vec<u64> = expected.iter().map(|e| e.0).filter(|s| *s > pos.seq).take(seqs.len()).collect();
            assert_eq!(seqs, want, "{what}: commits must follow each other with no gap");
            if last.seq == head.seq {
                assert_eq!(replica, replica_of(&snap), "{what}: replica built from the feed differs");
            }
            if last != pos {
                db.update(|t| t.feed_ack("replica", &last)).unwrap();
                pos = last;
            }
        }
    }
    // Retention: everything the consumer acknowledged beyond `keep` may go, nothing else.
    db.trim_change_feed().unwrap();
    let status = db.feed_status().unwrap().unwrap();
    let head = status.head.seq;
    // Trimming goes through min(head - keep, acknowledged) inclusive; the commit at the
    // acknowledged position may go because its token is kept for checking.
    let expected_oldest = (head.saturating_sub(keep).min(pos.seq) + 1).max(start.seq);
    assert_eq!(status.oldest_available, expected_oldest, "{what}");
    // A late reader from the consumer's position sees exactly the rest.
    let (rest, _) = read_all(&db.read().unwrap(), &pos, 7);
    let want: Vec<_> = expected.iter().filter(|e| e.0 > pos.seq).cloned().collect();
    assert_eq!(rest.into_iter().map(|c| (c.seq, c.changes)).collect::<Vec<_>>(), want, "{what}: tail");
}

#[test]
fn the_feed_matches_the_committed_history_exactly() {
    each_case(|kind, encrypted| {
        for seed in [1, 2, 3] {
            model_run(kind, encrypted, seed * 7919 + kind as u64, 3);
        }
        model_run(kind, encrypted, 99, 100_000);
    });
}

// ---- retention ---------------------------------------------------------------------------

fn put_n(db: &Db, n: usize) {
    for i in 0..n {
        db.put("c", &format!("k{}", i % 10), &Value::Int(i as i64)).unwrap();
    }
}

#[test]
fn registered_consumers_hold_trimming_back_and_max_commits_drops_them_visibly() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let t = Temp::new(kind, "retention");
        let db = Db::open(&t.0, opts(kind, encrypted)).unwrap();
        let start = db.enable_change_feed(FeedRetention { keep_commits: 5, max_commits: None }).unwrap();
        db.update(|t| t.feed_register("slow", &start)).unwrap();
        put_n(&db, 300);
        db.trim_change_feed().unwrap();
        // Nothing the slow consumer has not acknowledged is gone. (Its own acknowledged commit
        // may go: its token is kept, so the position can still be checked.)
        let r = db.read().unwrap();
        assert_eq!(r.feed_status().unwrap().unwrap().oldest_available, start.seq + 1, "{what}");
        let (all, last) = read_all(&r, &start, 50);
        assert_eq!(all.len(), 300, "{what}");
        drop(r);
        // Acknowledging lets it go, down to `keep` (the acknowledged commit stays checkable).
        db.update(|t| t.feed_ack("slow", &last)).unwrap();
        db.trim_change_feed().unwrap();
        let status = db.feed_status().unwrap().unwrap();
        assert_eq!(status.retained_commits, 5, "{what}");
        assert!(matches!(db.read().unwrap().feed_read(&last, 10).unwrap(), FeedBatch::Changes { .. }));
        assert!(
            matches!(db.read().unwrap().feed_read(&start, 10).unwrap(), FeedBatch::FellBehind { .. }),
            "{what}: an unregistered position older than the log fell behind"
        );
        // Acknowledging backwards is ignored; unknown consumers are refused.
        db.update(|t| t.feed_ack("slow", &last)).unwrap();
        assert!(db.update(|t| t.feed_ack("nobody", &last)).is_err());

        // With a maximum, a consumer that does not keep up is dropped and told so.
        db.enable_change_feed(FeedRetention { keep_commits: 5, max_commits: Some(20) }).unwrap();
        put_n(&db, 200);
        let r = db.read().unwrap();
        let status = r.feed_status().unwrap().unwrap();
        assert!(status.retained_commits <= 20, "{what}: {status:?}");
        let slow = r.feed_consumer("slow").unwrap().unwrap();
        assert!(slow.fell_behind, "{what}");
        assert!(matches!(r.feed_read(&slow.position, 10).unwrap(), FeedBatch::FellBehind { .. }), "{what}");
        drop(r);
        assert!(matches!(db.update(|t| t.feed_ack("slow", &status.head)), Err(Error::Conflict(_))), "{what}");
        // Rebuild: register again at a current position.
        db.update(|t| t.feed_register("slow", &status.head)).unwrap();
        assert!(!db.read().unwrap().feed_consumer("slow").unwrap().unwrap().fell_behind);
        assert!(db.update(|t| t.feed_unregister("slow")).unwrap());
        assert!(db.feed_status().unwrap().unwrap().consumers.is_empty());
    });
}

#[test]
fn disabling_removes_the_log_and_the_flag_and_sequence_numbers_go_on() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let t = Temp::new(kind, "disable");
        let db = Db::open(&t.0, opts(kind, encrypted)).unwrap();
        assert!(db.feed_status().unwrap().is_none());
        assert!(db.read().unwrap().feed_head().is_err(), "{what}: reading a feed that is off is an error");
        assert_eq!(db.read().unwrap().database_id().unwrap(), None, "{what}: created as before ADR 0011");
        let start = db.enable_change_feed(FeedRetention::default()).unwrap();
        let id = db.read().unwrap().database_id().unwrap().expect("enabling gives it an id");
        assert_eq!(start.database, id);
        let flags = |db: &Db| {
            let r = db.read().unwrap();
            u64::from_be_bytes(
                r.kv().get(&driply_core::meta_key("feature_flags")).unwrap().unwrap().try_into().unwrap(),
            )
        };
        assert_eq!(flags(&db) & FEATURE_CHANGE_FEED, FEATURE_CHANGE_FEED);
        put_n(&db, 30);
        db.update(|t| t.feed_register("ix", &start)).unwrap();
        assert!(matches!(db.disable_change_feed(false), Err(Error::Conflict(_))), "{what}");
        db.disable_change_feed(true).unwrap();
        assert_eq!(flags(&db) & FEATURE_CHANGE_FEED, 0, "{what}: older builds can open it again");
        // Nothing of the log is left.
        let r = db.read().unwrap();
        let left = r.kv().scan(&[0x40], &[0x43], 10, false).unwrap();
        assert!(left.is_empty(), "{what}: {left:?}");
        drop(r);
        put_n(&db, 3);
        let again = db.enable_change_feed(FeedRetention::default()).unwrap();
        assert_eq!(again.database, id);
        assert!(again.seq > start.seq + 30, "{what}: sequence numbers never repeat");
        assert!(matches!(db.read().unwrap().feed_read(&start, 5).unwrap(), FeedBatch::FellBehind { .. }));
    });
}

#[test]
fn a_v1_fixture_takes_the_feed_and_gives_it_back() {
    for kind in BackendKind::available() {
        let src =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(format!("v1-{}.drip", kind.as_str()));
        let t = Temp::new(kind, "fixture");
        std::fs::copy(&src, &t.0).unwrap();
        let o = Options { create: false, ..opts(kind, false) };
        let db = Db::open(&t.0, o.clone()).unwrap();
        assert_eq!(db.read().unwrap().database_id().unwrap(), None, "a v1 file made before ADR 0011 has no id");
        let start = db.enable_change_feed(FeedRetention::default()).unwrap();
        db.put("people", "ada", &Value::Int(1)).unwrap();
        let (commits, _) = read_all(&db.read().unwrap(), &start, 10);
        assert_eq!(commits.len(), 1);
        assert_eq!(
            commits[0].changes,
            [Change::RecordPut { collection: "people".into(), id: "ada".into(), version: 3 }]
        );
        db.disable_change_feed(false).unwrap();
        drop(db);
        assert!(Db::open(&t.0, o).is_ok());
    }
}

// ---- restore detection -------------------------------------------------------------------

#[test]
fn a_database_put_back_to_an_older_copy_is_detected() {
    each_case(|kind, encrypted| {
        for by_file_copy in [false, true] {
            let what = format!("{} encrypted={encrypted} file_copy={by_file_copy}", kind.as_str());
            let t = Temp::new(kind, "restore");
            let copy = Temp::new(kind, "restore-copy");
            let o = opts(kind, encrypted);
            let db = Db::open(&t.0, o.clone()).unwrap();
            let start = db.enable_change_feed(FeedRetention::default()).unwrap();
            put_n(&db, 10);
            let at_copy = db.read().unwrap().feed_head().unwrap();
            if by_file_copy {
                drop(db);
                std::fs::copy(&t.0, &copy.0).unwrap();
            } else {
                db.backup(&copy.0).unwrap();
                drop(db);
            }
            let db = Db::open(&t.0, o.clone()).unwrap();
            put_n(&db, 10);
            let ahead = db.read().unwrap().feed_head().unwrap();
            drop(db);

            // Put the old copy back.
            remove_db(&t.0, kind);
            std::fs::copy(&copy.0, &t.0).unwrap();
            let db = Db::open(&t.0, o.clone()).unwrap();
            let r = db.read().unwrap();
            assert_eq!(r.database_id().unwrap(), Some(start.database), "{what}: same history, same id");
            match r.feed_read(&ahead, 10).unwrap() {
                FeedBatch::Diverged { reason } => assert!(reason.contains("last commit"), "{what}: {reason}"),
                other => panic!("{what}: a consumer ahead of the database must be told: {other:?}"),
            }
            drop(r);
            // Written again until it passes the consumer's sequence number: still detected.
            put_n(&db, 25);
            let r = db.read().unwrap();
            assert!(r.feed_head().unwrap().seq > ahead.seq);
            match r.feed_read(&ahead, 10).unwrap() {
                FeedBatch::Diverged { reason } => assert!(reason.contains("went back in time"), "{what}: {reason}"),
                other => panic!("{what}: a rewritten history must be detected: {other:?}"),
            }
            // Positions up to the copy are still true of this history.
            let (commits, _) = changes(r.feed_read(&at_copy, 100).unwrap());
            assert_eq!(commits.len(), 25, "{what}");
            assert!(matches!(r.feed_read(&start, 1).unwrap(), FeedBatch::Changes { .. }));
            drop(r);
            assert!(matches!(db.update(|t| t.feed_register("x", &ahead)), Err(Error::Conflict(_))), "{what}");
            // A position of another database.
            let other = Temp::new(kind, "restore-other");
            let odb = Db::open(&other.0, o.clone()).unwrap();
            let foreign = odb.enable_change_feed(FeedRetention::default()).unwrap();
            assert!(matches!(db.read().unwrap().feed_read(&foreign, 1).unwrap(), FeedBatch::Diverged { .. }), "{what}");
        }
    });
}

// ---- real process death ------------------------------------------------------------------

const CHILD_ENV: &str = "DRIPLY_FEED_CHILD";

/// Transaction `i` of the script the killed child runs.
fn script_step(tx: &mut WriteTxn<'_>, i: u64) -> driply_core::Result<()> {
    tx.put(
        "k",
        &format!("r{}", i % 37),
        &Value::map([("i", Value::Int(i as i64)), ("pad", Value::from("x".repeat(200)))]),
    )?;
    if i.is_multiple_of(3) {
        tx.delete("k", &format!("r{}", (i * 7) % 37))?;
    }
    tx.append("log", &format!("e{i}"), &Value::Int(i as i64))?;
    if i.is_multiple_of(5) {
        let v = tx.checkpoint_get("agent")?.map_or(0, |c| c.version);
        tx.checkpoint("agent", v, &Value::Int(i as i64))?;
    }
    Ok(())
}

#[test]
fn child_process_runs_the_script() {
    let Ok(spec) = std::env::var(CHILD_ENV) else { return };
    let f: Vec<&str> = spec.split('|').collect();
    let kind = BackendKind::available().into_iter().find(|k| k.as_str() == f[0]).unwrap();
    let db = Db::open(f[2], opts(kind, f[1] == "1")).unwrap();
    for i in 1..200_000u64 {
        db.update(|t| script_step(t, i)).unwrap();
    }
}

/// Records of "k" (id, version, value), events of "log" (seq, id), checkpoint version.
type Dump = (Vec<(String, u64, Value)>, Vec<(u64, String)>, Option<u64>);

fn dump(db: &Db) -> Dump {
    let r = db.read().unwrap();
    let recs = r.scan("k", None, 10_000).unwrap().into_iter().map(|x| (x.id, x.version, x.value)).collect();
    let events = r.events("log", 0, 10_000_000).unwrap().into_iter().map(|e| (e.seq, e.event_id)).collect();
    (recs, events, r.checkpoint_get("agent").unwrap().map(|c| c.version))
}

#[test]
fn killing_a_writer_never_loses_or_invents_a_change_in_the_feed() {
    each_case(|kind, encrypted| {
        let t = Temp::new(kind, "kill");
        let o = opts(kind, encrypted);
        let start = {
            let db = Db::open(&t.0, o.clone()).unwrap();
            db.enable_change_feed(FeedRetention { keep_commits: 1_000_000, max_commits: None }).unwrap()
        };
        // The reference: the same script, uninterrupted, in another file.
        let reference = Temp::new(BackendKind::Redb, "kill-ref");
        let rdb = Db::open(&reference.0, opts(BackendKind::Redb, false)).unwrap();
        let rstart = rdb.enable_change_feed(FeedRetention { keep_commits: 1_000_000, max_commits: None }).unwrap();
        let mut ref_done = 0u64;
        let mut rng = Rng(0xC0FFEE ^ kind as u64 ^ u64::from(encrypted));
        let mut seen_progress = false;
        for round in 0..6 {
            let what = format!("{} encrypted={encrypted} kill #{round}", kind.as_str());
            let spec = format!("{}|{}|{}", kind.as_str(), u8::from(encrypted), t.0.display());
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "child_process_runs_the_script", "--test-threads=1", "--nocapture"])
                .env(CHILD_ENV, spec)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            std::thread::sleep(Duration::from_millis(150 + rng.below(500)));
            let _ = child.kill();
            let _ = child.wait();

            // Every round the child restarts the script at 1 on what is there already, so the
            // file holds the script's transactions in the order they ran: compare with the
            // reference after replaying the same rounds.
            let db = Db::open(&t.0, o.clone()).unwrap();
            let (got, _) = read_all(&db.read().unwrap(), &start, 1000);
            let n_total = got.len() as u64;
            // The reference replays this round's transactions: from 1 up to however many the
            // child committed this time.
            let this_round = n_total - ref_done;
            for i in 1..=this_round {
                rdb.update(|t| script_step(t, i)).unwrap();
            }
            ref_done = n_total;
            seen_progress |= this_round > 0;
            let (want, _) = read_all(&rdb.read().unwrap(), &rstart, 1000);
            assert_eq!(got.len(), want.len(), "{what}");
            for (g, w) in got.iter().zip(&want) {
                assert_eq!(g.seq - start.seq, w.seq - rstart.seq, "{what}: numbering");
                assert_eq!(g.changes, w.changes, "{what}: commit {}", g.seq);
            }
            assert!(dump(&db) == dump(&rdb), "{what}: the data is not what the feed says was committed");
        }
        assert!(seen_progress, "{} encrypted={encrypted}: the child never committed anything", kind.as_str());
    });
}

// ---- snapshots ---------------------------------------------------------------------------

#[test]
fn snapshots_expire_with_a_clear_error_and_are_listed_while_open() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let t = Temp::new(kind, "expiry");
        let o = Options { max_snapshots: 2, max_snapshot_ttl: Duration::from_secs(5), ..opts(kind, encrypted) };
        let db = Db::open(&t.0, o).unwrap();
        db.put("c", "a", &Value::Int(1)).unwrap();
        assert!(matches!(db.snapshot("too long", Duration::from_secs(6)), Err(Error::InvalidInput(_))));
        let short = db.snapshot("short", Duration::from_millis(150)).unwrap();
        let long = db.snapshot("long", Duration::from_secs(5)).unwrap();
        assert!(matches!(db.snapshot("third", Duration::from_secs(1)), Err(Error::QuotaExhausted(_))), "{what}");
        let r = db.read().unwrap();
        let readers = db.readers();
        drop(r);
        let labels: Vec<_> = readers.iter().map(|x| x.label.as_str()).collect();
        assert_eq!(labels, ["short", "long", "read transaction"], "{what}: oldest first");
        assert!(readers[0].snapshot && !readers[2].snapshot && readers[2].expires_in.is_none());
        assert_eq!(short.get("c", "a").unwrap().unwrap().value, Value::Int(1));
        std::thread::sleep(Duration::from_millis(250));
        match short.get("c", "a") {
            Err(Error::Cancelled(m)) => assert!(m.contains("expired") && m.contains("short"), "{what}: {m}"),
            other => panic!("{what}: {other:?}"),
        }
        assert!(!short.is_open());
        assert_eq!(db.readers().len(), 1, "{what}: an expired snapshot is not listed");
        // Its slot is free again; closing by hand works for every clone.
        let third = db.snapshot("third", Duration::from_secs(1)).unwrap();
        let clone = long.clone();
        long.close();
        assert!(matches!(clone.get("c", "a"), Err(Error::Cancelled(_))));
        assert!(third.get("c", "a").unwrap().is_some());
    });
}

#[test]
fn a_snapshot_is_one_point_in_time_across_threads_and_closes_with_the_database() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let t = Temp::new(kind, "threads");
        let o = opts(kind, encrypted);
        let db = Db::open(&t.0, o.clone()).unwrap();
        let start = db.enable_change_feed(FeedRetention::default()).unwrap();
        put_n(&db, 10);
        let snap = db.snapshot("worker", Duration::from_secs(30)).unwrap();
        let head = snap.feed_head().unwrap();
        let before = replica_of(&snap);
        std::thread::scope(|s| {
            for _ in 0..4 {
                let snap = snap.clone();
                let before = &before;
                s.spawn(move || {
                    for _ in 0..20 {
                        assert_eq!(&replica_of(&snap), before);
                        assert_eq!(snap.feed_head().unwrap(), head);
                    }
                });
            }
            s.spawn(|| put_n(&db, 50));
        });
        assert_ne!(replica_of(&db.read().unwrap()), before, "{what}: writers went on");
        // A consistent cut: the feed up to the snapshot plus values from the snapshot.
        let (commits, last) = read_all(&snap, &start, 100);
        assert_eq!((commits.len(), last), (10, head), "{what}");
        // A backup of the snapshot is the snapshot.
        let copy = Temp::new(kind, "snap-backup");
        snap.backup(&copy.0).unwrap();
        // Dropping the database closes the snapshot; the file can be opened again at once.
        drop(db);
        assert!(matches!(snap.get("c", "k1"), Err(Error::Cancelled(_))), "{what}");
        let db = Db::open(&t.0, o.clone()).unwrap();
        assert_eq!(db.read().unwrap().feed_head().unwrap().seq, head.seq + 50);
        let cdb = Db::open(&copy.0, o).unwrap();
        assert_eq!(replica_of(&cdb.read().unwrap()), before, "{what}: backup of a snapshot");
        assert_eq!(cdb.read().unwrap().feed_head().unwrap(), head);
    });
}

// ---- encryption --------------------------------------------------------------------------

#[test]
fn the_feed_reveals_nothing_new_in_an_encrypted_file() {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            let t = Temp::new(kind, "leak");
            let o = opts(kind, encrypted);
            {
                let db = Db::open(&t.0, o.clone()).unwrap();
                db.enable_change_feed(FeedRetention::default()).unwrap();
                db.put("c", "secret-id-4711", &Value::from("v")).unwrap();
                db.delete("c", "secret-id-4711").unwrap();
                db.checkpoint("agent-007", 0, &Value::Null).unwrap();
            }
            // Every stored key and value as the engine holds it (below the encryption layer).
            let raw = open_engine(
                kind,
                &t.0,
                BackendOptions { create: false, max_size_bytes: 256 * 1024 * 1024, ..BackendOptions::default() },
            )
            .unwrap();
            let all = raw.read().unwrap().scan(&[0], &[0xFF], 100_000, false).unwrap();
            let found = |needle: &[u8]| {
                all.iter().any(|(k, v)| [k, v].iter().any(|b| b.windows(needle.len()).any(|w| w == needle)))
            };
            // The deleted record's id lives on only inside the feed entry.
            assert_eq!(found(b"secret-id-4711"), !encrypted, "{} encrypted={encrypted}", kind.as_str());
            // The agent name is a storage key already (ADR 0003); the feed adds no other copy
            // in the clear.
            let feed_bytes: Vec<&(Vec<u8>, Vec<u8>)> =
                all.iter().filter(|(k, _)| (0x40..=0x42).contains(&k[0])).collect();
            let in_feed =
                feed_bytes.iter().any(|(k, v)| [k, v].iter().any(|b| b.windows(9).any(|w| w == b"agent-007")));
            assert_eq!(in_feed, !encrypted, "{} encrypted={encrypted}", kind.as_str());
        }
    }
}
