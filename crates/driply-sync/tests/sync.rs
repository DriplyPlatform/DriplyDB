//! Sync between devices (DRIP-013, ADR 0013). Every test runs on redb, SQLite and LMDB, with
//! plaintext and encrypted databases.

use driply_core::{BackendKind, Db, Durability, Encryption, Error, Options, Read, Value};
use driply_sync::{sync_pair, Applied, Candidate, Cursor, Policy, Replica, Resolver, SyncOptions, TombstoneRetention};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

// ---- helpers -------------------------------------------------------------------------------

struct Temp(PathBuf, BackendKind);

impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-sync-{}-{}-{}-{name}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, AtomicOrdering::SeqCst)
        ));
        remove_db(&p, kind);
        Temp(p, kind)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        remove_db(&self.0, self.1);
    }
}

fn remove_db(p: &Path, kind: BackendKind) {
    let _ = std::fs::remove_file(p);
    for side in kind.sidecar_files(p) {
        let _ = std::fs::remove_file(side);
    }
}

fn opts(kind: BackendKind, encrypted: bool, durable: bool) -> Options {
    Options {
        backend: kind,
        max_size_bytes: 256 * 1024 * 1024,
        durability: if durable || kind == BackendKind::Lmdb { Durability::Durable } else { Durability::NoSync },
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

/// A clock that moves one millisecond per reading, plus a fixed skew per device.
fn clock(shared: &Arc<AtomicU64>, skew: u64) -> driply_sync::Clock {
    let c = shared.clone();
    Arc::new(move || c.fetch_add(1, AtomicOrdering::SeqCst) + skew)
}

fn sync_opts(shared: &Arc<AtomicU64>, skew: u64, group_key: Option<[u8; 32]>) -> SyncOptions {
    SyncOptions { group_key, clock: clock(shared, skew), ..SyncOptions::default() }
}

fn trust_all(reps: &[Replica<'_>]) {
    for (i, a) in reps.iter().enumerate() {
        for (j, b) in reps.iter().enumerate() {
            if i != j {
                a.trust(b.device_id().unwrap(), &format!("dev{j}")).unwrap();
            }
        }
    }
}

type Dump = BTreeMap<(String, String), Value>;

fn dump(db: &Db) -> Dump {
    let r = db.read().unwrap();
    let mut out = BTreeMap::new();
    for c in r.collections().unwrap() {
        if c.starts_with("_sync") {
            continue;
        }
        let mut after: Option<String> = None;
        loop {
            let page = r.scan(&c, after.as_deref(), 1000).unwrap();
            let Some(last) = page.last() else { break };
            after = Some(last.id.clone());
            for rec in page {
                out.insert((c.clone(), rec.id), rec.value);
            }
        }
    }
    out
}

fn sync_all(reps: &[Replica<'_>], max: usize) {
    for _ in 0..2 {
        for i in 0..reps.len() {
            for j in i + 1..reps.len() {
                sync_pair(&reps[i], &reps[j], max).unwrap();
            }
        }
    }
}

fn assert_all_equal(dbs: &[Db], what: &str) -> Dump {
    let first = dump(&dbs[0]);
    for (i, db) in dbs.iter().enumerate().skip(1) {
        let d = dump(db);
        if d != first {
            let keys: BTreeSet<_> = first.keys().chain(d.keys()).collect();
            let diff: Vec<_> = keys.into_iter().filter(|k| first.get(*k) != d.get(*k)).take(5).collect();
            panic!("{what}: device {i} differs from device 0, e.g. {diff:?}");
        }
    }
    first
}

fn applied(a: Applied) -> driply_sync::ApplyReport {
    match a {
        Applied::Applied(r) => r,
        other => panic!("expected the bundle to be applied, got {other:?}"),
    }
}

// ---- convergence ---------------------------------------------------------------------------

#[test]
fn random_operations_converge_on_two_and_three_devices() {
    each_case(|kind, encrypted| {
        for n in [2usize, 3] {
            for encrypted_bundles in [false, true] {
                let what = format!(
                    "{} db-encrypted={encrypted} devices={n} bundles-encrypted={encrypted_bundles}",
                    kind.as_str()
                );
                let temps: Vec<Temp> = (0..n).map(|i| Temp::new(kind, &format!("conv{i}"))).collect();
                let dbs: Vec<Db> =
                    temps.iter().map(|t| Db::open(&t.0, opts(kind, encrypted, false)).unwrap()).collect();
                let shared = Arc::new(AtomicU64::new(1_000_000));
                let key = encrypted_bundles.then_some([7u8; 32]);
                let reps: Vec<Replica<'_>> = dbs
                    .iter()
                    .enumerate()
                    .map(|(i, db)| Replica::open(db, sync_opts(&shared, i as u64 * 37, key)).unwrap())
                    .collect();
                trust_all(&reps);
                let mut rng = Rng(0x5EED ^ (n as u64) << 8 ^ kind as u64 ^ u64::from(encrypted) << 4);
                // Keys only one device writes: the final value must be its last write.
                let mut owned: BTreeMap<(String, String), Option<Value>> = BTreeMap::new();
                // Every value ever written to a shared key (None: deleted).
                let mut written: BTreeMap<(String, String), BTreeSet<Option<i64>>> = BTreeMap::new();
                let mut pending: Vec<(usize, Vec<u8>)> = Vec::new();
                for step in 0..160 {
                    let d = rng.below(n as u64) as usize;
                    match rng.below(10) {
                        0..=3 => {
                            // A transaction of one to three writes or deletes on device d.
                            let k = 1 + rng.below(3);
                            dbs[d]
                                .update(|tx| {
                                    for _ in 0..k {
                                        let coll = if rng.below(2) == 0 { "items" } else { "notes" };
                                        let v = rng.below(1000) as i64;
                                        if rng.below(3) == 0 {
                                            let id = format!("own{d}_{}", rng.below(4));
                                            if rng.below(4) == 0 {
                                                tx.delete(coll, &id)?;
                                                owned.insert((coll.into(), id), None);
                                            } else {
                                                tx.put(coll, &id, &Value::Int(v))?;
                                                owned.insert((coll.into(), id), Some(Value::Int(v)));
                                            }
                                        } else {
                                            let id = format!("s{}", rng.below(6));
                                            let set = written.entry((coll.into(), id.clone())).or_default();
                                            if rng.below(4) == 0 {
                                                if tx.delete(coll, &id)? {
                                                    set.insert(None);
                                                }
                                            } else {
                                                tx.put(coll, &id, &Value::Int(v))?;
                                                set.insert(Some(v));
                                            }
                                        }
                                    }
                                    Ok(())
                                })
                                .unwrap();
                        }
                        4..=7 => {
                            let mut j = rng.below(n as u64) as usize;
                            if j == d {
                                j = (j + 1) % n;
                            }
                            let max = 1 + rng.below(4) as usize;
                            let ex = if rng.below(2) == 0 {
                                reps[d].export(&reps[j].cursor().unwrap(), max).unwrap()
                            } else {
                                reps[d].export_for(reps[j].device_id().unwrap(), max).unwrap()
                            };
                            match rng.below(6) {
                                0 => {}                           // lost
                                1 => pending.push((j, ex.bytes)), // delayed
                                2 => {
                                    // delivered twice
                                    let r1 = reps[j].apply(&ex.bytes).unwrap();
                                    assert!(matches!(r1, Applied::Applied(_)), "{what} step {step}: {r1:?}");
                                    let r2 = applied(reps[j].apply(&ex.bytes).unwrap());
                                    assert_eq!(r2.applied, 0, "{what} step {step}: a duplicate changed something");
                                }
                                _ => {
                                    let r = reps[j].apply(&ex.bytes).unwrap();
                                    assert!(matches!(r, Applied::Applied(_)), "{what} step {step}: {r:?}");
                                }
                            }
                        }
                        _ => {
                            if !pending.is_empty() {
                                let (j, bytes) = pending.remove(rng.below(pending.len() as u64) as usize);
                                let r = reps[j].apply(&bytes).unwrap();
                                assert!(
                                    matches!(r, Applied::Applied(_) | Applied::NotYet { .. } | Applied::Stale { .. }),
                                    "{what} step {step}: a late bundle gave {r:?}"
                                );
                            }
                        }
                    }
                }
                // Whatever is still in flight arrives at the end, late.
                for (j, bytes) in pending.drain(..) {
                    let r = reps[j].apply(&bytes).unwrap();
                    assert!(
                        matches!(r, Applied::Applied(_) | Applied::NotYet { .. } | Applied::Stale { .. }),
                        "{what}: {r:?}"
                    );
                }
                sync_all(&reps, 3);
                let end = assert_all_equal(&dbs, &what);
                for (k, v) in &owned {
                    assert_eq!(end.get(k), v.as_ref(), "{what}: {k:?} lost its only writer's last write");
                }
                for (k, set) in &written {
                    let got = end.get(k).map(|v| match v {
                        Value::Int(i) => *i,
                        other => panic!("{other:?}"),
                    });
                    if !owned.contains_key(k) {
                        assert!(
                            set.contains(&got) || (got.is_none() && !set.iter().any(Option::is_some)),
                            "{what}: {k:?} = {got:?}, never written"
                        );
                    }
                }
                // Writes made after seeing everything win everywhere, in order.
                for (i, db) in dbs.iter().enumerate() {
                    db.put("items", "s0", &Value::Int(10_000 + i as i64)).unwrap();
                    sync_all(&reps, 50);
                }
                let end = assert_all_equal(&dbs, &what);
                assert_eq!(end.get(&("items".into(), "s0".into())), Some(&Value::Int(10_000 + n as i64 - 1)), "{what}");
                // Quiet: nothing more to send.
                for i in 0..n {
                    for j in 0..n {
                        if i != j {
                            let ex = reps[i].export(&reps[j].cursor().unwrap(), 100).unwrap();
                            assert_eq!(ex.entries, 0, "{what}: device {i} still has something for {j}");
                        }
                    }
                }
            }
        }
    });
}

/// Highest integer wins; anything beats a deletion.
struct HighestWins;
impl Resolver for HighestWins {
    fn pick(&self, _: &str, _: &str, a: &Candidate<'_>, b: &Candidate<'_>) -> Ordering {
        let n = |c: &Candidate<'_>| match c.value {
            Some(Value::Int(i)) => *i,
            _ => i64::MIN,
        };
        n(a).cmp(&n(b))
    }
}

#[test]
fn a_custom_policy_decides_concurrent_writes_everywhere_the_same() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let temps: Vec<Temp> = (0..3).map(|i| Temp::new(kind, &format!("pol{i}"))).collect();
        let dbs: Vec<Db> = temps.iter().map(|t| Db::open(&t.0, opts(kind, encrypted, false)).unwrap()).collect();
        let shared = Arc::new(AtomicU64::new(5_000_000));
        let reps: Vec<Replica<'_>> = dbs
            .iter()
            .map(|db| {
                let mut r = Replica::open(db, sync_opts(&shared, 0, Some([3; 32]))).unwrap();
                r.set_policy("scores", Policy::Custom(Arc::new(HighestWins)));
                r
            })
            .collect();
        trust_all(&reps);
        // Concurrent: the lowest value is written last in time, and still loses. In a collection
        // without the policy, the last write wins. A write's time is taken when sync first
        // sees it (ADR 0013, section 5), so each device stamps right after writing here.
        for (i, v) in [50, 90, 10].into_iter().enumerate() {
            dbs[i].put("scores", "k", &Value::Int(v)).unwrap();
            dbs[i].put("plain", "k", &Value::Int(v)).unwrap();
            reps[i].stamp_local_changes().unwrap();
        }
        // Different delivery orders.
        sync_pair(&reps[2], &reps[0], 1).unwrap();
        sync_pair(&reps[1], &reps[2], 1).unwrap();
        sync_all(&reps, 1);
        let end = assert_all_equal(&dbs, &what);
        assert_eq!(end[&("scores".into(), "k".into())], Value::Int(90), "{what}");
        assert_eq!(end[&("plain".into(), "k".into())], Value::Int(10), "{what}");
        // A later write that sees the winner replaces it even with a lower value: the policy
        // is only asked about concurrent writes.
        dbs[2].put("scores", "k", &Value::Int(1)).unwrap();
        sync_all(&reps, 1);
        let end = assert_all_equal(&dbs, &what);
        assert_eq!(end[&("scores".into(), "k".into())], Value::Int(1), "{what}");
    });
}

#[test]
fn plain_writes_are_synced_and_applied_writes_do_not_echo() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let (ta, tb) = (Temp::new(kind, "echo-a"), Temp::new(kind, "echo-b"));
        let a = Db::open(&ta.0, opts(kind, encrypted, false)).unwrap();
        let b = Db::open(&tb.0, opts(kind, encrypted, false)).unwrap();
        // Written before sync was ever turned on, and through plain Db calls afterwards.
        a.put("notes", "before", &Value::Str("old".into())).unwrap();
        let shared = Arc::new(AtomicU64::new(1));
        let ra = Replica::open(&a, sync_opts(&shared, 0, None)).unwrap();
        let rb = Replica::open(&b, sync_opts(&shared, 0, None)).unwrap();
        trust_all(&[
            Replica::open(&a, SyncOptions::default()).unwrap(),
            Replica::open(&b, SyncOptions::default()).unwrap(),
        ]);
        for i in 0..20 {
            a.put("notes", &format!("n{i}"), &Value::Int(i)).unwrap();
        }
        a.delete("notes", "n3").unwrap();
        a.put("notes", "n4", &Value::Int(44)).unwrap();
        a.delete("notes", "n5").unwrap();
        a.put("notes", "n5", &Value::Int(55)).unwrap(); // version starts again at 1
        let s = sync_pair(&ra, &rb, 7).unwrap();
        assert_eq!(s.applied, 20, "{what}: {s:?}");
        assert_eq!(dump(&a), dump(&b), "{what}");
        assert!(b.get("notes", "n3").unwrap().is_none());
        // Nothing comes back: b's applied writes are not new changes of b.
        assert_eq!(rb.export(&ra.cursor().unwrap(), 100).unwrap().entries, 0, "{what}: echo");
        assert_eq!(rb.status().unwrap().counter, 0, "{what}: b stamped writes it only applied");
        let s = sync_pair(&ra, &rb, 7).unwrap();
        assert_eq!(s.applied, 0, "{what}");
        // A delete on b reaches a.
        b.delete("notes", "n0").unwrap();
        sync_pair(&ra, &rb, 7).unwrap();
        assert!(a.get("notes", "n0").unwrap().is_none(), "{what}");
        assert_eq!(dump(&a), dump(&b), "{what}");
        // Sync's own collections are never synchronised.
        assert!(Replica::open(
            &a,
            SyncOptions { collections: Some(vec!["_sync_meta".into()]), ..SyncOptions::default() }
        )
        .is_err());
    });
}

// ---- killed and resumed --------------------------------------------------------------------

const CHILD_ENV: &str = "DRIPLY_SYNC_CHILD";

fn parse_kind(s: &str) -> BackendKind {
    BackendKind::parse(s).unwrap()
}

/// Run by `a_killed_sync_resumes_and_converges` in a child process, which it kills.
#[test]
fn child_process_syncs_until_killed() {
    let Ok(spec) = std::env::var(CHILD_ENV) else { return };
    let parts: Vec<&str> = spec.split('|').collect();
    let kind = parse_kind(parts[0]);
    let encrypted = parts[1] == "1";
    let round = parts[4];
    let a = Db::open(parts[2], opts(kind, encrypted, true)).unwrap();
    let b = Db::open(parts[3], opts(kind, encrypted, true)).unwrap();
    let ra = Replica::open(&a, SyncOptions { group_key: Some([1; 32]), ..SyncOptions::default() }).unwrap();
    let rb = Replica::open(&b, SyncOptions { group_key: Some([1; 32]), ..SyncOptions::default() }).unwrap();
    // Runs until the parent kills the process.
    for i in 0..u64::MAX {
        for (db, side) in [(&a, "a"), (&b, "b")] {
            db.update(|tx| {
                for k in 0..30 {
                    tx.put("items", &format!("{side}{round}_{i}_{k}"), &Value::Int(k))?;
                }
                Ok(())
            })
            .unwrap();
        }
        sync_pair(&ra, &rb, 7).unwrap();
    }
}

#[test]
fn a_killed_sync_resumes_and_converges() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let (ta, tb) = (Temp::new(kind, "kill-a"), Temp::new(kind, "kill-b"));
        {
            let a = Db::open(&ta.0, opts(kind, encrypted, true)).unwrap();
            let b = Db::open(&tb.0, opts(kind, encrypted, true)).unwrap();
            let reps = [
                Replica::open(&a, SyncOptions::default()).unwrap(),
                Replica::open(&b, SyncOptions::default()).unwrap(),
            ];
            trust_all(&reps);
        }
        let mut rng = Rng(0xD1E ^ kind as u64 ^ u64::from(encrypted) << 7);
        let mut total = 0;
        for round in 0..4 {
            let spec =
                format!("{}|{}|{}|{}|{round}", kind.as_str(), u8::from(encrypted), ta.0.display(), tb.0.display());
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "child_process_syncs_until_killed", "--test-threads=1", "--nocapture"])
                .env(CHILD_ENV, spec)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            std::thread::sleep(Duration::from_millis(300 + rng.below(900)));
            let _ = child.kill();
            let _ = child.wait();

            let a = Db::open(&ta.0, opts(kind, encrypted, true)).unwrap();
            let b = Db::open(&tb.0, opts(kind, encrypted, true)).unwrap();
            let (before_a, before_b) = (dump(&a), dump(&b));
            let sopts = SyncOptions { group_key: Some([1; 32]), ..SyncOptions::default() };
            let ra = Replica::open(&a, sopts.clone()).unwrap();
            let rb = Replica::open(&b, sopts).unwrap();
            sync_pair(&ra, &rb, 50).unwrap();
            let after = dump(&a);
            assert_eq!(after, dump(&b), "{what} round {round}");
            // Nothing written on either side was lost, and nothing was invented: the result is
            // exactly the union (every id is written by one side only, once).
            let mut union = before_a.clone();
            union.extend(before_b.clone());
            assert_eq!(after, union, "{what} round {round}");
            total = after.len();
        }
        assert!(total > 0, "{what}: the child never wrote anything");
    });
}

// ---- replay, reordering, tampering ---------------------------------------------------------

#[test]
fn replayed_reordered_and_tampered_bundles_are_refused_or_harmless() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let temps: Vec<Temp> = (0..3).map(|i| Temp::new(kind, &format!("tamper{i}"))).collect();
        let dbs: Vec<Db> = temps.iter().map(|t| Db::open(&t.0, opts(kind, encrypted, false)).unwrap()).collect();
        let shared = Arc::new(AtomicU64::new(1));
        let key = Some([5u8; 32]);
        let reps: Vec<Replica<'_>> =
            dbs.iter().map(|db| Replica::open(db, sync_opts(&shared, 0, key)).unwrap()).collect();
        let (a, b, c) = (&reps[0], &reps[1], &reps[2]);
        a.trust(b.device_id().unwrap(), "b").unwrap();
        b.trust(a.device_id().unwrap(), "a").unwrap();
        for i in 0..10 {
            dbs[0].put("items", &format!("r{i}"), &Value::Int(i)).unwrap();
        }

        // Replay.
        let ex1 = a.export(&b.cursor().unwrap(), 3).unwrap();
        assert!(ex1.more && ex1.entries == 3);
        assert_eq!(applied(b.apply(&ex1.bytes).unwrap()).applied, 3);
        let snapshot = dump(&dbs[1]);
        let r = applied(b.apply(&ex1.bytes).unwrap());
        assert_eq!((r.applied, r.skipped), (0, 3), "{what}");
        assert_eq!(dump(&dbs[1]), snapshot);

        // Reordered: a bundle made after another one arrives first, the older one later.
        let ex2 = a.export(&b.cursor().unwrap(), 3).unwrap();
        applied(b.apply(&ex2.bytes).unwrap());
        let ex3 = a.export(&b.cursor().unwrap(), 3).unwrap();
        applied(b.apply(&ex3.bytes).unwrap());
        let snapshot = dump(&dbs[1]);
        assert_eq!(applied(b.apply(&ex2.bytes).unwrap()).applied, 0, "{what}");
        assert_eq!(applied(b.apply(&ex1.bytes).unwrap()).applied, 0, "{what}");
        assert_eq!(dump(&dbs[1]), snapshot);
        // A bundle that depends on one not delivered yet: made for a cursor ahead of b.
        let ahead = Cursor { device: b.device_id().unwrap(), known: a.cursor().unwrap().known };
        dbs[0].put("items", "late", &Value::Int(1)).unwrap();
        let ex_ahead = a.export(&ahead, 100).unwrap();
        assert!(matches!(b.apply(&ex_ahead.bytes).unwrap(), Applied::NotYet { .. }), "{what}");
        assert_eq!(dump(&dbs[1]), snapshot, "{what}: NotYet changed something");

        // Every single changed byte is refused, and changes nothing.
        let ex = a.export(&b.cursor().unwrap(), 100).unwrap();
        for i in 0..ex.bytes.len() {
            let mut bad = ex.bytes.clone();
            bad[i] ^= 0x01;
            assert!(b.apply(&bad).is_err(), "{what}: bundle with byte {i} changed was accepted");
        }
        assert!(b.apply(&ex.bytes[..ex.bytes.len() - 1]).is_err(), "{what}: truncated");
        assert!(b.apply(&[]).is_err());
        assert_eq!(dump(&dbs[1]), snapshot, "{what}: a refused bundle changed something");

        // Untrusted sender, then misaddressed, revoked, wrong key, plaintext when required.
        let from_c = c.export(&b.cursor().unwrap(), 100).unwrap();
        assert!(matches!(b.apply(&from_c.bytes), Err(Error::Unauthorized(_))), "{what}: untrusted");
        let for_c = a.export(&c.cursor().unwrap(), 100).unwrap();
        assert!(matches!(b.apply(&for_c.bytes), Err(Error::InvalidInput(_))), "{what}: misaddressed");
        b.revoke(a.device_id().unwrap()).unwrap();
        assert!(matches!(b.apply(&ex.bytes), Err(Error::Unauthorized(_))), "{what}: revoked");
        b.trust(a.device_id().unwrap(), "a").unwrap();
        let other_key = Replica::open(&dbs[1], sync_opts(&shared, 0, Some([6; 32]))).unwrap();
        assert!(matches!(other_key.apply(&ex.bytes), Err(Error::Unauthorized(_))), "{what}: wrong group key");
        let plain_a = Replica::open(&dbs[0], sync_opts(&shared, 0, None)).unwrap();
        let plain = plain_a.export(&b.cursor().unwrap(), 100).unwrap();
        let strict =
            Replica::open(&dbs[1], SyncOptions { require_encryption: true, ..sync_opts(&shared, 0, key) }).unwrap();
        assert!(matches!(strict.apply(&plain.bytes), Err(Error::Unauthorized(_))), "{what}: plaintext");
        assert_eq!(dump(&dbs[1]), snapshot, "{what}");

        // The genuine bundle still applies afterwards.
        applied(b.apply(&ex.bytes).unwrap());
        assert_eq!(dump(&dbs[0]), dump(&dbs[1]), "{what}");
    });
}

// ---- restore -------------------------------------------------------------------------------

#[test]
fn a_restored_device_is_detected_and_recovers() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let (ta, tb, tcopy, tclone) =
            (Temp::new(kind, "rs-a"), Temp::new(kind, "rs-b"), Temp::new(kind, "rs-copy"), Temp::new(kind, "rs-clone"));
        let shared = Arc::new(AtomicU64::new(1));
        let o = opts(kind, encrypted, false);
        {
            let a = Db::open(&ta.0, o.clone()).unwrap();
            let b = Db::open(&tb.0, o.clone()).unwrap();
            let ra = Replica::open(&a, sync_opts(&shared, 0, None)).unwrap();
            let rb = Replica::open(&b, sync_opts(&shared, 0, None)).unwrap();
            ra.trust(rb.device_id().unwrap(), "b").unwrap();
            rb.trust(ra.device_id().unwrap(), "a").unwrap();
            for i in 0..5 {
                a.put("items", &format!("r{i}"), &Value::Int(i)).unwrap();
            }
            sync_pair(&ra, &rb, 2).unwrap();
            a.backup(&tcopy.0).unwrap();
            // Written after the copy, reaches b, then is lost on a by the restore.
            for i in 5..10 {
                a.put("items", &format!("r{i}"), &Value::Int(i)).unwrap();
            }
            a.put("items", "r0", &Value::Int(100)).unwrap();
            sync_pair(&ra, &rb, 2).unwrap();
        }
        // a is put back to the copy, and written again before syncing.
        let a = Db::open(&tcopy.0, o.clone()).unwrap();
        let b = Db::open(&tb.0, o.clone()).unwrap();
        let ra = Replica::open(&a, sync_opts(&shared, 0, None)).unwrap();
        let rb = Replica::open(&b, sync_opts(&shared, 0, None)).unwrap();
        for i in 0..3 {
            a.put("items", &format!("x{i}"), &Value::Int(i)).unwrap();
        }
        a.put("items", "r1", &Value::Int(111)).unwrap();
        let before_b = dump(&b);
        let ex = ra.export(&rb.cursor().unwrap(), 100).unwrap();
        assert!(matches!(rb.apply(&ex.bytes).unwrap(), Applied::Stale { .. }), "{what}: b did not notice");
        assert_eq!(dump(&b), before_b, "{what}: a diverged bundle changed b");
        // a learns it from b and recovers.
        let old = ra.replica_id().unwrap();
        let ex = rb.export(&ra.cursor().unwrap(), 100).unwrap();
        match ra.apply(&ex.bytes).unwrap() {
            Applied::Restored { old: o2, new, restamped } => {
                assert_eq!(o2, old);
                assert_ne!(new, old);
                assert!(restamped >= 4, "{what}: restamped {restamped}");
            }
            other => panic!("{what}: expected Restored, got {other:?}"),
        }
        sync_pair(&ra, &rb, 2).unwrap();
        let end = dump(&a);
        assert_eq!(end, dump(&b), "{what}");
        for i in 2..10 {
            assert_eq!(end[&("items".into(), format!("r{i}"))], Value::Int(i), "{what}: r{i}");
        }
        for i in 0..3 {
            assert!(end.contains_key(&("items".into(), format!("x{i}"))), "{what}: x{i} lost");
        }
        assert_eq!(end[&("items".into(), "r0".into())], Value::Int(100), "{what}: lost write came back");
        assert_eq!(end[&("items".into(), "r1".into())], Value::Int(111), "{what}: write after restore lost");

        // A copy used as another device without a new identity is refused; with one it joins.
        drop((ra, rb));
        a.backup(&tclone.0).unwrap();
        let clone = Db::open(&tclone.0, o.clone()).unwrap();
        let ra = Replica::open(&a, sync_opts(&shared, 0, None)).unwrap();
        let rc = Replica::open(&clone, sync_opts(&shared, 0, None)).unwrap();
        clone.put("items", "from_clone", &Value::Int(1)).unwrap();
        let ex = rc.export(&ra.cursor().unwrap(), 100).unwrap();
        assert!(matches!(ra.apply(&ex.bytes).unwrap(), Applied::Diverged { .. }), "{what}: clone not noticed");
        let new_dev = rc.new_identity().unwrap();
        ra.trust(new_dev, "clone").unwrap();
        rc.trust(ra.device_id().unwrap(), "a").unwrap();
        sync_pair(&ra, &rc, 5).unwrap();
        assert_eq!(dump(&a), dump(&clone), "{what}");
        assert!(a.get("items", "from_clone").unwrap().is_some());
    });
}

// ---- tombstones ----------------------------------------------------------------------------

#[test]
fn tombstones_are_kept_until_every_peer_has_them() {
    each_case(|kind, encrypted| {
        let what = format!("{} encrypted={encrypted}", kind.as_str());
        let temps: Vec<Temp> = (0..3).map(|i| Temp::new(kind, &format!("tomb{i}"))).collect();
        let dbs: Vec<Db> = temps.iter().map(|t| Db::open(&t.0, opts(kind, encrypted, false)).unwrap()).collect();
        let shared = Arc::new(AtomicU64::new(1));
        let keep = TombstoneRetention { min_age_ms: 0, max_age_ms: None };
        let reps: Vec<Replica<'_>> = dbs
            .iter()
            .map(|db| Replica::open(db, SyncOptions { tombstones: keep, ..sync_opts(&shared, 0, None) }).unwrap())
            .collect();
        trust_all(&reps);
        let (a, b, c) = (&reps[0], &reps[1], &reps[2]);
        dbs[0].put("items", "r1", &Value::Int(1)).unwrap();
        dbs[0].put("items", "r2", &Value::Int(2)).unwrap();
        sync_all(&reps, 10);
        // A bundle from c made while c still had r1 and r2 (for a cursor that knows nothing, so
        // it carries them), delivered much later.
        dbs[2].put("items", "c1", &Value::Int(3)).unwrap();
        let stale = c.export(&Cursor { device: a.device_id().unwrap(), known: Default::default() }, 100).unwrap();
        assert_eq!(stale.entries, 3);

        dbs[1].delete("items", "r1").unwrap();
        dbs[1].delete("items", "r2").unwrap();
        sync_pair(a, b, 10).unwrap();
        assert!(dbs[0].get("items", "r1").unwrap().is_none());
        // c has not confirmed the deletions: a keeps both tombstones.
        assert_eq!(a.purge_tombstones().unwrap(), 0, "{what}");
        assert_eq!(a.status().unwrap().tombstones, 2);
        sync_all(&reps, 10);
        assert!(dbs[2].get("items", "r1").unwrap().is_none(), "{what}: deletion did not reach c");
        assert_eq!(a.purge_tombstones().unwrap(), 2, "{what}");
        assert_eq!(a.status().unwrap().tombstones, 0);
        // The stale bundle still has r2 alive: it must not come back.
        let r = applied(a.apply(&stale.bytes).unwrap());
        assert_eq!(r.applied, 0, "{what}: {r:?}");
        assert!(dbs[0].get("items", "r2").unwrap().is_none(), "{what}: a deleted record came back");
        sync_all(&reps, 10);
        assert_all_equal(&dbs, &what);

        // Forced purge by age: a device that missed the deletion must be seeded again.
        dbs[0].put("items", "r3", &Value::Int(3)).unwrap();
        sync_all(&reps, 10);
        dbs[1].delete("items", "r3").unwrap();
        sync_pair(a, b, 10).unwrap();
        let force = Replica::open(
            &dbs[0],
            SyncOptions {
                tombstones: TombstoneRetention { min_age_ms: 0, max_age_ms: Some(0) },
                ..sync_opts(&shared, 0, None)
            },
        )
        .unwrap();
        assert_eq!(force.purge_tombstones().unwrap(), 1, "{what}");
        assert!(
            matches!(a.export(&c.cursor().unwrap(), 100), Err(Error::Conflict(_))),
            "{what}: fell behind not reported"
        );
        // b still has the tombstone and gives it to c, after which a can talk to c again.
        sync_pair(b, c, 10).unwrap();
        assert!(dbs[2].get("items", "r3").unwrap().is_none());
        sync_all(&reps, 10);
        assert_all_equal(&dbs, &what);
    });
}
