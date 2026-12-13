//! Format migration framework (ADR 0004, experimental), on every backend, with
//! encryption off and on.
//!
//! There is no real v2 yet, so these tests use a TEST-ONLY fake plan: v1 -> "v2" adds
//! marker keys. They prove the framework's guarantees, not any real migration. Failures
//! are injected at the storage trait (failed put, failed commit, a commit that landed but
//! was not acknowledged); a real process kill or torn write is not simulated.
//!
//! "Untouched" is checked on the logical content (every key and value) on all backends,
//! and on raw file bytes too for SQLite and LMDB. redb rewrites bytes of its file on any
//! open (header/allocator state), refused or not, so raw bytes cannot be compared there.

use driply_core::{
    BackendKind, Db, Encryption, Error, MigrationPlan, MigrationPolicy, MigrationStep, Options, Result, Value,
};
use driply_storage::{open_backend, Backend, BackendOptions, KvRead, KvWrite};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

// ---- fake steps -----------------------------------------------------------------

fn mk(kv: &mut dyn KvWrite, name: &str) -> Result<()> {
    kv.put(&driply_core::meta_key(name), b"yes")
}
/// v1 -> v2: three writes, then the framework adds the version bump (4 puts in all).
fn v1_to_v2(kv: &mut dyn KvWrite) -> Result<()> {
    mk(kv, "marker_a")?;
    mk(kv, "marker_b")?;
    mk(kv, "marker_c")
}
fn v1_to_v2_fails_midway(kv: &mut dyn KvWrite) -> Result<()> {
    mk(kv, "marker_a")?;
    mk(kv, "marker_b")?;
    Err(Error::Io("step blew up".into()))
}
fn v1_to_v2_touches_version(kv: &mut dyn KvWrite) -> Result<()> {
    kv.put(&driply_core::meta_key("format_version"), &9u64.to_be_bytes())
}
fn v2_to_v3(kv: &mut dyn KvWrite) -> Result<()> {
    mk(kv, "marker_v3")
}
fn v2_to_v3_fails(_: &mut dyn KvWrite) -> Result<()> {
    Err(Error::Io("v3 step blew up".into()))
}
fn step(from: u64, apply: fn(&mut dyn KvWrite) -> Result<()>) -> MigrationStep {
    MigrationStep { from, name: "test-step", apply }
}
fn plan_v2() -> MigrationPlan {
    MigrationPlan::new(1, vec![step(1, v1_to_v2)]).unwrap()
}

// ---- fixtures ---------------------------------------------------------------------

struct Temp(PathBuf, BackendKind);
impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-mig-{}-{}-{}-{name}.drip",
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
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
    fn bytes(&self) -> Vec<u8> {
        let mut out = std::fs::read(&self.0).unwrap();
        for s in self.1.sidecar_files(&self.0) {
            // The LMDB lock file is not database content: it holds reader slots and, on macOS,
            // semaphore names, and it changed on every open in the macOS CI job.
            if s.exists() && self.1 != BackendKind::Lmdb {
                out.extend(std::fs::read(s).unwrap());
            }
        }
        out
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        self.clean();
    }
}

fn enc_for(on: bool) -> Option<Encryption> {
    on.then(|| Encryption::raw_key([7; 32]))
}
fn opts(kind: BackendKind, enc: bool) -> Options {
    Options { backend: kind, max_size_bytes: 256 * 1024 * 1024, encryption: enc_for(enc), ..Options::default() }
}
/// Run `test` for every backend, plaintext and encrypted.
fn each(test: impl Fn(BackendKind, bool)) {
    for kind in BackendKind::available() {
        for enc in [false, true] {
            test(kind, enc);
        }
    }
}

/// A closed format-1 database with some user data.
fn make_v1(t: &Temp, enc: bool) {
    let db = Db::open(&t.0, opts(t.1, enc)).unwrap();
    for i in 0..5 {
        db.put("people", &format!("p{i}"), &Value::map([("n", Value::Int(i))])).unwrap();
    }
    db.append("log", "e1", &Value::from("hello")).unwrap();
    assert_eq!(db.info().unwrap().format_version, 1);
}

type Dump = Vec<(Vec<u8>, Vec<u8>)>;
/// Every logical key/value of a CLOSED database (decrypted if it is encrypted).
fn dump(t: &Temp, enc: bool) -> Dump {
    let b = open_backend(
        t.1,
        &t.0,
        BackendOptions {
            create: false,
            max_size_bytes: 256 * 1024 * 1024,
            encryption: enc_for(enc),
            ..BackendOptions::default()
        },
    )
    .unwrap();
    let r = b.read().unwrap();
    r.scan(&[0], &[0xFF], 1_000_000, false).unwrap()
}
fn version_of(d: &Dump) -> u64 {
    let key = driply_core::meta_key("format_version");
    let v = &d.iter().find(|(k, _)| *k == key).expect("format_version present").1;
    u64::from_be_bytes(v.as_slice().try_into().unwrap())
}
fn has(d: &Dump, name: &str) -> bool {
    let key = driply_core::meta_key(name);
    d.iter().any(|(k, _)| *k == key)
}
fn migrate(t: &Temp, enc: bool, plan: &MigrationPlan, backup: Option<&Path>) -> Result<Db> {
    Db::open_migrating(&t.0, opts(t.1, enc), plan, MigrationPolicy::Migrate, backup)
}
fn code<T>(r: Result<T>) -> (&'static str, String) {
    match r {
        Ok(_) => panic!("expected an error"),
        Err(e) => (e.code(), e.message().to_string()),
    }
}

// ---- fault-injecting backend (same idea as tests/fault_injection.rs) ----------------

#[derive(Default)]
struct Plan {
    fail_commit_before: AtomicBool,
    fail_commit_after: AtomicBool,
    fail_put_number: AtomicUsize,
    commits_seen: AtomicUsize,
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
fn injected(what: &str) -> Error {
    Error::Io(format!("injected fault: {what}"))
}
impl Backend for Faulty {
    fn kind(&self) -> BackendKind {
        self.inner.kind()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        self.inner.read()
    }
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        Ok(Box::new(FaultyWrite { inner: self.inner.write()?, plan: self.plan.clone(), puts: 0 }))
    }
    fn disk_bytes(&self) -> Result<u64> {
        self.inner.disk_bytes()
    }
    fn is_encrypted(&self) -> bool {
        self.inner.is_encrypted()
    }
}
impl KvRead for FaultyWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, s: &[u8], e: &[u8], limit: usize, rev: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.inner.scan(s, e, limit, rev)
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
            return Err(injected("commit before durability"));
        }
        this.inner.commit()?;
        if this.plan.fail_commit_after.load(Ordering::SeqCst) {
            return Err(injected("acknowledgement lost after commit"));
        }
        Ok(())
    }
}
/// Open the file through the fault wrapper and run the migration; the Db is dropped
/// before returning so the file is closed.
fn migrate_faulty(t: &Temp, enc: bool, plan: &MigrationPlan, faults: &Arc<Plan>) -> Result<()> {
    let real = open_backend(
        t.1,
        &t.0,
        BackendOptions {
            create: false,
            max_size_bytes: 256 * 1024 * 1024,
            encryption: enc_for(enc),
            ..BackendOptions::default()
        },
    )?;
    Db::with_backend_migrating(
        Box::new(Faulty { inner: real, plan: faults.clone() }),
        &opts(t.1, enc),
        plan,
        MigrationPolicy::Migrate,
    )
    .map(|_| ())
}

// ---- tests --------------------------------------------------------------------------

#[test]
fn opt_in_migrates_and_keeps_user_data() {
    each(|kind, enc| {
        let t = Temp::new(kind, "optin");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        assert_eq!(version_of(&before), 1);
        {
            let db = migrate(&t, enc, &plan_v2(), None).unwrap();
            assert_eq!(db.info().unwrap().format_version, 2);
            assert!(db.get("people", "p3").unwrap().is_some());
        }
        let after = dump(&t, enc);
        assert_eq!(version_of(&after), 2);
        for m in ["marker_a", "marker_b", "marker_c"] {
            assert!(has(&after, m), "{m} missing on {kind:?} enc={enc}");
        }
        // Everything that was there is still there, unchanged, apart from the version.
        let key = driply_core::meta_key("format_version");
        for (k, v) in before.iter().filter(|(k, _)| *k != key) {
            assert!(after.iter().any(|(k2, v2)| k2 == k && v2 == v), "key lost or changed on {kind:?}");
        }
    });
}

#[test]
fn older_file_is_refused_by_default_and_left_untouched() {
    each(|kind, enc| {
        let t = Temp::new(kind, "refuse");
        make_v1(&t, enc);
        let bytes = t.bytes();
        let before = dump(&t, enc);
        // Default policy.
        let r = Db::open_migrating(&t.0, opts(kind, enc), &plan_v2(), MigrationPolicy::default(), None);
        let (c, msg) = code(r);
        assert_eq!(c, "invalid_input");
        assert!(msg.contains("migrat") && msg.contains("older"), "unhelpful message: {msg}");
        assert!(
            kind == BackendKind::Redb || t.bytes() == bytes,
            "refused open modified the file on {kind:?} enc={enc}"
        );
        assert!(dump(&t, enc) == before);
    });
}

#[test]
fn newer_file_is_refused_untouched_even_with_migration_enabled() {
    each(|kind, enc| {
        let t = Temp::new(kind, "newer");
        make_v1(&t, enc);
        drop(migrate(&t, enc, &plan_v2(), None).unwrap()); // now a v2 file
        let bytes = t.bytes();
        let before = dump(&t, enc);
        // Today's build (target 1) and a Migrate policy: still refused.
        let (c, msg) = code(Db::open(&t.0, opts(kind, enc)));
        assert_eq!((c, msg.contains("newer")), ("invalid_input", true), "{msg}");
        let r = Db::open_migrating(&t.0, opts(kind, enc), &MigrationPlan::current(), MigrationPolicy::Migrate, None);
        assert_eq!(code(r).0, "invalid_input");
        assert!(
            kind == BackendKind::Redb || t.bytes() == bytes,
            "refusing a newer file modified it on {kind:?} enc={enc}"
        );
        assert!(dump(&t, enc) == before);
    });
}

#[test]
fn step_failing_midway_leaves_the_file_as_it_was_and_a_retry_works() {
    each(|kind, enc| {
        let t = Temp::new(kind, "failmid");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        let bad = MigrationPlan::new(1, vec![step(1, v1_to_v2_fails_midway)]).unwrap();
        let (c, msg) = code(migrate(&t, enc, &bad, None));
        assert_eq!(c, "io");
        assert!(msg.contains("blew up"));
        let after = dump(&t, enc);
        assert_eq!(before, after, "partial writes survived on {kind:?} enc={enc}");
        assert!(!has(&after, "marker_a"));
        // A fixed step list then succeeds.
        drop(migrate(&t, enc, &plan_v2(), None).unwrap());
        assert_eq!(version_of(&dump(&t, enc)), 2);
    });
}

#[test]
fn step_that_changes_format_version_itself_is_rejected() {
    each(|kind, enc| {
        let t = Temp::new(kind, "tamper");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        let bad = MigrationPlan::new(1, vec![step(1, v1_to_v2_touches_version)]).unwrap();
        assert_eq!(code(migrate(&t, enc, &bad, None)).0, "corruption");
        assert_eq!(before, dump(&t, enc));
    });
}

#[test]
fn later_step_failing_leaves_the_last_good_version_and_resumes() {
    each(|kind, enc| {
        let t = Temp::new(kind, "multi");
        make_v1(&t, enc);
        let bad = MigrationPlan::new(1, vec![step(1, v1_to_v2), step(2, v2_to_v3_fails)]).unwrap();
        assert_eq!(code(migrate(&t, enc, &bad, None)).0, "io");
        let mid = dump(&t, enc);
        assert_eq!(version_of(&mid), 2, "step 1 is committed on its own");
        assert!(has(&mid, "marker_a") && !has(&mid, "marker_v3"));
        // Fixed plan resumes from v2: step 1 must not run again.
        let good = MigrationPlan::new(1, vec![step(1, v1_to_v2_fails_midway), step(2, v2_to_v3)]).unwrap();
        drop(migrate(&t, enc, &good, None).unwrap());
        let end = dump(&t, enc);
        assert_eq!(version_of(&end), 3);
        assert!(has(&end, "marker_v3"));
    });
}

#[test]
fn crash_or_failure_at_every_write_and_at_commit_leaves_the_old_file() {
    each(|kind, enc| {
        let t = Temp::new(kind, "sweep");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        // The step does 3 puts and the framework 1 more: fail each in turn.
        for n in 1..=4 {
            let faults = Arc::new(Plan::default());
            faults.fail_put_number.store(n, Ordering::SeqCst);
            let r = migrate_faulty(&t, enc, &plan_v2(), &faults);
            assert_eq!(code(r).0, "io", "put {n} did not fail on {kind:?} enc={enc}");
            assert_eq!(dump(&t, enc), before, "put {n} failure left a trace on {kind:?} enc={enc}");
        }
        // Failure at the commit itself.
        let faults = Arc::new(Plan::default());
        faults.fail_commit_before.store(true, Ordering::SeqCst);
        assert_eq!(code(migrate_faulty(&t, enc, &plan_v2(), &faults)).0, "io");
        assert_eq!(faults.commits_seen.load(Ordering::SeqCst), 1);
        assert_eq!(dump(&t, enc), before, "failed commit left a trace on {kind:?} enc={enc}");
        // A 5th put does not exist, so a "failure" there never fires and the migration completes.
        let faults = Arc::new(Plan::default());
        faults.fail_put_number.store(5, Ordering::SeqCst);
        migrate_faulty(&t, enc, &plan_v2(), &faults).unwrap();
        assert_eq!(version_of(&dump(&t, enc)), 2);
    });
}

#[test]
fn commit_that_landed_but_was_not_acknowledged_is_complete_and_repeat_is_a_noop() {
    each(|kind, enc| {
        let t = Temp::new(kind, "ackloss");
        make_v1(&t, enc);
        let faults = Arc::new(Plan::default());
        faults.fail_commit_after.store(true, Ordering::SeqCst);
        assert_eq!(code(migrate_faulty(&t, enc, &plan_v2(), &faults)).0, "io");
        let landed = dump(&t, enc);
        assert_eq!(version_of(&landed), 2, "landed commit must be a whole migration");
        assert!(has(&landed, "marker_c"));
        // Retrying is safe and writes nothing: any commit attempt would fail here.
        let faults = Arc::new(Plan::default());
        faults.fail_commit_before.store(true, Ordering::SeqCst);
        migrate_faulty(&t, enc, &plan_v2(), &faults).unwrap();
        assert_eq!(faults.commits_seen.load(Ordering::SeqCst), 0, "no-op open committed");
        assert_eq!(dump(&t, enc), landed);
    });
}

#[test]
fn migrating_twice_is_a_noop() {
    each(|kind, enc| {
        let t = Temp::new(kind, "twice");
        make_v1(&t, enc);
        drop(migrate(&t, enc, &plan_v2(), None).unwrap());
        let first = dump(&t, enc);
        // Even a step that would fail must not run again.
        let would_fail = MigrationPlan::new(1, vec![step(1, v1_to_v2_fails_midway)]).unwrap();
        drop(migrate(&t, enc, &would_fail, None).unwrap());
        assert_eq!(dump(&t, enc), first);
        // And with the refusing policy a current file opens fine.
        drop(Db::open_migrating(&t.0, opts(kind, enc), &plan_v2(), MigrationPolicy::Refuse, None).unwrap());
    });
}

#[test]
fn file_older_than_the_oldest_supported_version_is_refused() {
    each(|kind, enc| {
        let t = Temp::new(kind, "tooold");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        let plan = MigrationPlan::new(2, vec![step(2, v2_to_v3)]).unwrap();
        let (c, msg) = code(migrate(&t, enc, &plan, None));
        assert_eq!((c, msg.contains("oldest")), ("invalid_input", true), "{msg}");
        assert_eq!(dump(&t, enc), before);
    });
}

#[test]
fn wrong_workspace_is_unauthorized_and_does_not_migrate() {
    each(|kind, enc| {
        let t = Temp::new(kind, "ws");
        make_v1(&t, enc); // workspace 1
        let before = dump(&t, enc);
        let o = Options { workspace: Some(2), ..opts(kind, enc) };
        let r = Db::open_migrating(&t.0, o, &plan_v2(), MigrationPolicy::Migrate, None);
        assert_eq!(code(r).0, "unauthorized");
        assert_eq!(dump(&t, enc), before, "an unauthorised open migrated the file");
    });
}

#[test]
fn backup_before_migrate_holds_the_old_version() {
    each(|kind, enc| {
        let t = Temp::new(kind, "bk");
        let bk = Temp::new(kind, "bk-copy");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        drop(migrate(&t, enc, &plan_v2(), Some(&bk.0)).unwrap());
        assert_eq!(version_of(&dump(&t, enc)), 2);
        let saved = dump(&bk, enc);
        assert_eq!(version_of(&saved), 1, "backup must hold the pre-migration version");
        assert_eq!(saved, before);
        // The backup is a normal v1 file that today's build opens.
        let db = Db::open(&bk.0, opts(kind, enc)).unwrap();
        assert!(db.get("people", "p0").unwrap().is_some());
    });
}

#[test]
fn backup_failure_stops_the_migration_and_no_backup_is_made_when_not_needed() {
    each(|kind, enc| {
        let t = Temp::new(kind, "bkfail");
        let bk = Temp::new(kind, "bkfail-copy");
        make_v1(&t, enc);
        let before = dump(&t, enc);
        std::fs::write(&bk.0, b"already here").unwrap();
        assert_eq!(code(migrate(&t, enc, &plan_v2(), Some(&bk.0))).0, "invalid_input");
        assert_eq!(dump(&t, enc), before, "migration ran although the backup failed");
        assert_eq!(std::fs::read(&bk.0).unwrap(), b"already here");
        bk.clean();
        // Refused open: no backup file appears.
        let r = Db::open_migrating(&t.0, opts(kind, enc), &plan_v2(), MigrationPolicy::Refuse, Some(&bk.0));
        assert_eq!(code(r).0, "invalid_input");
        assert!(!bk.0.exists());
        // Already current: no backup file appears either.
        drop(migrate(&t, enc, &plan_v2(), None).unwrap());
        drop(migrate(&t, enc, &plan_v2(), Some(&bk.0)).unwrap());
        assert!(!bk.0.exists());
    });
}

#[test]
fn todays_open_still_writes_and_reads_format_1() {
    each(|kind, enc| {
        let t = Temp::new(kind, "today");
        make_v1(&t, enc);
        assert_eq!(version_of(&dump(&t, enc)), 1);
        assert_eq!(driply_core::FORMAT_VERSION, 1);
        // The empty built-in plan opens a v1 file with migration enabled and changes nothing.
        drop(
            Db::open_migrating(&t.0, opts(kind, enc), &MigrationPlan::current(), MigrationPolicy::Migrate, None)
                .unwrap(),
        );
        assert_eq!(version_of(&dump(&t, enc)), 1);
    });
}
