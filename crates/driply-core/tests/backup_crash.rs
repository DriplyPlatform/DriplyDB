//! Interrupted backups (DRIP backup crash safety).
//!
//! Contract under test: whatever happens to a backup half way, the destination path
//! either does not exist, or fails to open, or opens and equals the source exactly.
//! A file that opens as a valid but incomplete backup is the failure we hunt for.
//!
//! Three ways of interrupting:
//!   1. the source fails (an error from `scan`) at every page of the copy;
//!   2. a child process aborts itself (no destructors, like a crash) at every page;
//!   3. a child process is killed from outside after many different delays, which
//!      also lands inside the commit and the final file operations.
//!
//! (1) and (2) are deterministic. (3) is timing-dependent, so which step it hits
//! varies run to run; the invariant it checks does not.
//!
//! NOT covered: power loss (no real fsync loss is simulated; `redb` power-loss
//! behaviour is covered elsewhere), failures of the destination storage itself
//! (disk full, write errors: `backup` opens the destination internally, so a test
//! cannot inject there), and a crash of the whole OS.

use driply_core::{BackendKind, Db, Durability, Encryption, Error, Options, Result, Value};
use driply_storage::{open_backend, Backend, BackendOptions, KvRead, KvWrite};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

type Dump = BTreeMap<Vec<u8>, Vec<u8>>;

const CHILD_ENV: &str = "DRIPLY_BACKUP_CRASH_CHILD";

/// Pairs in the source; backup copies 1000 at a time, so this is several pages.
const RECORDS: usize = 3500;

struct Files(PathBuf, BackendKind);
impl Files {
    fn new(kind: BackendKind, tag: &str) -> Files {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-bcrash-{}-{}-{tag}-{}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let f = Files(p, kind);
        f.clean();
        f
    }
    fn clean(&self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
    /// Every file in the temp dir that belongs to this destination, whatever its suffix.
    fn related(&self) -> Vec<PathBuf> {
        let name = self.0.file_name().unwrap().to_string_lossy().into_owned();
        let mut v: Vec<PathBuf> = std::fs::read_dir(self.0.parent().unwrap())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with(&name))
            .collect();
        v.sort();
        v
    }
}
impl Drop for Files {
    fn drop(&mut self) {
        for p in self.related() {
            let _ = std::fs::remove_file(p);
        }
    }
}

fn options(kind: BackendKind, encrypted: bool) -> Options {
    Options {
        backend: kind,
        durability: fast(kind),
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([21; 32])),
        ..Options::default()
    }
}

fn fill(db: &Db, n: usize) {
    for chunk in 0..n.div_ceil(250) {
        db.update(|t| {
            for i in chunk * 250..((chunk + 1) * 250).min(n) {
                t.put("things", &format!("t{i:06}"), &Value::Int(i as i64))?;
            }
            Ok(())
        })
        .unwrap();
    }
}

fn dump(db: &Db) -> Dump {
    let r = db.read().unwrap();
    let mut out = BTreeMap::new();
    let (mut start, end) = (vec![0u8], vec![0xFFu8]);
    loop {
        let page = driply_core::Read::kv(&r).scan(&start, &end, 1000, false).unwrap();
        out.extend(page.iter().cloned());
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    out
}

// ---- a source that fails or aborts at the Nth scan --------------------------------

#[derive(Clone, Copy)]
enum Fault {
    /// Return an error from the Nth scan (1-based).
    Error(usize),
    /// End the whole process at the Nth scan with `exit`: no unwinding, no destructors (`abort` would work too but is very slow on Windows because of crash reporting).
    Abort(usize),
}

struct Flaky {
    inner: Box<dyn Backend>,
    fault: Option<Fault>,
    /// Opening a database scans too; the fault only counts once this is set.
    armed: Arc<AtomicBool>,
}
struct FlakyRead<'a> {
    inner: Box<dyn KvRead + 'a>,
    fault: Option<Fault>,
    armed: Arc<AtomicBool>,
    scans: AtomicUsize,
}
impl Backend for Flaky {
    fn kind(&self) -> BackendKind {
        self.inner.kind()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        Ok(Box::new(FlakyRead {
            inner: self.inner.read()?,
            fault: self.fault,
            armed: self.armed.clone(),
            scans: AtomicUsize::new(0),
        }))
    }
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        self.inner.write()
    }
    fn disk_bytes(&self) -> Result<u64> {
        self.inner.disk_bytes()
    }
    fn is_encrypted(&self) -> bool {
        self.inner.is_encrypted()
    }
}
impl KvRead for FlakyRead<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.armed.load(Ordering::SeqCst) {
            return self.inner.scan(start, end, limit, reverse);
        }
        let n = self.scans.fetch_add(1, Ordering::SeqCst) + 1;
        match self.fault {
            Some(Fault::Error(at)) if at == n => return Err(Error::Io(format!("injected scan failure #{n}"))),
            Some(Fault::Abort(at)) if at == n => std::process::exit(86), // no unwinding, no destructors
            _ => {}
        }
        self.inner.scan(start, end, limit, reverse)
    }
}

/// Open the source file through a [`Flaky`] wrapper.
fn flaky_db(path: &Path, opts: &Options, fault: Option<Fault>) -> (Db, Arc<AtomicBool>) {
    let real = open_backend(
        opts.backend,
        path,
        BackendOptions {
            create: false,
            durability: opts.durability,
            max_size_bytes: opts.max_size_bytes,
            encryption: opts.encryption.clone(),
            ..BackendOptions::default()
        },
    )
    .unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let db = Db::with_backend(Box::new(Flaky { inner: real, fault, armed: armed.clone() }), opts).unwrap();
    (db, armed)
}

fn make_source(kind: BackendKind, encrypted: bool, tag: &str) -> (Files, Options) {
    let src = Files::new(kind, tag);
    let opts = options(kind, encrypted);
    let db = Db::open(&src.0, opts.clone()).unwrap();
    fill(&db, RECORDS);
    drop(db);
    (src, opts)
}

/// The contract. Returns what it found, for the tests' own bookkeeping.
#[derive(Debug, PartialEq)]
enum Found {
    Absent,
    WontOpen,
    EqualsSource,
}

fn check_destination(dest: &Path, opts: &Options, expected: &Dump, what: &str) -> Found {
    if !dest.exists() {
        return Found::Absent;
    }
    match Db::open(dest, Options { create: false, ..opts.clone() }) {
        Err(e) => {
            assert!(!e.message().is_empty(), "{what}: an open failure must carry a message");
            Found::WontOpen
        }
        Ok(db) => {
            assert!(
                &dump(&db) == expected,
                "{what}: destination opens but is NOT equal to the source ({} pairs vs {} expected): \
                 a partial file looks like a valid backup",
                dump(&db).len(),
                expected.len()
            );
            Found::EqualsSource
        }
    }
}

fn each_case(test: impl Fn(BackendKind, bool)) {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            test(kind, encrypted);
        }
    }
}

/// Number of scan calls a successful backup of the fixture makes (pages + final empty
/// or short page), found by counting rather than assuming.
fn scans_in_full_backup(src: &Files, opts: &Options) -> usize {
    let (db, armed) = flaky_db(&src.0, opts, Some(Fault::Error(usize::MAX)));
    armed.store(true, Ordering::SeqCst);
    let d = Files::new(opts.backend, "count");
    db.backup(&d.0).unwrap();
    // 3500 pairs + a handful of catalog keys: 4 pages of at most 1000.
    let pairs = dump(&Db::open(&d.0, Options { create: false, ..opts.clone() }).unwrap()).len();
    pairs.div_ceil(1000)
}

#[test]
fn source_failure_at_every_page_leaves_no_false_backup_and_leaves_the_source_alone() {
    each_case(|kind, encrypted| {
        let (src, opts) = make_source(kind, encrypted, "scanerr");
        let before = dump(&Db::open(&src.0, opts.clone()).unwrap());
        let pages = scans_in_full_backup(&src, &opts);
        assert!(pages >= 4, "fixture must span several pages, got {pages}");
        for at in 1..=pages {
            let what = format!("{} encrypted={encrypted} scan #{at}", kind.as_str());
            let dest = Files::new(kind, "dest");
            let (db, armed) = flaky_db(&src.0, &opts, Some(Fault::Error(at)));
            armed.store(true, Ordering::SeqCst);
            let err = db.backup(&dest.0).expect_err(&what);
            armed.store(false, Ordering::SeqCst);
            assert!(err.message().contains("injected"), "{what}: wrong error {err:?}");
            check_destination(&dest.0, &opts, &before, &what);
            // A failed backup must not leave anything behind under the destination name.
            assert!(dest.related().is_empty(), "{what}: files left behind: {:?}", dest.related());
            // The source is untouched, in the same process and after a fresh open.
            assert!(dump(&db) == before, "{what}: source changed");
            drop(db);
            assert!(dump(&Db::open(&src.0, opts.clone()).unwrap()) == before, "{what}: source changed on disk");
            // Retry to the same path works and is exact.
            let healthy = Db::open(&src.0, opts.clone()).unwrap();
            healthy.backup(&dest.0).unwrap_or_else(|e| panic!("{what}: retry failed: {e:?}"));
            assert_eq!(check_destination(&dest.0, &opts, &before, &what), Found::EqualsSource, "{what}: retry result");
        }
    });
}

#[test]
fn a_finished_backup_leaves_only_the_destination_and_refuses_to_overwrite_it() {
    each_case(|kind, encrypted| {
        let (src, opts) = make_source(kind, encrypted, "done");
        let db = Db::open(&src.0, opts.clone()).unwrap();
        let before = dump(&db);
        let dest = Files::new(kind, "dest");
        db.backup(&dest.0).unwrap();
        assert_eq!(check_destination(&dest.0, &opts, &before, "complete"), Found::EqualsSource);
        let names: Vec<_> = dest.related();
        for p in &names {
            assert!(
                p == &dest.0 || kind.sidecar_files(&dest.0).contains(p),
                "{}: stray file after a successful backup: {p:?}",
                kind.as_str()
            );
        }
        // Documented behaviour: an existing destination is never overwritten.
        db.put("things", "extra", &Value::Int(1)).unwrap();
        let err = db.backup(&dest.0).expect_err("second backup to the same path");
        assert!(err.message().contains("already exists"), "{err:?}");
        assert_eq!(check_destination(&dest.0, &opts, &before, "after refused overwrite"), Found::EqualsSource);
    });
}

#[test]
fn a_missing_destination_directory_fails_cleanly() {
    each_case(|kind, encrypted| {
        let (src, opts) = make_source(kind, encrypted, "nodir");
        let db = Db::open(&src.0, opts.clone()).unwrap();
        let dest = std::env::temp_dir().join(format!("driply-no-such-dir-{}", std::process::id())).join("b.drip");
        assert!(db.backup(&dest).is_err());
        assert!(!dest.exists());
    });
}

// ---- real process death --------------------------------------------------------

/// Entry point of the child process. When run as an ordinary test it does nothing.
/// The parent re-runs this very test binary with `CHILD_ENV` set.
#[test]
fn child_process_runs_one_backup() {
    let Ok(spec) = std::env::var(CHILD_ENV) else { return };
    // spec = kind|encrypted|src|dest|abort_at (abort_at 0 = never)
    let f: Vec<&str> = spec.split('|').collect();
    let kind = BackendKind::available().into_iter().find(|k| k.as_str() == f[0]).unwrap();
    let opts = options(kind, f[1] == "1");
    let abort_at: usize = f[4].parse().unwrap();
    let fault = (abort_at > 0).then_some(Fault::Abort(abort_at));
    let (db, armed) = flaky_db(Path::new(f[2]), &opts, fault);
    armed.store(true, Ordering::SeqCst);
    db.backup(f[3]).unwrap();
}

fn spawn_child(kind: BackendKind, encrypted: bool, src: &Path, dest: &Path, abort_at: usize) -> std::process::Child {
    let spec = format!("{}|{}|{}|{}|{abort_at}", kind.as_str(), u8::from(encrypted), src.display(), dest.display());
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_process_runs_one_backup", "--test-threads=1", "--nocapture"])
        .env(CHILD_ENV, spec)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

#[test]
fn a_crash_at_every_page_never_leaves_a_false_backup() {
    each_case(|kind, encrypted| {
        let (src, opts) = make_source(kind, encrypted, "abort");
        let before = dump(&Db::open(&src.0, opts.clone()).unwrap());
        let pages = scans_in_full_backup(&src, &opts);
        for at in 1..=pages {
            let what = format!("{} encrypted={encrypted} abort at scan #{at}", kind.as_str());
            let dest = Files::new(kind, "dest");
            let status = spawn_child(kind, encrypted, &src.0, &dest.0, at).wait().unwrap();
            assert!(!status.success(), "{what}: the child was supposed to die");
            check_destination(&dest.0, &opts, &before, &what);
            assert!(dump(&Db::open(&src.0, opts.clone()).unwrap()) == before, "{what}: source changed");
            // Retry: whatever the dead process left, the same path must be usable
            // again, either by the backup itself or after the documented clean-up.
            let db = Db::open(&src.0, opts.clone()).unwrap();
            if let Err(e) = db.backup(&dest.0) {
                panic!("{what}: retry to the same path failed: {e:?}; leftovers {:?}", dest.related());
            }
            assert_eq!(check_destination(&dest.0, &opts, &before, &what), Found::EqualsSource, "{what}: retry");
        }
    });
}

#[test]
fn killing_the_backup_process_after_any_delay_never_leaves_a_false_backup() {
    each_case(|kind, encrypted| {
        // A bigger source so the copy lasts long enough to be hit at different steps.
        let src = Files::new(kind, "kill");
        let opts = options(kind, encrypted);
        let db = Db::open(&src.0, opts.clone()).unwrap();
        fill(&db, 5_000);
        let before = dump(&db);
        drop(db);

        // How long does an unharmed child take, process start included?
        let t = Instant::now();
        let d0 = Files::new(kind, "time");
        assert!(spawn_child(kind, encrypted, &src.0, &d0.0, 0).wait().unwrap().success());
        let full = t.elapsed();
        drop(d0);

        let mut seen = BTreeMap::<String, usize>::new();
        let steps = 9u32;
        for i in 0..=steps {
            let what = format!("{} encrypted={encrypted} kill #{i}", kind.as_str());
            let dest = Files::new(kind, "dest");
            let mut child = spawn_child(kind, encrypted, &src.0, &dest.0, 0);
            // From instant kill to well after normal completion.
            std::thread::sleep(full.mul_f64(1.3 * f64::from(i) / f64::from(steps)));
            let _ = child.kill();
            let _ = child.wait();
            let found = check_destination(&dest.0, &opts, &before, &what);
            *seen.entry(format!("{found:?}")).or_default() += 1;
            assert!(dump(&Db::open(&src.0, opts.clone()).unwrap()) == before, "{what}: source changed");
            // Retry to the same path.
            // Retry: a complete backup that already landed is refused (never overwritten);
            // anything else must be replaceable by a fresh, exact backup.
            let db = Db::open(&src.0, opts.clone()).unwrap();
            match (found, db.backup(&dest.0)) {
                (Found::EqualsSource, Err(e)) => assert!(e.message().contains("already exists"), "{what}: {e:?}"),
                (Found::EqualsSource, Ok(_)) => panic!("{what}: a finished backup was overwritten"),
                (_, Ok(_)) => {}
                (_, Err(e)) => panic!("{what}: retry failed: {e:?}; leftovers {:?}", dest.related()),
            }
            assert_eq!(check_destination(&dest.0, &opts, &before, &what), Found::EqualsSource, "{what}: retry");
            std::thread::sleep(Duration::from_millis(1));
        }
        eprintln!("{} encrypted={encrypted}: kill outcomes {seen:?}", kind.as_str());
    });
}

/// Fast commits for tests. LMDB refuses `NoSync` (threat model T32), so it runs durable.
fn fast(kind: BackendKind) -> Durability {
    if kind.as_str() == "lmdb" {
        Durability::Durable
    } else {
        Durability::NoSync
    }
}
