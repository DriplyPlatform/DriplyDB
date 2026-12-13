//! Databases, backups and migration backups are created owner-only
//! (docs/threat-model.md T31). See crates/driply-storage/tests/owner_only.rs for the
//! engine files; this covers what `Db` creates. Unix branches are not run on the
//! Windows machine these tests were written on.

use driply_core::owner_only::check;
use driply_core::{BackendKind, Db, Encryption, MigrationPlan, MigrationPolicy, MigrationStep, Options, Result, Value};
use driply_storage::KvWrite;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

struct WideDir(PathBuf);

impl WideDir {
    fn new(name: &str) -> WideDir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "driply-core-owner-only-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Windows: files created here inherit read access for Users, Authenticated
        // Users and Everyone unless Driply restricts them.
        #[cfg(windows)]
        {
            let out = std::process::Command::new("icacls")
                .arg(&dir)
                .args(["/grant", "*S-1-5-32-545:(OI)(CI)(R)", "*S-1-5-11:(OI)(CI)(R)", "*S-1-1-0:(OI)(CI)(R)"])
                .output()
                .expect("icacls runs");
            assert!(out.status.success(), "icacls failed: {}", String::from_utf8_lossy(&out.stdout));
        }
        WideDir(dir)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    fn files(&self) -> Vec<PathBuf> {
        let mut out: Vec<PathBuf> = std::fs::read_dir(&self.0).unwrap().map(|e| e.unwrap().path()).collect();
        out.sort();
        out
    }
}

impl Drop for WideDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn opts(kind: BackendKind, enc: bool) -> Options {
    Options {
        backend: kind,
        max_size_bytes: 256 * 1024 * 1024,
        encryption: enc.then(|| Encryption::raw_key([3; 32])),
        ..Options::default()
    }
}

fn each(test: impl Fn(BackendKind, bool)) {
    for kind in BackendKind::available() {
        for enc in [false, true] {
            test(kind, enc);
        }
    }
}

fn fill(db: &Db) {
    for i in 0..20 {
        db.put("people", &format!("p{i}"), &Value::map([("n", Value::Int(i))])).unwrap();
    }
}

fn owner_only(p: &Path, what: &str) {
    if let Err(e) = check(p) {
        panic!("{what}: {e}");
    }
}

#[test]
fn a_new_database_and_its_backup_are_owner_only() {
    each(|kind, enc| {
        let dir = WideDir::new("db");
        let (db_path, copy) = (dir.path("a.drip"), dir.path("a.backup"));
        let db = Db::open(&db_path, opts(kind, enc)).unwrap();
        fill(&db);
        owner_only(&db_path, &format!("{kind:?} enc={enc} database"));
        assert!(db.backup(&copy).unwrap() > 0);
        owner_only(&copy, &format!("{kind:?} enc={enc} backup"));
        // No `.partial` file or sidecar left behind, and nothing in the folder is wider.
        drop(db);
        for f in dir.files() {
            owner_only(&f, &format!("{kind:?} enc={enc} {}", f.display()));
        }
        assert!(!dir.path("a.backup.partial").exists());
    });
}

#[test]
fn a_backup_is_owner_only_even_when_the_source_is_shared() {
    for kind in BackendKind::available() {
        let dir = WideDir::new("shared-source");
        let (src, copy, copy2) = (dir.path("shared.drip"), dir.path("copy.drip"), dir.path("copy2.drip"));
        // An existing (empty) file with the folder's wide permissions: kept as it is.
        std::fs::write(&src, b"").unwrap();
        let db = Db::open(&src, opts(kind, false)).unwrap();
        fill(&db);
        assert!(check(&src).is_err() || cfg!(unix), "{kind:?}: the existing file was changed");
        db.backup(&copy).unwrap();
        owner_only(&copy, &format!("{kind:?} backup of a shared database"));
        // An encrypted copy made with backup_with too.
        db.backup_with(&copy2, Some(Encryption::raw_key([9; 32]))).unwrap();
        owner_only(&copy2, &format!("{kind:?} backup_with"));
    }
}

fn v1_to_v2(kv: &mut dyn KvWrite) -> Result<()> {
    kv.put(&driply_core::meta_key("owner_only_marker"), b"1")
}

#[test]
fn a_migration_backup_is_owner_only() {
    each(|kind, enc| {
        let dir = WideDir::new("migrate");
        let (db_path, backup) = (dir.path("old.drip"), dir.path("before-migration.drip"));
        fill(&Db::open(&db_path, opts(kind, enc)).unwrap());
        let plan = MigrationPlan::new(1, vec![MigrationStep { from: 1, name: "marker", apply: v1_to_v2 }]).unwrap();
        let db = Db::open_migrating(&db_path, opts(kind, enc), &plan, MigrationPolicy::Migrate, Some(&backup)).unwrap();
        assert_eq!(db.info().unwrap().format_version, 2);
        owner_only(&backup, &format!("{kind:?} enc={enc} migration backup"));
    });
}

#[test]
fn with_owner_only_off_new_files_follow_the_folder() {
    for kind in BackendKind::available() {
        let dir = WideDir::new("off");
        let (db_path, copy) = (dir.path("off.drip"), dir.path("off.backup"));
        let db = Db::open(&db_path, Options { owner_only: false, ..opts(kind, false) }).unwrap();
        fill(&db);
        db.backup(&copy).unwrap();
        // Windows: both inherit the folder's wide ACL. Unix: depends on the umask.
        #[cfg(windows)]
        for p in [&db_path, &copy] {
            assert!(check(p).is_err(), "{kind:?}: {} is owner-only although the option is off", p.display());
        }
    }
}
