//! Files Driply creates are readable and writable by their owner only
//! (docs/threat-model.md T31).
//!
//! Every test works in its own folder whose permissions are deliberately wide: on
//! Windows the folder grants read access to Users, Authenticated Users and Everyone,
//! inherited by files created inside it, so a file that misses the restriction shows
//! those principals. `owner_only::check` reads the file's DACL back (Windows) or its
//! mode (Unix). The Unix branches compile on Unix only and are not run on the Windows
//! machine these tests were written on.

use driply_storage::owner_only::{self, check};
use driply_storage::{open_backend, Backend, BackendKind, BackendOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A fresh folder that hands wide access to whatever is created in it.
pub struct WideDir(PathBuf);

impl WideDir {
    pub fn new(name: &str) -> WideDir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "driply-owner-only-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        widen(&dir);
        WideDir(dir)
    }
    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    /// Every file in the folder.
    pub fn files(&self) -> Vec<PathBuf> {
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

/// Windows: grant Users, Authenticated Users and Everyone read access, inherited by
/// new files. Unix: the folder mode does not affect new files (the umask does), but
/// open it up anyway so nothing else stops another user.
fn widen(dir: &Path) {
    #[cfg(windows)]
    {
        let out = std::process::Command::new("icacls")
            .arg(dir)
            .args(["/grant", "*S-1-5-32-545:(OI)(CI)(R)", "*S-1-5-11:(OI)(CI)(R)", "*S-1-1-0:(OI)(CI)(R)"])
            .output()
            .expect("icacls runs");
        assert!(out.status.success(), "icacls failed: {}", String::from_utf8_lossy(&out.stdout));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o777)).unwrap();
    }
}

/// Assert every file in `dir` (the database and whatever the engine put next to it)
/// is owner-only, and that there is at least `at_least` of them.
fn assert_all_owner_only(dir: &WideDir, at_least: usize, what: &str) {
    let files = dir.files();
    assert!(files.len() >= at_least, "{what}: expected at least {at_least} files, found {files:?}");
    for f in files {
        if let Err(e) = check(&f) {
            panic!("{what}: {e}");
        }
    }
}

fn write_something(b: &dyn Backend) {
    let mut w = b.write().unwrap();
    for i in 0..100u32 {
        w.put(&[&[1u8][..], &i.to_be_bytes()].concat(), b"some value that is not secret but is still private").unwrap();
    }
    w.commit().unwrap();
}

/// Files the engine keeps next to the database while it is open. SQLite: `-wal` and
/// `-shm` (both exist once WAL mode is on); LMDB: `-lock`; redb: none.
fn files_while_open(kind: BackendKind) -> usize {
    1 + kind.sidecar_files(Path::new("x")).len()
}

#[test]
fn the_checker_sees_inherited_access() {
    // Without this the other tests could pass with a checker that accepts anything.
    let dir = WideDir::new("checker");
    let plain = dir.path("plain");
    std::fs::write(&plain, b"x").unwrap();
    #[cfg(windows)]
    {
        let err = check(&plain).expect_err("a file inheriting the folder's ACL is not owner-only");
        for who in ["Users", "Authenticated Users", "Everyone"] {
            assert!(err.contains(&format!("({who})")), "{who} not reported: {err}");
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&plain, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(check(&plain).is_err());
    }
    let own = dir.path("own");
    drop(owner_only::create_new(&own).unwrap());
    check(&own).unwrap();
}

#[test]
fn create_new_refuses_an_existing_file_and_leaves_it_alone() {
    let dir = WideDir::new("exists");
    let p = dir.path("f");
    std::fs::write(&p, b"keep me").unwrap();
    let e = owner_only::create_new(&p).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&p).unwrap(), b"keep me");
    assert!(check(&p).is_err() || cfg!(unix), "the existing file was changed");
}

#[test]
fn new_databases_and_their_engine_files_are_owner_only() {
    for kind in BackendKind::available() {
        let dir = WideDir::new(kind.as_str());
        let db = dir.path("new.drip");
        {
            let b = open_backend(kind, &db, BackendOptions::default()).unwrap();
            write_something(&*b);
            // While open: the main file and every sidecar the engine created.
            assert_all_owner_only(&dir, files_while_open(kind), &format!("{kind:?} new, open"));
        }
        assert_all_owner_only(&dir, 1, &format!("{kind:?} new, closed"));
        // SQLite deletes -wal and -shm on close and recreates them on the next open.
        {
            let b = open_backend(kind, &db, BackendOptions { create: false, ..BackendOptions::default() }).unwrap();
            write_something(&*b);
            assert_all_owner_only(&dir, files_while_open(kind), &format!("{kind:?} reopened, open"));
        }
        {
            let b = open_backend(kind, &db, BackendOptions::default()).unwrap();
            assert_eq!(b.read().unwrap().scan(&[0], &[0xFF], 1000, false).unwrap().len(), 100);
        }
    }
}

#[test]
fn encrypted_databases_are_owner_only_too() {
    for kind in BackendKind::available() {
        let dir = WideDir::new(&format!("enc-{}", kind.as_str()));
        let opts = BackendOptions {
            encryption: Some(driply_storage::Encryption::raw_key([7; 32])),
            ..BackendOptions::default()
        };
        let b = open_backend(kind, &dir.path("enc.drip"), opts).unwrap();
        write_something(&*b);
        assert_all_owner_only(&dir, files_while_open(kind), &format!("{kind:?} encrypted"));
    }
}

#[test]
fn an_existing_file_keeps_its_permissions() {
    for kind in BackendKind::available() {
        let dir = WideDir::new(&format!("existing-{}", kind.as_str()));
        let db = dir.path("shared.drip");
        // An empty file someone made on purpose: Driply initializes a database in it.
        std::fs::write(&db, b"").unwrap();
        #[cfg(windows)]
        let before = owner_only::windows::read_dacl(&db).unwrap();
        #[cfg(unix)]
        let before = {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o660)).unwrap();
            std::fs::metadata(&db).unwrap().permissions()
        };
        {
            let b = open_backend(kind, &db, BackendOptions::default()).unwrap();
            write_something(&*b);
            #[cfg(windows)]
            for side in kind.sidecar_files(&db) {
                // Sidecars take the main file's DACL: as shared as it is, no more, no less.
                let theirs = owner_only::windows::read_dacl(&side).unwrap();
                let key = |d: &owner_only::windows::Dacl| {
                    let mut v: Vec<(String, u32)> = d.aces.iter().map(|a| (a.sid.clone(), a.mask)).collect();
                    v.sort();
                    v
                };
                assert_eq!(key(&theirs), key(&before), "{kind:?}: {} differs from the main file", side.display());
            }
        }
        #[cfg(windows)]
        assert_eq!(owner_only::windows::read_dacl(&db).unwrap(), before, "{kind:?}: existing file changed");
        #[cfg(unix)]
        assert_eq!(std::fs::metadata(&db).unwrap().permissions(), before, "{kind:?}: existing file changed");
        assert!(check(&db).is_err(), "{kind:?}: the existing file became owner-only");
    }
}

#[test]
fn turning_it_off_leaves_new_files_to_the_folder() {
    for kind in BackendKind::available() {
        let dir = WideDir::new(&format!("off-{}", kind.as_str()));
        let db = dir.path("off.drip");
        let b = open_backend(kind, &db, BackendOptions { owner_only: false, ..BackendOptions::default() }).unwrap();
        write_something(&*b);
        // On Windows the file inherits the folder's wide ACL. On Unix the result depends
        // on the umask, so there is nothing fixed to assert.
        #[cfg(windows)]
        for f in dir.files() {
            assert!(check(&f).is_err(), "{kind:?}: {} is owner-only although the option is off", f.display());
        }
    }
}

#[test]
fn opening_a_missing_file_without_create_creates_nothing() {
    for kind in BackendKind::available() {
        let dir = WideDir::new(&format!("nocreate-{}", kind.as_str()));
        let db = dir.path("missing.drip");
        assert!(open_backend(kind, &db, BackendOptions { create: false, ..BackendOptions::default() }).is_err());
        assert!(dir.files().is_empty(), "{kind:?}: {:?}", dir.files());
    }
}
