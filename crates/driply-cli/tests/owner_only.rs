//! Files the `driply` binary creates are owner-only (docs/threat-model.md T31): key
//! files from `keygen`, new databases, backups. `--no-owner-only` turns it off for
//! databases and backups, never for key files. Unix branches are not run on the
//! Windows machine these tests were written on.

use driply_core::owner_only::check;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

const BIN: &str = env!("CARGO_BIN_EXE_driply");
const BACKENDS: [&str; 3] = ["redb", "sqlite", "lmdb"];

struct WideDir(PathBuf);

impl WideDir {
    fn new(name: &str) -> WideDir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "driply-cli-owner-only-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Windows: new files here inherit read access for Users, Authenticated Users
        // and Everyone unless the binary restricts them.
        #[cfg(windows)]
        {
            let out = Command::new("icacls")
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
}

impl Drop for WideDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run(args: &[&str]) -> (i32, String) {
    let out = Command::new(BIN).args(args).output().unwrap();
    (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stderr).into_owned())
}

fn s(p: &Path) -> &str {
    p.to_str().unwrap()
}

fn owner_only(p: &Path, what: &str) {
    if let Err(e) = check(p) {
        panic!("{what}: {e}");
    }
}

#[test]
fn keygen_writes_an_owner_only_key_file_even_with_no_owner_only() {
    let dir = WideDir::new("keygen");
    let (a, b) = (dir.path("a.key"), dir.path("b.key"));
    assert_eq!(run(&["keygen", s(&a)]).0, 0);
    owner_only(&a, "keygen");
    assert_eq!(run(&["--no-owner-only", "keygen", s(&b)]).0, 0);
    owner_only(&b, "keygen --no-owner-only");
    assert_eq!(std::fs::read(&b).unwrap().len(), 64);
}

#[test]
fn databases_and_backups_made_by_the_cli_are_owner_only() {
    for backend in BACKENDS {
        let dir = WideDir::new(backend);
        let (db, key, copy, enc_copy) =
            (dir.path("db"), dir.path("key"), dir.path("db.backup"), dir.path("db.encrypted-backup"));
        assert_eq!(run(&["keygen", s(&key)]).0, 0);
        let (code, err) = run(&["--backend", backend, s(&db), "put", "notes", "n1", "\"private\""]);
        assert_eq!(code, 0, "{backend}: {err}");
        owner_only(&db, &format!("{backend} database"));
        assert_eq!(run(&[s(&db), "backup", s(&copy)]).0, 0);
        owner_only(&copy, &format!("{backend} backup"));
        assert_eq!(run(&[s(&db), "backup", s(&enc_copy), "--to-key-file", s(&key)]).0, 0);
        owner_only(&enc_copy, &format!("{backend} encrypted backup"));
    }
}

#[test]
fn no_owner_only_leaves_databases_and_backups_to_the_folder() {
    for backend in BACKENDS {
        let dir = WideDir::new(&format!("off-{backend}"));
        let (db, copy) = (dir.path("db"), dir.path("db.backup"));
        let (code, err) = run(&["--no-owner-only", "--backend", backend, s(&db), "put", "notes", "n1", "1"]);
        assert_eq!(code, 0, "{backend}: {err}");
        assert_eq!(run(&["--no-owner-only", s(&db), "backup", s(&copy)]).0, 0);
        // Windows: both inherit the folder's wide ACL. Unix: depends on the umask.
        #[cfg(windows)]
        for p in [&db, &copy] {
            assert!(check(p).is_err(), "{backend}: {} is owner-only despite --no-owner-only", p.display());
        }
    }
}
