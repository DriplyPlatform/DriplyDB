//! Vault tests: the OS keystore round trip (Windows here; macOS and Linux in CI when a keystore
//! is available, skipped with a message when it is not, unless DRIPLY_VAULT_REQUIRE_KEYSTORE=1),
//! key files, DPAPI key files (Windows), `export`, passphrases, opening a real encrypted
//! database through the public API, and the `driply-vault` command.
//!
//! Every keystore entry these tests create is named `driply-vault-test-<pid>-<n>` and removed
//! by a guard, also when an assertion fails. The keys are random and thrown away.

use driply_core::{Db, Encryption, Error, KdfParams, Options, Value};
use driply_vault::{
    DbKey, DpapiKeyFile, KeyFile, KeyName, KeyProvider, KeystoreKey, OsKeystore, Passphrase, VaultError,
};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

const BIN: &str = env!("CARGO_BIN_EXE_driply-vault");
const TEST_PREFIX: &str = "driply-vault-test";

fn unique(tag: &str) -> String {
    static N: AtomicUsize = AtomicUsize::new(0);
    format!("{TEST_PREFIX}-{tag}-{}-{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst))
}

/// Temporary files, deleted on drop.
#[derive(Default)]
struct Files(Vec<PathBuf>);
impl Files {
    fn path(&mut self, name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("{}-{name}", unique("file")));
        self.0.push(p.clone());
        p
    }
}
impl Drop for Files {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// A keystore entry name that is removed when the test ends, whatever happens.
struct Entry {
    keystore: OsKeystore,
    name: KeyName,
}
impl Drop for Entry {
    fn drop(&mut self) {
        let _ = self.keystore.remove(&self.name);
    }
}

/// The keystore, or `None` (with a message) when this machine has none that works, such as a
/// Linux machine without a Secret Service. On Windows a missing keystore is a failure; on macOS
/// and Linux the test is skipped, unless the environment variable
/// `DRIPLY_VAULT_REQUIRE_KEYSTORE=1` is set: the Linux CI job starts a Secret Service and sets
/// it, so there a missing keystore fails the build instead of silently skipping.
fn keystore_or_skip(test: &str) -> Option<OsKeystore> {
    let unavailable = |e: VaultError| {
        if cfg!(windows) {
            panic!("Windows Credential Manager must be available: {e}");
        }
        if std::env::var("DRIPLY_VAULT_REQUIRE_KEYSTORE").is_ok_and(|v| v == "1") {
            panic!("DRIPLY_VAULT_REQUIRE_KEYSTORE=1 but the OS keystore is not usable: {e}");
        }
        assert_eq!(e.code(), "keystore_unavailable", "{e}");
        eprintln!("SKIPPED {test}: no usable OS keystore here: {e}");
        None
    };
    let ks = match OsKeystore::open() {
        Ok(ks) => ks,
        Err(e) => return unavailable(e),
    };
    // Opening can succeed and the first real call still fail (no D-Bus session, locked keyring).
    match ks.contains(&KeyName::new(&unique("probe")).unwrap()) {
        Ok(_) => Some(ks),
        Err(e @ VaultError::KeystoreUnavailable(_)) => unavailable(e),
        Err(e) => panic!("keystore probe failed: {e}"),
    }
}

fn entry(ks: &OsKeystore, tag: &str) -> Entry {
    Entry { keystore: ks.clone(), name: KeyName::new(&unique(tag)).unwrap() }
}

fn encrypted_options(enc: Encryption, create: bool) -> Options {
    Options { create, encryption: Some(enc), ..Options::default() }
}

const SECRET_VALUE: &str = "vault-test-confidential-value";

/// Create a database with `enc`, write one record, close it.
fn create_db(path: &PathBuf, enc: Encryption) {
    let db = Db::open(path, encrypted_options(enc, true)).unwrap();
    db.put("notes", "n1", &Value::from(SECRET_VALUE)).unwrap();
}

fn read_db(path: &PathBuf, enc: Option<Encryption>) -> driply_core::Result<Value> {
    let db = Db::open(path, Options { create: false, encryption: enc, ..Options::default() })?;
    Ok(db.get("notes", "n1")?.expect("record exists").value)
}

#[test]
fn keystore_round_trip_opens_an_encrypted_database() {
    let Some(ks) = keystore_or_skip("keystore_round_trip_opens_an_encrypted_database") else { return };
    let mut files = Files::default();
    let e = entry(&ks, "roundtrip");

    // Create.
    assert!(!ks.contains(&e.name).unwrap());
    let key = DbKey::generate().unwrap();
    ks.store(&e.name, &key, false).unwrap();
    assert!(ks.contains(&e.name).unwrap());
    if cfg!(windows) {
        // Local persistence: the key must not roam to other machines with a domain profile.
        let attrs = ks.attributes(&e.name).unwrap();
        assert_eq!(attrs.get("persistence").map(|s| s.to_ascii_lowercase()), Some("local".into()), "{attrs:?}");
        assert!(!attrs.values().any(|v| v.contains("DRIPKEY")), "attributes must not hold the secret");
    }

    // A second store under the same name is refused unless replacing is asked for.
    let other = DbKey::generate().unwrap();
    assert_eq!(ks.store(&e.name, &other, false).unwrap_err().code(), "already_exists");
    assert!(ks.load(&e.name).unwrap().same_as(&key), "a refused store must not change the entry");

    // Read it back and use it, through the provider, to create and reopen a real database.
    let provider = KeystoreKey::in_keystore(ks.clone(), e.name.clone());
    assert!(provider.describe().ends_with(e.name.as_str()));
    let db_path = files.path("roundtrip.drip");
    create_db(&db_path, provider.encryption().unwrap());
    assert_eq!(read_db(&db_path, Some(provider.encryption().unwrap())).unwrap(), Value::from(SECRET_VALUE));

    // The database really is encrypted with that key: no key, or another key, is refused.
    assert!(matches!(read_db(&db_path, None), Err(Error::Unauthorized(_))), "no key must be refused");
    assert!(matches!(read_db(&db_path, Some(other.encryption())), Err(Error::Unauthorized(_))));
    let raw = std::fs::read(&db_path).unwrap();
    assert!(!raw.windows(SECRET_VALUE.len()).any(|w| w == SECRET_VALUE.as_bytes()), "value stored in clear");

    // Replace, then remove.
    ks.store(&e.name, &other, true).unwrap();
    assert!(ks.load(&e.name).unwrap().same_as(&other));
    assert!(matches!(read_db(&db_path, Some(provider.encryption().unwrap())), Err(Error::Unauthorized(_))));
    ks.remove(&e.name).unwrap();
    assert_eq!(ks.load(&e.name).unwrap_err().code(), "not_found");
    assert_eq!(ks.remove(&e.name).unwrap_err().code(), "not_found");
    // A missing key surfaces as `unauthorized` to code that uses `driply_core::Result`.
    let as_core: Error = provider.encryption().unwrap_err().into();
    assert_eq!(as_core.code(), "unauthorized");
}

#[test]
fn key_file_and_passphrase_providers_open_databases() {
    let mut files = Files::default();
    let key = DbKey::generate().unwrap();

    // Hex key file (the `driply keygen` format) and the same key as 32 raw bytes.
    let hex_file = files.path("key.hex");
    let raw_file = files.path("key.raw");
    let probe = files.path("probe.drip");
    create_db(&probe, key.encryption());
    // Fixed, throwaway key bytes, so the files can be written in both formats.
    let bytes: [u8; 32] = std::array::from_fn(|i| (i as u8).wrapping_mul(37).wrapping_add(11));
    let known = DbKey::from_bytes(&bytes).unwrap();
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    std::fs::write(&hex_file, format!("{hex}\n")).unwrap();
    std::fs::write(&raw_file, bytes).unwrap();
    let db_path = files.path("keyfile.drip");
    create_db(&db_path, KeyFile::new(&hex_file).encryption().unwrap());
    assert_eq!(
        read_db(&db_path, Some(KeyFile::new(&raw_file).encryption().unwrap())).unwrap(),
        Value::from(SECRET_VALUE)
    );
    assert_eq!(read_db(&db_path, Some(known.encryption())).unwrap(), Value::from(SECRET_VALUE));
    assert!(matches!(read_db(&probe, Some(known.encryption())), Err(Error::Unauthorized(_))));

    let bad_file = files.path("key.bad");
    std::fs::write(&bad_file, "not a key").unwrap();
    assert_eq!(KeyFile::new(&bad_file).encryption().unwrap_err().code(), "invalid_input");
    assert_eq!(KeyFile::new(files.path("missing")).encryption().unwrap_err().code(), "io");

    // Passphrase, with cheap key-derivation settings so the test is fast.
    let pass =
        Passphrase::new("correct horse battery staple".into()).unwrap().with_kdf(KdfParams::insecure_for_tests());
    assert_eq!(format!("{pass:?}").matches("correct horse").count(), 0, "passphrase must not be printed");
    let pdb = files.path("pass.drip");
    create_db(&pdb, pass.encryption().unwrap());
    assert_eq!(read_db(&pdb, Some(pass.encryption().unwrap())).unwrap(), Value::from(SECRET_VALUE));
    let wrong = Passphrase::new("wrong".into()).unwrap();
    assert!(matches!(read_db(&pdb, Some(wrong.encryption().unwrap())), Err(Error::Unauthorized(_))));
    assert!(Passphrase::new(String::new()).is_err());
    assert_eq!(Passphrase::from_env("DRIPLY_VAULT_TEST_UNSET_VARIABLE").unwrap_err().code(), "not_found");

    // All three sources are usable as one trait object.
    let providers: Vec<Box<dyn KeyProvider>> =
        vec![Box::new(KeyFile::new(&hex_file)), Box::new(pass), Box::new(KeyFile::new(&raw_file))];
    for p in &providers {
        assert!(p.encryption().is_ok(), "{}", p.describe());
    }
}

#[test]
fn missing_keystore_error_says_what_to_do_instead() {
    // On a machine without a keystore the error must name the alternatives; where there is one,
    // the same text is in the NotFound/unavailable mapping, checked here through the CLI help.
    match OsKeystore::open() {
        Ok(_) => {}
        Err(e) => {
            assert_eq!(e.code(), "keystore_unavailable");
            assert!(e.to_string().contains("key file"), "{e}");
        }
    }
    let out = Command::new(BIN).arg("help").output().unwrap();
    assert!(String::from_utf8_lossy(&out.stdout).contains("driply keygen"));
}

/// Run the command with `stdin` piped in; returns (status, stdout, stderr).
fn vault(args: &[&str], stdin: &str) -> (i32, String, String) {
    let mut child = Command::new(BIN)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn command_never_takes_or_prints_keys() {
    // Usage errors need no keystore.
    let hex = "ab".repeat(32);
    let (code, _, err) = vault(&["store", "x", &hex], "");
    assert_eq!(code, 2, "a key on the command line must be refused: {err}");
    assert!(!err.contains(&hex), "the refused key must not be echoed");
    let (code, _, _) = vault(&["remove", "x"], "");
    assert_eq!(code, 2, "remove without --yes must be refused");
    let (code, _, _) = vault(&["store", "bad.name", "--generate"], "");
    assert_eq!(code, 1);
    let (code, _, _) = vault(&["frobnicate"], "");
    assert_eq!(code, 2);

    let Some(ks) = keystore_or_skip("command_never_takes_or_prints_keys") else { return };
    let mut files = Files::default();
    let e = entry(&ks, "cli");
    let name = e.name.as_str().to_string();

    // store --stdin, then check, then use it on a real database.
    let (code, out, err) = vault(&["store", &name, "--stdin"], &format!("{hex}\n"));
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("\"stored\"") && !out.contains(&hex) && !err.contains(&hex));
    let (code, _, err) = vault(&["store", &name, "--stdin"], &format!("{hex}\n"));
    assert_eq!(code, 1);
    assert!(err.contains("already_exists"), "{err}");
    // A non-terminal stdin without --stdin is refused instead of hanging on a prompt.
    let (code, _, err) = vault(&["store", &name, "--replace"], &format!("{hex}\n"));
    assert_eq!(code, 1, "{err}");

    let db_path = files.path("cli.drip");
    create_db(&db_path, DbKey::from_hex(&hex).unwrap().encryption());
    let db = db_path.to_str().unwrap();
    let (code, out, err) = vault(&["check", &name, "--db", db], "");
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("\"opens\":true") && !out.contains(&hex), "{out}");

    // A different key does not open it, and check says so.
    let (code, _, _) = vault(&["store", &name, "--generate", "--replace"], "");
    assert_eq!(code, 0);
    let (code, out, err) = vault(&["check", &name, "--db", db], "");
    assert_eq!(code, 1, "{out}");
    assert!(err.contains("does not open"), "{err}");

    // --from-key-file.
    let key_file = files.path("cli.key");
    std::fs::write(&key_file, &hex).unwrap();
    let (code, _, err) = vault(&["store", &name, "--from-key-file", key_file.to_str().unwrap(), "--replace"], "");
    assert_eq!(code, 0, "{err}");
    assert_eq!(vault(&["check", &name, "--db", db], "").0, 0);

    // remove, then everything reports not_found.
    let (code, out, _) = vault(&["remove", &name, "--yes"], "");
    assert_eq!(code, 0);
    assert!(out.contains("\"removed\""));
    let (code, _, err) = vault(&["check", &name], "");
    assert_eq!(code, 1);
    assert!(err.contains("not_found"), "{err}");
    assert_eq!(vault(&["remove", &name, "--yes"], "").0, 1);
}

/// Fixed, throwaway key bytes, so a test can look for them in a file.
fn known_key() -> (DbKey, [u8; 32], String) {
    let bytes: [u8; 32] = std::array::from_fn(|i| (i as u8).wrapping_mul(53).wrapping_add(7));
    let hex = bytes.iter().map(|b| format!("{b:02x}")).collect();
    (DbKey::from_bytes(&bytes).unwrap(), bytes, hex)
}

#[cfg(windows)]
fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

#[test]
fn key_file_create_is_owner_only_and_never_overwrites() {
    let mut files = Files::default();
    let (key, _, hex) = known_key();
    let path = files.path("created.key");
    let file = KeyFile::create(&path, &key).unwrap();
    assert!(file.load().unwrap().same_as(&key));
    // The `driply keygen` format: 64 hex characters, nothing else.
    assert_eq!(std::fs::read_to_string(&path).unwrap(), hex);
    driply_core::owner_only::check(&path).unwrap();

    let other = DbKey::generate().unwrap();
    assert_eq!(KeyFile::create(&path, &other).unwrap_err().code(), "already_exists");
    assert!(KeyFile::new(&path).load().unwrap().same_as(&key), "a refused create must not change the file");
}

#[test]
fn export_copies_a_keystore_key_to_an_owner_only_file() {
    let mut files = Files::default();
    // Usage errors need no keystore.
    assert_eq!(vault(&["export", "x"], "").0, 2, "export without --to-key-file must be refused");
    assert_eq!(vault(&["export", "--to-key-file", "f"], "").0, 2, "export without a key must be refused");
    assert_eq!(vault(&["export", "x", "--db", "d", "--to-key-file", "f"], "").0, 2);

    let Some(ks) = keystore_or_skip("export_copies_a_keystore_key_to_an_owner_only_file") else { return };
    let e = entry(&ks, "export");
    let name = e.name.as_str().to_string();
    let (key, _, hex) = known_key();
    ks.store(&e.name, &key, false).unwrap();

    let target = files.path("exported.key");
    let target_s = target.to_str().unwrap();
    let (code, out, err) = vault(&["export", &name, "--to-key-file", target_s], "");
    assert_eq!(code, 0, "{err}");
    assert!(!out.contains(&hex) && !err.contains(&hex), "export must not print the key");
    assert!(out.contains("IN CLEAR") && out.contains("\"owner_only\":true"), "{out}");
    assert!(KeyFile::new(&target).load().unwrap().same_as(&key));
    driply_core::owner_only::check(&target).unwrap();

    // The exported file opens a database made with the keystore key, and `check` reports it.
    let db_path = files.path("export.drip");
    create_db(&db_path, KeystoreKey::in_keystore(ks.clone(), e.name.clone()).encryption().unwrap());
    let (code, out, err) = vault(&["check", "--key-file", target_s, "--db", db_path.to_str().unwrap()], "");
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("\"opens\":true") && out.contains("\"owner_only\":true"), "{out}");

    // Never overwrites, even with the same key; the file is left as it was.
    let before = std::fs::read(&target).unwrap();
    let (code, _, err) = vault(&["export", &name, "--to-key-file", target_s], "");
    assert_eq!(code, 1);
    assert!(err.contains("already_exists"), "{err}");
    assert_eq!(std::fs::read(&target).unwrap(), before);

    // A missing key creates no file.
    ks.remove(&e.name).unwrap();
    let missing = files.path("missing.key");
    let (code, _, err) = vault(&["export", &name, "--to-key-file", missing.to_str().unwrap()], "");
    assert_eq!(code, 1);
    assert!(err.contains("not_found"), "{err}");
    assert!(!missing.exists(), "a failed export must not leave a file");
}

#[cfg(not(windows))]
#[test]
fn dpapi_key_files_are_refused_off_windows() {
    let mut files = Files::default();
    let path = files.path("k.dpapi");
    let err = DpapiKeyFile::create(&path, &DbKey::generate().unwrap()).unwrap_err();
    assert_eq!(err.code(), "keystore_unavailable", "{err}");
    assert!(!path.exists());
    let (code, _, err) = vault(&["store", "--to-dpapi-file", path.to_str().unwrap(), "--generate"], "");
    assert_eq!(code, 1);
    assert!(err.contains("only on Windows"), "{err}");
}

#[cfg(windows)]
#[test]
fn dpapi_key_file_round_trip_opens_an_encrypted_database() {
    let mut files = Files::default();
    let (key, bytes, hex) = known_key();
    let path = files.path("k.dpapi");
    let file = DpapiKeyFile::create(&path, &key).unwrap();
    assert!(file.describe().starts_with("DPAPI key file"));

    // The key is not in the file, neither as bytes nor as hex text, and the file is owner-only.
    let raw = std::fs::read(&path).unwrap();
    assert!(raw.starts_with(b"DRIPDPA1"));
    assert!(!contains(&raw, &bytes) && !contains(&raw, hex.as_bytes()), "key stored in clear");
    driply_core::owner_only::check(&path).unwrap();

    // Through the provider: create and reopen a real database; another key is refused.
    let db_path = files.path("dpapi.drip");
    create_db(&db_path, file.encryption().unwrap());
    assert_eq!(read_db(&db_path, Some(file.encryption().unwrap())).unwrap(), Value::from(SECRET_VALUE));
    assert_eq!(read_db(&db_path, Some(key.encryption())).unwrap(), Value::from(SECRET_VALUE));
    let other = DbKey::generate().unwrap();
    assert!(matches!(read_db(&db_path, Some(other.encryption())), Err(Error::Unauthorized(_))));

    // Never overwritten.
    assert_eq!(DpapiKeyFile::create(&path, &other).unwrap_err().code(), "already_exists");
    assert_eq!(std::fs::read(&path).unwrap(), raw, "a refused create must not change the file");

    // A damaged blob is refused by Windows; a file without the marker is not a DPAPI key file
    // (for example a plain key file given by mistake).
    let mut damaged = raw.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 0x01;
    let damaged_path = files.path("damaged.dpapi");
    std::fs::write(&damaged_path, &damaged).unwrap();
    let err = DpapiKeyFile::new(&damaged_path).load().unwrap_err();
    assert_eq!(err.code(), "keystore_error", "{err}");
    assert!(err.to_string().contains("could not decrypt"), "{err}");
    let plain_path = files.path("plain.key");
    std::fs::write(&plain_path, &hex).unwrap();
    assert_eq!(DpapiKeyFile::new(&plain_path).load().unwrap_err().code(), "invalid_input");
    assert_eq!(DpapiKeyFile::new(files.path("absent.dpapi")).load().unwrap_err().code(), "io");
}

#[cfg(windows)]
#[test]
fn dpapi_commands_store_check_and_export() {
    let mut files = Files::default();
    let (key, _, hex) = known_key();
    let path = files.path("cli.dpapi");
    let p = path.to_str().unwrap();

    assert_eq!(vault(&["store", "--to-dpapi-file", p, "--generate", "--replace"], "").0, 2, "--replace refused");
    assert_eq!(vault(&["store", "--to-dpapi-file"], "").0, 2);
    assert!(!path.exists());

    let (code, out, err) = vault(&["store", "--to-dpapi-file", p, "--stdin"], &format!("{hex}\n"));
    assert_eq!(code, 0, "{err}");
    assert!(!out.contains(&hex) && !err.contains(&hex), "store must not print the key");
    assert!(out.contains("\"owner_only\":true") && out.contains("current Windows user"), "{out}");
    assert!(DpapiKeyFile::new(&path).load().unwrap().same_as(&key));

    let (code, _, err) = vault(&["store", "--to-dpapi-file", p, "--generate"], "");
    assert_eq!(code, 1);
    assert!(err.contains("already_exists"), "{err}");
    assert!(DpapiKeyFile::new(&path).load().unwrap().same_as(&key), "the file must be unchanged");

    let db_path = files.path("cli-dpapi.drip");
    create_db(&db_path, key.encryption());
    let db = db_path.to_str().unwrap();
    let (code, out, err) = vault(&["check", "--dpapi-file", p, "--db", db], "");
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("\"opens\":true") && !out.contains(&hex), "{out}");

    // Back up the DPAPI-protected key as a plain key file (a DPAPI file is lost with the
    // Windows profile).
    let backup = files.path("cli-backup.key");
    let (code, out, err) = vault(&["export", "--dpapi-file", p, "--to-key-file", backup.to_str().unwrap()], "");
    assert_eq!(code, 0, "{err}");
    assert!(!out.contains(&hex), "{out}");
    assert!(KeyFile::new(&backup).load().unwrap().same_as(&key));
}
