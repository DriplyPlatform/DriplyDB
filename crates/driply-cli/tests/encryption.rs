//! Encryption at rest through the `driply` binary (DRIP-008, ADR 0003).
//!
//! Each case runs on all three backends. Secrets travel only through key files and
//! environment variables; the tests also check that they are never echoed.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

const BIN: &str = env!("CARGO_BIN_EXE_driply");
const BACKENDS: [&str; 3] = ["redb", "sqlite", "lmdb"];
const SECRET: &str = "patient-record-4471-diagnosis-confidential";

struct Files(Vec<PathBuf>);
impl Files {
    fn path(&mut self, name: &str) -> PathBuf {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-cli-enc-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        self.0.push(p.clone());
        p
    }
}
impl Drop for Files {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_file(p);
            for suffix in ["-wal", "-shm", "-lock"] {
                let mut side = p.clone().into_os_string();
                side.push(suffix);
                let _ = std::fs::remove_file(side);
            }
        }
    }
}

fn run(args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let mut cmd = Command::new(BIN);
    cmd.args(args).env_remove("DRIPLY_TEST_PASS");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn s(p: &Path) -> &str {
    p.to_str().unwrap()
}

fn all_bytes(db: &Path) -> Vec<u8> {
    let mut out = std::fs::read(db).unwrap();
    for suffix in ["-wal", "-shm", "-lock"] {
        let mut side = db.to_path_buf().into_os_string();
        side.push(suffix);
        if let Ok(b) = std::fs::read(side) {
            out.extend(b);
        }
    }
    out
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle.as_bytes())
}

fn keygen(files: &mut Files, name: &str) -> PathBuf {
    let key = files.path(name);
    let (code, _, err) = run(&["keygen", s(&key)], &[]);
    assert_eq!(code, 0, "keygen failed: {err}");
    key
}

#[test]
fn encrypted_round_trip_and_refusals_on_every_backend() {
    for backend in BACKENDS {
        let mut f = Files(vec![]);
        let (db, key, other_key, plain) =
            (f.path("db"), keygen(&mut f, "key"), keygen(&mut f, "other"), f.path("plain"));
        let enc = ["--backend", backend, "--key-file", s(&key)];

        let args: Vec<&str> = enc.iter().copied().chain([s(&db), "put", "patients", "p1", SECRET]).collect();
        assert_eq!(run(&args, &[]).0, 0, "{backend}: create encrypted");
        let args: Vec<&str> = enc.iter().copied().chain([s(&db), "get", "patients", "p1"]).collect();
        let (code, out, _) = run(&args, &[]);
        assert_eq!(code, 0);
        assert!(out.contains(SECRET), "{backend}: the right key must read the value back");
        let args: Vec<&str> = enc.iter().copied().chain([s(&db), "info"]).collect();
        assert!(run(&args, &[]).1.contains("\"encrypted\": true"), "{backend}");

        // No key, or the wrong key: refused with a clear error, and nothing printed.
        let (code, out, err) = run(&[s(&db), "get", "patients", "p1"], &[]);
        assert_eq!(code, 1, "{backend}: no key");
        assert!(err.starts_with("error: unauthorized:") && err.contains("encrypted"), "{err}");
        assert!(!out.contains(SECRET));
        let (code, out, err) = run(&["--key-file", s(&other_key), s(&db), "get", "patients", "p1"], &[]);
        assert_eq!(code, 1, "{backend}: wrong key");
        assert!(err.starts_with("error: unauthorized:"), "{err}");
        assert!(!out.contains(SECRET));

        // The secret is in no file of the encrypted database; it is in a plaintext one.
        assert!(!contains(&all_bytes(&db), SECRET), "{backend}: secret readable in the encrypted file");
        assert_eq!(run(&["--backend", backend, s(&plain), "put", "patients", "p1", SECRET], &[]).0, 0);
        assert!(contains(&all_bytes(&plain), SECRET), "{backend}: control: the plaintext file should hold the secret");

        // A key against a plaintext database is refused, and says how to convert.
        let (code, _, err) = run(&["--key-file", s(&key), s(&plain), "get", "patients", "p1"], &[]);
        assert_eq!(code, 1, "{backend}");
        assert!(err.contains("invalid_input") && err.contains("backup_with"), "{err}");
    }
}

#[test]
fn key_files_may_be_hex_or_raw_and_bad_ones_are_rejected_without_echoing_them() {
    let mut f = Files(vec![]);
    let db = f.path("db");
    let hex = f.path("hex");
    std::fs::write(&hex, format!("{}\n", "ab".repeat(32))).unwrap(); // trailing newline tolerated
    let raw = f.path("raw");
    std::fs::write(&raw, [0xABu8; 32]).unwrap();
    assert_eq!(run(&["--key-file", s(&hex), s(&db), "put", "c", "a", "1"], &[]).0, 0);
    // The same 32 bytes written raw are the same key.
    let (code, out, err) = run(&["--key-file", s(&raw), s(&db), "get", "c", "a"], &[]);
    assert_eq!((code, out.trim().contains("\"value\": 1")), (0, true), "{err}");

    let bad = f.path("bad");
    std::fs::write(&bad, "SHHH-this-is-not-a-valid-key").unwrap();
    let (code, _, err) = run(&["--key-file", s(&bad), s(&db), "get", "c", "a"], &[]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("32 raw bytes or 64 hexadecimal"), "{err}");
    assert!(!err.contains("SHHH"), "the key file's contents must never be echoed: {err}");
    let (code, _, err) = run(&["--key-file", s(&f.path("missing")), s(&db), "get", "c", "a"], &[]);
    assert_eq!(code, 2, "{err}");
}

#[test]
fn keygen_makes_distinct_keys_and_never_overwrites() {
    let mut f = Files(vec![]);
    let (a, b) = (keygen(&mut f, "a"), keygen(&mut f, "b"));
    let (ka, kb) = (std::fs::read_to_string(&a).unwrap(), std::fs::read_to_string(&b).unwrap());
    assert_eq!(ka.len(), 64);
    assert!(ka.bytes().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(ka, kb, "two keys must differ");
    let (code, _, err) = run(&["keygen", s(&a)], &[]);
    assert_eq!(code, 1, "{err}");
    assert_eq!(std::fs::read_to_string(&a).unwrap(), ka, "an existing key file must be left untouched");
}

#[test]
fn passphrases_come_from_the_environment_only() {
    for backend in BACKENDS {
        let mut f = Files(vec![]);
        let db = f.path("db");
        let env = [("DRIPLY_TEST_PASS", "correct horse battery staple")];
        let base = ["--backend", backend, "--passphrase-env", "DRIPLY_TEST_PASS", s(&db)];
        let with = |extra: &[&'static str]| -> Vec<String> {
            base.iter().map(|x| x.to_string()).chain(extra.iter().map(|x| x.to_string())).collect()
        };
        let call = |extra: &[&'static str], env: &[(&str, &str)]| {
            let a = with(extra);
            let refs: Vec<&str> = a.iter().map(String::as_str).collect();
            run(&refs, env)
        };
        assert_eq!(call(&["put", "c", "a", SECRET], &env).0, 0, "{backend}");
        assert!(call(&["get", "c", "a"], &env).1.contains(SECRET));
        let (code, _, err) = call(&["get", "c", "a"], &[("DRIPLY_TEST_PASS", "Correct horse battery staple")]);
        assert_eq!((code, err.starts_with("error: unauthorized:")), (1, true), "{backend}: {err}");
        let (code, _, err) = call(&["get", "c", "a"], &[]);
        assert_eq!(code, 2, "{backend}: variable not set");
        assert!(err.contains("DRIPLY_TEST_PASS") && err.contains("not set"), "{err}");
        assert!(!err.contains("correct horse"), "{err}");
        assert!(!contains(&all_bytes(&db), SECRET), "{backend}");
    }
}

#[test]
fn conflicting_or_incomplete_key_flags_are_usage_errors() {
    let mut f = Files(vec![]);
    let (db, key) = (f.path("db"), keygen(&mut f, "key"));
    let (code, _, err) = run(
        &["--key-file", s(&key), "--passphrase-env", "DRIPLY_TEST_PASS", s(&db), "info"],
        &[("DRIPLY_TEST_PASS", "x")],
    );
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("only one"), "{err}");
    assert_eq!(run(&["--key-file"], &[]).0, 2);
}

#[test]
fn rekey_switches_the_key_and_keeps_the_data() {
    for backend in BACKENDS {
        let mut f = Files(vec![]);
        let (db, old, new) = (f.path("db"), keygen(&mut f, "old"), keygen(&mut f, "new"));
        assert_eq!(run(&["--backend", backend, "--key-file", s(&old), s(&db), "put", "c", "a", SECRET], &[]).0, 0);
        let (code, out, err) = run(&["--key-file", s(&old), s(&db), "rekey", "--to-key-file", s(&new)], &[]);
        assert_eq!(code, 0, "{backend}: {err}");
        assert!(out.contains("\"rekeyed\": true"));
        let (code, _, err) = run(&["--key-file", s(&old), s(&db), "get", "c", "a"], &[]);
        assert_eq!((code, err.starts_with("error: unauthorized:")), (1, true), "{backend}: old key must stop working");
        let (code, out, _) = run(&["--key-file", s(&new), s(&db), "get", "c", "a"], &[]);
        assert!(code == 0 && out.contains(SECRET), "{backend}: new key must read the data");
        // Missing target is a usage error, not a silent no-op.
        assert_eq!(run(&["--key-file", s(&new), s(&db), "rekey"], &[]).0, 2);
        // A plaintext database cannot be rekeyed.
        let plain = f.path("plain");
        run(&[s(&plain), "put", "c", "a", "1"], &[]);
        let (code, _, err) = run(&[s(&plain), "rekey", "--to-key-file", s(&new)], &[]);
        assert_eq!((code, err.contains("not encrypted")), (1, true), "{backend}: {err}");
    }
}

#[test]
fn backup_can_encrypt_a_plaintext_database_and_decrypting_must_be_explicit() {
    for backend in BACKENDS {
        let mut f = Files(vec![]);
        let (plain, enc_copy, key, plain_copy) =
            (f.path("plain"), f.path("enc"), keygen(&mut f, "key"), f.path("plain-copy"));
        assert_eq!(run(&["--backend", backend, s(&plain), "put", "c", "a", SECRET], &[]).0, 0);

        // plaintext -> encrypted
        let (code, out, err) = run(&[s(&plain), "backup", s(&enc_copy), "--to-key-file", s(&key)], &[]);
        assert_eq!(code, 0, "{backend}: {err}");
        assert!(out.contains("pairs_copied"));
        assert!(!contains(&all_bytes(&enc_copy), SECRET), "{backend}: the converted copy leaks the secret");
        assert_eq!(run(&[s(&enc_copy), "get", "c", "a"], &[]).0, 1, "{backend}: the copy must need its key");
        let (code, out, _) = run(&["--key-file", s(&key), s(&enc_copy), "get", "c", "a"], &[]);
        assert!(code == 0 && out.contains(SECRET), "{backend}");

        // encrypted -> plaintext only when asked for by name
        let (code, _, err) =
            run(&["--key-file", s(&key), s(&enc_copy), "backup", s(&plain_copy), "--to-plaintext"], &[]);
        assert_eq!(code, 0, "{backend}: {err}");
        assert!(contains(&all_bytes(&plain_copy), SECRET), "{backend}: --to-plaintext must produce a readable copy");
        // Plain `backup` of an encrypted database stays encrypted.
        let again = f.path("again");
        assert_eq!(run(&["--key-file", s(&key), s(&enc_copy), "backup", s(&again)], &[]).0, 0);
        assert!(!contains(&all_bytes(&again), SECRET), "{backend}: a default backup must stay encrypted");
        // Garbage option -> usage error.
        assert_eq!(run(&[s(&plain), "backup", s(&f.path("x")), "--nonsense"], &[]).0, 2);
    }
}

#[test]
fn an_index_in_an_encrypted_database_needs_reveal_values() {
    for backend in BACKENDS {
        let mut f = Files(vec![]);
        let (db, key) = (f.path("db"), keygen(&mut f, "key"));
        let enc = |rest: &[&str]| -> (i32, String, String) {
            let args: Vec<&str> =
                ["--backend", backend, "--key-file", s(&key), s(&db)].into_iter().chain(rest.iter().copied()).collect();
            run(&args, &[])
        };
        assert_eq!(enc(&["put", "patients", "p1", r#"{"ward":"ward-seven-east","note":"private-note-text"}"#]).0, 0);
        let (code, _, err) = enc(&["index", "create", "patients", "by_ward", "ward"]);
        assert_eq!(code, 1, "{backend}");
        assert!(err.starts_with("error: invalid_input:") && err.contains("--reveal-values"), "{err}");
        assert_eq!(enc(&["index", "list"]).1.trim(), "[]", "{backend}: the refused index must not exist");
        assert!(!contains(&all_bytes(&db), "ward-seven-east"), "{backend}");

        assert_eq!(enc(&["index", "create", "patients", "by_ward", "ward", "--reveal-values"]).0, 0, "{backend}");
        let (code, out, _) = enc(&["query", r#"from patients | filter ward == "ward-seven-east""#]);
        assert!(code == 0 && out.contains("\"scanned\": 1") && out.contains("p1"), "{backend}: {out}");
        assert!(enc(&["index", "verify"]).1.contains("\"consistent\": true"), "{backend}");
        // What was accepted: the indexed value is readable in the file, the rest is not.
        let bytes = all_bytes(&db);
        assert!(contains(&bytes, "ward-seven-east"), "{backend}: documented in threat model T34");
        assert!(!contains(&bytes, "private-note-text"), "{backend}");
    }
}
