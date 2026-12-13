//! Encryption at rest, end to end (DRIP-008, ADR 0003), on every backend.
//!
//! The whole acceptance suite also runs with encryption switched on (the `enc_*`
//! modules in `acceptance.rs`). These tests cover what is specific to encryption:
//! who can open a file, where plaintext does and does not appear, converting and
//! rotating keys, and that accounting does not change.

use driply_core::{BackendKind, Db, Encryption, KdfParams, Options, StateRead, StreamRead, TaskStatus, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Temp(PathBuf, BackendKind);

impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-enc-core-{}-{}-{}-{name}.drip",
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
    /// Every byte of every file of a CLOSED database.
    fn bytes(&self) -> Vec<u8> {
        let mut out = std::fs::read(&self.0).expect("closed database file must be readable");
        for s in self.1.sidecar_files(&self.0) {
            if s.exists() {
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

fn key(b: u8) -> Encryption {
    Encryption::raw_key([b; 32])
}
fn passphrase(p: &str) -> Encryption {
    Encryption::passphrase(p).with_kdf(KdfParams::insecure_for_tests())
}
fn opts(kind: BackendKind, enc: Option<Encryption>) -> Options {
    Options { backend: kind, max_size_bytes: 256 * 1024 * 1024, encryption: enc, ..Options::default() }
}
fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle.as_bytes())
}
fn each(test: impl Fn(BackendKind)) {
    for kind in BackendKind::available() {
        test(kind);
    }
}

const SECRET: &str = "ssn-078-05-1120-and-other-private-facts";

/// Writes the same secret into every kind of state Driply stores.
fn write_secrets(db: &Db) {
    db.put("clients", "client-1", &Value::map([("note", Value::from(SECRET))])).unwrap();
    db.put("clients", "client-2", &Value::Bytes(SECRET.as_bytes().to_vec())).unwrap();
    db.append("journal", "entry-1", &Value::from(SECRET)).unwrap();
    db.checkpoint("assistant", 0, &Value::map([("memory", Value::from(SECRET))])).unwrap();
    db.update(|tx| {
        tx.task_create("task-1", &Value::from(SECRET))?;
        tx.task_lease("task-1", "worker", 60_000, 1_000, &Value::from(SECRET))?;
        tx.task_finish("task-1", 1, TaskStatus::Completed, &Value::from(SECRET))?;
        Ok(())
    })
    .unwrap();
}

#[test]
fn lifecycle_create_close_reopen_and_refusals() {
    each(|kind| {
        let t = Temp::new(kind, "lifecycle");
        {
            let db = Db::open(&t.0, opts(kind, Some(key(1)))).unwrap();
            assert!(db.info().unwrap().encrypted);
            write_secrets(&db);
        }
        let db = Db::open(&t.0, Options { create: false, ..opts(kind, Some(key(1))) }).unwrap();
        let r = db.read().unwrap();
        assert_eq!(
            db.get("clients", "client-1").unwrap().unwrap().value.get("note").and_then(Value::as_str),
            Some(SECRET)
        );
        assert_eq!(r.events("journal", 0, 10).unwrap()[0].payload, Value::from(SECRET));
        assert_eq!(r.checkpoint_get("assistant").unwrap().unwrap().version, 1);
        assert_eq!(r.task("task-1").unwrap().unwrap().status, TaskStatus::Completed);
        drop(r);
        drop(db);

        let wrong = Db::open(&t.0, Options { create: false, ..opts(kind, Some(key(2))) }).err().unwrap();
        assert_eq!(wrong.code(), "unauthorized", "{kind:?} wrong key");
        let missing = Db::open(&t.0, Options { create: false, ..opts(kind, None) }).err().unwrap();
        assert_eq!(missing.code(), "unauthorized", "{kind:?} no key");
        assert!(missing.message().contains("encrypted"), "{}", missing.message());
        // None of the failed attempts changed anything.
        let db = Db::open(&t.0, Options { create: false, ..opts(kind, Some(key(1))) }).unwrap();
        assert!(db.get("clients", "client-1").unwrap().is_some());
    });
}

#[test]
fn a_plaintext_database_is_refused_when_a_key_is_supplied() {
    each(|kind| {
        let t = Temp::new(kind, "plain-with-key");
        {
            let db = Db::open(&t.0, opts(kind, None)).unwrap();
            assert!(!db.info().unwrap().encrypted);
            db.put("c", "a", &Value::from("plain")).unwrap();
        }
        let err = Db::open(&t.0, Options { create: false, ..opts(kind, Some(key(1))) }).err().unwrap();
        assert_eq!(err.code(), "invalid_input", "{kind:?}");
        assert!(err.message().contains("backup_with"), "the error should say how to convert: {}", err.message());
        let db = Db::open(&t.0, Options { create: false, ..opts(kind, None) }).unwrap();
        assert!(db.get("c", "a").unwrap().is_some(), "{kind:?}: the refused open must not damage the file");
    });
}

#[test]
fn no_secret_appears_in_any_file_for_any_kind_of_state() {
    each(|kind| {
        let encrypted = Temp::new(kind, "secrets-enc");
        let plain = Temp::new(kind, "secrets-plain");
        {
            let db = Db::open(&encrypted.0, opts(kind, Some(key(3)))).unwrap();
            write_secrets(&db);
        }
        {
            let db = Db::open(&plain.0, opts(kind, None)).unwrap();
            write_secrets(&db);
        }
        // Control: the very same writes DO leave the secret in a plaintext database,
        // so a clean encrypted file means something.
        assert!(
            contains(&plain.bytes(), SECRET),
            "{kind:?}: control failed; the search cannot find a secret that is there"
        );
        assert!(!contains(&encrypted.bytes(), SECRET), "{kind:?}: a secret is readable in the encrypted database");
        // Not even fragments of it.
        for fragment in ["078-05-1120", "private-facts", "ssn-"] {
            assert!(!contains(&encrypted.bytes(), fragment), "{kind:?}: fragment {fragment:?} is readable");
        }
    });
}

#[test]
fn names_and_ids_are_not_hidden_and_this_test_says_so() {
    // The encryption layer seals values, not storage keys (ADR 0003). Collection
    // names, stream names and record IDs stay readable in the file. If this test
    // starts failing because they became hidden, update the ADR and threat model.
    each(|kind| {
        let t = Temp::new(kind, "visible-names");
        {
            let db = Db::open(&t.0, opts(kind, Some(key(3)))).unwrap();
            write_secrets(&db);
        }
        let bytes = t.bytes();
        for visible in ["clients", "client-1", "journal", "assistant", "task-1"] {
            assert!(contains(&bytes, visible), "{kind:?}: expected {visible:?} to be visible (documented limitation)");
        }
    });
}

#[test]
fn quota_and_logical_size_are_the_same_with_and_without_encryption() {
    each(|kind| {
        let (a, b) = (Temp::new(kind, "size-enc"), Temp::new(kind, "size-plain"));
        let mut sizes = Vec::new();
        for (t, enc) in [(&a, Some(key(4))), (&b, None)] {
            let db = Db::open(&t.0, opts(kind, enc)).unwrap();
            write_secrets(&db);
            sizes.push(db.info().unwrap().logical_bytes);
        }
        assert_eq!(sizes[0], sizes[1], "{kind:?}: logical size must not depend on encryption");

        // A quota set on an encrypted database counts the same bytes.
        let t = Temp::new(kind, "quota-enc");
        let db = Db::open(&t.0, Options { quota_bytes: Some(sizes[1] + 200), ..opts(kind, Some(key(4))) }).unwrap();
        write_secrets(&db);
        let err = db.put("filler", "big", &Value::Bytes(vec![0; 5000])).unwrap_err();
        assert_eq!(err.code(), "quota_exhausted", "{kind:?}");
    });
}

#[test]
fn a_plaintext_database_becomes_an_encrypted_copy_with_backup_with() {
    each(|kind| {
        let (src, dst) = (Temp::new(kind, "convert-src"), Temp::new(kind, "convert-dst"));
        let db = Db::open(&src.0, opts(kind, None)).unwrap();
        write_secrets(&db);
        let copied = db.backup_with(&dst.0, Some(key(5))).unwrap();
        assert!(copied > 0);
        drop(db);

        let copy = Db::open(&dst.0, Options { create: false, ..opts(kind, Some(key(5))) }).unwrap();
        assert!(copy.info().unwrap().encrypted);
        assert_eq!(copy.get("clients", "client-2").unwrap().unwrap().value, Value::Bytes(SECRET.as_bytes().to_vec()));
        assert_eq!(copy.read().unwrap().task("task-1").unwrap().unwrap().status, TaskStatus::Completed);
        drop(copy);
        assert!(!contains(&dst.bytes(), SECRET), "{kind:?}: the converted copy still holds the secret in plaintext");
        assert!(contains(&src.bytes(), SECRET), "{kind:?}: the source is plaintext and was not altered");
    });
}

#[test]
fn backup_of_an_encrypted_database_is_encrypted_with_the_same_key_but_a_new_data_key() {
    each(|kind| {
        let (src, dst) = (Temp::new(kind, "bk-src"), Temp::new(kind, "bk-dst"));
        let db = Db::open(&src.0, opts(kind, Some(key(6)))).unwrap();
        write_secrets(&db);
        db.backup(&dst.0).unwrap();
        drop(db);
        let copy = Db::open(&dst.0, Options { create: false, ..opts(kind, Some(key(6))) }).unwrap();
        assert!(copy.info().unwrap().encrypted);
        assert!(copy.get("clients", "client-1").unwrap().is_some());
        drop(copy);
        assert!(!contains(&dst.bytes(), SECRET));
        // Same key, different file: the data keys differ, so sealed bytes differ.
        assert_ne!(src.bytes(), dst.bytes());
    });
}

#[test]
fn rekey_switches_the_key_and_keeps_every_record() {
    each(|kind| {
        let t = Temp::new(kind, "rekey");
        {
            let mut db = Db::open(&t.0, opts(kind, Some(key(1)))).unwrap();
            write_secrets(&db);
            db.rekey(passphrase("a new passphrase")).unwrap();
            db.put("clients", "after-rekey", &Value::from("written after the key change")).unwrap();
            // A backup taken after the change uses the new key.
        }
        let old = Db::open(&t.0, Options { create: false, ..opts(kind, Some(key(1))) }).err().unwrap();
        assert_eq!(old.code(), "unauthorized", "{kind:?} the old key still opens the file");
        let db = Db::open(&t.0, Options { create: false, ..opts(kind, Some(passphrase("a new passphrase"))) }).unwrap();
        assert_eq!(
            db.get("clients", "client-1").unwrap().unwrap().value.get("note").and_then(Value::as_str),
            Some(SECRET)
        );
        assert!(db.get("clients", "after-rekey").unwrap().is_some());
        drop(db);
        assert!(!contains(&t.bytes(), SECRET));
    });
}

#[test]
fn rekey_on_a_plaintext_database_is_refused() {
    let t = Temp::new(BackendKind::Redb, "rekey-plain");
    let mut db = Db::open(&t.0, opts(BackendKind::Redb, None)).unwrap();
    assert_eq!(db.rekey(key(1)).unwrap_err().code(), "invalid_input");
}

#[test]
fn a_passphrase_database_round_trips_and_rejects_near_misses() {
    each(|kind| {
        let t = Temp::new(kind, "passphrase");
        drop(Db::open(&t.0, opts(kind, Some(passphrase("correct horse battery staple")))).unwrap());
        for wrong in
            ["correct horse battery stapl", "Correct horse battery staple", "correct horse battery staple ", ""]
        {
            let err = Db::open(&t.0, Options { create: false, ..opts(kind, Some(passphrase(wrong))) }).err().unwrap();
            assert!(matches!(err.code(), "unauthorized" | "invalid_input"), "{kind:?} {wrong:?}: {err:?}");
        }
        Db::open(&t.0, Options { create: false, ..opts(kind, Some(passphrase("correct horse battery staple"))) })
            .expect("the right passphrase must open it");
    });
}

#[test]
fn damaged_ciphertext_surfaces_as_corruption_through_the_public_api() {
    each(|kind| {
        let t = Temp::new(kind, "damage");
        {
            let db = Db::open(&t.0, opts(kind, Some(key(1)))).unwrap();
            write_secrets(&db);
        }
        // Flip one byte somewhere in the data region of the file and see what the
        // public API does. Where the byte lands decides the outcome, so we only
        // demand that it is an error or intact data, never a panic or wrong data.
        let len = std::fs::metadata(&t.0).unwrap().len() as usize;
        for pos in (len / 8..len).step_by(len / 25 + 1) {
            let copy = Temp::new(kind, "damage-copy");
            std::fs::copy(&t.0, &copy.0).unwrap();
            let mut bytes = std::fs::read(&copy.0).unwrap();
            bytes[pos] ^= 0x01;
            std::fs::write(&copy.0, bytes).unwrap();
            let outcome = std::panic::catch_unwind(|| {
                match Db::open(&copy.0, Options { create: false, ..opts(kind, Some(key(1))) }) {
                    Err(_) => {}
                    Ok(db) => {
                        for (c, id) in [("clients", "client-1"), ("clients", "client-2")] {
                            if let Ok(Some(r)) = db.get(c, id) {
                                assert!(
                                    r.value.get("note").and_then(Value::as_str) == Some(SECRET)
                                        || r.value == Value::Bytes(SECRET.as_bytes().to_vec()),
                                    "a flipped bit produced DIFFERENT data without an error"
                                );
                            }
                        }
                    }
                }
            });
            assert!(outcome.is_ok(), "{kind:?}: a flipped bit at byte {pos} caused a panic or wrong data");
        }
    });
}
