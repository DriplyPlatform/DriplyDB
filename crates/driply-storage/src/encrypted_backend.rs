//! Encryption at rest as a layer over any backend (DRIP-008, ADR 0003).
//!
//! Every value is sealed before it reaches the underlying engine and opened when
//! read back, so redb, SQLite and LMDB never see plaintext values and the same code
//! and tests cover all three. Storage keys are passed through unchanged: the engines
//! need them in order for range scans. See the ADR for what that leaves visible.
//!
//! The wrapped data key lives in the engine under [`HEADER_KEY`], unencrypted. Reads
//! made through this layer never return that entry.

use crate::crypto::{DataKey, Encryption, HEADER_KEY};
use crate::{Backend, BackendKind, KvRead, KvWrite, OwnedRead};
use driply_types::{Error, Result};
use std::sync::Arc;

pub struct EncryptedBackend {
    inner: Box<dyn Backend>,
    dek: Arc<DataKey>,
}

/// Decide how to open `inner`:
/// * the file holds an encryption header: a key is required and must match;
/// * no header and no data: with a key, initialize encryption; without, plaintext;
/// * no header but data present: with a key this is an error (it is not encrypted,
///   and silently treating it as encrypted would be a false assurance).
pub fn open(inner: Box<dyn Backend>, encryption: Option<&Encryption>) -> Result<Box<dyn Backend>> {
    let header = inner.read()?.get(HEADER_KEY)?;
    match (header, encryption) {
        (Some(header), Some(enc)) => {
            let dek = DataKey::unwrap(&header, &enc.key)?;
            Ok(Box::new(EncryptedBackend { inner, dek: Arc::new(dek) }))
        }
        (Some(_), None) => {
            Err(Error::Unauthorized("this database is encrypted; supply its key or passphrase to open it".into()))
        }
        (None, None) => Ok(inner),
        (None, Some(enc)) => {
            let has_data = !inner.read()?.scan(&[0u8], &[0xFFu8], 1, false)?.is_empty();
            if has_data {
                return Err(Error::invalid(
                    "this database already holds unencrypted data; create an encrypted copy with backup_with instead",
                ));
            }
            let (dek, header) = DataKey::create(enc)?;
            let mut w = inner.write()?;
            w.put(HEADER_KEY, &header)?;
            w.commit()?;
            Ok(Box::new(EncryptedBackend { inner, dek: Arc::new(dek) }))
        }
    }
}

fn reserved(key: &[u8]) -> bool {
    key.first() == Some(&0)
}

fn scan_through(
    inner: &dyn KvRead,
    dek: &DataKey,
    start: &[u8],
    end: &[u8],
    limit: usize,
    reverse: bool,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    // The header may sit inside the range and would use up one slot of `limit`:
    // ask for one more, drop it, and trim back to the caller's limit.
    let page = inner.scan(start, end, limit.saturating_add(1), reverse)?;
    let mut out = Vec::with_capacity(page.len().min(limit));
    for (k, v) in page {
        if reserved(&k) {
            continue;
        }
        if out.len() == limit {
            break;
        }
        let plain = dek.open(&k, &v)?;
        out.push((k, plain));
    }
    Ok(out)
}

struct EncryptedRead<'a> {
    inner: Box<dyn KvRead + 'a>,
    dek: &'a DataKey,
}

/// A snapshot through the encryption layer; it holds its own handle on the data key.
struct EncryptedSnapshot {
    inner: OwnedRead,
    dek: Arc<DataKey>,
}

impl KvRead for EncryptedSnapshot {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if reserved(key) {
            return Ok(None);
        }
        self.inner.get(key)?.map(|sealed| self.dek.open(key, &sealed)).transpose()
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan_through(&*self.inner, &self.dek, start, end, limit, reverse)
    }
}

impl KvRead for EncryptedRead<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if reserved(key) {
            return Ok(None);
        }
        self.inner.get(key)?.map(|sealed| self.dek.open(key, &sealed)).transpose()
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan_through(&*self.inner, self.dek, start, end, limit, reverse)
    }
}

struct EncryptedWrite<'a> {
    inner: Box<dyn KvWrite + 'a>,
    dek: &'a DataKey,
}

impl KvRead for EncryptedWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if reserved(key) {
            return Ok(None);
        }
        self.inner.get(key)?.map(|sealed| self.dek.open(key, &sealed)).transpose()
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan_through(&*self.inner, self.dek, start, end, limit, reverse)
    }
}

impl KvWrite for EncryptedWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if reserved(key) {
            return Err(Error::invalid("storage keys starting with 0x00 are reserved"));
        }
        let sealed = self.dek.seal(key, value)?;
        self.inner.put(key, &sealed)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        if reserved(key) {
            return Err(Error::invalid("storage keys starting with 0x00 are reserved"));
        }
        self.inner.delete(key)
    }
    fn commit(self: Box<Self>) -> Result<()> {
        self.inner.commit()
    }
}

impl Backend for EncryptedBackend {
    fn kind(&self) -> BackendKind {
        self.inner.kind()
    }
    fn id(&self) -> &'static str {
        self.inner.id()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        Ok(Box::new(EncryptedRead { inner: self.inner.read()?, dek: &self.dek }))
    }
    fn snapshot(&self) -> Result<OwnedRead> {
        Ok(Box::new(EncryptedSnapshot { inner: self.inner.snapshot()?, dek: self.dek.clone() }))
    }
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        Ok(Box::new(EncryptedWrite { inner: self.inner.write()?, dek: &self.dek }))
    }
    fn disk_bytes(&self) -> Result<u64> {
        self.inner.disk_bytes()
    }
    fn is_encrypted(&self) -> bool {
        true
    }
    /// Re-wrap the data key for `new`. No stored value is rewritten, so this is as
    /// cheap as one small commit however large the database is.
    fn rekey(&self, new: &Encryption) -> Result<()> {
        let header = self.dek.wrap(new)?;
        let mut w = self.inner.write()?;
        w.put(HEADER_KEY, &header)?;
        w.commit()
    }

    fn compact(&mut self) -> Result<bool> {
        self.inner.compact()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::KdfParams;
    use crate::{open_backend, open_engine, BackendOptions};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Temp(PathBuf, BackendKind);
    impl Temp {
        fn new(kind: BackendKind, name: &str) -> Temp {
            static N: AtomicUsize = AtomicUsize::new(0);
            let p = std::env::temp_dir().join(format!(
                "driply-enc-{}-{}-{}-{name}.drip",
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
        /// Every byte of every file belonging to the database, concatenated. Fails
        /// if a file that exists cannot be read (redb locks its file while open on
        /// Windows), so a failed read can never be mistaken for "no plaintext found".
        fn all_file_bytes(&self) -> std::io::Result<Vec<u8>> {
            let mut out = std::fs::read(&self.0)?;
            for s in self.1.sidecar_files(&self.0) {
                if s.exists() {
                    out.extend(std::fs::read(s)?);
                }
            }
            Ok(out)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            self.clean();
        }
    }

    fn raw(b: u8) -> Encryption {
        Encryption::raw_key([b; 32])
    }
    fn pass(p: &str) -> Encryption {
        Encryption::passphrase(p).with_kdf(KdfParams::insecure_for_tests())
    }
    fn opts(enc: Option<Encryption>) -> BackendOptions {
        BackendOptions { encryption: enc, max_size_bytes: 256 * 1024 * 1024, ..BackendOptions::default() }
    }
    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }
    fn each(test: impl Fn(BackendKind)) {
        for kind in BackendKind::available() {
            test(kind);
        }
    }

    #[test]
    fn behaves_like_a_plain_backend_for_ordinary_keys() {
        each(|kind| {
            let t = Temp::new(kind, "contract");
            let b = open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap();
            assert!(b.is_encrypted());
            assert_eq!(b.kind(), kind);
            let mut w = b.write().unwrap();
            for k in [&b"a1"[..], b"a2", b"a3", b"b1"] {
                w.put(k, &[k, b"-value"].concat()).unwrap();
            }
            assert_eq!(w.get(b"a2").unwrap().as_deref(), Some(&b"a2-value"[..]), "{kind:?} read-your-writes");
            assert_eq!(w.scan(b"a", b"b", 10, false).unwrap().len(), 3);
            w.commit().unwrap();

            let snapshot = b.read().unwrap();
            let mut w = b.write().unwrap();
            assert!(w.delete(b"a2").unwrap());
            assert!(!w.delete(b"zz").unwrap());
            w.put(b"a9", b"late").unwrap();
            w.put(b"a1", b"replaced").unwrap();
            w.commit().unwrap();

            let keys = |r: &dyn KvRead, rev| -> Vec<Vec<u8>> {
                r.scan(b"a", b"b", 10, rev).unwrap().into_iter().map(|(k, _)| k).collect()
            };
            assert_eq!(keys(&*snapshot, false), vec![b"a1".to_vec(), b"a2".to_vec(), b"a3".to_vec()], "{kind:?}");
            assert_eq!(snapshot.get(b"a1").unwrap().as_deref(), Some(&b"a1-value"[..]), "{kind:?} snapshot isolation");
            let now = b.read().unwrap();
            assert_eq!(keys(&*now, true), vec![b"a9".to_vec(), b"a3".to_vec(), b"a1".to_vec()], "{kind:?}");
            assert_eq!(now.get(b"a1").unwrap().as_deref(), Some(&b"replaced"[..]));
            assert_eq!(now.scan(b"a", b"b", 2, false).unwrap().len(), 2);
        });
    }

    #[test]
    fn the_header_never_shows_up_in_scans_and_never_eats_a_limit() {
        each(|kind| {
            let t = Temp::new(kind, "header-hidden");
            let b = open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap();
            let mut w = b.write().unwrap();
            for i in 0..5u8 {
                w.put(&[1, i], b"v").unwrap();
            }
            w.commit().unwrap();
            let r = b.read().unwrap();
            // A range that includes the header's position, from the very start.
            for (limit, expected) in [(1, 1), (3, 3), (5, 5), (6, 5), (100, 5)] {
                let page = r.scan(&[0u8], &[0xFFu8], limit, false).unwrap();
                assert_eq!(page.len(), expected, "{kind:?} forward limit {limit}");
                assert!(page.iter().all(|(k, _)| k[0] == 1), "{kind:?} the header leaked into a scan");
                let page = r.scan(&[0u8], &[0xFFu8], limit, true).unwrap();
                assert_eq!(page.len(), expected, "{kind:?} reverse limit {limit}");
            }
            assert_eq!(r.get(HEADER_KEY).unwrap(), None);
        });
    }

    #[test]
    fn reserved_keys_cannot_be_written_or_deleted() {
        each(|kind| {
            let t = Temp::new(kind, "reserved");
            let b = open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap();
            let mut w = b.write().unwrap();
            assert_eq!(w.put(&[0, 1], b"x").unwrap_err().code(), "invalid_input");
            assert_eq!(w.put(HEADER_KEY, b"x").unwrap_err().code(), "invalid_input");
            assert_eq!(w.delete(HEADER_KEY).unwrap_err().code(), "invalid_input");
        });
    }

    #[test]
    fn data_survives_reopen_with_the_right_key_and_is_refused_otherwise() {
        each(|kind| {
            let t = Temp::new(kind, "reopen");
            {
                let b = open_backend(kind, &t.0, opts(Some(pass("correct horse")))).unwrap();
                let mut w = b.write().unwrap();
                w.put(&[1, 1], b"persisted").unwrap();
                w.commit().unwrap();
            }
            let b = open_backend(kind, &t.0, opts(Some(pass("correct horse")))).unwrap();
            assert_eq!(b.read().unwrap().get(&[1, 1]).unwrap().as_deref(), Some(&b"persisted"[..]), "{kind:?}");
            drop(b);
            let wrong = open_backend(kind, &t.0, opts(Some(pass("wrong")))).err().unwrap();
            assert_eq!(wrong.code(), "unauthorized", "{kind:?} wrong passphrase");
            let none = open_backend(kind, &t.0, opts(None)).err().unwrap();
            assert_eq!(none.code(), "unauthorized", "{kind:?} no key");
            assert!(none.message().contains("encrypted"));
            let wrong_kind = open_backend(kind, &t.0, opts(Some(raw(1)))).err().unwrap();
            assert_eq!(wrong_kind.code(), "unauthorized", "{kind:?} raw key for a passphrase database");
        });
    }

    #[test]
    fn a_plaintext_database_is_never_silently_treated_as_encrypted() {
        each(|kind| {
            let t = Temp::new(kind, "plaintext-with-key");
            {
                let b = open_backend(kind, &t.0, opts(None)).unwrap();
                assert!(!b.is_encrypted());
                let mut w = b.write().unwrap();
                w.put(&[1, 1], b"plain").unwrap();
                w.commit().unwrap();
            }
            let err = open_backend(kind, &t.0, opts(Some(raw(1)))).err().unwrap();
            assert_eq!(err.code(), "invalid_input", "{kind:?}");
            // And the data is untouched.
            let b = open_backend(kind, &t.0, opts(None)).unwrap();
            assert_eq!(b.read().unwrap().get(&[1, 1]).unwrap().as_deref(), Some(&b"plain"[..]));
        });
    }

    #[test]
    fn rekey_changes_who_can_open_without_touching_the_data() {
        each(|kind| {
            let t = Temp::new(kind, "rekey");
            {
                let b = open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap();
                let mut w = b.write().unwrap();
                w.put(&[1, 1], b"before the key change").unwrap();
                w.commit().unwrap();
                b.rekey(&pass("new passphrase")).unwrap();
                // Still readable by this handle, which already holds the data key.
                assert_eq!(b.read().unwrap().get(&[1, 1]).unwrap().unwrap(), b"before the key change");
            }
            assert_eq!(
                open_backend(kind, &t.0, opts(Some(raw(1)))).err().unwrap().code(),
                "unauthorized",
                "{kind:?} old key still works"
            );
            let b = open_backend(kind, &t.0, opts(Some(pass("new passphrase")))).unwrap();
            assert_eq!(b.read().unwrap().get(&[1, 1]).unwrap().unwrap(), b"before the key change", "{kind:?}");
        });
    }

    #[test]
    fn rekey_is_refused_on_a_plaintext_database() {
        let t = Temp::new(BackendKind::Redb, "rekey-plain");
        let b = open_backend(BackendKind::Redb, &t.0, opts(None)).unwrap();
        assert_eq!(b.rekey(&raw(1)).unwrap_err().code(), "invalid_input");
    }

    /// The headline property: no stored value, in any file of the database, is
    /// readable without the key. The unencrypted run is the control that proves the
    /// search would find the marker if it were there.
    #[test]
    fn plaintext_values_appear_in_no_file_and_the_search_is_proven_to_work() {
        const VALUE_MARKER: &[u8] = b"TOP-SECRET-VALUE-b7f3a9c1";
        const KEY_MARKER: &[u8] = b"visible-record-id-5d2e";
        each(|kind| {
            for encrypted in [false, true] {
                let t = Temp::new(kind, "grep");
                let enc = encrypted.then(|| raw(9));
                {
                    let b = open_backend(kind, &t.0, opts(enc.clone())).unwrap();
                    let mut w = b.write().unwrap();
                    for i in 0..50u32 {
                        let mut key = vec![1u8];
                        key.extend_from_slice(KEY_MARKER);
                        key.extend_from_slice(&i.to_be_bytes());
                        let mut value = VALUE_MARKER.to_vec();
                        value.extend_from_slice(&i.to_be_bytes());
                        w.put(&key, &value).unwrap();
                    }
                    w.commit().unwrap();
                    // While the database is open (SQLite's WAL, LMDB's map). Where the OS
                    // will not let us read an open file, this check cannot run; the
                    // check after close still does, and the control run below proves
                    // that whichever checks do run are able to find the marker.
                    match t.all_file_bytes() {
                        Ok(live) => {
                            assert_eq!(
                                contains(&live, VALUE_MARKER),
                                !encrypted,
                                "{kind:?} encrypted={encrypted} while open"
                            );
                            eprintln!(
                                "checked {kind:?} while open, encrypted={encrypted}: {} bytes searched",
                                live.len()
                            );
                        }
                        Err(e) => eprintln!("skipped {kind:?} while open, encrypted={encrypted}: {e}"),
                    }
                }
                // After it is closed: always possible.
                let closed = t.all_file_bytes().expect("a closed database's files must be readable");
                assert!(closed.len() > 4096, "{kind:?}: suspiciously small file, the search would prove nothing");
                assert_eq!(contains(&closed, VALUE_MARKER), !encrypted, "{kind:?} encrypted={encrypted} after close");
                // Storage keys are NOT hidden. This asserts the documented limitation
                // so that nobody assumes otherwise.
                assert!(contains(&closed, KEY_MARKER), "{kind:?} keys are expected to be visible (see ADR 0003)");
            }
        });
    }

    #[test]
    fn changed_swapped_or_truncated_stored_values_are_reported_as_corruption() {
        each(|kind| {
            let t = Temp::new(kind, "tamper");
            let b = open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap();
            let mut w = b.write().unwrap();
            w.put(&[1, 1], b"first value").unwrap();
            w.put(&[1, 2], b"second value").unwrap();
            w.put(&[1, 3], b"third value").unwrap();
            w.commit().unwrap();
            drop(b);

            // Reach under the encryption layer and damage the stored bytes.
            let engine = open_engine(kind, &t.0, opts(None)).unwrap();
            let r = engine.read().unwrap();
            let sealed1 = r.get(&[1, 1]).unwrap().unwrap();
            let sealed2 = r.get(&[1, 2]).unwrap().unwrap();
            drop(r);
            let mut w = engine.write().unwrap();
            let mut flipped = sealed1.clone();
            let last = flipped.len() - 1;
            flipped[last] ^= 1;
            w.put(&[1, 1], &flipped).unwrap(); // one bit changed
            w.put(&[1, 2], &sealed1).unwrap(); // a valid ciphertext moved from another key
            w.put(&[1, 3], &sealed2[..10]).unwrap(); // truncated
            w.commit().unwrap();
            drop(engine);

            let b = open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap();
            let r = b.read().unwrap();
            for key in [[1u8, 1], [1, 2], [1, 3]] {
                assert_eq!(r.get(&key).unwrap_err().code(), "corruption", "{kind:?} key {key:?}");
            }
            assert_eq!(
                r.scan(&[1], &[2], 10, false).unwrap_err().code(),
                "corruption",
                "{kind:?} scan over damaged values"
            );
        });
    }

    #[test]
    fn a_damaged_header_is_reported_not_ignored() {
        each(|kind| {
            let t = Temp::new(kind, "header-damage");
            drop(open_backend(kind, &t.0, opts(Some(raw(1)))).unwrap());
            let engine = open_engine(kind, &t.0, opts(None)).unwrap();
            let mut header = engine.read().unwrap().get(HEADER_KEY).unwrap().unwrap();
            header[30] ^= 0x10;
            let mut w = engine.write().unwrap();
            w.put(HEADER_KEY, &header).unwrap();
            w.commit().unwrap();
            drop(engine);
            let err = open_backend(kind, &t.0, opts(Some(raw(1)))).err().unwrap();
            assert_eq!(err.code(), "unauthorized", "{kind:?}");
        });
    }

    #[test]
    fn two_encrypted_databases_with_the_same_key_use_different_data_keys() {
        // Each database gets its own random data key, so sealed bytes for the same
        // plaintext differ between files and one file's values never open in another.
        each(|kind| {
            let (a, b) = (Temp::new(kind, "twin-a"), Temp::new(kind, "twin-b"));
            for t in [&a, &b] {
                let db = open_backend(kind, &t.0, opts(Some(raw(5)))).unwrap();
                let mut w = db.write().unwrap();
                w.put(&[1, 1], b"same plaintext").unwrap();
                w.commit().unwrap();
            }
            let sealed =
                |t: &Temp| open_engine(kind, &t.0, opts(None)).unwrap().read().unwrap().get(&[1, 1]).unwrap().unwrap();
            let (sa, sb) = (sealed(&a), sealed(&b));
            assert_ne!(sa, sb);
            let engine = open_engine(kind, &b.0, opts(None)).unwrap();
            let mut w = engine.write().unwrap();
            w.put(&[1, 1], &sa).unwrap();
            w.commit().unwrap();
            drop(engine);
            let db = open_backend(kind, &b.0, opts(Some(raw(5)))).unwrap();
            assert_eq!(db.read().unwrap().get(&[1, 1]).unwrap_err().code(), "corruption", "{kind:?}");
        });
    }
}
