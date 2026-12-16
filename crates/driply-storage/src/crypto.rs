//! Encryption primitives for data at rest (DRIP-008, ADR 0003).
//!
//! Two layers of keys:
//!
//! * A random 256-bit **data key** (DEK) seals every stored value. It is generated
//!   once when the database is created and never leaves the file unwrapped.
//! * A **key-encryption key** (KEK) wraps the DEK. It is either the 32-byte key the
//!   application supplies, or derived from a passphrase with Argon2id. Changing the
//!   key re-wraps the DEK; no stored value is rewritten.
//!
//! Values are sealed with XChaCha20-Poly1305. Its 192-bit random nonce is safe to
//! generate per value without tracking a counter. The associated data binds each
//! ciphertext to its storage key, so a value copied under another key fails to open.
//!
//! What this does NOT hide is listed in `docs/adr/0003-encryption-at-rest.md`:
//! storage keys (record IDs, collection and stream names), value sizes, the number
//! of records, and access patterns. It also gives no freshness: an attacker who can
//! write the file can restore an older valid ciphertext for the same key.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use driply_types::{Error, Result};
use std::fmt;
use zeroize::{Zeroize, Zeroizing};

/// Reserved storage key under which the encryption header lives, unencrypted.
/// It starts with 0x00, which no namespace tag uses, and is hidden from every read
/// made through the encrypting backend.
pub const HEADER_KEY: &[u8] = b"\x00driply-encryption";

const MAGIC: &[u8; 8] = b"DRIPENC\x01";
const SEAL_VERSION: u8 = 1;
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
const KEY_LEN: usize = 32;
const SALT_LEN: usize = 16;
/// Ciphertext size minus plaintext size, per stored value.
pub const SEAL_OVERHEAD: usize = 1 + NONCE_LEN + TAG_LEN;

const KDF_RAW: u8 = 0;
const KDF_ARGON2ID: u8 = 1;
// magic | kdf | m_kib | t | p | salt | nonce | wrapped DEK (key + tag)
const HEADER_LEN: usize = 8 + 1 + 4 + 4 + 4 + SALT_LEN + NONCE_LEN + KEY_LEN + TAG_LEN;
const AAD_HEADER_LEN: usize = 8 + 1 + 4 + 4 + 4 + SALT_LEN;
const VALUE_AAD_PREFIX: &[u8] = b"driply/v1/value:";

/// Secret bytes that are wiped when dropped and never printed.
#[derive(Clone)]
pub struct Secret(Zeroizing<Vec<u8>>);

impl Secret {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Secret(Zeroizing::new(bytes.into()))
    }
    fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// Argon2id cost parameters, recorded in the file when a passphrase database is
/// created. The defaults follow the OWASP guidance for Argon2id (at least 19 MiB,
/// 2 iterations); they are set higher here, and should be lowered only for tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KdfParams {
    pub memory_kib: u32,
    pub iterations: u32,
    pub parallelism: u32,
}

impl Default for KdfParams {
    fn default() -> Self {
        KdfParams { memory_kib: 64 * 1024, iterations: 3, parallelism: 1 }
    }
}

impl KdfParams {
    /// Whether this build will run key derivation with these parameters. The values in a
    /// file are attacker-controlled, so opening is refused rather than spending gigabytes
    /// and minutes on them: at most 1 GiB, 16 passes and 16 lanes, and at most 4 GiB-passes
    /// of work in total (the default is 64 MiB x 3).
    fn is_affordable(&self) -> bool {
        self.memory_kib <= 1024 * 1024
            && self.iterations <= 16
            && self.parallelism <= 16
            && u64::from(self.memory_kib) * u64::from(self.iterations) <= 4 * 1024 * 1024
    }

    /// Deliberately weak and fast. For tests only.
    pub fn insecure_for_tests() -> Self {
        KdfParams { memory_kib: 64, iterations: 1, parallelism: 1 }
    }
}

/// Where the key-encryption key comes from.
#[derive(Debug, Clone)]
pub enum KeySource {
    /// A 256-bit key managed by the application (for example from an OS keystore).
    Raw(Secret),
    /// A passphrase stretched with Argon2id.
    Passphrase(Secret),
}

/// Ask for encryption at rest when opening or creating a database.
#[derive(Debug, Clone)]
pub struct Encryption {
    pub key: KeySource,
    /// Used only when creating a passphrase database or changing its key; an
    /// existing file's own recorded parameters are used to open it.
    pub kdf: KdfParams,
}

impl Encryption {
    /// A 256-bit key supplied by the application.
    pub fn raw_key(key: [u8; 32]) -> Self {
        Encryption { key: KeySource::Raw(Secret::new(key.to_vec())), kdf: KdfParams::default() }
    }
    pub fn passphrase(passphrase: impl Into<String>) -> Self {
        Encryption {
            key: KeySource::Passphrase(Secret::new(passphrase.into().into_bytes())),
            kdf: KdfParams::default(),
        }
    }
    pub fn with_kdf(mut self, kdf: KdfParams) -> Self {
        self.kdf = kdf;
        self
    }
}

/// `N` bytes from the operating system's random source.
pub fn random<const N: usize>() -> Result<[u8; N]> {
    let mut b = [0u8; N];
    getrandom::fill(&mut b).map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
    Ok(b)
}

fn cipher(key: &[u8; KEY_LEN]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(&Key::from(*key))
}

fn nonce(bytes: &[u8; NONCE_LEN]) -> XNonce {
    XNonce::from(*bytes)
}

fn derive_kek(source: &KeySource, kdf: u8, salt: &[u8], params: KdfParams) -> Result<Zeroizing<[u8; KEY_LEN]>> {
    let mut kek = Zeroizing::new([0u8; KEY_LEN]);
    match (source, kdf) {
        (KeySource::Raw(k), KDF_RAW) => {
            if k.expose().len() != KEY_LEN {
                return Err(Error::invalid(format!("an encryption key must be exactly {KEY_LEN} bytes")));
            }
            kek.copy_from_slice(k.expose());
        }
        (KeySource::Passphrase(p), KDF_ARGON2ID) => {
            if p.expose().is_empty() {
                return Err(Error::invalid("the passphrase is empty"));
            }
            if !params.is_affordable() {
                return Err(Error::invalid("the key-derivation parameters exceed 1 GiB, 16 passes or 4 GiB-passes"));
            }
            let params = argon2::Params::new(params.memory_kib, params.iterations, params.parallelism, Some(KEY_LEN))
                .map_err(|e| Error::invalid(format!("invalid key-derivation parameters: {e}")))?;
            argon2::Argon2::new(argon2::Algorithm::Argon2id, argon2::Version::V0x13, params)
                .hash_password_into(p.expose(), salt, kek.as_mut_slice())
                .map_err(|e| Error::Io(format!("key derivation failed: {e}")))?;
        }
        (KeySource::Raw(_), _) => {
            return Err(Error::Unauthorized("this database is protected by a passphrase, not a raw key".into()))
        }
        (KeySource::Passphrase(_), _) => {
            return Err(Error::Unauthorized("this database is protected by a raw key, not a passphrase".into()))
        }
    }
    Ok(kek)
}

/// The data key, unwrapped, plus the cipher built from it.
pub struct DataKey {
    key: Zeroizing<[u8; KEY_LEN]>,
    cipher: XChaCha20Poly1305,
}

impl DataKey {
    fn from_bytes(key: Zeroizing<[u8; KEY_LEN]>) -> DataKey {
        let cipher = cipher(&key);
        DataKey { key, cipher }
    }

    /// Create a fresh random data key and the header that wraps it.
    pub fn create(enc: &Encryption) -> Result<(DataKey, Vec<u8>)> {
        let dek = DataKey::from_bytes(Zeroizing::new(random::<KEY_LEN>()?));
        let header = dek.wrap(enc)?;
        Ok((dek, header))
    }

    /// Wrap this data key for `enc`, producing a header to store. A new salt and
    /// nonce are drawn every time.
    pub fn wrap(&self, enc: &Encryption) -> Result<Vec<u8>> {
        let (kdf, params) = match enc.key {
            KeySource::Raw(_) => (KDF_RAW, KdfParams { memory_kib: 0, iterations: 0, parallelism: 0 }),
            KeySource::Passphrase(_) => (KDF_ARGON2ID, enc.kdf),
        };
        let salt = random::<SALT_LEN>()?;
        let n = random::<NONCE_LEN>()?;
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(MAGIC);
        header.push(kdf);
        header.extend_from_slice(&params.memory_kib.to_le_bytes());
        header.extend_from_slice(&params.iterations.to_le_bytes());
        header.extend_from_slice(&params.parallelism.to_le_bytes());
        header.extend_from_slice(&salt);
        debug_assert_eq!(header.len(), AAD_HEADER_LEN);
        let kek = derive_kek(&enc.key, kdf, &salt, params)?;
        let wrapped = cipher(&kek)
            .encrypt(&nonce(&n), Payload { msg: self.key.as_slice(), aad: &header })
            .map_err(|_| Error::Io("could not wrap the data key".into()))?;
        header.extend_from_slice(&n);
        header.extend_from_slice(&wrapped);
        debug_assert_eq!(header.len(), HEADER_LEN);
        Ok(header)
    }

    /// Unwrap the data key from a stored header. A wrong key and a modified header
    /// are indistinguishable by design, so both report the same error.
    pub fn unwrap(header: &[u8], source: &KeySource) -> Result<DataKey> {
        if header.len() != HEADER_LEN || &header[..8] != MAGIC {
            return Err(Error::corrupt("the encryption header is malformed or from an unsupported version"));
        }
        let kdf = header[8];
        let u32_at = |i: usize| u32::from_le_bytes(header[i..i + 4].try_into().unwrap());
        let params = KdfParams { memory_kib: u32_at(9), iterations: u32_at(13), parallelism: u32_at(17) };
        let salt = &header[21..21 + SALT_LEN];
        let n: [u8; NONCE_LEN] = header[AAD_HEADER_LEN..AAD_HEADER_LEN + NONCE_LEN].try_into().unwrap();
        let wrapped = &header[AAD_HEADER_LEN + NONCE_LEN..];
        // A file could ask for absurd cost parameters to make opening it hang or
        // exhaust memory. Refuse anything far beyond what this build would create.
        if kdf == KDF_ARGON2ID && !params.is_affordable() {
            return Err(Error::corrupt("the encryption header asks for unreasonable key-derivation costs"));
        }
        let kek = derive_kek(source, kdf, salt, params)?;
        let mut plain =
            cipher(&kek).decrypt(&nonce(&n), Payload { msg: wrapped, aad: &header[..AAD_HEADER_LEN] }).map_err(
                |_| Error::Unauthorized("wrong key or passphrase, or the encryption header was modified".into()),
            )?;
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        if plain.len() != KEY_LEN {
            plain.zeroize();
            return Err(Error::corrupt("the wrapped data key has the wrong length"));
        }
        key.copy_from_slice(&plain);
        plain.zeroize();
        Ok(DataKey::from_bytes(key))
    }

    /// Seal `plaintext` stored under `storage_key`: `[version][nonce][ciphertext+tag]`.
    pub fn seal(&self, storage_key: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
        let n = random::<NONCE_LEN>()?;
        let aad = value_aad(storage_key);
        let ct = self
            .cipher
            .encrypt(&nonce(&n), Payload { msg: plaintext, aad: &aad })
            .map_err(|_| Error::Io("could not encrypt a value".into()))?;
        let mut out = Vec::with_capacity(1 + NONCE_LEN + ct.len());
        out.push(SEAL_VERSION);
        out.extend_from_slice(&n);
        out.extend_from_slice(&ct);
        Ok(out)
    }

    /// Open a sealed value. Any failure is reported as corruption: either the bytes
    /// were altered, or they were moved from another key.
    pub fn open(&self, storage_key: &[u8], sealed: &[u8]) -> Result<Vec<u8>> {
        if sealed.len() < SEAL_OVERHEAD || sealed[0] != SEAL_VERSION {
            return Err(Error::corrupt("a stored value is not a valid sealed value"));
        }
        let n: [u8; NONCE_LEN] = sealed[1..1 + NONCE_LEN].try_into().unwrap();
        let aad = value_aad(storage_key);
        self.cipher
            .decrypt(&nonce(&n), Payload { msg: &sealed[1 + NONCE_LEN..], aad: &aad })
            .map_err(|_| Error::corrupt("a stored value failed authentication: it was modified or moved"))
    }
}

fn value_aad(storage_key: &[u8]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(VALUE_AAD_PREFIX.len() + storage_key.len());
    aad.extend_from_slice(VALUE_AAD_PREFIX);
    aad.extend_from_slice(storage_key);
    aad
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(b: u8) -> Encryption {
        Encryption::raw_key([b; 32])
    }
    fn pass(p: &str) -> Encryption {
        Encryption::passphrase(p).with_kdf(KdfParams::insecure_for_tests())
    }

    #[test]
    fn seal_and_open_round_trip() {
        let (dek, _) = DataKey::create(&raw(1)).unwrap();
        for plain in [&b""[..], b"x", b"hello world", &[0u8; 5000][..]] {
            let sealed = dek.seal(b"key", plain).unwrap();
            assert_eq!(sealed.len(), plain.len() + SEAL_OVERHEAD);
            assert_eq!(dek.open(b"key", &sealed).unwrap(), plain);
        }
    }

    #[test]
    fn sealing_the_same_value_twice_gives_different_bytes() {
        let (dek, _) = DataKey::create(&raw(1)).unwrap();
        assert_ne!(dek.seal(b"k", b"same").unwrap(), dek.seal(b"k", b"same").unwrap());
    }

    #[test]
    fn a_value_moved_to_another_key_does_not_open() {
        let (dek, _) = DataKey::create(&raw(1)).unwrap();
        let sealed = dek.seal(b"key-a", b"secret").unwrap();
        assert_eq!(dek.open(b"key-b", &sealed).unwrap_err().code(), "corruption");
    }

    #[test]
    fn every_single_bit_flip_in_a_sealed_value_is_detected() {
        let (dek, _) = DataKey::create(&raw(1)).unwrap();
        let sealed = dek.seal(b"k", b"some payload bytes").unwrap();
        for i in 0..sealed.len() {
            for bit in 0..8 {
                let mut bad = sealed.clone();
                bad[i] ^= 1 << bit;
                assert!(dek.open(b"k", &bad).is_err(), "flip of byte {i} bit {bit} went unnoticed");
            }
        }
        for len in 0..sealed.len() {
            assert!(dek.open(b"k", &sealed[..len]).is_err(), "truncation to {len} went unnoticed");
        }
    }

    #[test]
    fn raw_key_header_round_trip_and_wrong_key() {
        let (dek, header) = DataKey::create(&raw(7)).unwrap();
        let sealed = dek.seal(b"k", b"v").unwrap();
        let again = DataKey::unwrap(&header, &raw(7).key).unwrap();
        assert_eq!(again.open(b"k", &sealed).unwrap(), b"v");
        let err = DataKey::unwrap(&header, &raw(8).key).err().unwrap();
        assert_eq!(err.code(), "unauthorized");
    }

    #[test]
    fn passphrase_header_round_trip_and_wrong_passphrase() {
        let (dek, header) = DataKey::create(&pass("correct horse")).unwrap();
        let sealed = dek.seal(b"k", b"v").unwrap();
        let again = DataKey::unwrap(&header, &pass("correct horse").key).unwrap();
        assert_eq!(again.open(b"k", &sealed).unwrap(), b"v");
        assert_eq!(DataKey::unwrap(&header, &pass("Correct horse").key).err().unwrap().code(), "unauthorized");
    }

    #[test]
    fn a_passphrase_cannot_open_a_raw_key_database_and_the_reverse() {
        let (_, raw_header) = DataKey::create(&raw(1)).unwrap();
        let (_, pass_header) = DataKey::create(&pass("p")).unwrap();
        assert_eq!(DataKey::unwrap(&raw_header, &pass("p").key).err().unwrap().code(), "unauthorized");
        assert_eq!(DataKey::unwrap(&pass_header, &raw(1).key).err().unwrap().code(), "unauthorized");
    }

    #[test]
    fn every_bit_flip_in_the_header_is_detected() {
        let (_, header) = DataKey::create(&raw(3)).unwrap();
        for i in 0..header.len() {
            for bit in 0..8 {
                let mut bad = header.clone();
                bad[i] ^= 1 << bit;
                assert!(
                    DataKey::unwrap(&bad, &raw(3).key).is_err(),
                    "header flip at byte {i} bit {bit} went unnoticed"
                );
            }
        }
    }

    #[test]
    fn rewrapping_keeps_the_data_key_and_changes_the_header() {
        let (dek, header1) = DataKey::create(&raw(1)).unwrap();
        let sealed = dek.seal(b"k", b"v").unwrap();
        let header2 = dek.wrap(&pass("new")).unwrap();
        assert_ne!(header1, header2);
        let again = DataKey::unwrap(&header2, &pass("new").key).unwrap();
        assert_eq!(again.open(b"k", &sealed).unwrap(), b"v", "values sealed before the key change must still open");
        assert!(DataKey::unwrap(&header2, &raw(1).key).is_err(), "the old key must stop working");
    }

    #[test]
    fn wrong_length_raw_keys_and_empty_passphrases_are_refused() {
        let short = Encryption { key: KeySource::Raw(Secret::new(vec![1u8; 31])), kdf: KdfParams::default() };
        assert_eq!(DataKey::create(&short).err().unwrap().code(), "invalid_input");
        assert_eq!(DataKey::create(&pass("")).err().unwrap().code(), "invalid_input");
    }

    #[test]
    fn a_header_demanding_absurd_key_derivation_cost_is_refused_without_trying() {
        let (_, mut header) = DataKey::create(&pass("p")).unwrap();
        header[9..13].copy_from_slice(&u32::MAX.to_le_bytes()); // m_cost
        let started = std::time::Instant::now();
        assert_eq!(DataKey::unwrap(&header, &pass("p").key).err().unwrap().code(), "corruption");
        assert!(started.elapsed().as_millis() < 500);
    }

    #[test]
    fn secrets_never_appear_in_debug_output() {
        let e = Encryption::passphrase("hunter2hunter2");
        let shown = format!("{e:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
    }

    /// Known-answer test for the wrapped primitive: guards against a dependency
    /// upgrade silently changing XChaCha20-Poly1305 and making old files unreadable.
    /// Vector: draft-irtf-cfrg-xchacha-03, appendix A.3.1.
    #[test]
    fn xchacha20poly1305_matches_the_published_test_vector() {
        let key: [u8; 32] = (0x80..=0x9f).collect::<Vec<u8>>().try_into().unwrap();
        let n: [u8; 24] = (0x40..=0x57).collect::<Vec<u8>>().try_into().unwrap();
        let aad = [0x50, 0x51, 0x52, 0x53, 0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7];
        let msg = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
        let ct = cipher(&key).encrypt(&nonce(&n), Payload { msg, aad: &aad }).unwrap();
        let hex: String = ct.iter().map(|b| format!("{b:02x}")).collect();
        assert!(hex.starts_with("bd6d179d3e83d43b9576579493c0e939572a1700252bfaccbed2902c21396cbb"), "{hex}");
        assert!(hex.ends_with("c0875924c1c7987947deafd8780acf49"), "{hex}");
    }
}

#[cfg(test)]
mod speed {
    use super::*;

    /// Not a correctness test. Run with:
    /// cargo test --release -p driply-storage crypto::speed -- --ignored --nocapture
    #[test]
    #[ignore = "timing probe"]
    fn seal_and_open_cost() {
        let (dek, _) = DataKey::create(&Encryption::raw_key([1; 32])).unwrap();
        for size in [16usize, 144, 1024, 4096] {
            let plain = vec![7u8; size];
            let n = 200_000;
            let t = std::time::Instant::now();
            let mut last = Vec::new();
            for i in 0..n {
                last = dek.seal(&[1, (i & 0xff) as u8], &plain).unwrap();
            }
            let seal_us = t.elapsed().as_secs_f64() * 1e6 / n as f64;
            let t = std::time::Instant::now();
            let sealed = dek.seal(&[1, 9], &plain).unwrap();
            for _ in 0..n {
                std::hint::black_box(dek.open(&[1, 9], &sealed).unwrap());
            }
            let open_us = t.elapsed().as_secs_f64() * 1e6 / n as f64;
            let rng_t = std::time::Instant::now();
            for _ in 0..n {
                std::hint::black_box(random::<NONCE_LEN>().unwrap());
            }
            let rng_us = rng_t.elapsed().as_secs_f64() * 1e6 / n as f64;
            // The bare cipher call, with none of our wrapping around it.
            let key = [3u8; 32];
            let c = cipher(&key);
            let nn = nonce(&[5u8; 24]);
            let t = std::time::Instant::now();
            for _ in 0..n {
                std::hint::black_box(c.encrypt(&nn, Payload { msg: &plain, aad: b"driply/v1/value:" }).unwrap());
            }
            let bare_us = t.elapsed().as_secs_f64() * 1e6 / n as f64;
            println!("        bare cipher.encrypt: {bare_us:.2} µs");
            println!(
                "{size:>5} B: seal {seal_us:.2} µs, open {open_us:.2} µs, random nonce alone {rng_us:.2} µs ({} B out)",
                last.len()
            );
        }
    }
}
