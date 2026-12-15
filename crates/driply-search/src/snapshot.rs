//! Where an index keeps its files, and the single-file snapshot format the crate's own
//! indexes use: written under a temporary name, synced, then renamed into place, so a
//! reader finds either the old snapshot or the new one, never a mixture.
//!
//! A snapshot is either plain (with a checksum, to notice truncation and bit rot) or
//! sealed with XChaCha20-Poly1305 under the index key (ADR 0008).

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use driply_types::{Error, Result};
use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

const MAGIC: &[u8; 8] = b"DRPSRCH\x01";
const PLAIN: u8 = 0;
const SEALED: u8 = 1;
const NONCE_LEN: usize = 24;

/// The 256-bit key that seals an index's files. It is generated once per index and
/// stored as a record inside the database, so it is protected by the database's own
/// encryption and is available to exactly those who can open the database.
#[derive(Clone)]
pub struct IndexKey(Zeroizing<[u8; 32]>);

impl IndexKey {
    pub fn new(bytes: [u8; 32]) -> IndexKey {
        IndexKey(Zeroizing::new(bytes))
    }
    pub fn generate() -> Result<IndexKey> {
        let mut b = [0u8; 32];
        getrandom::fill(&mut b).map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
        Ok(IndexKey::new(b))
    }
    pub(crate) fn expose(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for IndexKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("IndexKey(***)")
    }
}

/// Where an index part keeps its data.
#[derive(Debug, Clone)]
pub enum Storage {
    /// Nothing on disk. The index is refilled from the database after every start.
    Memory,
    /// Ordinary files under `dir`. Anyone who can read them can read the indexed text.
    Plain { dir: PathBuf, owner_only: bool },
    /// The index lives in memory and is saved under `dir` as sealed snapshots.
    Sealed { dir: PathBuf, key: IndexKey, owner_only: bool },
}

impl Storage {
    pub(crate) fn dir(&self) -> Option<&Path> {
        match self {
            Storage::Memory => None,
            Storage::Plain { dir, .. } | Storage::Sealed { dir, .. } => Some(dir),
        }
    }
    pub(crate) fn key(&self) -> Option<&IndexKey> {
        match self {
            Storage::Sealed { key, .. } => Some(key),
            _ => None,
        }
    }
    pub(crate) fn owner_only(&self) -> bool {
        match self {
            Storage::Memory => false,
            Storage::Plain { owner_only, .. } | Storage::Sealed { owner_only, .. } => *owner_only,
        }
    }
}

fn checksum(bytes: &[u8]) -> u64 {
    // FNV-1a, 64 bit. Guards against accidents, not against an attacker.
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3))
}

fn aad(kind: &str) -> Vec<u8> {
    let mut a = b"driply-search/v1/".to_vec();
    a.extend_from_slice(kind.as_bytes());
    a
}

/// Encode `body` for a snapshot file of the given kind, sealing it when a key is given.
pub(crate) fn encode(kind: &str, body: &[u8], key: Option<&IndexKey>) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(body.len() + 64);
    out.extend_from_slice(MAGIC);
    match key {
        None => {
            out.push(PLAIN);
            out.extend_from_slice(&checksum(body).to_le_bytes());
            out.extend_from_slice(body);
        }
        Some(key) => {
            out.push(SEALED);
            let mut nonce = [0u8; NONCE_LEN];
            getrandom::fill(&mut nonce)
                .map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
            let cipher = XChaCha20Poly1305::new(&Key::from(*key.expose()));
            let sealed = cipher
                .encrypt(&XNonce::from(nonce), Payload { msg: body, aad: &aad(kind) })
                .map_err(|_| Error::Io("could not seal a search index snapshot".into()))?;
            out.extend_from_slice(&nonce);
            out.extend_from_slice(&sealed);
        }
    }
    Ok(out)
}

/// Reverse of [`encode`]. A snapshot of the wrong kind, sealed with another key,
/// plain where a sealed one is required, truncated or altered is `Corruption`.
pub(crate) fn decode(kind: &str, file: &[u8], key: Option<&IndexKey>) -> Result<Vec<u8>> {
    let bad = |why: &str| Error::corrupt(format!("search index snapshot ({kind}): {why}"));
    if file.len() < MAGIC.len() + 1 || &file[..MAGIC.len()] != MAGIC {
        return Err(bad("not a snapshot file"));
    }
    let rest = &file[MAGIC.len() + 1..];
    match (file[MAGIC.len()], key) {
        (PLAIN, None) => {
            if rest.len() < 8 {
                return Err(bad("truncated"));
            }
            let (sum, body) = rest.split_at(8);
            if checksum(body).to_le_bytes() != sum {
                return Err(bad("checksum mismatch"));
            }
            Ok(body.to_vec())
        }
        (SEALED, Some(key)) => {
            if rest.len() < NONCE_LEN {
                return Err(bad("truncated"));
            }
            let (nonce, sealed) = rest.split_at(NONCE_LEN);
            let nonce: [u8; NONCE_LEN] = nonce.try_into().map_err(|_| bad("truncated"))?;
            let cipher = XChaCha20Poly1305::new(&Key::from(*key.expose()));
            cipher
                .decrypt(&XNonce::from(nonce), Payload { msg: sealed, aad: &aad(kind) })
                .map_err(|_| bad("failed authentication: altered, or sealed for another index"))
        }
        // A plaintext file where a sealed one belongs is never trusted, and the reverse
        // cannot be read.
        _ => Err(bad("protection does not match this index")),
    }
}

/// Read and decode a snapshot. `Ok(None)` when the file does not exist.
pub(crate) fn read(path: &Path, kind: &str, key: Option<&IndexKey>) -> Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(file) => decode(kind, &file, key).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Replace the snapshot at `path` with `body`, atomically and durably.
pub(crate) fn write(path: &Path, kind: &str, body: &[u8], storage: &Storage) -> Result<()> {
    let encoded = encode(kind, body, storage.key())?;
    let mut tmp_name = path.as_os_str().to_owned();
    tmp_name.push(".tmp");
    let tmp = PathBuf::from(tmp_name);
    match std::fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let mut file = if storage.owner_only() {
        driply_core::owner_only::create_new(&tmp)?
    } else {
        std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp)?
    };
    file.write_all(&encoded)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    Ok(())
}

pub(crate) fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

#[cfg_attr(not(feature = "tantivy"), allow(dead_code))]
pub(crate) fn dir_len(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_len(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_and_sealed_snapshots_round_trip_and_reject_every_damage() {
        let key = IndexKey::new([7; 32]);
        let other = IndexKey::new([8; 32]);
        let body: Vec<u8> = (0..300u32).map(|i| (i * 7) as u8).collect();
        for k in [None, Some(&key)] {
            let file = encode("vector", &body, k).unwrap();
            assert_eq!(decode("vector", &file, k).unwrap(), body);
            for cut in 0..file.len() {
                assert!(decode("vector", &file[..cut], k).is_err(), "truncated at {cut}");
            }
            for i in 0..file.len() {
                let mut f = file.clone();
                f[i] ^= 0x10;
                assert!(decode("vector", &f, k).is_err(), "flipped byte {i}");
            }
        }
        let sealed = encode("vector", &body, Some(&key)).unwrap();
        assert!(decode("vector", &sealed, Some(&other)).is_err(), "another key");
        assert!(decode("keyword", &sealed, Some(&key)).is_err(), "another kind of snapshot");
        assert!(decode("vector", &sealed, None).is_err(), "sealed read as plain");
        let plain = encode("vector", &body, None).unwrap();
        assert!(decode("vector", &plain, Some(&key)).is_err(), "plain where sealed is required");
        assert!(!sealed.windows(16).any(|w| body.windows(16).any(|b| b == w)), "sealed file shows no plaintext");
    }
}
