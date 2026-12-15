//! A 256-bit database key, held in memory that is wiped on drop.

use crate::{Result, VaultError};
use driply_core::{Encryption, KdfParams, KeySource, Secret};
use std::fmt;
use zeroize::{Zeroize, Zeroizing};

/// Length of a database key in bytes (256 bits), as ADR 0003 requires.
pub const KEY_LEN: usize = 32;

/// Marks a keystore entry as a Driply database key, format 1. Stored in front of the key so
/// that `check` can tell a Driply key from some other secret saved under the same name, and so
/// that a later format (for example one that carries a key version for rotation, ADR 0009)
/// can be told apart.
const ENVELOPE_MAGIC: &[u8; 8] = b"DRIPKEY1";
pub(crate) const ENVELOPE_LEN: usize = ENVELOPE_MAGIC.len() + KEY_LEN;

/// A 256-bit key that unlocks a Driply database. Wiped from memory when dropped; never printed
/// (`Debug` shows `DbKey(***)`).
#[derive(Clone)]
pub struct DbKey(Zeroizing<[u8; KEY_LEN]>);

impl DbKey {
    /// A new random key from the operating system's random source.
    pub fn generate() -> Result<DbKey> {
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        getrandom::fill(key.as_mut_slice())
            .map_err(|e| VaultError::Io(format!("operating system random source failed: {e}")))?;
        Ok(DbKey(key))
    }

    /// Take 32 raw bytes. The caller's buffer is not wiped by this call.
    pub fn from_bytes(bytes: &[u8]) -> Result<DbKey> {
        if bytes.len() != KEY_LEN {
            return Err(VaultError::Invalid(format!(
                "a database key must be exactly {KEY_LEN} bytes, not {}",
                bytes.len()
            )));
        }
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        key.copy_from_slice(bytes);
        Ok(DbKey(key))
    }

    /// Parse 64 hexadecimal characters (surrounding whitespace ignored), the format
    /// `driply keygen` writes.
    pub fn from_hex(text: &str) -> Result<DbKey> {
        let hex = text.trim().as_bytes();
        if hex.len() != 2 * KEY_LEN {
            return Err(VaultError::Invalid(format!(
                "a database key must be {} hexadecimal characters, not {}",
                2 * KEY_LEN,
                hex.len()
            )));
        }
        let mut key = Zeroizing::new([0u8; KEY_LEN]);
        for (i, byte) in key.iter_mut().enumerate() {
            let hi = hex_digit(hex[2 * i]);
            let lo = hex_digit(hex[2 * i + 1]);
            match (hi, lo) {
                (Some(hi), Some(lo)) => *byte = (hi << 4) | lo,
                // The message does not say which character was wrong: it is part of a secret.
                _ => return Err(VaultError::Invalid("the key contains a character that is not hexadecimal".into())),
            }
        }
        Ok(DbKey(key))
    }

    /// The key in the form `driply_core::Options::encryption` takes (a raw key; no Argon2id
    /// stretching, since the key is already random).
    pub fn encryption(&self) -> Encryption {
        // `Secret` keeps its own zeroizing copy; this one is moved into it, not copied again.
        Encryption { key: KeySource::Raw(Secret::new(self.0.to_vec())), kdf: KdfParams::default() }
    }

    /// The key as 64 lowercase hexadecimal characters (the `driply keygen` format). Wiped when
    /// dropped.
    pub(crate) fn to_hex(&self) -> Zeroizing<String> {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut out = Zeroizing::new(String::with_capacity(2 * KEY_LEN));
        for b in self.0.iter() {
            out.push(char::from(DIGITS[usize::from(b >> 4)]));
            out.push(char::from(DIGITS[usize::from(b & 0x0f)]));
        }
        out
    }

    /// The keystore form: magic, then the key. Wiped when dropped.
    pub(crate) fn to_envelope(&self) -> Zeroizing<Vec<u8>> {
        let mut out = Zeroizing::new(Vec::with_capacity(ENVELOPE_LEN));
        out.extend_from_slice(ENVELOPE_MAGIC);
        out.extend_from_slice(self.0.as_slice());
        out
    }

    /// Read the keystore form. Takes ownership so the buffer is wiped here, whatever happens.
    pub(crate) fn from_envelope(mut bytes: Vec<u8>, name: &str) -> Result<DbKey> {
        let result = if bytes.len() == ENVELOPE_LEN && bytes.starts_with(ENVELOPE_MAGIC) {
            DbKey::from_bytes(&bytes[ENVELOPE_MAGIC.len()..])
        } else {
            Err(VaultError::Invalid(format!(
                "the keystore entry '{name}' is not a Driply database key (wrong length or marker); \
                 it may have been written by another program"
            )))
        };
        bytes.zeroize();
        result
    }

    /// Whether two keys are equal, in time that does not depend on where they differ.
    pub fn same_as(&self, other: &DbKey) -> bool {
        self.0.iter().zip(other.0.iter()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
    }
}

impl fmt::Debug for DbKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DbKey(***)")
    }
}

fn hex_digit(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trip_and_rejections() {
        let hex = "00112233445566778899aabbccddeeffFFEEDDCCBBAA99887766554433221100";
        let key = DbKey::from_hex(&format!("  {hex}\n")).unwrap();
        assert_eq!(key.0[0], 0x00);
        assert_eq!(key.0[1], 0x11);
        assert_eq!(key.0[16], 0xff);
        assert_eq!(key.0[31], 0x00);
        assert!(DbKey::from_hex(&hex[..62]).is_err());
        let bad = format!("{}zz", &hex[..62]);
        let err = DbKey::from_hex(&bad).unwrap_err();
        assert!(!err.to_string().contains("zz"), "error must not echo key text: {err}");
        assert!(DbKey::from_bytes(&[1u8; 31]).is_err());
        assert_eq!(key.to_hex().as_str(), hex.to_ascii_lowercase());
        assert!(DbKey::from_hex(&key.to_hex()).unwrap().same_as(&key));
    }

    #[test]
    fn envelope_round_trip_and_foreign_entries() {
        let key = DbKey::generate().unwrap();
        let env = key.to_envelope();
        assert_eq!(env.len(), ENVELOPE_LEN);
        let back = DbKey::from_envelope(env.to_vec(), "t").unwrap();
        assert!(back.same_as(&key));
        assert!(DbKey::from_envelope(vec![7u8; ENVELOPE_LEN], "t").is_err());
        assert!(DbKey::from_envelope(env[..ENVELOPE_LEN - 1].to_vec(), "t").is_err());
        assert!(DbKey::from_envelope(b"hunter2".to_vec(), "t").is_err());
    }

    #[test]
    fn keys_are_random_and_never_printed() {
        let a = DbKey::generate().unwrap();
        let b = DbKey::generate().unwrap();
        assert!(!a.same_as(&b));
        assert_eq!(format!("{a:?}"), "DbKey(***)");
        assert_eq!(format!("{:?}", a.encryption().key), "Raw(Secret(***))");
    }
}
