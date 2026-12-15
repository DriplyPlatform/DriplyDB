//! A key file protected by Windows DPAPI (current-user scope).
//!
//! The file holds the key encrypted by Windows for the signed-in user, so a copy of the file
//! alone does not reveal the key: it can only be decrypted on this machine (or, with a roaming
//! domain profile, wherever that profile is used) while logged in as the same user. The file is
//! also created readable by its owner only, like every key file Driply writes (threat model
//! T31).
//!
//! What it does **not** protect against: any program running as the same Windows user can
//! decrypt it, without a prompt. That is DPAPI's design, the same as Credential Manager (threat
//! model T50, T58).
//!
//! Format (version 1): the 8 bytes `DRIPDPA1`, then the DPAPI blob. Inside the blob is the
//! same 40-byte form the OS keystores hold (`DRIPKEY1` and the 32-byte key). DPAPI is called
//! with the extra data `driply-vault dpapi key file v1` (not a secret), so a program that calls
//! DPAPI without it cannot decrypt the blob by accident.
//!
//! Only current-user scope is offered. Machine scope (`CRYPTPROTECT_LOCAL_MACHINE`) would let
//! every account on the machine decrypt the file, leaving the file permissions as the only
//! protection; see ADR 0009.

use crate::{DbKey, KeyProvider, Result, VaultError};
use driply_core::Encryption;
use std::path::{Path, PathBuf};

#[cfg(windows)]
mod windows;

/// Marks a DPAPI key file, format 1.
const FILE_MAGIC: &[u8; 8] = b"DRIPDPA1";
/// Extra data given to DPAPI on both calls. Not secret; it only has to match.
#[cfg_attr(not(windows), allow(dead_code))]
const ENTROPY: &[u8] = b"driply-vault dpapi key file v1";

/// A key file whose content is encrypted with Windows DPAPI for the current user.
#[derive(Debug, Clone)]
pub struct DpapiKeyFile {
    path: PathBuf,
}

impl DpapiKeyFile {
    /// Refer to an existing DPAPI key file. Nothing is read yet.
    pub fn new(path: impl AsRef<Path>) -> DpapiKeyFile {
        DpapiKeyFile { path: path.as_ref().to_path_buf() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Write `key` to a new DPAPI key file at `path`, readable and writable by its owner only.
    /// Refuses to overwrite an existing file ([`VaultError::AlreadyExists`]). The file is read
    /// back and decrypted before this returns. Windows only.
    pub fn create(path: impl AsRef<Path>, key: &DbKey) -> Result<DpapiKeyFile> {
        let file = DpapiKeyFile::new(path);
        let blob = protect(&key.to_envelope())?;
        let mut content = Vec::with_capacity(FILE_MAGIC.len() + blob.len());
        content.extend_from_slice(FILE_MAGIC);
        content.extend_from_slice(&blob);
        crate::sources::write_new_owner_only(&file.path, &content)?;
        let check = file.load().and_then(|back| {
            if back.same_as(key) {
                Ok(())
            } else {
                Err(VaultError::Keystore("the DPAPI key file decrypted to a different key".into()))
            }
        });
        if let Err(e) = check {
            let _ = std::fs::remove_file(&file.path);
            return Err(e);
        }
        Ok(file)
    }

    /// Read and decrypt the file.
    pub fn load(&self) -> Result<DbKey> {
        let shown = self.path.display();
        let bytes = std::fs::read(&self.path)
            .map_err(|e| VaultError::Io(format!("cannot read DPAPI key file {shown}: {e}")))?;
        let Some(blob) = bytes.strip_prefix(FILE_MAGIC.as_slice()) else {
            return Err(VaultError::Invalid(format!(
                "{shown} is not a DPAPI key file (make one with: driply-vault store --to-dpapi-file FILE)"
            )));
        };
        let plain = unprotect(blob).map_err(|e| match e {
            VaultError::Keystore(why) => VaultError::Keystore(format!(
                "Windows could not decrypt the DPAPI key file {shown} ({why}). It can only be decrypted by the \
                 Windows user who made it, on the machine where it was made (or with that user's roaming \
                 profile); a damaged file, or a password reset by an administrator, also causes this"
            )),
            other => other,
        })?;
        DbKey::from_envelope(plain.to_vec(), &shown.to_string())
    }
}

impl KeyProvider for DpapiKeyFile {
    fn describe(&self) -> String {
        format!("DPAPI key file {}", self.path.display())
    }
    fn encryption(&self) -> Result<Encryption> {
        Ok(self.load()?.encryption())
    }
}

#[cfg(windows)]
fn protect(plain: &[u8]) -> Result<Vec<u8>> {
    windows::protect(plain, ENTROPY).map_err(|e| VaultError::Keystore(format!("Windows DPAPI refused to encrypt: {e}")))
}

#[cfg(windows)]
fn unprotect(blob: &[u8]) -> Result<zeroize::Zeroizing<Vec<u8>>> {
    windows::unprotect(blob, ENTROPY).map_err(|e| VaultError::Keystore(e.to_string()))
}

#[cfg(not(windows))]
const NOT_WINDOWS: &str = "DPAPI key files exist only on Windows. Use the OS keystore (`driply-vault store NAME`) \
     or a key file (`driply keygen FILE`) instead";

#[cfg(not(windows))]
fn protect(_plain: &[u8]) -> Result<Vec<u8>> {
    Err(VaultError::KeystoreUnavailable(NOT_WINDOWS.into()))
}

#[cfg(not(windows))]
fn unprotect(_blob: &[u8]) -> Result<zeroize::Zeroizing<Vec<u8>>> {
    Err(VaultError::KeystoreUnavailable(NOT_WINDOWS.into()))
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn protect_round_trip_and_wrong_entropy() {
        let plain = b"driply-vault-test plaintext";
        let blob = windows::protect(plain, ENTROPY).unwrap();
        assert!(!blob.windows(plain.len()).any(|w| w == plain), "the blob must not hold the plaintext");
        assert_eq!(windows::unprotect(&blob, ENTROPY).unwrap().as_slice(), plain);
        assert!(windows::unprotect(&blob, b"other").is_err(), "other entropy must not decrypt");
        let mut damaged = blob.clone();
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        assert!(windows::unprotect(&damaged, ENTROPY).is_err(), "a damaged blob must not decrypt");
    }
}
