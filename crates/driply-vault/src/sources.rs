//! The two key sources Driply already had (ADR 0003), behind the [`KeyProvider`] trait:
//! a key file and a passphrase.

use crate::{DbKey, KeyProvider, Result, VaultError};
use driply_core::{Encryption, KdfParams, KeySource, Secret};
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

/// A key file: 32 raw bytes, or 64 hexadecimal characters (what `driply keygen` writes).
///
/// The file should be readable by its owner only; `driply keygen` creates it that way
/// (threat model T31). This type does not check the file's permissions.
#[derive(Debug, Clone)]
pub struct KeyFile {
    path: PathBuf,
}

impl KeyFile {
    pub fn new(path: impl AsRef<Path>) -> KeyFile {
        KeyFile { path: path.as_ref().to_path_buf() }
    }

    /// Read and parse the file.
    pub fn load(&self) -> Result<DbKey> {
        let shown = self.path.display();
        let bytes = Zeroizing::new(
            std::fs::read(&self.path).map_err(|e| VaultError::Io(format!("cannot read key file {shown}: {e}")))?,
        );
        if bytes.len() == crate::KEY_LEN {
            return DbKey::from_bytes(&bytes);
        }
        match std::str::from_utf8(&bytes) {
            Ok(text) if text.trim().len() == 2 * crate::KEY_LEN => DbKey::from_hex(text),
            _ => Err(VaultError::Invalid(format!(
                "key file {shown} must hold 32 raw bytes or 64 hexadecimal characters (make one with: driply keygen FILE)"
            ))),
        }
    }
}

impl KeyProvider for KeyFile {
    fn describe(&self) -> String {
        format!("key file {}", self.path.display())
    }
    fn encryption(&self) -> Result<Encryption> {
        Ok(self.load()?.encryption())
    }
}

/// A passphrase. The database stretches it with Argon2id (ADR 0003), using the cost parameters
/// recorded in the file when it already exists, or [`Passphrase::kdf`] when it is created.
#[derive(Debug, Clone)]
pub struct Passphrase {
    secret: Secret,
    shown_as: String,
    /// Argon2id cost for a new database or a rekey. Ignored when opening an existing file.
    pub kdf: KdfParams,
}

impl Passphrase {
    /// A passphrase held by the caller. The string's buffer is moved, not copied, and is wiped
    /// when this value is dropped.
    pub fn new(passphrase: String) -> Result<Passphrase> {
        if passphrase.is_empty() {
            return Err(VaultError::Invalid("the passphrase is empty".into()));
        }
        Ok(Passphrase {
            secret: Secret::new(passphrase.into_bytes()),
            shown_as: "passphrase".into(),
            kdf: KdfParams::default(),
        })
    }

    /// Read the passphrase from an environment variable now. (Environment variables can be read
    /// by other processes of the same user on some systems, and end up in crash reports; prefer
    /// a keystore or a key file where possible.)
    pub fn from_env(var: &str) -> Result<Passphrase> {
        match std::env::var(var) {
            Ok(p) if !p.is_empty() => {
                let mut p = Passphrase::new(p)?;
                p.shown_as = format!("passphrase from environment variable {var}");
                Ok(p)
            }
            Ok(_) => Err(VaultError::Invalid(format!("environment variable {var} is empty"))),
            Err(_) => Err(VaultError::NotFound(format!("environment variable {var} is not set"))),
        }
    }

    pub fn with_kdf(mut self, kdf: KdfParams) -> Passphrase {
        self.kdf = kdf;
        self
    }
}

impl KeyProvider for Passphrase {
    fn describe(&self) -> String {
        self.shown_as.clone()
    }
    fn encryption(&self) -> Result<Encryption> {
        Ok(Encryption { key: KeySource::Passphrase(self.secret.clone()), kdf: self.kdf })
    }
}
