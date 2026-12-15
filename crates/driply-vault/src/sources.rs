//! The two key sources Driply already had (ADR 0003), behind the [`KeyProvider`] trait:
//! a key file and a passphrase.

use crate::{DbKey, KeyProvider, Result, VaultError};
use driply_core::{Encryption, KdfParams, KeySource, Secret};
use std::io::Write;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

/// A key file: 32 raw bytes, or 64 hexadecimal characters (what `driply keygen` writes).
///
/// The file should be readable by its owner only; `driply keygen` and [`KeyFile::create`]
/// create it that way (threat model T31). Loading does not check the file's permissions.
#[derive(Debug, Clone)]
pub struct KeyFile {
    path: PathBuf,
}

impl KeyFile {
    pub fn new(path: impl AsRef<Path>) -> KeyFile {
        KeyFile { path: path.as_ref().to_path_buf() }
    }

    /// Write `key` to a new key file at `path` as 64 hexadecimal characters (the `driply keygen`
    /// format), readable and writable by its owner only. Refuses to overwrite an existing file
    /// ([`VaultError::AlreadyExists`]). The file is read back and compared before this returns.
    ///
    /// The file holds the key **in clear**: anyone who can read it can open the database. Keep
    /// it offline (a removable drive in a safe, a password manager), not next to the database.
    pub fn create(path: impl AsRef<Path>, key: &DbKey) -> Result<KeyFile> {
        let file = KeyFile::new(path);
        write_new_owner_only(&file.path, key.to_hex().as_bytes())?;
        let check = file.load().and_then(|back| {
            if back.same_as(key) {
                Ok(())
            } else {
                Err(VaultError::Io(format!("key file {} reads back differently", file.path.display())))
            }
        });
        if let Err(e) = check {
            let _ = std::fs::remove_file(&file.path);
            return Err(e);
        }
        Ok(file)
    }

    pub fn path(&self) -> &Path {
        &self.path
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

/// Create a new file at `path` that only its owner can read or write (Unix 0600; Windows: the
/// current user and SYSTEM, nothing inherited from the folder), write `content` and flush it to
/// disk. Refuses to overwrite. If writing fails, the partial file is removed.
pub(crate) fn write_new_owner_only(path: &Path, content: &[u8]) -> Result<()> {
    let shown = path.display();
    let mut file = driply_core::owner_only::create_new(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            VaultError::AlreadyExists(format!("{shown} already exists; it was not changed"))
        } else {
            VaultError::Io(format!("cannot create {shown}: {e}"))
        }
    })?;
    if let Err(e) = file.write_all(content).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(VaultError::Io(format!("cannot write {shown}: {e}")));
    }
    Ok(())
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
