//! Driply Vault, first part (DRIP-016): where the key that unlocks an encrypted Driply
//! database comes from.
//!
//! Encryption itself lives in `driply-storage` and is described in ADR 0003. A database is
//! opened with `driply_core::Options { encryption: Some(..), .. }`. This crate only produces
//! that `Encryption` value, from one of several places, behind one trait, [`KeyProvider`]:
//!
//! | Provider | Where the key is | Notes |
//! |---|---|---|
//! | [`KeystoreKey`] | the operating system's keystore: Windows Credential Manager, macOS Keychain, Linux Secret Service | 32 random bytes, stored under a name such as `orders` |
//! | [`KeyFile`] | a file holding 32 raw bytes or 64 hexadecimal characters | the format `driply keygen` writes; the key is in clear |
//! | [`DpapiKeyFile`] | a file holding the key encrypted with Windows DPAPI for the current user | Windows only |
//! | [`Passphrase`] | a passphrase from the caller or an environment variable | stretched with Argon2id by the database |
//!
//! ```no_run
//! use driply_core::{Db, Options};
//! use driply_vault::{KeyProvider, KeystoreKey};
//!
//! let key = KeystoreKey::new("orders")?;          // stored earlier with `driply-vault store orders --generate`
//! let options = Options { encryption: Some(key.encryption()?), ..Options::default() };
//! let db = Db::open("orders.drip", options)?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! Key material is held in buffers that are wiped when dropped ([`zeroize`]). Copies made by
//! the operating system's keystore API, by the allocator, or in swap are outside this crate's
//! control (threat model T26).
//!
//! Key rotation (offline only in v1, with `driply rekey`), scoped agent identities and audited
//! key access are designed in ADR 0009 and not built here.
//!
//! The only `unsafe` code is the two Windows DPAPI calls in `src/dpapi/windows.rs`; the rest of
//! the crate denies it.

#![deny(unsafe_code)]

mod dpapi;
mod key;
mod keystore;
mod sources;

pub use dpapi::DpapiKeyFile;
pub use key::{DbKey, KEY_LEN};
pub use keystore::{KeyName, KeystoreKey, OsKeystore};
pub use sources::{KeyFile, Passphrase};

use driply_core::Encryption;
use std::fmt;

/// Something that can produce the key for a Driply database.
pub trait KeyProvider {
    /// A short description for messages and logs, such as `Windows Credential Manager: orders`.
    /// Never contains key material.
    fn describe(&self) -> String;

    /// Load the key, in the form `driply_core::Options::encryption` takes. Each call reads
    /// the source again, so a key changed in the keystore is picked up by the next open.
    fn encryption(&self) -> Result<Encryption>;
}

/// What went wrong while finding a key. Messages never contain key material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultError {
    /// Nothing is stored under this name.
    NotFound(String),
    /// A key is already stored under this name, and replacing it was not asked for.
    AlreadyExists(String),
    /// The OS keystore cannot be used here. The usual cause on Linux is that no Secret Service
    /// is running (a headless server, a container, an SSH session without a desktop).
    KeystoreUnavailable(String),
    /// The input was not acceptable: a bad name, a key of the wrong length, an empty passphrase.
    Invalid(String),
    /// The keystore answered with an error.
    Keystore(String),
    /// Reading a file or the terminal failed.
    Io(String),
}

impl VaultError {
    /// A stable short code, used by the `driply-vault` command's error output.
    pub fn code(&self) -> &'static str {
        match self {
            VaultError::NotFound(_) => "not_found",
            VaultError::AlreadyExists(_) => "already_exists",
            VaultError::KeystoreUnavailable(_) => "keystore_unavailable",
            VaultError::Invalid(_) => "invalid_input",
            VaultError::Keystore(_) => "keystore_error",
            VaultError::Io(_) => "io",
        }
    }
}

impl fmt::Display for VaultError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VaultError::NotFound(m)
            | VaultError::AlreadyExists(m)
            | VaultError::KeystoreUnavailable(m)
            | VaultError::Invalid(m)
            | VaultError::Keystore(m)
            | VaultError::Io(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for VaultError {}

/// So that code returning `driply_core::Result` can use `?` on a key lookup.
impl From<VaultError> for driply_core::Error {
    fn from(e: VaultError) -> Self {
        match e {
            VaultError::NotFound(m) => driply_core::Error::Unauthorized(m),
            VaultError::Invalid(m) | VaultError::AlreadyExists(m) => driply_core::Error::invalid(m),
            VaultError::KeystoreUnavailable(m) | VaultError::Keystore(m) | VaultError::Io(m) => {
                driply_core::Error::Io(m)
            }
        }
    }
}

pub type Result<T> = std::result::Result<T, VaultError>;
