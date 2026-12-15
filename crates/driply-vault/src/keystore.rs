//! The operating system's keystore:
//!
//! - **Windows:** Credential Manager (through `windows-native-keyring-store`), as a *generic
//!   credential* with **local** persistence (`CRED_PERSIST_LOCAL_MACHINE`: it does not roam to
//!   other machines with a domain profile). Windows encrypts it with DPAPI for the signed-in user.
//!   Target name `driply/db-key/<name>`.
//! - **macOS:** the user's login Keychain (through `apple-native-keyring-store`), service
//!   `driply-db-key`, account `<name>`.
//! - **Linux and FreeBSD:** the freedesktop Secret Service (GNOME Keyring, KWallet) over D-Bus
//!   (through `secret-service`), in the default collection, attributes `service=driply-db-key`
//!   and `username=<name>`, so `secret-tool lookup service driply-db-key username <name>` finds
//!   it. On a headless server there is usually no Secret Service; that is reported as
//!   [`VaultError::KeystoreUnavailable`] with advice.
//!
//! What is stored is 40 bytes: the marker `DRIPKEY1` and the 32-byte key. Anyone who can act as
//! the same OS user (any program they run) can read it back: the keystore protects the key from
//! other users and from someone who copies the disk, not from the user's own programs (ADR 0009,
//! threat model T50).

use crate::key::ENVELOPE_LEN;
use crate::{DbKey, KeyProvider, Result, VaultError};
use driply_core::Encryption;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use zeroize::Zeroize;

/// The service name every Driply key is stored under (macOS, Linux).
pub const SERVICE: &str = "driply-db-key";

/// The name of a stored key: 1 to 64 characters from `A-Z a-z 0-9 _ -`. The restriction keeps
/// names unambiguous in every keystore (Windows joins service and user with `.`, for example)
/// and safe to print.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct KeyName(String);

impl KeyName {
    pub fn new(name: &str) -> Result<KeyName> {
        let ok = !name.is_empty()
            && name.len() <= 64
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        if ok {
            Ok(KeyName(name.to_string()))
        } else {
            Err(VaultError::Invalid("a key name must be 1 to 64 characters from A-Z, a-z, 0-9, '_' and '-'".into()))
        }
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for KeyName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for KeyName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyName({})", self.0)
    }
}

/// What a platform backend reports. Turned into a [`VaultError`] with the keystore's name and
/// the key name by [`OsKeystore`]. Never carries secret bytes.
#[derive(Debug)]
enum Fail {
    NotFound,
    Unavailable(String),
    /// Only the keyring-core stores (Windows, macOS) report these two.
    #[cfg_attr(not(any(windows, target_os = "macos")), allow(dead_code))]
    Malformed,
    Ambiguous(usize),
    #[cfg_attr(not(any(windows, target_os = "macos")), allow(dead_code))]
    Refused(String),
    Other(String),
}

type BResult<T> = std::result::Result<T, Fail>;

/// One platform's keystore, reduced to the four operations Vault needs.
trait Backend: Send + Sync {
    fn set(&self, name: &KeyName, secret: &[u8]) -> BResult<()>;
    /// The stored bytes, or `Fail::NotFound`.
    fn get(&self, name: &KeyName) -> BResult<Vec<u8>>;
    /// Delete, or `Fail::NotFound`.
    fn delete(&self, name: &KeyName) -> BResult<()>;
    /// The keystore's metadata about the entry (never the secret).
    fn attributes(&self, name: &KeyName) -> BResult<HashMap<String, String>>;
}

/// A connection to this machine's keystore for the current user.
#[derive(Clone)]
pub struct OsKeystore {
    backend: Arc<dyn Backend>,
    kind: &'static str,
}

impl fmt::Debug for OsKeystore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OsKeystore({})", self.kind)
    }
}

const NO_KEYSTORE_ADVICE: &str = "Use a key file instead (`driply keygen FILE`, then `--key-file FILE`), \
     or a passphrase (`--passphrase-env VAR`).";

impl OsKeystore {
    /// Connect to the keystore. Fails with [`VaultError::KeystoreUnavailable`] when the platform
    /// has none, or (Linux) when no Secret Service is running.
    pub fn open() -> Result<OsKeystore> {
        platform::open()
    }

    /// The keystore's name for people: `Windows Credential Manager`, `macOS Keychain`,
    /// `Secret Service`.
    pub fn kind(&self) -> &'static str {
        self.kind
    }

    /// Store `key` under `name`. Refuses to overwrite an existing entry unless `replace` is set:
    /// overwriting a key makes every database it opened unreadable (threat model T22).
    /// The entry is read back and compared before this returns.
    pub fn store(&self, name: &KeyName, key: &DbKey, replace: bool) -> Result<()> {
        if !replace && self.contains(name)? {
            return Err(VaultError::AlreadyExists(format!(
                "a key named '{name}' is already in the {}; replacing it would lock out every database it opens",
                self.kind
            )));
        }
        let envelope = key.to_envelope();
        self.backend.set(name, &envelope).map_err(|e| self.error(e, name))?;
        let back = self.load(name)?;
        if !back.same_as(key) {
            return Err(VaultError::Keystore(format!(
                "the {} returned a different value for '{name}' right after storing it",
                self.kind
            )));
        }
        Ok(())
    }

    /// Read the key stored under `name`.
    pub fn load(&self, name: &KeyName) -> Result<DbKey> {
        let bytes = self.backend.get(name).map_err(|e| self.error(e, name))?;
        DbKey::from_envelope(bytes, name.as_str())
    }

    /// Whether anything (a Driply key or not) is stored under `name`.
    pub fn contains(&self, name: &KeyName) -> Result<bool> {
        match self.backend.get(name) {
            Ok(mut bytes) => {
                bytes.zeroize();
                Ok(true)
            }
            Err(Fail::NotFound) => Ok(false),
            Err(e) => Err(self.error(e, name)),
        }
    }

    /// The keystore's own attributes of the entry (never the secret). On Windows this includes
    /// `persistence`, which should be `Local`.
    pub fn attributes(&self, name: &KeyName) -> Result<HashMap<String, String>> {
        self.backend.attributes(name).map_err(|e| self.error(e, name))
    }

    /// Delete the entry stored under `name`. [`VaultError::NotFound`] if there is none.
    pub fn remove(&self, name: &KeyName) -> Result<()> {
        self.backend.delete(name).map_err(|e| self.error(e, name))
    }

    fn error(&self, e: Fail, name: &KeyName) -> VaultError {
        let kind = self.kind;
        match e {
            Fail::NotFound => VaultError::NotFound(format!("no key named '{name}' in the {kind}")),
            Fail::Unavailable(why) => VaultError::KeystoreUnavailable(format!(
                "the {kind} could not be used ({why}). It may be locked, or (Linux) no Secret Service \
                 may be running. {NO_KEYSTORE_ADVICE}"
            )),
            Fail::Malformed => VaultError::Invalid(format!(
                "the {kind} entry '{name}' is not in the expected format (expected {ENVELOPE_LEN} bytes)"
            )),
            Fail::Ambiguous(n) => VaultError::Keystore(format!(
                "the {kind} holds {n} entries matching '{name}'; remove the extra ones with the OS tools"
            )),
            Fail::Refused(why) => VaultError::Invalid(format!("the {kind} refused the entry '{name}': {why}")),
            Fail::Other(why) => VaultError::Keystore(format!("the {kind} failed: {why}")),
        }
    }
}

/// A key kept in the OS keystore under a name.
#[derive(Debug, Clone)]
pub struct KeystoreKey {
    keystore: OsKeystore,
    name: KeyName,
}

impl KeystoreKey {
    /// Connect to this machine's keystore and refer to the key `name` in it. Nothing is read yet.
    pub fn new(name: &str) -> Result<KeystoreKey> {
        Ok(KeystoreKey { keystore: OsKeystore::open()?, name: KeyName::new(name)? })
    }
    pub fn in_keystore(keystore: OsKeystore, name: KeyName) -> KeystoreKey {
        KeystoreKey { keystore, name }
    }
    pub fn name(&self) -> &KeyName {
        &self.name
    }
    pub fn load(&self) -> Result<DbKey> {
        self.keystore.load(&self.name)
    }
}

impl KeyProvider for KeystoreKey {
    fn describe(&self) -> String {
        format!("{}: {}", self.keystore.kind, self.name)
    }
    fn encryption(&self) -> Result<Encryption> {
        Ok(self.load()?.encryption())
    }
}

/// Windows and macOS: the keyring-core stores.
#[cfg(any(windows, target_os = "macos"))]
mod keyring_backend {
    use super::*;
    use keyring_core::{CredentialStore, Entry, Error as KError};

    pub struct KeyringBackend {
        pub store: Arc<CredentialStore>,
        /// Store-specific options for an entry, from its target name.
        pub modifiers: fn(&str) -> HashMap<&str, &str>,
    }

    impl KeyringBackend {
        fn entry(&self, name: &KeyName) -> BResult<Entry> {
            let target = format!("driply/db-key/{name}");
            let mods = (self.modifiers)(&target);
            Entry::new_in_store_with_modifiers(&self.store, SERVICE, name.as_str(), &mods).map_err(fail)
        }
    }

    /// Never formats the payload of errors that could carry secret bytes (`BadEncoding`,
    /// `BadDataFormat`).
    fn fail(e: KError) -> Fail {
        match e {
            KError::NoEntry => Fail::NotFound,
            KError::NoStorageAccess(err) => Fail::Unavailable(err.to_string()),
            KError::BadEncoding(_) | KError::BadDataFormat(..) => Fail::Malformed,
            KError::Invalid(attr, reason) => Fail::Refused(format!("{attr}: {reason}")),
            KError::TooLong(attr, limit) => Fail::Refused(format!("{attr} longer than {limit}")),
            KError::Ambiguous(found) => Fail::Ambiguous(found.len()),
            KError::PlatformFailure(err) => Fail::Other(err.to_string()),
            other => Fail::Other(other.to_string()),
        }
    }

    impl Backend for KeyringBackend {
        fn set(&self, name: &KeyName, secret: &[u8]) -> BResult<()> {
            self.entry(name)?.set_secret(secret).map_err(fail)
        }
        fn get(&self, name: &KeyName) -> BResult<Vec<u8>> {
            self.entry(name)?.get_secret().map_err(fail)
        }
        fn delete(&self, name: &KeyName) -> BResult<()> {
            self.entry(name)?.delete_credential().map_err(fail)
        }
        fn attributes(&self, name: &KeyName) -> BResult<HashMap<String, String>> {
            self.entry(name)?.get_attributes().map_err(fail)
        }
    }
}

#[cfg(windows)]
mod platform {
    use super::keyring_backend::KeyringBackend;
    use super::*;

    pub fn open() -> Result<OsKeystore> {
        let store = windows_native_keyring_store::Store::new().map_err(|e| {
            VaultError::KeystoreUnavailable(format!("Windows Credential Manager could not be opened: {e}"))
        })?;
        Ok(OsKeystore { backend: Arc::new(KeyringBackend { store, modifiers }), kind: "Windows Credential Manager" })
    }

    /// An explicit target name, so entries are easy to find in Credential Manager, and local
    /// persistence, so the key does not roam with a domain profile (the crate's default is
    /// `Enterprise`, which roams).
    fn modifiers(target: &str) -> HashMap<&str, &str> {
        HashMap::from([("target", target), ("persistence", "Local")])
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use super::keyring_backend::KeyringBackend;
    use super::*;

    pub fn open() -> Result<OsKeystore> {
        let store = apple_native_keyring_store::keychain::Store::new()
            .map_err(|e| VaultError::KeystoreUnavailable(format!("the macOS Keychain could not be opened: {e}")))?;
        Ok(OsKeystore { backend: Arc::new(KeyringBackend { store, modifiers }), kind: "macOS Keychain" })
    }

    fn modifiers(_target: &str) -> HashMap<&str, &str> {
        HashMap::new()
    }
}

/// Linux and FreeBSD: the Secret Service, through the `secret-service` crate's blocking API.
/// A connection is made per operation (they are rare: one per database open), which keeps the
/// connection's borrowed lifetimes out of `OsKeystore`.
#[cfg(any(target_os = "linux", target_os = "freebsd"))]
mod platform {
    use super::*;
    use secret_service::blocking::{Item, SecretService};
    use secret_service::{EncryptionType, Error as SsError};

    pub fn open() -> Result<OsKeystore> {
        // Connect once now, so a missing Secret Service is reported when the keystore is opened.
        connect().map_err(|e| {
            let why = match e {
                Fail::Unavailable(why) | Fail::Other(why) => why,
                other => format!("{other:?}"),
            };
            VaultError::KeystoreUnavailable(format!(
                "no Secret Service is available ({why}). This is normal on a headless server, in a container \
                 or over SSH without a desktop session: the OS keystore needs a running GNOME Keyring or \
                 KWallet and a D-Bus session. {NO_KEYSTORE_ADVICE}"
            ))
        })?;
        Ok(OsKeystore { backend: Arc::new(SecretServiceBackend), kind: "Secret Service" })
    }

    /// The secret travels over D-Bus encrypted with a Diffie-Hellman session key, not in clear.
    fn connect() -> BResult<SecretService<'static>> {
        SecretService::connect(EncryptionType::Dh).map_err(fail)
    }

    fn fail(e: SsError) -> Fail {
        match e {
            SsError::NoResult => Fail::NotFound,
            SsError::Unavailable => Fail::Unavailable("no Secret Service provider or session was found".into()),
            SsError::Locked => Fail::Unavailable("the keyring is locked".into()),
            SsError::Prompt | SsError::PromptDisconnected => {
                Fail::Unavailable("the request to unlock the keyring was dismissed or not answered".into())
            }
            SsError::Zbus(err) => Fail::Unavailable(err.to_string()),
            SsError::ZbusFdo(err) => Fail::Other(err.to_string()),
            // Does not carry secret bytes: a static description of a decryption failure.
            SsError::Crypto(what) => Fail::Other(format!("decrypting the reply failed: {what}")),
            other => Fail::Other(other.to_string()),
        }
    }

    fn attributes(name: &KeyName) -> HashMap<&str, &str> {
        HashMap::from([("service", SERVICE), ("username", name.as_str()), ("application", "driply")])
    }

    /// The one item stored under `name`, unlocked.
    fn find<'a>(ss: &'a SecretService<'a>, name: &KeyName) -> BResult<Item<'a>> {
        let found = ss.search_items(attributes(name)).map_err(fail)?;
        let mut items: Vec<Item<'a>> = found.unlocked;
        if !found.locked.is_empty() {
            ss.unlock_all(&found.locked.iter().collect::<Vec<_>>()).map_err(fail)?;
            items.extend(found.locked);
        }
        match items.len() {
            0 => Err(Fail::NotFound),
            1 => Ok(items.remove(0)),
            n => Err(Fail::Ambiguous(n)),
        }
    }

    struct SecretServiceBackend;

    impl Backend for SecretServiceBackend {
        fn set(&self, name: &KeyName, secret: &[u8]) -> BResult<()> {
            let ss = connect()?;
            let collection = ss.get_default_collection().map_err(fail).map_err(|e| match e {
                Fail::NotFound => Fail::Other("the Secret Service has no default collection".into()),
                other => other,
            })?;
            collection.ensure_unlocked().map_err(fail)?;
            let label = format!("Driply database key: {name}");
            collection
                .create_item(&label, attributes(name), secret, true, "application/octet-stream")
                .map(|_| ())
                .map_err(fail)
        }
        fn get(&self, name: &KeyName) -> BResult<Vec<u8>> {
            let ss = connect()?;
            find(&ss, name)?.get_secret().map_err(fail)
        }
        fn delete(&self, name: &KeyName) -> BResult<()> {
            let ss = connect()?;
            find(&ss, name)?.delete().map_err(fail)
        }
        fn attributes(&self, name: &KeyName) -> BResult<HashMap<String, String>> {
            let ss = connect()?;
            find(&ss, name)?.get_attributes().map_err(fail)
        }
    }
}

#[cfg(not(any(windows, target_os = "macos", target_os = "linux", target_os = "freebsd")))]
mod platform {
    use super::*;

    pub fn open() -> Result<OsKeystore> {
        Err(VaultError::KeystoreUnavailable(format!(
            "this platform has no supported OS keystore. {NO_KEYSTORE_ADVICE}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_restricted() {
        for good in ["orders", "a", "A-b_9", &"x".repeat(64)] {
            assert!(KeyName::new(good).is_ok(), "{good}");
        }
        for bad in ["", "a.b", "a/b", "a b", "ü", &"x".repeat(65), "a\nb"] {
            assert!(KeyName::new(bad).is_err(), "{bad:?}");
        }
    }
}
