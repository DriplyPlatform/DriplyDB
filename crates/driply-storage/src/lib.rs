//! driply-storage: the transactional ordered key-value contract and its adapters.
//!
//! The contract is deliberately small: concurrent snapshot readers, one writer,
//! bounded range scans, atomic durable commit. Recovery and paging belong to the
//! backend; Driply does not layer a second WAL on top (DRIP-002).
//!
//! Three adapters exist so they can be compared under identical semantics
//! (DRIP-009): redb (always built), SQLite (feature `sqlite`) and LMDB (feature
//! `lmdb`). Files are not interchangeable between backends; [`detect`] tells
//! them apart by their header.

#![deny(unsafe_code)]

mod crypto;
mod encrypted_backend;
#[cfg(feature = "lmdb")]
mod lmdb_backend;
pub mod owner_only;
mod redb_backend;
#[cfg(feature = "sqlite")]
mod sqlite_backend;

pub use crypto::{random, Encryption, KdfParams, KeySource, Secret};
/// The value opener and header parser, exposed so fuzz targets and tests can feed them raw bytes.
#[doc(hidden)]
pub use crypto::{DataKey, HEADER_KEY};
/// Layer encryption over an engine that was opened some other way (power-loss tests).
#[doc(hidden)]
pub use encrypted_backend::open as wrap_with_encryption;
#[cfg(feature = "lmdb")]
pub use lmdb_backend::LmdbBackend;
pub use redb_backend::RedbBackend;
#[cfg(feature = "sqlite")]
pub use sqlite_backend::SqliteBackend;

use driply_types::{Error, Result};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// How a commit is acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Commit returns only after the backend has synchronized to stable storage.
    Durable,
    /// Commit returns without synchronizing. Benchmark and bulk-load use only:
    /// acknowledged writes can be lost on power failure.
    NoSync,
}

impl Durability {
    pub fn as_str(&self) -> &'static str {
        match self {
            Durability::Durable => "durable",
            Durability::NoSync => "nosync",
        }
    }
}

/// Which storage engine holds a database file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BackendKind {
    Redb,
    Sqlite,
    Lmdb,
}

impl BackendKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            BackendKind::Redb => "redb",
            BackendKind::Sqlite => "sqlite",
            BackendKind::Lmdb => "lmdb",
        }
    }

    pub fn parse(s: &str) -> Result<BackendKind> {
        let kind = match s {
            "redb" => BackendKind::Redb,
            "sqlite" => BackendKind::Sqlite,
            "lmdb" => BackendKind::Lmdb,
            other => return Err(Error::invalid(format!("unknown backend {other:?} (redb, sqlite, lmdb)"))),
        };
        if !kind.is_available() {
            return Err(Error::invalid(format!(
                "backend {s:?} is not compiled into this build (enable the `{s}` feature)"
            )));
        }
        Ok(kind)
    }

    pub fn is_available(&self) -> bool {
        match self {
            BackendKind::Redb => true,
            BackendKind::Sqlite => cfg!(feature = "sqlite"),
            BackendKind::Lmdb => cfg!(feature = "lmdb"),
        }
    }

    /// Every backend compiled into this build.
    pub fn available() -> Vec<BackendKind> {
        [BackendKind::Redb, BackendKind::Sqlite, BackendKind::Lmdb]
            .into_iter()
            .filter(BackendKind::is_available)
            .collect()
    }

    /// Files the backend may create next to the main file (WAL, lock files).
    pub fn sidecar_files(&self, path: &Path) -> Vec<PathBuf> {
        let with = |suffix: &str| {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            PathBuf::from(p)
        };
        match self {
            BackendKind::Redb => vec![],
            BackendKind::Sqlite => vec![with("-wal"), with("-shm")],
            BackendKind::Lmdb => vec![with("-lock")],
        }
    }
}

const SQLITE_MAGIC: &[u8] = b"SQLite format 3\0";
const REDB_MAGIC: &[u8] = &[b'r', b'e', b'd', b'b', 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];
/// LMDB's meta page: a 16-byte page header, then `mm_magic`, little-endian on
/// the platforms we build for.
const LMDB_MAGIC_OFFSET: usize = 16;
const LMDB_MAGIC: [u8; 4] = 0xBEEF_C0DEu32.to_le_bytes();

/// What a file on disk holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Detected {
    /// No file, or an empty one: a new database may be created here.
    Missing,
    Backend(BackendKind),
    /// The file exists and is not a database any adapter recognises.
    Unknown,
}

/// Identify the backend that wrote `path` from its first bytes.
pub fn detect(path: &Path) -> Result<Detected> {
    let mut file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Detected::Missing),
        Err(e) => return Err(e.into()),
    };
    let mut head = Vec::with_capacity(32);
    file.by_ref().take(32).read_to_end(&mut head)?;
    if head.is_empty() {
        return Ok(Detected::Missing);
    }
    Ok(if head.starts_with(SQLITE_MAGIC) {
        Detected::Backend(BackendKind::Sqlite)
    } else if head.starts_with(REDB_MAGIC) {
        Detected::Backend(BackendKind::Redb)
    } else if head.get(LMDB_MAGIC_OFFSET..LMDB_MAGIC_OFFSET + 4) == Some(&LMDB_MAGIC[..]) {
        Detected::Backend(BackendKind::Lmdb)
    } else {
        Detected::Unknown
    })
}

#[derive(Debug, Clone)]
pub struct BackendOptions {
    /// Create the file if it does not exist.
    pub create: bool,
    /// Upper bound on the backend's owned page cache, in bytes. LMDB has no owned
    /// cache (it relies on the OS page cache) and ignores this.
    pub cache_bytes: usize,
    /// Maximum writers that may be active or queued at once; further `write()`
    /// calls fail fast with `QuotaExhausted` instead of queueing without bound.
    pub max_pending_writers: usize,
    pub durability: Durability,
    /// Largest the database may grow. Only LMDB needs it (its memory map size);
    /// the others grow on demand.
    pub max_size_bytes: u64,
    /// Encrypt values at rest. See [`Encryption`]. `None` opens a plaintext database;
    /// opening an encrypted one without a key is refused.
    pub encryption: Option<Encryption>,
    /// Check the integrity of the whole file when opening it, so that a damaged file is
    /// refused with `corruption` instead of risking a panic later (docs/threat-model.md
    /// T28). Reads the entire file: about 1.3 s per GiB with the file in the OS cache,
    /// disk speed otherwise. Only redb implements it; SQLite and LMDB ignore it.
    pub verify_on_open: bool,
    /// Create new files readable and writable by their owner only (Unix mode 0600;
    /// Windows: a protected DACL for the current user and SYSTEM). Existing files are
    /// never changed. On Windows, missing engine sidecar files are created with the
    /// main file's DACL. See [`owner_only`] and docs/threat-model.md T31. Default on.
    pub owner_only: bool,
}

impl Default for BackendOptions {
    fn default() -> Self {
        BackendOptions {
            create: true,
            cache_bytes: 32 * 1024 * 1024,
            max_pending_writers: 64,
            durability: Durability::Durable,
            max_size_bytes: 16 * 1024 * 1024 * 1024,
            encryption: None,
            verify_on_open: false,
            owner_only: true,
        }
    }
}

/// A point-in-time view. Sees exactly the commits that preceded its creation.
pub trait KvRead {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    /// Up to `limit` pairs with `start <= key < end`, ascending, or descending when `reverse`.
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
}

/// The single write transaction. Reads observe its own uncommitted writes.
/// Dropping without `commit` discards every change.
pub trait KvWrite: KvRead {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
    /// Returns whether the key existed.
    fn delete(&mut self, key: &[u8]) -> Result<bool>;
    fn commit(self: Box<Self>) -> Result<()>;
}

/// A point-in-time view that does not borrow its backend, so it can be kept across calls
/// and moved to another thread (ADR 0011). One thread uses it at a time: a caller that
/// shares it between threads puts it behind a lock.
///
/// Holding one open costs something on every engine (old pages, WAL or freed pages are
/// kept for it); see ADR 0011. Drop every snapshot before the backend itself: LMDB waits
/// for them when it closes.
pub type OwnedRead = Box<dyn KvRead + Send + 'static>;

pub trait Backend: Send + Sync {
    fn kind(&self) -> BackendKind;
    /// Short stable identifier recorded in the catalog.
    fn id(&self) -> &'static str {
        self.kind().as_str()
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>>;
    /// Like [`Backend::read`], but the view owns what it needs (see [`OwnedRead`]).
    /// Adapters outside this crate may not support it.
    fn snapshot(&self) -> Result<OwnedRead> {
        Err(Error::invalid("this storage adapter cannot hold a long-lived snapshot"))
    }
    /// Blocks until the writer slot is free, subject to bounded admission.
    fn write(&self) -> Result<Box<dyn KvWrite + '_>>;
    /// Bytes the database occupies on disk right now, sidecar files included.
    fn disk_bytes(&self) -> Result<u64>;
    /// Whether values are encrypted at rest.
    fn is_encrypted(&self) -> bool {
        false
    }
    /// Change the key or passphrase of an encrypted database without rewriting
    /// its data. Refused on a plaintext database.
    fn rekey(&self, _new: &Encryption) -> Result<()> {
        Err(Error::invalid("this database is not encrypted"))
    }
    /// Give free space back: move pages towards the start of the file, pack partly filled
    /// ones, and shrink the file. Needs no other reader or writer open. Returns `false`
    /// where the engine has no such operation (SQLite and LMDB here; see ADR 0014).
    fn compact(&mut self) -> Result<bool> {
        Ok(false)
    }
}

/// Open `path` with the given backend.
pub fn open_backend(kind: BackendKind, path: &Path, opts: BackendOptions) -> Result<Box<dyn Backend>> {
    let encryption = opts.encryption.clone();
    let raw = open_engine(kind, path, opts)?;
    encrypted_backend::open(raw, encryption.as_ref())
}

/// The engine itself, with no encryption layer. Exposed to tests only, so they can
/// look at and alter exactly what is stored.
#[doc(hidden)]
pub fn open_engine(kind: BackendKind, path: &Path, opts: BackendOptions) -> Result<Box<dyn Backend>> {
    if !kind.is_available() {
        return Err(Error::invalid(format!("backend {} is not compiled into this build", kind.as_str())));
    }
    if !opts.create && !path.exists() {
        return Err(Error::Io(format!("database not found: {}", path.display())));
    }
    match kind {
        BackendKind::Redb => Ok(Box::new(RedbBackend::open(path, opts)?)),
        #[cfg(feature = "sqlite")]
        BackendKind::Sqlite => Ok(Box::new(SqliteBackend::open(path, opts)?)),
        #[cfg(feature = "lmdb")]
        BackendKind::Lmdb => Ok(Box::new(LmdbBackend::open(path, opts)?)),
        #[allow(unreachable_patterns)]
        _ => unreachable!("availability checked above"),
    }
}

/// Size of `path` plus its sidecar files, ignoring ones that do not exist.
pub(crate) fn file_bytes(kind: BackendKind, path: &Path) -> Result<u64> {
    let mut total = std::fs::metadata(path)?.len();
    for side in kind.sidecar_files(path) {
        if let Ok(m) = std::fs::metadata(side) {
            total += m.len();
        }
    }
    Ok(total)
}

pub(crate) struct WriterSlot<'a>(&'a AtomicUsize);

impl<'a> WriterSlot<'a> {
    pub(crate) fn acquire(counter: &'a AtomicUsize, max: usize) -> Result<Self> {
        if counter.fetch_add(1, Ordering::SeqCst) >= max {
            counter.fetch_sub(1, Ordering::SeqCst);
            return Err(Error::QuotaExhausted(format!("writer admission queue is full ({max} pending)")));
        }
        Ok(WriterSlot(counter))
    }
}

impl Drop for WriterSlot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    //! The same contract tests run against every compiled-in backend.
    use super::*;

    struct Temp(PathBuf, BackendKind);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
            for s in self.1.sidecar_files(&self.0) {
                let _ = std::fs::remove_file(s);
            }
        }
    }
    fn temp(kind: BackendKind, name: &str) -> Temp {
        let p =
            std::env::temp_dir().join(format!("driply-storage-{}-{}-{name}.drip", std::process::id(), kind.as_str()));
        let _ = std::fs::remove_file(&p);
        Temp(p, kind)
    }
    fn open(t: &Temp, opts: BackendOptions) -> Box<dyn Backend> {
        open_backend(t.1, &t.0, opts).unwrap()
    }

    #[test]
    fn put_get_scan_delete_and_snapshot_isolation() {
        for kind in BackendKind::available() {
            let t = temp(kind, "basic");
            let b = open(&t, BackendOptions::default());
            assert_eq!(b.kind(), kind);
            let mut w = b.write().unwrap();
            for k in [b"a1", b"a2", b"a3", b"b1"] {
                w.put(k, b"v").unwrap();
            }
            assert_eq!(w.get(b"a2").unwrap().as_deref(), Some(&b"v"[..]), "{kind:?}");
            assert_eq!(w.scan(b"a", b"b", 10, false).unwrap().len(), 3, "{kind:?} read-your-writes scan");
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
            assert_eq!(snapshot.get(b"a1").unwrap().as_deref(), Some(&b"v"[..]), "{kind:?}");
            let now = b.read().unwrap();
            assert_eq!(keys(&*now, true), vec![b"a9".to_vec(), b"a3".to_vec(), b"a1".to_vec()], "{kind:?}");
            assert_eq!(now.get(b"a1").unwrap().as_deref(), Some(&b"replaced"[..]), "{kind:?}");
            assert_eq!(now.scan(b"a", b"b", 2, false).unwrap().len(), 2);
            assert_eq!(now.scan(b"b", b"a", 10, false).unwrap().len(), 0);
            // Binary keys order bytewise, including 0x00 and 0xFF.
            let mut w = b.write().unwrap();
            for k in [&[0x00u8][..], &[0xFF, 0xFF], &[0x7F], &[0x00, 0x00]] {
                w.put(k, b"x").unwrap();
            }
            w.commit().unwrap();
            let all: Vec<Vec<u8>> = b
                .read()
                .unwrap()
                .scan(&[0x00], &[0xFF, 0xFF, 0x00], 100, false)
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            let expected: Vec<Vec<u8>> = vec![
                vec![0x00],
                vec![0x00, 0x00],
                b"a1".to_vec(),
                b"a3".to_vec(),
                b"a9".to_vec(),
                b"b1".to_vec(),
                vec![0x7F],
                vec![0xFF, 0xFF],
            ];
            assert_eq!(all, expected, "{kind:?}");
            let tail: Vec<Vec<u8>> = b
                .read()
                .unwrap()
                .scan(&[0x7F], &[0xFF, 0xFF, 0x00], 100, true)
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            assert_eq!(tail, vec![vec![0xFF, 0xFF], vec![0x7F]], "{kind:?}");
        }
    }

    #[test]
    fn uncommitted_writes_are_discarded() {
        for kind in BackendKind::available() {
            let t = temp(kind, "abort");
            let b = open(&t, BackendOptions::default());
            let mut w = b.write().unwrap();
            w.put(b"k", b"v").unwrap();
            drop(w);
            assert_eq!(b.read().unwrap().get(b"k").unwrap(), None, "{kind:?}");
            // The writer slot is free again.
            let mut w = b.write().unwrap();
            w.put(b"k2", b"v").unwrap();
            w.commit().unwrap();
        }
    }

    #[test]
    fn data_survives_reopen_and_files_are_detected() {
        for kind in BackendKind::available() {
            let t = temp(kind, "reopen");
            assert_eq!(detect(&t.0).unwrap(), Detected::Missing);
            {
                let b = open(&t, BackendOptions::default());
                let mut w = b.write().unwrap();
                w.put(b"k", b"persisted").unwrap();
                w.commit().unwrap();
                assert!(b.disk_bytes().unwrap() > 0);
            }
            assert_eq!(detect(&t.0).unwrap(), Detected::Backend(kind));
            let b = open(&t, BackendOptions { create: false, ..Default::default() });
            assert_eq!(b.read().unwrap().get(b"k").unwrap().as_deref(), Some(&b"persisted"[..]), "{kind:?}");
        }
        let t = temp(BackendKind::Redb, "garbage");
        std::fs::write(&t.0, b"this is not a database at all").unwrap();
        assert_eq!(detect(&t.0).unwrap(), Detected::Unknown);
    }

    #[test]
    fn writer_admission_is_bounded() {
        for kind in BackendKind::available() {
            let t = temp(kind, "admission");
            let b = open(&t, BackendOptions { max_pending_writers: 1, ..Default::default() });
            let held = b.write().unwrap();
            assert!(matches!(b.write(), Err(Error::QuotaExhausted(_))), "{kind:?}");
            drop(held);
            assert!(b.write().is_ok());
        }
    }

    #[test]
    fn many_concurrent_readers_with_a_writer() {
        for kind in BackendKind::available() {
            let t = temp(kind, "readers");
            let b: std::sync::Arc<dyn Backend> = open(&t, BackendOptions::default()).into();
            let mut w = b.write().unwrap();
            w.put(b"k", &0u64.to_be_bytes()).unwrap();
            w.commit().unwrap();
            let readers: Vec<_> = (0..8)
                .map(|_| {
                    let b = b.clone();
                    std::thread::spawn(move || {
                        let mut last = 0u64;
                        for _ in 0..200 {
                            let r = b.read().unwrap();
                            let v = u64::from_be_bytes(r.get(b"k").unwrap().unwrap().try_into().unwrap());
                            assert!(v >= last, "versions never go backwards");
                            last = v;
                        }
                    })
                })
                .collect();
            for i in 1..=50u64 {
                let mut w = b.write().unwrap();
                w.put(b"k", &i.to_be_bytes()).unwrap();
                w.commit().unwrap();
            }
            for r in readers {
                r.join().unwrap();
            }
        }
    }

    #[test]
    fn owned_snapshots_see_one_point_in_time_and_move_between_threads() {
        for kind in BackendKind::available() {
            for enc in [None, Some(Encryption::raw_key([7; 32]))] {
                let t = temp(kind, if enc.is_some() { "snap-enc" } else { "snap" });
                let b = open(&t, BackendOptions { encryption: enc.clone(), ..Default::default() });
                let mut w = b.write().unwrap();
                w.put(b"k", b"old").unwrap();
                w.commit().unwrap();
                let snap = b.snapshot().unwrap();
                let mut w = b.write().unwrap();
                w.put(b"k", b"new").unwrap();
                w.put(b"k2", b"x").unwrap();
                w.commit().unwrap();
                // The snapshot moves to another thread and still sees the old state.
                let snap = std::thread::spawn(move || {
                    assert_eq!(snap.get(b"k").unwrap().as_deref(), Some(&b"old"[..]), "{kind:?}");
                    assert_eq!(snap.scan(b"k", b"l", 10, false).unwrap().len(), 1, "{kind:?}");
                    snap
                })
                .join()
                .unwrap();
                assert_eq!(b.read().unwrap().get(b"k").unwrap().as_deref(), Some(&b"new"[..]));
                drop(snap);
                let mut w = b.write().unwrap();
                w.put(b"k3", b"y").unwrap();
                w.commit().unwrap();
            }
        }
    }

    #[test]
    fn missing_file_without_create_is_an_error() {
        for kind in BackendKind::available() {
            let t = temp(kind, "missing");
            let opts = BackendOptions { create: false, ..Default::default() };
            assert!(matches!(open_backend(kind, &t.0, opts), Err(Error::Io(_))), "{kind:?}");
        }
    }

    #[test]
    fn backend_names_parse() {
        assert_eq!(BackendKind::parse("redb").unwrap(), BackendKind::Redb);
        assert!(BackendKind::parse("rocksdb").is_err());
        assert!(BackendKind::available().contains(&BackendKind::Redb));
    }
}
