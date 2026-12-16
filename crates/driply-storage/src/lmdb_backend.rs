//! LMDB adapter (research), through heed.
//!
//! * The database is a single file (`NO_SUB_DIR`) plus a `-lock` file.
//! * Commits are always synchronous. `Durability::NoSync` is refused with
//!   `InvalidInput`: `MDB_NOSYNC` can corrupt the file on power loss (threat
//!   model T32). On Windows a commit also calls FlushFileBuffers (see `commit`).
//! * Read transactions are created without thread-local storage, so one thread
//!   may hold several and they may move between threads.
//! * LMDB maps the file into memory and needs a maximum size up front
//!   (`BackendOptions::max_size_bytes`); exceeding it is `QuotaExhausted`.

#![allow(unsafe_code)] // the one place: opening an LMDB environment, see the SAFETY comment

use crate::{file_bytes, Backend, BackendKind, BackendOptions, Durability, KvRead, KvWrite, OwnedRead, WriterSlot};
use driply_types::{Error, Result};
use heed::types::Bytes;
use heed::{CommitOrAbort, Database, Env, EnvFlags, EnvOpenOptions, MdbError, RoTxn, RwTxn, WithoutTls};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;

type Db = Database<'static, Bytes, Bytes>;

pub struct LmdbBackend {
    env: Option<Env<WithoutTls>>,
    db: Db,
    path: PathBuf,
    pending_writers: AtomicUsize,
    opts: BackendOptions,
}

fn map_err(e: heed::Error) -> Error {
    match e {
        heed::Error::Mdb(m) => match m {
            MdbError::Corrupted | MdbError::PageNotFound | MdbError::Invalid | MdbError::VersionMismatch => {
                Error::Corruption(m.to_string())
            }
            MdbError::MapFull => Error::QuotaExhausted(format!("{m} (raise max_size_bytes)")),
            MdbError::BadValSize => Error::InvalidInput(m.to_string()),
            other => Error::Io(other.to_string()),
        },
        heed::Error::Io(io) => match io.kind() {
            std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded => {
                Error::QuotaExhausted(io.to_string())
            }
            _ => Error::Io(io.to_string()),
        },
        heed::Error::EnvAlreadyOpened => Error::Io("database is already open in this process".into()),
        other => Error::Io(other.to_string()),
    }
}

/// Checks an existing LMDB file before it is mapped into memory.
///
/// LMDB maps the file and trusts its two meta pages. On Unix, a page the meta page claims
/// but the file does not contain (a truncated file) is past the end of the file, and
/// touching it raises SIGBUS, which kills the process instead of returning an error. Seen in
/// CI on Linux and macOS; Windows does not show it. So the file is refused as
/// `Corruption` unless both meta pages are present and well formed and the newest one's
/// last page lies inside the file. This does not catch damage inside the file's length, or a
/// file truncated by someone else while it is open (threat model T33).
///
/// Layout (LMDB data version 1, 64-bit): each page starts with a 16-byte header whose flags
/// (bytes 10-11) mark a meta page with `P_META` (0x08); the meta data follows: magic at +0,
/// version at +4, the page size in the free-list database's `md_pad` at +24, `mm_last_pg` at
/// +120 and `mm_txnid` at +128.
fn check_existing_file(path: &Path) -> Result<()> {
    use std::io::Read;
    const MAGIC: u32 = 0xBEEF_C0DE;
    const P_META: u16 = 0x08;
    const HDR: usize = 16;
    let corrupt = |why: &str| Err(Error::Corruption(format!("not a valid LMDB file: {why}")));
    let len = match std::fs::metadata(path) {
        Ok(m) => m.len(),
        Err(_) => return Ok(()), // missing: LMDB creates it (or reports the error itself)
    };
    if len == 0 {
        return Ok(());
    }
    let mut head = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(2 * 65_536).read_to_end(&mut head))
        .map_err(|e| Error::Io(e.to_string()))?;
    let u16_at = |b: &[u8], o: usize| b.get(o..o + 2).map(|x| u16::from_le_bytes([x[0], x[1]]));
    let u32_at = |b: &[u8], o: usize| b.get(o..o + 4).map(|x| u32::from_le_bytes(x.try_into().unwrap()));
    let u64_at = |b: &[u8], o: usize| b.get(o..o + 8).map(|x| u64::from_le_bytes(x.try_into().unwrap()));
    // (last_pg, txnid) of the meta page at `page`, or None if it is not a meta page.
    let meta = |page: usize| -> Option<(u64, u64)> {
        if u16_at(&head, page + 10)? & P_META == 0 || u32_at(&head, page + HDR)? != MAGIC {
            return None;
        }
        Some((u64_at(&head, page + HDR + 120)?, u64_at(&head, page + HDR + 128)?))
    };
    let Some(psize) = u32_at(&head, HDR + 24) else { return corrupt("shorter than a meta page") };
    if !(512..=65_536).contains(&psize) || !psize.is_power_of_two() {
        return corrupt("bad page size");
    }
    let psize = psize as u64;
    if len < 2 * psize {
        return corrupt("shorter than its two meta pages");
    }
    let (Some(m0), Some(m1)) = (meta(0), meta(psize as usize)) else { return corrupt("missing meta page") };
    let (last_pg, _) = if m1.1 > m0.1 { m1 } else { m0 };
    match last_pg.checked_add(1).and_then(|n| n.checked_mul(psize)) {
        Some(needed) if needed <= len => Ok(()),
        _ => corrupt("truncated: the file ends before its last page"),
    }
}

impl LmdbBackend {
    pub fn open(path: impl AsRef<Path>, opts: BackendOptions) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        // Owner decision, 14 Dec 2026 (threat model T32): without sync LMDB can write a meta page
        // before the data it points to, and a power loss then leaves a corrupt file.
        if opts.durability == Durability::NoSync {
            return Err(Error::InvalidInput(
                "LMDB does not support no-sync mode: a power loss can corrupt the file. Use durable mode, or redb or SQLite"
                    .into(),
            ));
        }
        if !opts.create && !path.exists() {
            return Err(Error::Io(format!("database not found: {}", path.display())));
        }
        check_existing_file(&path)?;
        crate::owner_only::prepare(BackendKind::Lmdb, &path, &opts)?;
        let map_size = usize::try_from(opts.max_size_bytes).unwrap_or(usize::MAX);
        let flags = EnvFlags::NO_SUB_DIR;
        let mut options = EnvOpenOptions::new().read_txn_without_tls();
        options.map_size(map_size).max_dbs(1).max_readers(1024);
        // SAFETY: LMDB requires that the file is not opened twice in one process
        // (heed enforces this) and not modified by anything except LMDB. The
        // flags only select the single-file layout and sync policy.
        let env = unsafe {
            options.flags(flags);
            options.open(&path)
        }
        .map_err(map_err)?;
        let wtxn = env.write_txn().map_err(map_err)?;
        let db: Db = env
            .create_databases_and_commit(wtxn, |dbo, wtxn| {
                dbo.create_database::<Bytes, Bytes>(wtxn, None).map(CommitOrAbort::<_, ()>::Commit)
            })
            .map_err(map_err)?
            .unwrap_commit();
        Ok(LmdbBackend { env: Some(env), db, path, pending_writers: AtomicUsize::new(0), opts })
    }

    fn env(&self) -> &Env<WithoutTls> {
        self.env.as_ref().expect("environment is open until drop")
    }
}

impl Drop for LmdbBackend {
    fn drop(&mut self) {
        // Wait for the environment to close so the same path can be reopened at once.
        if let Some(env) = self.env.take() {
            env.prepare_for_closing().wait();
        }
    }
}

fn scan(
    db: &Db,
    txn: &RoTxn,
    start: &[u8],
    end: &[u8],
    limit: usize,
    reverse: bool,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    if limit == 0 || start >= end {
        return Ok(out);
    }
    let range = (Bound::Included(start), Bound::Excluded(end));
    let mut push = |item: heed::Result<(&[u8], &[u8])>| -> Result<bool> {
        let (k, v) = item.map_err(map_err)?;
        out.push((k.to_vec(), v.to_vec()));
        Ok(out.len() >= limit)
    };
    if reverse {
        for item in db.rev_range(txn, &range).map_err(map_err)? {
            if push(item)? {
                break;
            }
        }
    } else {
        for item in db.range(txn, &range).map_err(map_err)? {
            if push(item)? {
                break;
            }
        }
    }
    Ok(out)
}

impl Backend for LmdbBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Lmdb
    }

    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        let txn = self.env().read_txn().map_err(map_err)?;
        Ok(Box::new(LmdbRead { txn, db: self.db }))
    }

    /// A read transaction holding its own handle on the environment. It takes one of
    /// the 1024 reader slots, and no page freed after it is reused until it is dropped.
    /// Dropping the backend waits for it, so the owner drops snapshots first (core does).
    fn snapshot(&self) -> Result<OwnedRead> {
        let txn = self.env().clone().static_read_txn().map_err(map_err)?;
        Ok(Box::new(LmdbRead { txn, db: self.db }))
    }

    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        let slot = WriterSlot::acquire(&self.pending_writers, self.opts.max_pending_writers)?;
        let txn = self.env().write_txn().map_err(map_err)?;
        let durable = self.opts.durability == Durability::Durable;
        Ok(Box::new(LmdbWrite { txn, db: self.db, env: self.env(), durable, _slot: slot }))
    }

    fn disk_bytes(&self) -> Result<u64> {
        file_bytes(BackendKind::Lmdb, &self.path)
    }
}

struct LmdbRead<'a> {
    txn: RoTxn<'a, WithoutTls>,
    db: Db,
}

impl KvRead for LmdbRead<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get(&self.txn, key).map_err(map_err)?.map(<[u8]>::to_vec))
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan(&self.db, &self.txn, start, end, limit, reverse)
    }
}

struct LmdbWrite<'a> {
    txn: RwTxn<'a>,
    db: Db,
    #[cfg_attr(not(windows), allow(dead_code))]
    env: &'a Env<WithoutTls>,
    #[cfg_attr(not(windows), allow(dead_code))]
    durable: bool,
    _slot: WriterSlot<'a>,
}

impl KvRead for LmdbWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get(&self.txn, key).map_err(map_err)?.map(<[u8]>::to_vec))
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan(&self.db, &self.txn, start, end, limit, reverse)
    }
}

impl KvWrite for LmdbWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.db.put(&mut self.txn, key, value).map_err(map_err)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.db.delete(&mut self.txn, key).map_err(map_err)
    }
    fn commit(self: Box<Self>) -> Result<()> {
        let this = *self;
        this.txn.commit().map_err(map_err)?;
        // On Windows a durable LMDB commit relies on FILE_FLAG_WRITE_THROUGH
        // writes and never calls FlushFileBuffers; redb and SQLite flush. To
        // compare backends under identical durability we flush here as well.
        #[cfg(windows)]
        if this.durable {
            this.env.force_sync().map_err(map_err)?;
        }
        Ok(())
    }
}
