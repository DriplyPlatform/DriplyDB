//! redb adapter: pure Rust, copy-on-write B-tree, no C dependency.

use crate::{file_bytes, Backend, BackendKind, BackendOptions, Durability, KvRead, KvWrite, OwnedRead, WriterSlot};
use driply_types::{Error, Result};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;

const KV: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

pub struct RedbBackend {
    db: redb::Database,
    path: PathBuf,
    pending_writers: AtomicUsize,
    opts: BackendOptions,
}

fn map_err(e: impl Into<redb::Error>) -> Error {
    match e.into() {
        redb::Error::Corrupted(m) => Error::Corruption(m),
        redb::Error::Io(io) => match io.kind() {
            std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof => Error::Corruption(io.to_string()),
            std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded => {
                Error::QuotaExhausted(io.to_string())
            }
            _ => Error::Io(io.to_string()),
        },
        redb::Error::ValueTooLarge(n) => Error::InvalidInput(format!("value of {n} bytes is too large")),
        redb::Error::UpgradeRequired(v) => Error::InvalidInput(format!("backend file format {v} requires an upgrade")),
        redb::Error::DatabaseAlreadyOpen => Error::Io("database is already open in another handle or process".into()),
        other => Error::Io(other.to_string()),
    }
}

impl RedbBackend {
    pub fn open(path: impl AsRef<Path>, opts: BackendOptions) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if !opts.create && !path.exists() {
            return Err(Error::Io(format!("database not found: {}", path.display())));
        }
        crate::owner_only::prepare(BackendKind::Redb, &path, &opts)?;
        let mut builder = redb::Database::builder();
        builder.set_cache_size(opts.cache_bytes);
        builder.set_check_integrity_on_open(opts.verify_on_open);
        // `create` opens an existing database, or initializes a missing or empty file.
        let db = if opts.create { builder.create(&path) } else { builder.open(&path) }.map_err(map_err)?;
        Self::from_database(db, path, opts)
    }

    /// Wrap an already opened redb database. This exists for the power-loss tests, which
    /// open redb on a simulated disk (`tests/power_loss.rs`); applications use `open`.
    #[doc(hidden)]
    pub fn from_database(db: redb::Database, path: PathBuf, opts: BackendOptions) -> Result<Self> {
        // Readers need the table to exist; creating it is idempotent.
        let txn = db.begin_write().map_err(map_err)?;
        txn.open_table(KV).map_err(map_err)?;
        txn.commit().map_err(map_err)?;
        Ok(RedbBackend { db, path, pending_writers: AtomicUsize::new(0), opts })
    }
}

impl Backend for RedbBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Redb
    }

    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        let txn = self.db.begin_read().map_err(map_err)?;
        let table = txn.open_table(KV).map_err(map_err)?;
        Ok(Box::new(RedbRead { table, _txn: txn }))
    }

    /// redb's read transaction already owns what it needs. It keeps the pages of its
    /// version from being reused until it is dropped.
    fn snapshot(&self) -> Result<OwnedRead> {
        let txn = self.db.begin_read().map_err(map_err)?;
        let table = txn.open_table(KV).map_err(map_err)?;
        Ok(Box::new(RedbRead { table, _txn: txn }))
    }

    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        let slot = WriterSlot::acquire(&self.pending_writers, self.opts.max_pending_writers)?;
        let mut txn = self.db.begin_write().map_err(map_err)?;
        if self.opts.durability == Durability::NoSync {
            txn.set_durability(redb::Durability::None).map_err(map_err)?;
        }
        Ok(Box::new(RedbWrite { txn, _slot: slot }))
    }

    fn disk_bytes(&self) -> Result<u64> {
        file_bytes(BackendKind::Redb, &self.path)
    }

    /// redb's `Maximum` compaction, repeated until it reports nothing more to do.
    fn compact(&mut self) -> Result<bool> {
        while self.db.compact(redb::CompactionMode::Maximum).map_err(map_err)? {}
        Ok(true)
    }
}

fn collect<T: ReadableTable<&'static [u8], &'static [u8]>>(
    table: &T,
    start: &[u8],
    end: &[u8],
    limit: usize,
    reverse: bool,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    if limit == 0 || start >= end {
        return Ok(out);
    }
    let range = table.range((Bound::Included(start), Bound::Excluded(end))).map_err(map_err)?;
    let mut push = |entry: std::result::Result<_, redb::StorageError>| -> Result<bool> {
        let (k, v): (redb::AccessGuard<&[u8]>, redb::AccessGuard<&[u8]>) = entry.map_err(map_err)?;
        out.push((k.value().to_vec(), v.value().to_vec()));
        Ok(out.len() >= limit)
    };
    if reverse {
        for entry in range.rev() {
            if push(entry)? {
                break;
            }
        }
    } else {
        for entry in range {
            if push(entry)? {
                break;
            }
        }
    }
    Ok(out)
}

struct RedbRead {
    table: redb::ReadOnlyTable<&'static [u8], &'static [u8]>,
    _txn: redb::ReadTransaction,
}

impl KvRead for RedbRead {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.table.get(key).map_err(map_err)?.map(|g| g.value().to_vec()))
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        collect(&self.table, start, end, limit, reverse)
    }
}

struct RedbWrite<'a> {
    txn: redb::WriteTransaction,
    _slot: WriterSlot<'a>,
}

impl KvRead for RedbWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let table = self.txn.open_table(KV).map_err(map_err)?;
        let v = table.get(key).map_err(map_err)?.map(|g| g.value().to_vec());
        Ok(v)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let table = self.txn.open_table(KV).map_err(map_err)?;
        collect(&table, start, end, limit, reverse)
    }
}

impl KvWrite for RedbWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut table = self.txn.open_table(KV).map_err(map_err)?;
        table.insert(key, value).map_err(map_err)?;
        Ok(())
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        let mut table = self.txn.open_table(KV).map_err(map_err)?;
        let existed = table.remove(key).map_err(map_err)?.is_some();
        Ok(existed)
    }
    fn commit(self: Box<Self>) -> Result<()> {
        let this = *self;
        this.txn.commit().map_err(map_err)
    }
}
