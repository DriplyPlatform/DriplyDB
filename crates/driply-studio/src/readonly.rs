//! Opening a database file so that nothing can write to it.
//!
//! `Db::open` always makes a small commit when it opens a redb file (it makes sure
//! the table exists), and it opens the file for writing. Studio must not change the
//! file at all, so it opens redb with `redb::ReadOnlyDatabase`, which asks the
//! operating system for read access only, and wraps that in a storage backend whose
//! write transaction can read but refuses `put`, `delete` and `commit`. Even a bug
//! in Studio cannot write through it: the file handle has no write permission.

use driply_core::{BackendKind, Db, Encryption, Error, Options, Result};
use driply_storage::{detect, Backend, Detected, KvRead, KvWrite};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::ops::Bound;
use std::path::{Path, PathBuf};

/// The single table the redb adapter stores everything in (see driply-storage).
const KV: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

/// What a refused write says.
pub const READ_ONLY: &str = "Driply Studio is read-only; it never writes to the database";

fn map_err(e: impl Into<redb::Error>) -> Error {
    match e.into() {
        redb::Error::Corrupted(m) => Error::Corruption(m),
        redb::Error::DatabaseAlreadyOpen => Error::Io(
            "the database is open in another program (an agent or the driply CLI); close it first, \
             or browse a backup copy"
                .into(),
        ),
        redb::Error::TableDoesNotExist(_) => Error::corrupt("the file holds no Driply data table"),
        other => Error::Io(other.to_string()),
    }
}

pub struct ReadOnlyRedb {
    db: redb::ReadOnlyDatabase,
    path: PathBuf,
}

impl ReadOnlyRedb {
    pub fn open(path: &Path, verify: bool, cache_bytes: usize) -> Result<Self> {
        let mut builder = redb::Database::builder();
        builder.set_cache_size(cache_bytes);
        builder.set_check_integrity_on_open(verify);
        let db = builder.open_read_only(path).map_err(map_err)?;
        Ok(ReadOnlyRedb { db, path: path.to_path_buf() })
    }
}

impl Backend for ReadOnlyRedb {
    fn kind(&self) -> BackendKind {
        BackendKind::Redb
    }

    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        let txn = self.db.begin_read().map_err(map_err)?;
        let table = txn.open_table(KV).map_err(map_err)?;
        Ok(Box::new(Snapshot { table, _txn: txn }))
    }

    /// Driply's open sequence reads its catalog through a write transaction. This
    /// one is a snapshot that refuses every change.
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        let txn = self.db.begin_read().map_err(map_err)?;
        let table = txn.open_table(KV).map_err(map_err)?;
        Ok(Box::new(NoWrites(Snapshot { table, _txn: txn })))
    }

    fn disk_bytes(&self) -> Result<u64> {
        Ok(std::fs::metadata(&self.path)?.len())
    }
}

struct Snapshot {
    table: redb::ReadOnlyTable<&'static [u8], &'static [u8]>,
    _txn: redb::ReadTransaction,
}

impl KvRead for Snapshot {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.table.get(key).map_err(map_err)?.map(|g| g.value().to_vec()))
    }

    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if limit == 0 || start >= end {
            return Ok(out);
        }
        let range = self.table.range((Bound::Included(start), Bound::Excluded(end))).map_err(map_err)?;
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
}

struct NoWrites(Snapshot);

impl KvRead for NoWrites {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.0.scan(start, end, limit, reverse)
    }
}

impl KvWrite for NoWrites {
    fn put(&mut self, _key: &[u8], _value: &[u8]) -> Result<()> {
        Err(Error::Unauthorized(READ_ONLY.into()))
    }
    fn delete(&mut self, _key: &[u8]) -> Result<bool> {
        Err(Error::Unauthorized(READ_ONLY.into()))
    }
    fn commit(self: Box<Self>) -> Result<()> {
        Err(Error::Unauthorized(READ_ONLY.into()))
    }
}

/// How to open the file.
#[derive(Clone, Default)]
pub struct OpenOptions {
    /// Key or passphrase of an encrypted database.
    pub encryption: Option<Encryption>,
    /// Check every page of the file before serving it (docs/threat-model.md T28).
    pub verify: bool,
}

/// Open an existing database file without any possibility of writing to it.
pub fn open_read_only(path: &Path, opts: &OpenOptions) -> Result<Db> {
    match detect(path)? {
        Detected::Backend(BackendKind::Redb) => {}
        Detected::Missing => {
            return Err(Error::Io(format!("no database at {} (or the file is empty)", path.display())))
        }
        Detected::Backend(other) => {
            return Err(Error::invalid(format!(
                "{} is a {} database; Studio opens redb databases only (the default engine). \
                 Make a redb copy to browse it",
                path.display(),
                other.as_str()
            )))
        }
        Detected::Unknown => {
            return Err(Error::corrupt(format!("{} is not a Driply database", path.display())));
        }
    }
    let defaults = Options::default();
    let engine = ReadOnlyRedb::open(path, opts.verify, defaults.cache_bytes)?;
    let backend = driply_storage::wrap_with_encryption(Box::new(engine), opts.encryption.as_ref())?;
    let db = Db::with_backend(backend, &Options { create: false, ..defaults })?;
    Ok(db)
}
