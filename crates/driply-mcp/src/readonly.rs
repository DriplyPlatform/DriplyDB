//! Opening a database so that this process cannot change it.
//!
//! The normal open path (`Db::open`) may write: it creates missing files, creates
//! redb's table, and records the catalog on a new file. None of that is acceptable
//! for a server whose callers are AI agents. So this module opens the redb file with
//! redb's own read-only mode, which opens the file handle for reading only: the
//! operating system itself refuses any write through it. On top of that, the storage
//! adapter below refuses every write call, so a bug higher up turns into an error,
//! never into a change on disk.
//!
//! Only redb files are supported (redb is the default backend). SQLite and LMDB files
//! are refused with a clear message; see docs/adr/0006-mcp-server.md.

use driply_core::{Db, Options};
use driply_storage::{detect, Backend, BackendKind, Detected, Encryption, KvRead, KvWrite};
use driply_types::{Error, Result};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::ops::Bound;
use std::path::{Path, PathBuf};

/// The table driply-storage keeps every key in. Must match `redb_backend.rs`.
const KV: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

/// Files smaller than this get a full integrity check on open, like the CLI does
/// (docs/threat-model.md T28). Bigger ones are checked only when asked.
pub const VERIFY_BY_DEFAULT_BELOW: u64 = 256 * 1024 * 1024;

/// How to open the database.
pub struct OpenRequest<'a> {
    pub path: &'a Path,
    pub encryption: Option<Encryption>,
    /// `None`: verify files under [`VERIFY_BY_DEFAULT_BELOW`].
    pub verify: Option<bool>,
    pub cache_bytes: usize,
}

/// Open `path` read-only and validate its catalog. Never creates or changes a file.
pub fn open(req: OpenRequest<'_>) -> Result<Db> {
    let path = req.path;
    // Read the header ourselves first, so a file locked by a writer gets a clear message
    // (on Windows, reading a range another process has locked fails outright).
    if let Ok(mut f) = std::fs::File::open(path) {
        let mut head = [0u8; 32];
        if let Err(e) = std::io::Read::read(&mut f, &mut head) {
            return Err(map_err(redb::Error::Io(e)));
        }
    }
    match detect(path)? {
        Detected::Backend(BackendKind::Redb) => {}
        Detected::Missing => {
            return Err(Error::Io(format!(
                "database not found or empty: {} (this server never creates a database)",
                path.display()
            )))
        }
        Detected::Backend(other) => {
            return Err(Error::invalid(format!(
                "{} is a {} database; the MCP server can only open redb databases read-only in this version",
                path.display(),
                other.as_str()
            )))
        }
        Detected::Unknown => {
            return Err(Error::corrupt(format!("{} is not a DriplyDB database", path.display())));
        }
    }
    let size = std::fs::metadata(path)?.len();
    let verify = req.verify.unwrap_or(size < VERIFY_BY_DEFAULT_BELOW);
    let raw = ReadOnlyRedb::open(path, verify, req.cache_bytes)?;
    // Reads the encryption header only. On a plaintext database with no key it returns
    // the engine as it is; every path that would write (initializing encryption on an
    // empty file) reaches `RefuseWrites` and fails.
    let backend = driply_storage::wrap_with_encryption(Box::new(raw), req.encryption.as_ref())?;
    // An existing database is only read here (format version, flags, workspace). A
    // write would only be attempted for a file with no catalog, and that fails too.
    Db::with_backend(backend, &Options { create: false, ..Options::default() })
}

/// redb opened with `ReadOnlyDatabase`: the file handle has no write access.
pub struct ReadOnlyRedb {
    db: redb::ReadOnlyDatabase,
    path: PathBuf,
}

const HELD_BY_WRITER: &str =
    "the database is open for writing in another process; stop that process or point the MCP server at a backup copy";

/// Windows reports a byte-range lock held by another process as ERROR_LOCK_VIOLATION.
const ERROR_LOCK_VIOLATION: i32 = 33;

fn map_err(e: impl Into<redb::Error>) -> Error {
    match e.into() {
        redb::Error::Corrupted(m) => Error::Corruption(m),
        redb::Error::DatabaseAlreadyOpen => Error::Io(HELD_BY_WRITER.into()),
        redb::Error::Io(io)
            if io.kind() == std::io::ErrorKind::WouldBlock
                || (cfg!(windows) && io.raw_os_error() == Some(ERROR_LOCK_VIOLATION)) =>
        {
            Error::Io(HELD_BY_WRITER.into())
        }
        redb::Error::RepairAborted => Error::Io(
            "the database was not closed cleanly and needs recovery; open it once with the driply CLI, then retry"
                .into(),
        ),
        redb::Error::TableDoesNotExist(t) => Error::corrupt(format!("table {t} is missing")),
        other => Error::Io(other.to_string()),
    }
}

impl ReadOnlyRedb {
    pub fn open(path: &Path, verify: bool, cache_bytes: usize) -> Result<Self> {
        let mut builder = redb::Database::builder();
        builder.set_cache_size(cache_bytes);
        builder.set_check_integrity_on_open(verify);
        let db = builder.open_read_only(path).map_err(map_err)?;
        // Fail now, not on the first tool call, if the file has no data table.
        db.begin_read().map_err(map_err)?.open_table(KV).map_err(map_err)?;
        Ok(ReadOnlyRedb { db, path: path.to_path_buf() })
    }

    fn snapshot(&self) -> Result<Snapshot> {
        let txn = self.db.begin_read().map_err(map_err)?;
        let table = txn.open_table(KV).map_err(map_err)?;
        Ok(Snapshot { table, _txn: txn })
    }
}

impl Backend for ReadOnlyRedb {
    fn kind(&self) -> BackendKind {
        BackendKind::Redb
    }
    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        Ok(Box::new(self.snapshot()?))
    }
    /// A "write transaction" that can read but refuses every change. Opening the
    /// database goes through a write transaction to check the catalog, so this must
    /// exist; nothing it does can reach the file.
    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        Ok(Box::new(RefuseWrites(self.snapshot()?)))
    }
    fn disk_bytes(&self) -> Result<u64> {
        Ok(std::fs::metadata(&self.path)?.len())
    }
    fn rekey(&self, _new: &Encryption) -> Result<()> {
        Err(read_only())
    }
}

fn read_only() -> Error {
    Error::Unauthorized("the MCP server opens the database read-only; writes are refused".into())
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

struct RefuseWrites(Snapshot);

impl KvRead for RefuseWrites {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.0.scan(start, end, limit, reverse)
    }
}

impl KvWrite for RefuseWrites {
    fn put(&mut self, _key: &[u8], _value: &[u8]) -> Result<()> {
        Err(read_only())
    }
    fn delete(&mut self, _key: &[u8]) -> Result<bool> {
        Err(read_only())
    }
    fn commit(self: Box<Self>) -> Result<()> {
        Err(read_only())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use driply_core::{StreamRead, Value};

    #[test]
    fn every_write_through_the_engine_is_refused_and_the_file_is_unchanged() {
        let path = std::env::temp_dir().join(format!("driply-mcp-ro-{}.drip", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let db = Db::open(&path, Options::default()).unwrap();
            db.put("notes", "a", &Value::Int(1)).unwrap();
            db.append("events", "e1", &Value::Int(1)).unwrap();
        }
        let before = std::fs::read(&path).unwrap();
        let req = || OpenRequest { path: &path, encryption: None, verify: Some(true), cache_bytes: 1 << 20 };
        let mut db = open(req()).unwrap();
        assert_eq!(db.get("notes", "a").unwrap().unwrap().value, Value::Int(1));
        assert_eq!(db.read().unwrap().stream_head("events").unwrap(), 1);
        let refused = |r: Result<()>| assert!(matches!(r, Err(Error::Unauthorized(_))), "{r:?}");
        refused(db.put("notes", "b", &Value::Int(2)).map(|_| ()));
        refused(db.delete("notes", "a").map(|_| ()));
        refused(db.append("events", "e2", &Value::Int(2)).map(|_| ()));
        refused(db.checkpoint("agent", 0, &Value::Null).map(|_| ()));
        refused(db.rekey(Encryption::raw_key([7; 32])));
        // A write transaction that is only read from and dropped is fine, but cannot commit.
        refused(db.write().unwrap().commit());
        drop(db);
        // Asking to encrypt a plaintext database fails without writing.
        let enc = OpenRequest { encryption: Some(Encryption::raw_key([7; 32])), ..req() };
        assert!(open(enc).is_err());
        assert!(std::fs::read(&path).unwrap() == before, "the file changed");
        let _ = std::fs::remove_file(&path);
    }
}
