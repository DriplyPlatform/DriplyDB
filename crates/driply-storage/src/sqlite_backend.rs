//! SQLite adapter (research): one `WITHOUT ROWID` table in WAL mode.
//!
//! * `Durability::NoSync` uses `synchronous=NORMAL`: commits may be lost on power loss, the file is not
//!   corrupted (see the comment at the setting).
//! * Durable commits use `synchronous=FULL`, so the WAL is fsynced on every
//!   commit, matching redb's and LMDB's default durability.
//! * One writer connection behind a mutex; `BEGIN IMMEDIATE` takes the write lock.
//! * Readers borrow a connection from a pool and pin a WAL snapshot by reading
//!   inside `BEGIN` before returning, so a reader sees exactly the commits that
//!   preceded `read()`.

use crate::{file_bytes, Backend, BackendKind, BackendOptions, Durability, KvRead, KvWrite, OwnedRead, WriterSlot};
use driply_types::{Error, Result};
use rusqlite::{params, Connection, ErrorCode, OpenFlags, OptionalExtension};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, MutexGuard};

/// Connections kept for reuse; more may exist briefly under heavy read load.
const MAX_POOLED_READERS: usize = 64;

pub struct SqliteBackend {
    writer: Mutex<Connection>,
    readers: Arc<Mutex<Vec<Connection>>>,
    path: PathBuf,
    pending_writers: AtomicUsize,
    opts: BackendOptions,
    /// Name of a registered SQLite VFS to open every connection with; `None` is the default.
    /// Only the power-loss tests set it (`tests/power_loss_sqlite.rs`).
    vfs: Option<String>,
}

fn map_err(e: rusqlite::Error) -> Error {
    match &e {
        rusqlite::Error::SqliteFailure(f, _) => match f.code {
            ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase => Error::Corruption(e.to_string()),
            ErrorCode::DiskFull => Error::QuotaExhausted(e.to_string()),
            ErrorCode::TooBig => Error::InvalidInput(e.to_string()),
            _ => Error::Io(e.to_string()),
        },
        _ => Error::Io(e.to_string()),
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::Io("sqlite connection lock poisoned by an earlier panic".into())
}

impl SqliteBackend {
    fn connect(path: &Path, opts: &BackendOptions, create: bool, vfs: Option<&str>) -> Result<Connection> {
        let mut flags =
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX | OpenFlags::SQLITE_OPEN_URI;
        if create {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let conn = match vfs {
            None => Connection::open_with_flags(path, flags),
            Some(name) => Connection::open_with_flags_and_vfs(path, flags, name),
        }
        .map_err(map_err)?;
        let sync = match opts.durability {
            Durability::Durable => "FULL",
            // NORMAL, not OFF: in WAL mode it skips the sync on every commit (recent commits may be
            // lost on power loss) but still syncs when the WAL is checkpointed into the main file.
            // OFF skips that too, and a power loss during a checkpoint corrupted the file
            // (docs/threat-model.md T29, tests/power_loss_sqlite.rs).
            Durability::NoSync => "NORMAL",
        };
        let cache_kib = (opts.cache_bytes / 1024).max(64);
        conn.execute_batch(&format!(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous={sync}; PRAGMA busy_timeout=5000; PRAGMA cache_size=-{cache_kib};"
        ))
        .map_err(map_err)?;
        Ok(conn)
    }

    pub fn open(path: impl AsRef<Path>, opts: BackendOptions) -> Result<Self> {
        Self::open_with_vfs(path, opts, None)
    }

    /// Open with a named SQLite VFS that the caller has registered. For the power-loss tests.
    #[doc(hidden)]
    pub fn open_with_vfs(path: impl AsRef<Path>, opts: BackendOptions, vfs: Option<&str>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if !opts.create && !path.exists() {
            return Err(Error::Io(format!("database not found: {}", path.display())));
        }
        if vfs.is_none() {
            // A custom VFS decides where files live; only the default one uses `path` as is.
            crate::owner_only::prepare(BackendKind::Sqlite, &path, &opts)?;
        }
        let writer = Self::connect(&path, &opts, opts.create, vfs)?;
        writer
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS kv (k BLOB PRIMARY KEY NOT NULL, v BLOB NOT NULL) WITHOUT ROWID;",
            )
            .map_err(map_err)?;
        Ok(SqliteBackend {
            writer: Mutex::new(writer),
            readers: Arc::new(Mutex::new(Vec::new())),
            path,
            pending_writers: AtomicUsize::new(0),
            opts,
            vfs: vfs.map(str::to_owned),
        })
    }
}

fn get(conn: &Connection, key: &[u8]) -> Result<Option<Vec<u8>>> {
    conn.prepare_cached("SELECT v FROM kv WHERE k = ?1")
        .map_err(map_err)?
        .query_row([key], |r| r.get(0))
        .optional()
        .map_err(map_err)
}

fn scan(conn: &Connection, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if limit == 0 || start >= end {
        return Ok(Vec::new());
    }
    let sql = if reverse {
        "SELECT k, v FROM kv WHERE k >= ?1 AND k < ?2 ORDER BY k DESC LIMIT ?3"
    } else {
        "SELECT k, v FROM kv WHERE k >= ?1 AND k < ?2 ORDER BY k ASC LIMIT ?3"
    };
    let mut stmt = conn.prepare_cached(sql).map_err(map_err)?;
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows = stmt.query_map(params![start, end, limit], |r| Ok((r.get(0)?, r.get(1)?))).map_err(map_err)?;
    rows.collect::<rusqlite::Result<_>>().map_err(map_err)
}

impl Backend for SqliteBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Sqlite
    }

    fn read(&self) -> Result<Box<dyn KvRead + '_>> {
        Ok(self.pinned_reader()?)
    }

    /// A pooled connection inside a read transaction. It keeps the WAL from being
    /// checkpointed past its snapshot until it is dropped.
    fn snapshot(&self) -> Result<OwnedRead> {
        Ok(self.pinned_reader()?)
    }

    fn write(&self) -> Result<Box<dyn KvWrite + '_>> {
        let slot = WriterSlot::acquire(&self.pending_writers, self.opts.max_pending_writers)?;
        let conn = self.writer.lock().map_err(poisoned)?;
        conn.execute_batch("BEGIN IMMEDIATE").map_err(map_err)?;
        Ok(Box::new(SqliteWrite { conn, open: true, _slot: slot }))
    }

    fn disk_bytes(&self) -> Result<u64> {
        file_bytes(BackendKind::Sqlite, &self.path)
    }
}

impl SqliteBackend {
    fn pinned_reader(&self) -> Result<Box<SqliteRead>> {
        let pooled = self.readers.lock().map_err(poisoned)?.pop();
        let conn = match pooled {
            Some(c) => c,
            None => Self::connect(&self.path, &self.opts, false, self.vfs.as_deref())?,
        };
        // A deferred transaction takes its snapshot at the first read.
        conn.execute_batch("BEGIN").map_err(map_err)?;
        let pinned =
            conn.prepare_cached("SELECT 1 FROM kv LIMIT 1").and_then(|mut s| s.query_row([], |_| Ok(())).optional());
        if let Err(e) = pinned {
            let _ = conn.execute_batch("ROLLBACK");
            return Err(map_err(e));
        }
        Ok(Box::new(SqliteRead { conn: Some(conn), pool: self.readers.clone() }))
    }
}

struct SqliteRead {
    conn: Option<Connection>,
    pool: Arc<Mutex<Vec<Connection>>>,
}

impl KvRead for SqliteRead {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        get(self.conn.as_ref().expect("live reader"), key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan(self.conn.as_ref().expect("live reader"), start, end, limit, reverse)
    }
}

impl Drop for SqliteRead {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if conn.execute_batch("ROLLBACK").is_ok() {
                if let Ok(mut pool) = self.pool.lock() {
                    if pool.len() < MAX_POOLED_READERS {
                        pool.push(conn);
                    }
                }
            }
        }
    }
}

struct SqliteWrite<'a> {
    conn: MutexGuard<'a, Connection>,
    open: bool,
    _slot: WriterSlot<'a>,
}

impl KvRead for SqliteWrite<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        get(&self.conn, key)
    }
    fn scan(&self, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        scan(&self.conn, start, end, limit, reverse)
    }
}

impl KvWrite for SqliteWrite<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.conn
            .prepare_cached("INSERT INTO kv (k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = excluded.v")
            .map_err(map_err)?
            .execute(params![key, value])
            .map_err(map_err)?;
        Ok(())
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        let n = self
            .conn
            .prepare_cached("DELETE FROM kv WHERE k = ?1")
            .map_err(map_err)?
            .execute([key])
            .map_err(map_err)?;
        Ok(n > 0)
    }
    fn commit(mut self: Box<Self>) -> Result<()> {
        self.conn.execute_batch("COMMIT").map_err(map_err)?;
        self.open = false;
        Ok(())
    }
}

impl Drop for SqliteWrite<'_> {
    fn drop(&mut self) {
        if self.open {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}
