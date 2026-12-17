//! The file operations a node performs, behind one trait.
//!
//! Every file the server touches goes through [`Vfs`]: the Raft log, the workspace
//! databases, `CURRENT`, snapshot files and their directories. The server uses [`OsFs`],
//! the real filesystem. The crash tests and the deterministic simulation use a simulated
//! disk (`tests/common/simfs.rs`) that remembers which bytes and which directory entries
//! were synced, so it can cut the power at any single operation and show what a real
//! disk could have kept.
//!
//! Rules the callers follow, because the simulated disk (and a real one) punishes
//! breaking them:
//! - A file's bytes are durable only after [`VfsWriter::sync_all`].
//! - A create, rename or removal is durable only after [`Vfs::sync_dir`] on the
//!   directory that holds it. Until then a power cut may undo it (any prefix of the
//!   directory changes survives, in order, as on a journaling filesystem).

use driply_core::{Db, Options, Snapshot};
use std::io::{self, Read, Write};
use std::path::Path;

/// A file being written. Dropping it without `sync_all` leaves its bytes unsynced.
pub trait VfsWriter: Write + Send {
    /// Flush and make the bytes written so far durable.
    fn sync_all(&mut self) -> io::Result<()>;
}

/// The filesystem as a node sees it.
pub trait Vfs: Send + Sync + 'static {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;
    /// Entries of `dir`, sorted by name, with whether each is a directory.
    fn list(&self, dir: &Path) -> io::Result<Vec<(String, bool)>>;
    fn exists(&self, path: &Path) -> bool;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn remove_dir_all(&self, dir: &Path) -> io::Result<()>;
    /// Replace `to` if it exists.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// Make the creates, renames and removals inside `dir` durable.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    fn read_file(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>>;
    /// Create `path` (owner-only), replacing any file there.
    fn create(&self, path: &Path) -> io::Result<Box<dyn VfsWriter>>;
    fn len(&self, path: &Path) -> io::Result<u64>;
    /// Open or create a workspace or group database.
    fn open_db(&self, path: &Path, options: Options) -> driply_core::Result<Db>;
    /// Copy the read snapshot `snap` into a new database file `dest`, under the
    /// encryption in `options` (core change C2: writers may go on meanwhile; the copy is
    /// exactly what `snap` sees). `dest` must not exist.
    fn backup_snapshot(&self, snap: &Snapshot, dest: &Path, options: &Options) -> io::Result<()>;
    /// Open or create the redb file that holds the Raft log.
    fn open_log(&self, path: &Path) -> io::Result<redb::Database>;
}

/// The real filesystem.
#[derive(Debug, Default, Clone, Copy)]
pub struct OsFs;

struct OsWriter(io::BufWriter<std::fs::File>);

impl Write for OsWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl VfsWriter for OsWriter {
    fn sync_all(&mut self) -> io::Result<()> {
        self.0.flush()?;
        self.0.get_ref().sync_all()
    }
}

/// Create a new owner-only file, removing whatever was at `path`.
fn create_owner_only(path: &Path) -> io::Result<std::fs::File> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    driply_storage::owner_only::create_new(path)
}

impl Vfs for OsFs {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        std::fs::create_dir_all(dir)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<(String, bool)>> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            out.push((entry.file_name().to_string_lossy().into_owned(), entry.file_type()?.is_dir()));
        }
        out.sort();
        Ok(out)
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        std::fs::remove_dir_all(dir)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        // Linux and macOS: fsync on the directory makes its entries durable. Windows has no
        // portable way to do this from the standard library; NTFS journals directory
        // changes itself. Each filesystem N3 allows still needs its own crash drill.
        #[cfg(unix)]
        {
            std::fs::File::open(dir)?.sync_all()
        }
        #[cfg(not(unix))]
        {
            let _ = dir;
            Ok(())
        }
    }

    fn read_file(&self, path: &Path) -> io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>> {
        Ok(Box::new(io::BufReader::new(std::fs::File::open(path)?)))
    }

    fn create(&self, path: &Path) -> io::Result<Box<dyn VfsWriter>> {
        Ok(Box::new(OsWriter(io::BufWriter::new(create_owner_only(path)?))))
    }

    fn len(&self, path: &Path) -> io::Result<u64> {
        Ok(std::fs::metadata(path)?.len())
    }

    fn open_db(&self, path: &Path, options: Options) -> driply_core::Result<Db> {
        Db::open(path, options)
    }

    fn backup_snapshot(&self, snap: &Snapshot, dest: &Path, options: &Options) -> io::Result<()> {
        // Core builds the copy under `<dest>.partial`, syncs it and renames it into place.
        snap.backup_with(dest, options.encryption.clone()).map(|_| ()).map_err(crate::at_rest::storage_err)
    }

    fn open_log(&self, path: &Path) -> io::Result<redb::Database> {
        if !path.exists() {
            // redb initializes an empty file; creating it first makes it owner-only.
            drop(create_owner_only(path)?);
        }
        redb::Database::builder().create(path).map_err(crate::io_err)
    }
}
