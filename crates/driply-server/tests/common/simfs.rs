//! A simulated disk for one node: files and directories in memory, with what is durable
//! kept apart from what the operating system would show.
//!
//! The model, the same worst case as `driply-storage/tests/power_loss.rs`, extended to
//! directories:
//! - A file write reaches what reads see at once, and the durable copy only at the next
//!   sync of that file. After a power cut, each write made since the last sync is kept
//!   whole, dropped, or torn at 512-byte sector boundaries, independently.
//! - A create, rename or removal (a "directory change") is durable only after
//!   `sync_dir`. Directory changes survive a power cut as a PREFIX, in the order they
//!   were made (a journaling filesystem's guarantee). `sync_dir(d)` makes durable every
//!   change up to the last one that touched `d`.
//! - Every mutating operation is counted. With `crash_at = n`, operation `n` and every
//!   later one fail with "power is off" and change nothing.
//!
//! Workspace databases and the Raft log are redb on top of this disk, through redb's
//! `StorageBackend` trait, so their syncs are the ones redb really makes.

#![allow(dead_code)]

use driply_core::{Db, Options, Snapshot};
use driply_server::vfs::{Vfs, VfsWriter};
use driply_storage::{BackendOptions, RedbBackend};
use redb::{BackendError, StorageBackend};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

const SECTOR: usize = 512;

#[derive(Clone, Debug)]
enum Pending {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

#[derive(Clone, Debug, Default)]
struct FileData {
    view: Vec<u8>,
    durable: Vec<u8>,
    pending: Vec<Pending>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Node {
    Dir,
    File(u64),
}

#[derive(Clone, Debug)]
enum MetaOp {
    Mkdir(String),
    Create(String, u64),
    Remove(String),
    RemoveTree(String),
    Rename(String, String),
}

impl MetaOp {
    fn touches(&self, dir: &str) -> bool {
        let parent = |p: &str| p.rsplit_once('/').map(|(d, _)| d.to_string()).unwrap_or_default();
        match self {
            MetaOp::Mkdir(p) | MetaOp::Create(p, _) | MetaOp::Remove(p) | MetaOp::RemoveTree(p) => parent(p) == dir,
            MetaOp::Rename(a, b) => parent(a) == dir || parent(b) == dir,
        }
    }
}

#[derive(Default)]
struct State {
    files: BTreeMap<u64, FileData>,
    next_id: u64,
    view: BTreeMap<String, Node>,
    durable: BTreeMap<String, Node>,
    meta_pending: Vec<MetaOp>,
    ops: u64,
    crash_at: Option<u64>,
    dead: bool,
}

fn apply_meta(ns: &mut BTreeMap<String, Node>, op: &MetaOp) {
    let under = |root: &str, k: &str| k == root || k.starts_with(&format!("{root}/"));
    match op {
        MetaOp::Mkdir(p) => {
            let mut acc = String::new();
            for part in p.split('/') {
                if !acc.is_empty() {
                    acc.push('/');
                }
                acc.push_str(part);
                ns.entry(acc.clone()).or_insert(Node::Dir);
            }
        }
        MetaOp::Create(p, id) => {
            ns.insert(p.clone(), Node::File(*id));
        }
        MetaOp::Remove(p) => {
            ns.remove(p);
        }
        MetaOp::RemoveTree(p) => ns.retain(|k, _| !under(p, k)),
        MetaOp::Rename(from, to) => {
            let moved: Vec<(String, Node)> =
                ns.iter().filter(|(k, _)| under(from, k)).map(|(k, v)| (k.clone(), v.clone())).collect();
            if moved.is_empty() {
                return;
            }
            ns.retain(|k, _| !under(to, k) && !under(from, k));
            for (k, v) in moved {
                ns.insert(format!("{to}{}", &k[from.len()..]), v);
            }
        }
    }
}

fn key(path: &Path) -> String {
    let mut out = String::new();
    for c in path.components() {
        let s = c.as_os_str().to_string_lossy();
        if s == "\\" || s == "/" {
            continue;
        }
        if !out.is_empty() {
            out.push('/');
        }
        out.push_str(&s);
    }
    out
}

fn off() -> io::Error {
    io::Error::other("power is off")
}

/// What survives a power cut.
#[derive(Clone, Copy, Debug)]
pub enum Survivors {
    /// Nothing unsynced survived.
    None,
    /// Everything written survived.
    All,
    /// A random choice: a prefix of directory changes, each unsynced write whole, dropped or torn.
    Random(u64),
}

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn apply_write(img: &mut Vec<u8>, at: usize, data: &[u8]) {
    if at + data.len() > img.len() {
        img.resize(at + data.len(), 0);
    }
    img[at..at + data.len()].copy_from_slice(data);
}

/// One node's simulated disk. Cloning shares the disk.
#[derive(Clone, Default)]
pub struct SimFs(Arc<Mutex<State>>);

impl SimFs {
    pub fn new() -> SimFs {
        SimFs::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Cut the power just before mutating operation `n` (counted from 0 from now on... from the
    /// start of this disk's life).
    pub fn crash_at(&self, n: u64) {
        self.lock().crash_at = Some(n);
    }

    /// Cut the power now.
    pub fn power_off(&self) {
        self.lock().dead = true;
    }

    pub fn ops(&self) -> u64 {
        self.lock().ops
    }

    pub fn dead(&self) -> bool {
        self.lock().dead
    }

    /// The disk as it could be found after the power failed: a new, powered disk.
    /// The old one stays dead, so handles still open on it fail.
    pub fn after_power_loss(&self, survivors: Survivors) -> SimFs {
        let mut s = self.lock();
        s.dead = true;
        let mut rng = Rng::new(match survivors {
            Survivors::Random(seed) => seed,
            _ => 1,
        });
        let mut ns = s.durable.clone();
        let keep = match survivors {
            Survivors::None => 0,
            Survivors::All => s.meta_pending.len(),
            Survivors::Random(_) => rng.below(s.meta_pending.len() + 1),
        };
        for op in &s.meta_pending[..keep] {
            apply_meta(&mut ns, op);
        }
        let mut files = BTreeMap::new();
        for node in ns.values() {
            let Node::File(id) = node else { continue };
            if files.contains_key(id) {
                continue;
            }
            let f = &s.files[id];
            let mut img = f.durable.clone();
            for p in &f.pending {
                let fate = match survivors {
                    Survivors::None => 0,
                    Survivors::All => 1,
                    Survivors::Random(_) => [0, 0, 1, 1, 1, 2][rng.below(6)],
                };
                match (p, fate) {
                    (_, 0) => {}
                    (Pending::SetLen(len), _) => img.resize(*len as usize, 0),
                    (Pending::Write(off, data), 1) => apply_write(&mut img, *off as usize, data),
                    (Pending::Write(off, data), _) => {
                        let (start, end) = (*off as usize, *off as usize + data.len());
                        let mut pos = start;
                        while pos < end {
                            let next = ((pos / SECTOR) + 1) * SECTOR;
                            let upto = next.min(end);
                            if rng.below(2) == 0 {
                                apply_write(&mut img, pos, &data[pos - start..upto - start]);
                            }
                            pos = upto;
                        }
                    }
                }
            }
            files.insert(*id, FileData { view: img.clone(), durable: img, pending: Vec::new() });
        }
        SimFs(Arc::new(Mutex::new(State {
            files,
            next_id: s.next_id,
            view: ns.clone(),
            durable: ns,
            meta_pending: Vec::new(),
            ops: 0,
            crash_at: None,
            dead: false,
        })))
    }

    /// Every path and the size of every file, as it reads now. For test messages.
    pub fn listing(&self) -> Vec<String> {
        let s = self.lock();
        s.view
            .iter()
            .map(|(k, n)| match n {
                Node::Dir => format!("{k}/"),
                Node::File(id) => format!("{k} ({} bytes)", s.files[id].view.len()),
            })
            .collect()
    }

    /// Count the operation, or report that the power is off (or goes off now).
    fn alive(s: &mut State) -> io::Result<()> {
        if s.dead {
            return Err(off());
        }
        if s.crash_at == Some(s.ops) {
            s.dead = true;
            return Err(off());
        }
        s.ops += 1;
        Ok(())
    }

    fn meta(s: &mut State, op: MetaOp) {
        apply_meta(&mut s.view, &op);
        s.meta_pending.push(op);
    }

    fn file_id(&self, path: &Path) -> io::Result<u64> {
        match self.lock().view.get(&key(path)) {
            Some(Node::File(id)) => Ok(*id),
            Some(Node::Dir) => Err(io::Error::other("is a directory")),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    /// Create (or replace) a file and return its ID.
    fn new_file(&self, path: &Path) -> io::Result<u64> {
        let mut s = self.lock();
        let k = key(path);
        if let Some((parent, _)) = k.rsplit_once('/') {
            if s.view.get(parent) != Some(&Node::Dir) {
                return Err(io::Error::new(io::ErrorKind::NotFound, format!("no directory {parent}")));
            }
        }
        SimFs::alive(&mut s)?;
        let id = s.next_id;
        s.next_id += 1;
        s.files.insert(id, FileData::default());
        SimFs::meta(&mut s, MetaOp::Create(k, id));
        Ok(id)
    }

    fn write_at(&self, id: u64, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut s = self.lock();
        SimFs::alive(&mut s)?;
        let f = s.files.get_mut(&id).expect("open file exists");
        apply_write(&mut f.view, offset as usize, data);
        f.pending.push(Pending::Write(offset, data.to_vec()));
        Ok(())
    }

    fn set_len(&self, id: u64, len: u64) -> io::Result<()> {
        let mut s = self.lock();
        SimFs::alive(&mut s)?;
        let f = s.files.get_mut(&id).expect("open file exists");
        f.view.resize(len as usize, 0);
        f.pending.push(Pending::SetLen(len));
        Ok(())
    }

    fn sync_file(&self, id: u64) -> io::Result<()> {
        let mut s = self.lock();
        SimFs::alive(&mut s)?;
        let f = s.files.get_mut(&id).expect("open file exists");
        f.durable = f.view.clone();
        f.pending.clear();
        Ok(())
    }

    fn file_len(&self, id: u64) -> u64 {
        self.lock().files[&id].view.len() as u64
    }

    fn read_at(&self, id: u64, offset: u64, out: &mut [u8]) -> io::Result<()> {
        let s = self.lock();
        let f = &s.files[&id];
        let (start, end) = (offset as usize, offset as usize + out.len());
        if end > f.view.len() {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        out.copy_from_slice(&f.view[start..end]);
        Ok(())
    }

    /// A redb file on this disk, creating it if missing.
    fn redb_file(&self, path: &Path, create: bool) -> io::Result<SimRedbFile> {
        let id = match self.file_id(path) {
            Ok(id) => id,
            Err(e) if e.kind() == io::ErrorKind::NotFound && create => self.new_file(path)?,
            Err(e) => return Err(e),
        };
        Ok(SimRedbFile { fs: self.clone(), id })
    }
}

/// A file on the simulated disk, as redb sees it.
#[derive(Debug)]
pub struct SimRedbFile {
    fs: SimFs,
    id: u64,
}

impl std::fmt::Debug for SimFs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SimFs")
    }
}

fn backend_err(e: io::Error) -> BackendError {
    BackendError::Io(e)
}

impl StorageBackend for SimRedbFile {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.fs.file_len(self.id))
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.fs.read_at(self.id, offset, out).map_err(backend_err)
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.fs.set_len(self.id, len).map_err(backend_err)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        self.fs.sync_file(self.id).map_err(backend_err)
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.fs.write_at(self.id, offset, data).map_err(backend_err)
    }
}

struct SimWriter {
    fs: SimFs,
    id: u64,
    pos: u64,
    buf: Vec<u8>,
}

impl SimWriter {
    fn flush_buf(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let buf = std::mem::take(&mut self.buf);
            self.fs.write_at(self.id, self.pos, &buf)?;
            self.pos += buf.len() as u64;
        }
        Ok(())
    }
}

impl Write for SimWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        if self.buf.len() >= 64 * 1024 {
            self.flush_buf()?;
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.flush_buf()
    }
}

impl VfsWriter for SimWriter {
    fn sync_all(&mut self) -> io::Result<()> {
        self.flush_buf()?;
        self.fs.sync_file(self.id)
    }
}

impl Drop for SimWriter {
    fn drop(&mut self) {
        let _ = self.flush_buf();
    }
}

impl Vfs for SimFs {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        let mut s = self.lock();
        let k = key(dir);
        if s.view.get(&k) == Some(&Node::Dir) {
            return Ok(());
        }
        SimFs::alive(&mut s)?;
        SimFs::meta(&mut s, MetaOp::Mkdir(k));
        Ok(())
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<(String, bool)>> {
        let s = self.lock();
        let k = key(dir);
        if s.view.get(&k) != Some(&Node::Dir) {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        let prefix = format!("{k}/");
        Ok(s.view
            .iter()
            .filter_map(|(p, n)| {
                let rest = p.strip_prefix(&prefix)?;
                (!rest.contains('/')).then(|| (rest.to_string(), *n == Node::Dir))
            })
            .collect())
    }

    fn exists(&self, path: &Path) -> bool {
        self.lock().view.contains_key(&key(path))
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut s = self.lock();
        let k = key(path);
        match s.view.get(&k) {
            Some(Node::File(_)) => {}
            Some(Node::Dir) => return Err(io::Error::other("is a directory")),
            None => return Err(io::Error::from(io::ErrorKind::NotFound)),
        }
        SimFs::alive(&mut s)?;
        SimFs::meta(&mut s, MetaOp::Remove(k));
        Ok(())
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        let mut s = self.lock();
        let k = key(dir);
        if !s.view.contains_key(&k) {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        SimFs::alive(&mut s)?;
        SimFs::meta(&mut s, MetaOp::RemoveTree(k));
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut s = self.lock();
        let (a, b) = (key(from), key(to));
        if !s.view.contains_key(&a) {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        SimFs::alive(&mut s)?;
        SimFs::meta(&mut s, MetaOp::Rename(a, b));
        Ok(())
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let mut s = self.lock();
        SimFs::alive(&mut s)?;
        let k = key(dir);
        if let Some(last) = s.meta_pending.iter().rposition(|op| op.touches(&k)) {
            let flushed: Vec<MetaOp> = s.meta_pending.drain(..=last).collect();
            for op in &flushed {
                apply_meta(&mut s.durable, op);
            }
        }
        Ok(())
    }

    fn read_file(&self, path: &Path) -> io::Result<Vec<u8>> {
        let id = self.file_id(path)?;
        Ok(self.lock().files[&id].view.clone())
    }

    fn open_read(&self, path: &Path) -> io::Result<Box<dyn Read + Send>> {
        Ok(Box::new(io::Cursor::new(self.read_file(path)?)))
    }

    fn create(&self, path: &Path) -> io::Result<Box<dyn VfsWriter>> {
        let id = self.new_file(path)?;
        Ok(Box::new(SimWriter { fs: self.clone(), id, pos: 0, buf: Vec::new() }))
    }

    fn len(&self, path: &Path) -> io::Result<u64> {
        let id = self.file_id(path)?;
        Ok(self.file_len(id))
    }

    fn open_db(&self, path: &Path, options: Options) -> driply_core::Result<Db> {
        let file = self.redb_file(path, options.create)?;
        let db =
            redb::Database::builder().create_with_backend(file).map_err(|e| driply_core::Error::Io(e.to_string()))?;
        let backend_options =
            BackendOptions { durability: options.durability, owner_only: false, ..BackendOptions::default() };
        let backend = RedbBackend::from_database(db, path.to_path_buf(), backend_options)?;
        let backend = driply_storage::wrap_with_encryption(Box::new(backend), options.encryption.as_ref())?;
        Db::with_backend(backend, &options)
    }

    fn backup_snapshot(&self, snap: &Snapshot, dest: &Path, options: &Options) -> io::Result<()> {
        // What core's `Snapshot::backup` does, onto this disk: every pair the read
        // snapshot sees, copied into a new database (a new data key under the same
        // key-encryption key), committed (synced) in one transaction. Apply may have gone
        // on since the snapshot was taken; the copy is still of that one point in time.
        if self.exists(dest) {
            return Err(io::Error::other("backup target exists"));
        }
        let err = |e: driply_core::Error| io::Error::other(e.to_string());
        let file = self.redb_file(dest, true)?;
        let db = redb::Database::builder().create_with_backend(file).map_err(|e| io::Error::other(e.to_string()))?;
        let backend_options = BackendOptions { owner_only: false, ..BackendOptions::default() };
        let backend = RedbBackend::from_database(db, dest.to_path_buf(), backend_options).map_err(err)?;
        let backend =
            driply_storage::wrap_with_encryption(Box::new(backend), options.encryption.as_ref()).map_err(err)?;
        let mut out = backend.write().map_err(err)?;
        let kv = driply_core::Read::kv(snap);
        let (mut start, end) = (vec![0u8], vec![0xFFu8]);
        loop {
            let page = kv.scan(&start, &end, 1000, false).map_err(err)?;
            for (k, v) in &page {
                out.put(k, v).map_err(err)?;
            }
            match page.last() {
                Some((k, _)) if page.len() == 1000 => {
                    start = k.clone();
                    start.push(0);
                }
                _ => break,
            }
        }
        out.commit().map_err(err)
    }

    fn open_log(&self, path: &Path) -> io::Result<redb::Database> {
        let file = self.redb_file(path, true)?;
        redb::Database::builder().create_with_backend(file).map_err(|e| io::Error::other(e.to_string()))
    }
}
