//! driply-core: catalog, transactions, records, event streams and agent state.
//!
//! Concurrency model (DRIP-003): any number of snapshot readers, one writer per
//! workspace database. Everything a caller does inside one [`WriteTxn`] commits
//! atomically, so "persist outcome, checkpoint and event together" is simply
//! several calls on the same transaction.
//!
//! No network, model or search dependency lives here.

#![forbid(unsafe_code)]

mod compress;
mod events;
mod feed;
mod index;
mod migrate;
mod snapshot;
mod state;

#[doc(hidden)]
pub use compress::fuzzing as compress_fuzzing;
pub use compress::{
    Compression, CompressionStats, RewriteReport, COMPRESSION_SUPPORTED, FEATURE_COMPRESSION, MAX_UNPACKED_BYTES,
    MIN_SHARE_BYTES,
};
pub use driply_storage::{owner_only, BackendKind, Durability, Encryption, KdfParams, KeySource, Secret};
pub use driply_types::{Error, Result, Value};
pub use events::{Appended, Event, StreamRead};
pub use feed::{
    Change, DatabaseId, FeedBatch, FeedCommit, FeedConsumer, FeedPosition, FeedRead, FeedRetention, FeedStatus,
    FEATURE_CHANGE_FEED,
};
pub use index::{
    indexed_value, DropProgress, IndexAnalysis, IndexCheck, IndexCounters, IndexEntry, IndexHandle, IndexInfo,
    IndexKind, IndexOp, IndexOptions, IndexRange, IndexRead, IndexState, IndexStats, ANALYSIS_BOUNDS,
    FEATURE_INDEX_STATISTICS, FEATURE_SECONDARY_INDEXES, INDEX_KINDS, INDEX_VALUE_PREFIX_BYTES,
    MAX_INDEXES_PER_COLLECTION, MAX_INDEX_FIELDS,
};
pub use migrate::{MigrationPlan, MigrationPolicy, MigrationStep};
pub use snapshot::{ReaderInfo, Snapshot};
pub use state::{Checkpoint, StateRead, Task, TaskStatus};

use driply_storage::{detect, open_backend, Backend, BackendOptions, Detected, KvRead, KvWrite};
use driply_types::{prefix_end, tag, validate_id, validate_name, KeyBuf};
use std::collections::HashMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// On-disk logical format written by this build. Other versions are rejected.
pub const FORMAT_VERSION: u64 = 1;
/// Feature-flag bits this build understands. Bit 0: the file declares secondary indexes
/// (ADR 0006). Bit 1: the file keeps a change feed (ADR 0011). Bit 3: the file has
/// compressed or shared record values (ADR 0014), known only to builds with the
/// `compression` cargo feature. Bit 4: an index has several fields or keeps statistics
/// (ADR 0015). A build that does not know a set bit refuses the file.
pub const KNOWN_FEATURE_FLAGS: u64 = FEATURE_SECONDARY_INDEXES
    | FEATURE_CHANGE_FEED
    | FEATURE_INDEX_STATISTICS
    | if COMPRESSION_SUPPORTED { FEATURE_COMPRESSION } else { 0 };
/// Hard cap on rows returned by a single scan call.
pub const MAX_SCAN_LIMIT: usize = 10_000;

/// Milliseconds since the Unix epoch. Core never reads the clock itself: every
/// time-dependent operation takes `now_ms` so behaviour is reproducible.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct Options {
    /// Create the database if missing.
    pub create: bool,
    /// Workspace this handle is allowed to open. `None` accepts whatever the file
    /// holds (new files get workspace 1). A mismatch is `Unauthorized`.
    pub workspace: Option<u64>,
    /// Logical storage quota in bytes (keys + stored values of records, events and
    /// agent state). Writes that would exceed it fail with `QuotaExhausted`.
    pub quota_bytes: Option<u64>,
    /// Storage engine for a new database. An existing file is always opened with
    /// the engine that wrote it, whatever this says.
    pub backend: BackendKind,
    pub cache_bytes: usize,
    pub max_pending_writers: usize,
    pub durability: Durability,
    /// Largest the file may grow; only LMDB uses it (its memory-map size).
    pub max_size_bytes: u64,
    /// Encrypt values at rest (ADR 0003). A new database is created encrypted when
    /// this is set; an existing encrypted database needs it to open; an existing
    /// plaintext database is refused rather than silently treated as encrypted.
    pub encryption: Option<Encryption>,
    /// Verify every page of the file on open (redb only). See
    /// `driply_storage::BackendOptions::verify_on_open`.
    pub verify_on_open: bool,
    /// Create new files (the database, its engine sidecar files, backups and the
    /// backup's temporary `.partial` file) readable and writable by their owner only.
    /// Existing files are never changed. Default on. See
    /// `driply_storage::BackendOptions::owner_only` and docs/threat-model.md T31.
    pub owner_only: bool,
    /// Most [`Snapshot`]s that may be open at once on this handle (ADR 0011).
    pub max_snapshots: usize,
    /// Longest lifetime a [`Snapshot`] may ask for (ADR 0011).
    pub max_snapshot_ttl: Duration,
}

impl Default for Options {
    fn default() -> Self {
        let b = BackendOptions::default();
        Options {
            create: true,
            workspace: None,
            quota_bytes: None,
            backend: BackendKind::Redb,
            cache_bytes: b.cache_bytes,
            max_pending_writers: b.max_pending_writers,
            durability: b.durability,
            max_size_bytes: b.max_size_bytes,
            encryption: None,
            verify_on_open: b.verify_on_open,
            owner_only: b.owner_only,
            max_snapshots: 64,
            max_snapshot_ttl: Duration::from_secs(600),
        }
    }
}

/// A stored record: caller-chosen ID, monotonically increasing version, document value.
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub id: String,
    pub version: u64,
    pub value: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Info {
    pub format_version: u64,
    pub backend: String,
    pub workspace: u64,
    pub catalog_version: u64,
    pub logical_bytes: u64,
    pub disk_bytes: u64,
    /// Whether stored values are encrypted at rest.
    pub encrypted: bool,
    pub collections: Vec<String>,
    pub streams: Vec<String>,
}

/// Remembers which catalog ID a collection or stream name has. Only names found in a
/// committed snapshot are stored, and a name's ID never changes or goes away (the
/// catalog only grows), so an entry cannot become wrong. A name that is not found is
/// never stored, because it may be created a moment later.
///
/// Why it exists: every record read first looks the name up, and with encryption on
/// that lookup is a decryption (ADR 0003). The cache removes it from repeat reads.
#[doc(hidden)]
#[derive(Default)]
pub struct NameCache(RwLock<HashMap<Vec<u8>, u32>>);

impl NameCache {
    /// Enough for any realistic catalog; past it, lookups simply go to storage.
    const MAX_ENTRIES: usize = 4096;

    fn get(&self, key: &[u8]) -> Option<u32> {
        self.0.read().ok()?.get(key).copied()
    }

    fn remember(&self, key: Vec<u8>, id: u32) {
        if let Ok(mut map) = self.0.write() {
            if map.len() < Self::MAX_ENTRIES {
                map.insert(key, id);
            }
        }
    }
}

pub struct Db {
    names: Arc<NameCache>,
    codecs: Arc<compress::CodecCache>,
    /// Declared before `backend`, so it is dropped first: it closes every snapshot, which
    /// the engine needs before it can close.
    readers: snapshot::Readers,
    backend: Box<dyn Backend>,
    workspace: u64,
    quota: Option<u64>,
    options: Options,
}

/// Key of a catalog metadata entry. Public so tooling and tests can inspect it.
pub fn meta_key(name: &str) -> Vec<u8> {
    let mut k = vec![tag::META];
    k.extend_from_slice(name.as_bytes());
    k
}

fn read_u64(kv: &dyn KvRead, key: &[u8]) -> Result<Option<u64>> {
    match kv.get(key)? {
        None => Ok(None),
        Some(b) => {
            let arr: [u8; 8] = b.as_slice().try_into().map_err(|_| Error::corrupt("counter is not 8 bytes"))?;
            Ok(Some(u64::from_be_bytes(arr)))
        }
    }
}

fn write_u64(kv: &mut dyn KvWrite, key: &[u8], n: u64) -> Result<()> {
    kv.put(key, &n.to_be_bytes())
}

impl Db {
    /// Open (or create) a workspace database.
    ///
    /// An existing file is opened with the backend that wrote it, detected from
    /// its header; a missing or empty file is created with `options.backend`. A
    /// file no backend recognises is refused with `Corruption` and left untouched.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Db> {
        let path = path.as_ref();
        let kind = match detect(path)? {
            Detected::Missing => options.backend,
            Detected::Backend(kind) => kind,
            Detected::Unknown => {
                return Err(Error::corrupt(format!(
                    "{} is not a database any compiled-in backend recognises",
                    path.display()
                )))
            }
        };
        let backend = open_backend(kind, path, Self::backend_options(&options, options.create))?;
        Db::with_backend(backend, &options)
    }

    fn backend_options(options: &Options, create: bool) -> BackendOptions {
        BackendOptions {
            create,
            cache_bytes: options.cache_bytes,
            max_pending_writers: options.max_pending_writers,
            durability: options.durability,
            max_size_bytes: options.max_size_bytes,
            encryption: options.encryption.clone(),
            verify_on_open: options.verify_on_open,
            owner_only: options.owner_only,
        }
    }

    /// The storage engine holding this database.
    pub fn backend_kind(&self) -> BackendKind {
        self.backend.kind()
    }

    /// Change the key or passphrase of an encrypted database. Only the small key
    /// header is rewritten, so this is instant whatever the size.
    ///
    /// This is NOT revocation. The data key that actually seals the values stays the
    /// same, so anyone who kept the old key together with an old copy of the file's
    /// header (any earlier backup of the file will do) can still unwrap that data key
    /// and read the current data. To cut off a key that may have leaked, make a copy
    /// with [`Db::backup_with`], which creates a new data key, and retire the old file.
    pub fn rekey(&mut self, new: Encryption) -> Result<()> {
        self.backend.rekey(&new)?;
        self.options.encryption = Some(new);
        Ok(())
    }

    /// Open (or create) a database, migrating an older format when `migrate` allows it.
    /// EXPERIMENTAL (ADR 0004). If a migration is needed and `backup_to` is set, a
    /// logical copy (same encryption) is written there first; a failed backup stops
    /// the migration before anything changes. A newer file is always refused untouched.
    pub fn open_migrating(
        path: impl AsRef<Path>,
        options: Options,
        plan: &MigrationPlan,
        migrate: MigrationPolicy,
        backup_to: Option<&Path>,
    ) -> Result<Db> {
        let path = path.as_ref();
        let kind = match detect(path)? {
            Detected::Missing => options.backend,
            Detected::Backend(kind) => kind,
            Detected::Unknown => {
                return Err(Error::corrupt(format!(
                    "{} is not a database any compiled-in backend recognises",
                    path.display()
                )))
            }
        };
        let backend = open_backend(kind, path, Self::backend_options(&options, options.create))?;
        let backend = match backup_to {
            // `check` refuses (newer, too old, wrong workspace) before any copy is made.
            Some(dest) if migrate::check(&*backend, plan, migrate, options.workspace)?.is_some() => {
                let snap = backend.read()?;
                backup_from(
                    &*snap,
                    backend.kind(),
                    backend.is_encrypted(),
                    0,
                    &options,
                    dest,
                    options.encryption.clone(),
                )?;
                drop(snap);
                backend
            }
            _ => backend,
        };
        Db::with_backend_migrating(backend, &options, plan, migrate)
    }

    /// Open on any storage adapter. Validates or initializes the catalog. Refuses any
    /// version other than `FORMAT_VERSION`.
    pub fn with_backend(backend: Box<dyn Backend>, options: &Options) -> Result<Db> {
        Db::with_backend_migrating(backend, options, &MigrationPlan::current(), MigrationPolicy::Refuse)
    }

    /// Like [`Db::with_backend`] with a caller-supplied plan and policy. EXPERIMENTAL
    /// (ADR 0004); exists so tests can use a fake plan.
    pub fn with_backend_migrating(
        backend: Box<dyn Backend>,
        options: &Options,
        plan: &MigrationPlan,
        migrate: MigrationPolicy,
    ) -> Result<Db> {
        migrate::run(&*backend, plan, migrate, options.workspace)?;
        let target = plan.target();
        let workspace;
        {
            let mut kv = backend.write()?;
            match read_u64(&*kv, &meta_key("format_version"))? {
                None => {
                    workspace = options.workspace.unwrap_or(1);
                    write_u64(&mut *kv, &meta_key("format_version"), target)?;
                    write_u64(&mut *kv, &meta_key("feature_flags"), 0)?;
                    write_u64(&mut *kv, &meta_key("migration_state"), 0)?;
                    write_u64(&mut *kv, &meta_key("workspace"), workspace)?;
                    write_u64(&mut *kv, &meta_key("catalog_version"), 1)?;
                    kv.put(&meta_key("backend"), backend.id().as_bytes())?;
                    kv.commit()?;
                }
                Some(found) => {
                    if found != target {
                        return Err(Error::invalid(format!(
                            "database format version {found} is not supported (this build reads {target})"
                        )));
                    }
                    let flags = read_u64(&*kv, &meta_key("feature_flags"))?.unwrap_or(0);
                    if flags & FEATURE_COMPRESSION != 0 && !COMPRESSION_SUPPORTED {
                        return Err(Error::invalid(
                            "database uses compression (feature flag bit 3, ADR 0014), and this build was compiled \
                             without it (cargo feature `compression` of driply-core)",
                        ));
                    }
                    if flags & !KNOWN_FEATURE_FLAGS != 0 {
                        return Err(Error::invalid(format!(
                            "database uses unknown feature flags {:#x}",
                            flags & !KNOWN_FEATURE_FLAGS
                        )));
                    }
                    if read_u64(&*kv, &meta_key("migration_state"))?.unwrap_or(0) != 0 {
                        return Err(Error::invalid(
                            "database has an unfinished migration; this build cannot resume it",
                        ));
                    }
                    let recorded = kv.get(&meta_key("backend"))?.unwrap_or_default();
                    if recorded != backend.id().as_bytes() {
                        return Err(Error::corrupt(format!(
                            "catalog says backend {:?} but the file is {}",
                            String::from_utf8_lossy(&recorded),
                            backend.id()
                        )));
                    }
                    workspace = read_u64(&*kv, &meta_key("workspace"))?
                        .ok_or_else(|| Error::corrupt("catalog has no workspace id"))?;
                    if let Some(want) = options.workspace {
                        if want != workspace {
                            return Err(Error::Unauthorized(format!(
                                "database belongs to workspace {workspace}, not {want}"
                            )));
                        }
                    }
                }
            }
        }
        Ok(Db {
            names: Arc::default(),
            codecs: Arc::default(),
            readers: snapshot::Readers::default(),
            backend,
            workspace,
            quota: options.quota_bytes,
            options: options.clone(),
        })
    }

    pub fn workspace(&self) -> u64 {
        self.workspace
    }

    /// Snapshot read transaction. Keep it short: an open reader makes the engine keep old
    /// data. For a view that must outlive the call, use [`Db::snapshot`].
    pub fn read(&self) -> Result<ReadTxn<'_>> {
        let guard = self.readers.txn();
        Ok(ReadTxn {
            kv: self.backend.read()?,
            ws: self.workspace,
            names: Some(&self.names),
            codecs: Some(&self.codecs),
            _guard: Some(guard),
        })
    }

    /// The single write transaction. Blocks while another writer is active.
    pub fn write(&self) -> Result<WriteTxn<'_>> {
        self.readers.reap();
        Ok(WriteTxn {
            kv: self.backend.write()?,
            ws: self.workspace,
            quota: self.quota,
            used: None,
            delta: 0,
            encrypted: self.backend.is_encrypted(),
            flags: None,
            index_defs: HashMap::new(),
            index_counters: HashMap::new(),
            feed_changes: Vec::new(),
            feed_slots: HashMap::new(),
            compression: HashMap::new(),
            codecs: &self.codecs,
            dicts: Default::default(),
        })
    }

    /// Run `f` on a snapshot.
    pub fn view<T>(&self, f: impl FnOnce(&ReadTxn<'_>) -> Result<T>) -> Result<T> {
        f(&self.read()?)
    }

    /// Run `f` in a write transaction; commit if it returns `Ok`, discard otherwise.
    pub fn update<T>(&self, f: impl FnOnce(&mut WriteTxn<'_>) -> Result<T>) -> Result<T> {
        let mut txn = self.write()?;
        let out = f(&mut txn)?;
        txn.commit()?;
        Ok(out)
    }

    pub fn get(&self, collection: &str, id: &str) -> Result<Option<Record>> {
        self.read()?.get(collection, id)
    }
    pub fn put(&self, collection: &str, id: &str, value: &Value) -> Result<u64> {
        self.update(|t| t.put(collection, id, value))
    }
    pub fn delete(&self, collection: &str, id: &str) -> Result<bool> {
        self.update(|t| t.delete(collection, id))
    }
    pub fn checkpoint(&self, agent: &str, expected_version: u64, payload: &Value) -> Result<u64> {
        self.update(|t| t.checkpoint(agent, expected_version, payload))
    }
    pub fn append(&self, stream: &str, event_id: &str, payload: &Value) -> Result<Appended> {
        self.update(|t| t.append(stream, event_id, payload))
    }

    pub fn info(&self) -> Result<Info> {
        let r = self.read()?;
        let backend =
            r.kv.get(&meta_key("backend"))?.map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default();
        Ok(Info {
            format_version: read_u64(&*r.kv, &meta_key("format_version"))?.unwrap_or(0),
            backend,
            workspace: self.workspace,
            catalog_version: r.catalog_version()?,
            logical_bytes: read_u64(&*r.kv, &meta_key("used_bytes"))?.unwrap_or(0),
            disk_bytes: self.backend.disk_bytes()?,
            encrypted: self.backend.is_encrypted(),
            collections: r.collections()?,
            streams: r.streams()?,
        })
    }

    /// Copy one consistent snapshot into a new database file at `dest`.
    /// Writers may keep committing meanwhile; the copy reflects a single point in time.
    /// The copy is created owner-only unless this handle was opened with
    /// `Options::owner_only` off (docs/threat-model.md T31).
    /// Returns the number of key-value pairs copied.
    pub fn backup(&self, dest: impl AsRef<Path>) -> Result<u64> {
        self.backup_with(dest, self.options.encryption.clone())
    }

    /// Like [`Db::backup`], but the copy is protected by `encryption` whatever this
    /// database uses. This is how a plaintext database becomes an encrypted one
    /// (pass `Some`), and how a copy is made under a different key. Passing `None`
    /// from an encrypted database writes a PLAINTEXT copy: only do that on purpose.
    pub fn backup_with(&self, dest: impl AsRef<Path>, encryption: Option<Encryption>) -> Result<u64> {
        let snapshot = self.backend.read()?;
        backup_from(
            &*snapshot,
            self.backend.kind(),
            self.backend.is_encrypted(),
            self.workspace,
            &self.options,
            dest.as_ref(),
            encryption,
        )
    }
}

/// The body of `Db::backup_with` and `Snapshot::backup_with`: copy `snapshot` to `dest`.
pub(crate) fn backup_from(
    snapshot: &dyn KvRead,
    kind: BackendKind,
    source_encrypted: bool,
    ws: u64,
    options: &Options,
    dest: &Path,
    encryption: Option<Encryption>,
) -> Result<u64> {
    if dest.exists() {
        return Err(Error::invalid(format!("backup target already exists: {}", dest.display())));
    }
    // An index stores the indexed field's values inside storage keys, which encryption
    // does not cover (ADR 0006, threat model T34). Indexes made in a plaintext file were
    // never approved for that, so they are not carried into an encrypted copy.
    if encryption.is_some() && !source_encrypted && index::any_index(snapshot, ws)? {
        return Err(Error::invalid(
            "this plaintext database has secondary indexes, and an index keeps the indexed values readable \
                 in an encrypted file. Drop the indexes, make the encrypted copy, then create them again in the \
                 copy with the option that accepts this",
        ));
    }
    // Build the copy under a temporary name and move it into place only once it is
    // complete and closed. Writing straight to `dest` would leave a database that
    // opens fine but holds only part of the data after an error or a crash.
    let tmp = snapshot::partial_name(dest);
    let discard = |p: &Path| {
        let _ = std::fs::remove_file(p);
        for side in kind.sidecar_files(p) {
            let _ = std::fs::remove_file(side);
        }
    };
    discard(&tmp); // left by an earlier interrupted attempt
    let target_options = Options { encryption, ..options.clone() };
    let copied = match snapshot::copy_snapshot(snapshot, kind, &target_options, &tmp) {
        Ok(n) => n,
        Err(e) => {
            discard(&tmp);
            return Err(e);
        }
    };
    let finish = || -> Result<()> {
        // The backend is closed by now. Make the bytes durable before the name appears.
        std::fs::OpenOptions::new().write(true).open(&tmp)?.sync_all()?;
        for side in kind.sidecar_files(&tmp) {
            let _ = std::fs::remove_file(side); // lock files only; data lives in the main file
        }
        if dest.exists() {
            return Err(Error::invalid(format!("backup target already exists: {}", dest.display())));
        }
        std::fs::rename(&tmp, dest)?;
        Ok(())
    };
    if let Err(e) = finish() {
        discard(&tmp);
        return Err(e);
    }
    Ok(copied)
}

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

pub struct ReadTxn<'a> {
    kv: Box<dyn KvRead + 'a>,
    ws: u64,
    names: Option<&'a NameCache>,
    codecs: Option<&'a compress::CodecCache>,
    /// Lists this transaction in `Db::readers` while it is open.
    _guard: Option<snapshot::TxnGuard<'a>>,
}

pub struct WriteTxn<'a> {
    kv: Box<dyn KvWrite + 'a>,
    ws: u64,
    quota: Option<u64>,
    used: Option<u64>,
    delta: i64,
    encrypted: bool,
    /// The file's feature flags, read once per transaction when first needed.
    flags: Option<u64>,
    /// Index definitions per collection id, read once per transaction and collection.
    index_defs: HashMap<u32, Rc<Vec<index::IndexDef>>>,
    /// Index counters (ADR 0015) as this transaction last wrote them, by index id.
    index_counters: HashMap<u32, index::IndexCounters>,
    /// What this transaction changed, for the change feed (only when it is on).
    feed_changes: Vec<feed::Change>,
    /// Position in `feed_changes` of the change to each thing, so a later change replaces it.
    feed_slots: HashMap<(i64, String, String), usize>,
    /// Compression settings per collection id, read once per transaction (ADR 0014).
    compression: HashMap<u32, Option<Rc<Compression>>>,
    /// Dictionaries read by committed snapshots (looked up, never added to: see `CodecCache`).
    codecs: &'a compress::CodecCache,
    /// Dictionaries this transaction has read.
    dicts: std::cell::RefCell<HashMap<(u32, u32), Arc<compress::Dict>>>,
}

fn name_key(tag: u8, ws: u64, name: &str) -> Vec<u8> {
    KeyBuf::new(tag, ws).tail(name.as_bytes()).build()
}

fn record_key(ws: u64, collection: u32, id: &str) -> Vec<u8> {
    KeyBuf::new(tag::RECORD, ws).u32(collection).tail(id.as_bytes()).build()
}

fn decode_record<R: Read + ?Sized>(r: &R, cid: u32, id: String, stored: &[u8]) -> Result<Record> {
    let (version, payload) = compress::unpack(r, cid, stored)?;
    Ok(Record { id, version, value: Value::decode(&payload)? })
}

fn tail_string(key: &[u8], prefix_len: usize) -> Result<String> {
    String::from_utf8(key[prefix_len..].to_vec()).map_err(|_| Error::corrupt("key tail is not UTF-8"))
}

/// Read operations, available on both [`ReadTxn`] and [`WriteTxn`]
/// (a write transaction reads its own uncommitted writes).
pub trait Read {
    #[doc(hidden)]
    fn kv(&self) -> &dyn KvRead;
    fn workspace(&self) -> u64;

    /// Read transactions share the database's name cache. A write transaction has
    /// none: it may create names, and it must see its own uncommitted ones.
    #[doc(hidden)]
    fn name_cache(&self) -> Option<&NameCache> {
        None
    }

    /// A compression dictionary already read (ADR 0014). Read views look in the
    /// database's shared cache; a write transaction also in its own.
    #[doc(hidden)]
    fn dict_lookup(&self, _cid: u32, _id: u32) -> Option<Arc<compress::Dict>> {
        None
    }

    /// Remember a dictionary just read from storage by this view.
    #[doc(hidden)]
    fn dict_remember(&self, _cid: u32, _id: u32, _dict: Arc<compress::Dict>) {}

    /// How new values of `collection` are stored, if compression is on for it (ADR 0014).
    fn compression(&self, collection: &str) -> Result<Option<Compression>> {
        validate_name("collection", collection)?;
        if !compress::flag_set(self.kv())? {
            return Ok(None);
        }
        match self.lookup_name(tag::COLLECTION_NAME, collection)? {
            None => Ok(None),
            Some(cid) => compress::load_settings(self.kv(), self.workspace(), cid),
        }
    }

    /// How the records of `collection` are stored now: how many are compressed or shared,
    /// and their bytes before and after. Reads every record of the collection.
    fn compression_stats(&self, collection: &str) -> Result<CompressionStats> {
        validate_name("collection", collection)?;
        match self.lookup_name(tag::COLLECTION_NAME, collection)? {
            None => Ok(CompressionStats::default()),
            Some(cid) => compress::stats(self, cid),
        }
    }

    #[doc(hidden)]
    fn lookup_name(&self, tag: u8, name: &str) -> Result<Option<u32>> {
        let key = name_key(tag, self.workspace(), name);
        let cache = self.name_cache();
        if let Some(id) = cache.and_then(|c| c.get(&key)) {
            return Ok(Some(id));
        }
        match self.kv().get(&key)? {
            None => Ok(None),
            Some(b) => {
                let arr: [u8; 4] = b.as_slice().try_into().map_err(|_| Error::corrupt("bad catalog id"))?;
                let id = u32::from_be_bytes(arr);
                if let Some(c) = cache {
                    c.remember(key, id);
                }
                Ok(Some(id))
            }
        }
    }

    #[doc(hidden)]
    fn list_names(&self, tag: u8) -> Result<Vec<String>> {
        let prefix = KeyBuf::new(tag, self.workspace()).build();
        self.kv()
            .scan(&prefix, &prefix_end(&prefix), MAX_SCAN_LIMIT, false)?
            .into_iter()
            .map(|(k, _)| tail_string(&k, prefix.len()))
            .collect()
    }

    /// Bumped whenever a collection or stream is created. Cached plans key on it.
    fn catalog_version(&self) -> Result<u64> {
        Ok(read_u64(self.kv(), &meta_key("catalog_version"))?.unwrap_or(0))
    }

    fn collections(&self) -> Result<Vec<String>> {
        self.list_names(tag::COLLECTION_NAME)
    }

    fn streams(&self) -> Result<Vec<String>> {
        self.list_names(tag::STREAM_NAME)
    }

    fn collection_exists(&self, collection: &str) -> Result<bool> {
        Ok(self.lookup_name(tag::COLLECTION_NAME, collection)?.is_some())
    }

    fn get(&self, collection: &str, id: &str) -> Result<Option<Record>> {
        validate_name("collection", collection)?;
        validate_id("record id", id)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(None);
        };
        match self.kv().get(&record_key(self.workspace(), cid, id))? {
            None => Ok(None),
            Some(stored) => Ok(Some(decode_record(self, cid, id.to_string(), &stored)?)),
        }
    }

    /// Records ordered by ID bytes, strictly after `after` when given.
    /// `limit` is clamped to [`MAX_SCAN_LIMIT`]; page with `after = last.id`.
    fn scan(&self, collection: &str, after: Option<&str>, limit: usize) -> Result<Vec<Record>> {
        validate_name("collection", collection)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(Vec::new());
        };
        let prefix = KeyBuf::new(tag::RECORD, self.workspace()).u32(cid).build();
        let start = match after {
            None => prefix.clone(),
            Some(id) => {
                let mut k = record_key(self.workspace(), cid, id);
                k.push(0);
                k
            }
        };
        self.kv()
            .scan(&start, &prefix_end(&prefix), limit.min(MAX_SCAN_LIMIT), false)?
            .into_iter()
            .map(|(k, v)| decode_record(self, cid, tail_string(&k, prefix.len())?, &v))
            .collect()
    }
}

impl Read for ReadTxn<'_> {
    fn kv(&self) -> &dyn KvRead {
        &*self.kv
    }
    fn name_cache(&self) -> Option<&NameCache> {
        self.names
    }
    fn workspace(&self) -> u64 {
        self.ws
    }
    fn dict_lookup(&self, cid: u32, id: u32) -> Option<Arc<compress::Dict>> {
        self.codecs?.get((cid, id))
    }
    fn dict_remember(&self, cid: u32, id: u32, dict: Arc<compress::Dict>) {
        if let Some(c) = self.codecs {
            c.remember((cid, id), dict)
        }
    }
}

impl Read for WriteTxn<'_> {
    fn kv(&self) -> &dyn KvRead {
        &*self.kv
    }
    fn workspace(&self) -> u64 {
        self.ws
    }
    fn dict_lookup(&self, cid: u32, id: u32) -> Option<Arc<compress::Dict>> {
        if let Some(d) = self.dicts.borrow().get(&(cid, id)) {
            return Some(d.clone());
        }
        self.codecs.get((cid, id))
    }
    fn dict_remember(&self, cid: u32, id: u32, dict: Arc<compress::Dict>) {
        self.dicts.borrow_mut().insert((cid, id), dict);
    }
}

impl WriteTxn<'_> {
    /// The file's feature flags (`meta/feature_flags`), read once per transaction.
    pub(crate) fn feature_flags(&mut self) -> Result<u64> {
        if let Some(f) = self.flags {
            return Ok(f);
        }
        let f = read_u64(&*self.kv, &meta_key("feature_flags"))?.unwrap_or(0);
        self.flags = Some(f);
        Ok(f)
    }

    /// Charge `added` bytes and credit `removed` bytes against the quota.
    /// Called before the write it describes, so a refused write changes nothing.
    fn account(&mut self, added: usize, removed: usize) -> Result<()> {
        let used = match self.used {
            Some(u) => u,
            None => {
                let u = read_u64(&*self.kv, &meta_key("used_bytes"))?.unwrap_or(0);
                self.used = Some(u);
                u
            }
        };
        let delta = self.delta + added as i64 - removed as i64;
        if added > removed {
            if let Some(quota) = self.quota {
                let total = i64::try_from(used).unwrap_or(i64::MAX).saturating_add(delta);
                if total > quota as i64 {
                    return Err(Error::QuotaExhausted(format!(
                        "storage quota of {quota} bytes would be exceeded ({total} bytes)"
                    )));
                }
            }
        }
        self.delta = delta;
        Ok(())
    }

    /// Put a tracked key. `old_len` is the stored length being replaced, if any.
    fn put_tracked(&mut self, key: &[u8], value: &[u8], old_len: Option<usize>) -> Result<()> {
        let removed = old_len.map_or(0, |n| n + key.len());
        self.account(key.len() + value.len(), removed)?;
        self.kv.put(key, value)
    }

    fn delete_tracked(&mut self, key: &[u8], old_len: usize) -> Result<()> {
        self.account(0, key.len() + old_len)?;
        self.kv.delete(key)?;
        Ok(())
    }

    fn bump(&mut self, counter: &str) -> Result<u64> {
        let key = meta_key(counter);
        let next = read_u64(&*self.kv, &key)?
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| Error::corrupt(format!("counter {counter} cannot be incremented")))?;
        write_u64(&mut *self.kv, &key, next)?;
        Ok(next)
    }

    fn ensure_name(&mut self, tag: u8, kind: &str, name: &str) -> Result<u32> {
        validate_name(kind, name)?;
        if let Some(id) = self.lookup_name(tag, name)? {
            return Ok(id);
        }
        let id = u32::try_from(self.bump("next_id")?)
            .map_err(|_| Error::QuotaExhausted("catalog id space exhausted".into()))?;
        self.kv.put(&name_key(tag, self.ws, name), &id.to_be_bytes())?;
        self.bump("catalog_version")?;
        Ok(id)
    }

    fn put_inner(&mut self, collection: &str, id: &str, value: &Value, expected: Option<u64>) -> Result<u64> {
        validate_id("record id", id)?;
        let cid = self.ensure_name(tag::COLLECTION_NAME, "collection", collection)?;
        let key = record_key(self.ws, cid, id);
        let old = self.kv.get(&key)?;
        let current = match &old {
            Some(stored) => compress::stored_version(stored)?,
            None => 0,
        };
        if let Some(expected) = expected {
            if expected != current {
                return Err(Error::conflict(format!("{collection}/{id} is at version {current}, expected {expected}")));
            }
        }
        let version =
            current.checked_add(1).ok_or_else(|| Error::corrupt(format!("{collection}/{id} has no version left")))?;
        let settings = self.compression_settings(cid)?;
        let packed = self.pack_record(cid, version, &value.encode()?, old.as_deref(), settings.as_deref())?;
        let (shared_added, shared_removed) = packed.shared_delta();
        let defs = self.index_defs(cid)?;
        let change = feed::Change::RecordPut { collection: collection.to_string(), id: id.to_string(), version };
        // Record, shared values and index entries change together. Everything is charged
        // against the quota first, so a refused write changes none of them.
        let changes = if defs.is_empty() {
            index::IndexChanges::default()
        } else {
            let old_value = match &old {
                Some(stored) => Some(compress::stored_value(self, cid, stored)?),
                None => None,
            };
            self.index_changes(&defs, id, old_value.as_ref(), Some(value))?
        };
        let removed = old.as_ref().map_or(0, |o| o.len() + key.len());
        self.account(
            key.len() + packed.stored.len() + changes.added() + shared_added,
            removed + changes.removed() + shared_removed,
        )?;
        self.kv.put(&key, &packed.stored)?;
        self.apply_packed_shared(&packed)?;
        if !defs.is_empty() {
            self.apply_index_changes(changes)?;
        }
        self.note(change)?;
        Ok(version)
    }

    /// Insert or replace. Returns the new record version (1 for a new record).
    pub fn put(&mut self, collection: &str, id: &str, value: &Value) -> Result<u64> {
        self.put_inner(collection, id, value, None)
    }

    /// Compare-and-set: succeeds only if the record is at `expected_version`
    /// (0 means "must not exist"). Otherwise `Error::Conflict`.
    pub fn put_if(&mut self, collection: &str, id: &str, expected_version: u64, value: &Value) -> Result<u64> {
        self.put_inner(collection, id, value, Some(expected_version))
    }

    /// Returns whether the record existed.
    pub fn delete(&mut self, collection: &str, id: &str) -> Result<bool> {
        validate_name("collection", collection)?;
        validate_id("record id", id)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(false);
        };
        let key = record_key(self.ws, cid, id);
        match self.kv.get(&key)? {
            None => Ok(false),
            Some(old) => {
                let version = compress::stored_version(&old)?;
                let change =
                    feed::Change::RecordDeleted { collection: collection.to_string(), id: id.to_string(), version };
                let released = self.release_record(cid, &old)?;
                let (shared_added, shared_removed) = released.shared_delta();
                let defs = self.index_defs(cid)?;
                let changes = if defs.is_empty() {
                    index::IndexChanges::default()
                } else {
                    let old_value = compress::stored_value(self, cid, &old)?;
                    self.index_changes(&defs, id, Some(&old_value), None)?
                };
                self.account(shared_added, key.len() + old.len() + changes.removed() + shared_removed)?;
                self.kv.delete(&key)?;
                self.apply_packed_shared(&released)?;
                if !defs.is_empty() {
                    self.apply_index_changes(changes)?;
                }
                self.note(change)?;
                Ok(true)
            }
        }
    }

    /// Atomically and (by default) durably publish every change made in this transaction.
    /// With the change feed on, a transaction that changed something gets the next commit
    /// sequence number and its feed entries, in this same commit.
    pub fn commit(mut self) -> Result<()> {
        if self.delta != 0 {
            let used =
                i64::try_from(self.used.unwrap_or(0)).unwrap_or(i64::MAX).saturating_add(self.delta).max(0) as u64;
            write_u64(&mut *self.kv, &meta_key("used_bytes"), used)?;
        }
        if !self.feed_changes.is_empty() {
            feed::record_commit(&mut *self.kv, self.ws, &self.feed_changes)?;
        }
        self.kv.commit()
    }
}

#[cfg(test)]
mod name_cache_tests {
    use super::*;
    use std::cell::Cell;

    /// A snapshot that counts how many reads reach storage.
    struct Counting<'a>(&'a Cell<usize>, HashMap<Vec<u8>, Vec<u8>>);
    impl KvRead for Counting<'_> {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            self.0.set(self.0.get() + 1);
            Ok(self.1.get(key).cloned())
        }
        fn scan(&self, _: &[u8], _: &[u8], _: usize, _: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn a_found_name_is_read_from_storage_once_and_a_missing_one_every_time() {
        let reads = Cell::new(0);
        let cache = NameCache::default();
        let mut data = HashMap::new();
        data.insert(name_key(tag::COLLECTION_NAME, 7, "people"), 5u32.to_be_bytes().to_vec());
        let txn =
            ReadTxn { kv: Box::new(Counting(&reads, data)), ws: 7, names: Some(&cache), codecs: None, _guard: None };

        for _ in 0..3 {
            assert_eq!(txn.lookup_name(tag::COLLECTION_NAME, "people").unwrap(), Some(5));
        }
        assert_eq!(reads.get(), 1, "three lookups of one name must hit storage once");

        // Not found is never remembered, since the name may be created next.
        for _ in 0..3 {
            assert_eq!(txn.lookup_name(tag::COLLECTION_NAME, "ghosts").unwrap(), None);
        }
        assert_eq!(reads.get(), 4);
        // Same name under the other kind (stream) is a different entry.
        assert_eq!(txn.lookup_name(tag::STREAM_NAME, "people").unwrap(), None);
    }

    #[test]
    fn without_a_cache_every_lookup_reads_storage() {
        let reads = Cell::new(0);
        let mut data = HashMap::new();
        data.insert(name_key(tag::COLLECTION_NAME, 7, "people"), 5u32.to_be_bytes().to_vec());
        let txn = ReadTxn { kv: Box::new(Counting(&reads, data)), ws: 7, names: None, codecs: None, _guard: None };
        for _ in 0..3 {
            txn.lookup_name(tag::COLLECTION_NAME, "people").unwrap();
        }
        assert_eq!(reads.get(), 3);
    }

    #[test]
    fn the_cache_stops_growing_at_its_limit_but_keeps_working() {
        let cache = NameCache::default();
        for i in 0..(NameCache::MAX_ENTRIES as u32 + 10) {
            cache.remember(i.to_be_bytes().to_vec(), i);
        }
        assert_eq!(cache.0.read().unwrap().len(), NameCache::MAX_ENTRIES);
        assert_eq!(cache.get(&0u32.to_be_bytes()), Some(0));
        assert_eq!(cache.get(&(NameCache::MAX_ENTRIES as u32 + 5).to_be_bytes()), None);
    }

    #[test]
    fn names_created_after_a_miss_are_found_and_old_snapshots_stay_old() {
        let dir = std::env::temp_dir().join(format!("driply-namecache-{}.drip", std::process::id()));
        let _ = std::fs::remove_file(&dir);
        let db = Db::open(&dir, Options::default()).unwrap();
        let before = db.read().unwrap();
        assert!(before.get("late", "a").unwrap().is_none());
        db.put("late", "a", &Value::Int(1)).unwrap();
        assert!(db.get("late", "a").unwrap().is_some(), "a name created after a miss must be found");
        assert!(db.get("late", "a").unwrap().is_some(), "and again from the cache");
        assert!(before.get("late", "a").unwrap().is_none(), "the earlier snapshot must not see it");
        drop(before);
        drop(db);
        let _ = std::fs::remove_file(&dir);
    }
}
