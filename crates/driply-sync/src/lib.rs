//! driply-sync: device-to-device synchronisation of Driply databases (DRIP-013, ADR 0013).
//!
//! Each device keeps, inside its own database, a compacted per-workspace change log built on
//! the core change feed (ADR 0011): every record of a synchronised collection carries a causal
//! context (a version vector of the writes that led to it) and a hybrid-logical-clock time.
//! Devices exchange **bundles**: byte strings signed with the sender's Ed25519 device key and,
//! with a group key, encrypted. Applying a bundle is one transaction and is idempotent, so
//! bundles can be lost, repeated, delayed or reordered without harm, and an interrupted sync
//! simply continues from the receiver's current cursor.
//!
//! ```no_run
//! # use driply_core::{Db, Options};
//! # use driply_sync::{Replica, SyncOptions, sync_pair};
//! let a = Db::open("a.drip", Options::default())?;
//! let b = Db::open("b.drip", Options::default())?;
//! let ra = Replica::open(&a, SyncOptions::default())?;
//! let rb = Replica::open(&b, SyncOptions::default())?;
//! ra.trust(rb.device_id()?, "b")?;
//! rb.trust(ra.device_id()?, "a")?;
//! a.put("notes", "n1", &"hello".into())?;
//! sync_pair(&ra, &rb, 500)?;
//! assert!(b.get("notes", "n1")?.is_some());
//! # Ok::<(), driply_core::Error>(())
//! ```

#![forbid(unsafe_code)]

mod bundle;
mod ids;

pub use bundle::{Cursor, MAX_BUNDLE_BYTES};
pub use ids::{DeviceId, ReplicaId, VersionVector};

use bundle::{Entry, Header};
use driply_core::{
    Change, Db, Error, FeedBatch, FeedPosition, FeedRead, FeedRetention, Read, Result, Value, WriteTxn, MAX_SCAN_LIMIT,
};
use ids::{hlc_ms, hlc_tick};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use zeroize::Zeroizing;

/// Collections sync keeps its own state in. Every collection whose name starts with `_sync`
/// is reserved and never synchronised.
pub const RESERVED_PREFIX: &str = "_sync";
const STATE: &str = "_sync_state";
const META: &str = "_sync_meta";
const DOTS: &str = "_sync_dots";
const PEERS: &str = "_sync_peers";
const REPLICAS: &str = "_sync_replicas";
/// Name under which sync registers as a change-feed consumer (ADR 0011).
pub const FEED_CONSUMER: &str = "driply_sync";

/// Milliseconds since the Unix epoch. Tests pass their own clock.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// How long deleted records are remembered (ADR 0013, section 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TombstoneRetention {
    /// A tombstone is never purged younger than this, even when every peer has it.
    pub min_age_ms: u64,
    /// Older tombstones are purged even if some peer has not confirmed them; that peer must
    /// then be seeded again (`export` for it fails with a "fell behind" conflict).
    pub max_age_ms: Option<u64>,
}

impl Default for TombstoneRetention {
    fn default() -> Self {
        TombstoneRetention { min_age_ms: 7 * 24 * 3600 * 1000, max_age_ms: None }
    }
}

#[derive(Clone)]
pub struct SyncOptions {
    /// Collections to synchronise. `None`: every collection not starting with `_sync`.
    /// Every device of a group must use the same set.
    pub collections: Option<Vec<String>>,
    /// 32-byte key shared by the devices of a group. When set, exported bundles are encrypted
    /// with it and encrypted bundles can be read.
    pub group_key: Option<[u8; 32]>,
    /// Refuse bundles that are not encrypted.
    pub require_encryption: bool,
    pub tombstones: TombstoneRetention,
    pub clock: Clock,
}

impl Default for SyncOptions {
    fn default() -> Self {
        SyncOptions {
            collections: None,
            group_key: None,
            require_encryption: false,
            tombstones: TombstoneRetention::default(),
            clock: Arc::new(driply_core::now_ms),
        }
    }
}

impl fmt::Debug for SyncOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncOptions")
            .field("collections", &self.collections)
            .field("group_key", &self.group_key.map(|_| "<set>"))
            .field("require_encryption", &self.require_encryption)
            .field("tombstones", &self.tombstones)
            .finish()
    }
}

/// One side of a concurrent conflict, as a [`Resolver`] sees it.
#[derive(Debug, Clone, Copy)]
pub struct Candidate<'a> {
    /// `None`: the record is deleted.
    pub value: Option<&'a Value>,
    /// Hybrid logical clock time of the write (milliseconds << 16 | counter).
    pub time: u64,
    pub writer: ReplicaId,
}

/// Decides concurrent conflicts in one collection. Must be a deterministic total order, the
/// same on every device: return `Greater` if `a` should win, `Less` if `b` should, `Equal` to
/// leave it to last-writer-wins.
pub trait Resolver: Send + Sync {
    fn pick(&self, collection: &str, id: &str, a: &Candidate<'_>, b: &Candidate<'_>) -> Ordering;
}

#[derive(Clone, Default)]
pub enum Policy {
    /// The write with the later hybrid-logical-clock time wins (ties: higher replica id).
    #[default]
    LastWriterWins,
    Custom(Arc<dyn Resolver>),
}

/// A bundle made by [`Replica::export`].
#[derive(Debug, Clone)]
pub struct Exported {
    pub bytes: Vec<u8>,
    pub entries: usize,
    /// There was more to send for this cursor: export again from the receiver's new cursor.
    pub more: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApplyReport {
    /// Records changed on this device.
    pub applied: usize,
    /// Records already known (duplicates, replays, or replaced by something newer).
    pub skipped: usize,
    /// Concurrent writes settled by the collection's policy (included in `applied` when the
    /// remote side won).
    pub conflicts: usize,
    /// The sender had more for this cursor.
    pub more: bool,
}

/// What [`Replica::apply`] did. Refusals for security reasons (bad signature, untrusted or
/// revoked sender, wrong key, wrong recipient, malformed bytes) are errors instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    Applied(ApplyReport),
    /// Made for a cursor ahead of what this device knows (a bundle that depended on another
    /// one not applied yet). Nothing changed; apply the missing bundle or ask again.
    NotYet {
        reason: String,
    },
    /// The sender's counter is lower than one this device already has from it. Either the
    /// bundle was delayed and is superseded (harmless), or the sender went back in time
    /// (restored from an older copy, or a copy of another device): its writes since then may
    /// reuse counters, so nothing is applied. A restored sender finds out at its next import
    /// and answers `Restored` there.
    Stale {
        reason: String,
    },
    /// The bundle is signed with this device's own key: the database was copied to another
    /// device without [`Replica::new_identity`]. Nothing changed.
    Diverged {
        reason: String,
    },
    /// This device found out it was restored from an older copy and recovered: it took a new
    /// replica id and restamped its unconfirmed writes. Nothing from the bundle was applied;
    /// sync again with a fresh cursor.
    Restored {
        old: ReplicaId,
        new: ReplicaId,
        restamped: usize,
    },
}

/// A trusted device as this device remembers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    pub device: DeviceId,
    pub name: String,
    pub revoked: bool,
    /// A bundle from it has been applied (its knowledge is known).
    pub heard: bool,
    /// What it knew when it made the last bundle this device applied from it.
    pub known: VersionVector,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncStatus {
    pub device: DeviceId,
    pub replica: ReplicaId,
    /// Changes made by this replica.
    pub counter: u64,
    pub known: VersionVector,
    /// Records with sync metadata, live and deleted.
    pub records: usize,
    pub tombstones: usize,
    pub purge_floor: VersionVector,
    pub peers: Vec<Peer>,
}

// ---------------------------------------------------------------------------
// Stored state
// ---------------------------------------------------------------------------

struct State {
    seed: Zeroizing<[u8; 32]>,
    replica: ReplicaId,
    counter: u64,
    hlc: u64,
    /// Highest counter of this replica that a peer has shown it knows.
    confirmed: u64,
    known: VersionVector,
    cursor: Option<FeedPosition>,
    floor: VersionVector,
}

impl State {
    fn keypair(&self) -> Result<Ed25519KeyPair> {
        Ed25519KeyPair::from_seed_unchecked(&self.seed[..])
            .map_err(|_| Error::corrupt("stored sync device key is not valid"))
    }
    fn device(&self) -> Result<DeviceId> {
        DeviceId::from_slice(self.keypair()?.public_key().as_ref())
    }
    fn to_value(&self) -> Value {
        let mut m = BTreeMap::new();
        m.insert("seed".into(), Value::Bytes(self.seed.to_vec()));
        m.insert("replica".into(), Value::Bytes(self.replica.0.to_vec()));
        m.insert("counter".into(), Value::Int(self.counter as i64));
        m.insert("hlc".into(), Value::Int(self.hlc as i64));
        m.insert("confirmed".into(), Value::Int(self.confirmed as i64));
        m.insert("known".into(), self.known.to_value());
        m.insert("cursor".into(), self.cursor.map_or(Value::Null, |p| Value::Bytes(p.to_bytes().to_vec())));
        m.insert("floor".into(), self.floor.to_value());
        Value::Map(m)
    }
    fn from_value(v: &Value) -> Result<State> {
        let Value::Map(m) = v else { return Err(Error::corrupt("sync state is not a map")) };
        let get = |k: &str| m.get(k).ok_or_else(|| Error::corrupt(format!("sync state has no {k}")));
        let int = |k: &str| match get(k)? {
            Value::Int(n) if *n >= 0 => Ok(*n as u64),
            _ => Err(Error::corrupt(format!("sync state {k} is not a counter"))),
        };
        let Value::Bytes(seed) = get("seed")? else { return Err(Error::corrupt("sync state seed")) };
        let seed: [u8; 32] = seed.as_slice().try_into().map_err(|_| Error::corrupt("sync state seed"))?;
        let Value::Bytes(replica) = get("replica")? else { return Err(Error::corrupt("sync state replica")) };
        Ok(State {
            seed: Zeroizing::new(seed),
            replica: ReplicaId::from_slice(replica)?,
            counter: int("counter")?,
            hlc: int("hlc")?,
            confirmed: int("confirmed")?,
            known: VersionVector::from_value(get("known")?)?,
            cursor: match get("cursor")? {
                Value::Bytes(b) => Some(FeedPosition::from_bytes(b)?),
                _ => None,
            },
            floor: VersionVector::from_value(get("floor")?)?,
        })
    }
}

/// Sync metadata of one record.
#[derive(Debug, Clone, PartialEq)]
struct Meta {
    collection: String,
    id: String,
    exists: bool,
    /// SHA-256 of the encoded value (zero for a tombstone).
    hash: [u8; 32],
    time: u64,
    writer: ReplicaId,
    context: VersionVector,
}

impl Meta {
    fn to_value(&self) -> Value {
        let mut m = BTreeMap::new();
        m.insert("c".into(), Value::Str(self.collection.clone()));
        m.insert("i".into(), Value::Str(self.id.clone()));
        m.insert("x".into(), Value::Bool(self.exists));
        m.insert("h".into(), Value::Bytes(self.hash.to_vec()));
        m.insert("t".into(), Value::Int(self.time as i64));
        m.insert("w".into(), Value::Bytes(self.writer.0.to_vec()));
        m.insert("k".into(), self.context.to_value());
        Value::Map(m)
    }
    fn from_value(v: &Value) -> Result<Meta> {
        let bad = || Error::corrupt("malformed sync metadata");
        let Value::Map(m) = v else { return Err(bad()) };
        let (
            Some(Value::Str(c)),
            Some(Value::Str(i)),
            Some(Value::Bool(x)),
            Some(Value::Bytes(h)),
            Some(Value::Int(t)),
            Some(Value::Bytes(w)),
            Some(k),
        ) = (m.get("c"), m.get("i"), m.get("x"), m.get("h"), m.get("t"), m.get("w"), m.get("k"))
        else {
            return Err(bad());
        };
        Ok(Meta {
            collection: c.clone(),
            id: i.clone(),
            exists: *x,
            hash: h.as_slice().try_into().map_err(|_| bad())?,
            time: *t as u64,
            writer: ReplicaId::from_slice(w)?,
            context: VersionVector::from_value(k)?,
        })
    }
}

fn hash_value(v: &Value) -> Result<[u8; 32]> {
    let d = ring::digest::digest(&ring::digest::SHA256, &v.encode()?);
    Ok(d.as_ref().try_into().unwrap())
}

fn meta_key(collection: &str, id: &str) -> String {
    let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
    ctx.update(collection.as_bytes());
    ctx.update(&[0]);
    ctx.update(id.as_bytes());
    ctx.finish().as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn dot_id(r: &ReplicaId, c: u64) -> String {
    format!("{}{c:016x}", r.hex())
}

fn load_state(r: &impl Read) -> Result<Option<State>> {
    r.get(STATE, "state")?.map(|rec| State::from_value(&rec.value)).transpose()
}

fn save_state(tx: &mut WriteTxn<'_>, st: &State) -> Result<()> {
    tx.put(STATE, "state", &st.to_value()).map(|_| ())
}

fn load_meta(r: &impl Read, key: &str) -> Result<Option<Meta>> {
    r.get(META, key)?.map(|rec| Meta::from_value(&rec.value)).transpose()
}

fn all_metas(r: &impl Read) -> Result<Vec<(String, Meta)>> {
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = r.scan(META, after.as_deref(), MAX_SCAN_LIMIT)?;
        let Some(last) = page.last() else { return Ok(out) };
        after = Some(last.id.clone());
        for rec in page {
            out.push((rec.id.clone(), Meta::from_value(&rec.value)?));
        }
    }
}

/// Write (or with `new = None` delete) a record's metadata and keep the dot index in step.
fn write_meta(tx: &mut WriteTxn<'_>, key: &str, old: Option<&Meta>, new: Option<&Meta>) -> Result<()> {
    let dots = |m: Option<&Meta>| -> BTreeSet<(ReplicaId, u64)> {
        m.map(|m| m.context.iter().map(|(r, c)| (*r, *c)).collect()).unwrap_or_default()
    };
    let (before, after) = (dots(old), dots(new));
    // A dot normally belongs to exactly one record. After a restore (`recover`) several records
    // may share a dot of the old replica; the entry then stays with the record that had it
    // first, and only that record removes it. Every record stays reachable through its
    // writer's dot, which is always unique.
    let mine = Value::Str(key.to_string());
    for (r, c) in before.difference(&after) {
        let id = dot_id(r, *c);
        if tx.get(DOTS, &id)?.is_some_and(|rec| rec.value == mine) {
            tx.delete(DOTS, &id)?;
        }
    }
    for (r, c) in after.difference(&before) {
        let id = dot_id(r, *c);
        if tx.get(DOTS, &id)?.is_none() {
            tx.put(DOTS, &id, &mine)?;
        }
    }
    match new {
        Some(m) => tx.put(META, key, &m.to_value()).map(|_| ()),
        None => tx.delete(META, key).map(|_| ()),
    }
}

fn peer_to_value(p: &Peer) -> Value {
    let mut m = BTreeMap::new();
    m.insert("name".into(), Value::Str(p.name.clone()));
    m.insert("revoked".into(), Value::Bool(p.revoked));
    m.insert("heard".into(), Value::Bool(p.heard));
    m.insert("known".into(), p.known.to_value());
    Value::Map(m)
}

fn peer_from(id: &str, v: &Value) -> Result<Peer> {
    let bad = || Error::corrupt("malformed sync peer");
    let Value::Map(m) = v else { return Err(bad()) };
    let (Some(Value::Str(name)), Some(Value::Bool(revoked)), Some(Value::Bool(heard)), Some(known)) =
        (m.get("name"), m.get("revoked"), m.get("heard"), m.get("known"))
    else {
        return Err(bad());
    };
    Ok(Peer {
        device: DeviceId::parse(id).map_err(|_| bad())?,
        name: name.clone(),
        revoked: *revoked,
        heard: *heard,
        known: VersionVector::from_value(known)?,
    })
}

fn load_peer(r: &impl Read, d: &DeviceId) -> Result<Option<Peer>> {
    r.get(PEERS, &d.hex())?.map(|rec| peer_from(&rec.id, &rec.value)).transpose()
}

fn all_peers(r: &impl Read) -> Result<Vec<Peer>> {
    r.scan(PEERS, None, MAX_SCAN_LIMIT)?.iter().map(|rec| peer_from(&rec.id, &rec.value)).collect()
}

enum Outcome {
    Applied,
    Skipped,
    Conflict { remote_won: bool },
}

// ---------------------------------------------------------------------------
// Replica
// ---------------------------------------------------------------------------

/// Sync for one database. Cheap to create; all state lives in the database.
pub struct Replica<'a> {
    db: &'a Db,
    opts: SyncOptions,
    policies: HashMap<String, Policy>,
}

impl<'a> Replica<'a> {
    /// Turn sync on for `db` (first time: turns on the change feed, makes a device key and a
    /// replica id) and return a handle.
    pub fn open(db: &'a Db, opts: SyncOptions) -> Result<Replica<'a>> {
        if let Some(list) = &opts.collections {
            if let Some(bad) = list.iter().find(|c| c.starts_with(RESERVED_PREFIX)) {
                return Err(Error::invalid(format!(
                    "collection {bad:?} is reserved for sync and cannot be synchronised"
                )));
            }
        }
        if !db.read()?.feed_enabled()? {
            db.enable_change_feed(FeedRetention::default())?;
        }
        db.update(|tx| {
            if load_state(tx)?.is_none() {
                let st = State {
                    seed: Zeroizing::new(bundle::random()?),
                    replica: ReplicaId(bundle::random()?),
                    counter: 0,
                    hlc: 0,
                    confirmed: 0,
                    known: VersionVector::new(),
                    cursor: None,
                    floor: VersionVector::new(),
                };
                save_state(tx, &st)?;
            }
            Ok(())
        })?;
        Ok(Replica { db, opts, policies: HashMap::new() })
    }

    pub fn db(&self) -> &Db {
        self.db
    }

    /// Conflict policy for concurrent writes in `collection` (default: last writer wins).
    /// Code, not stored: every device must set the same.
    pub fn set_policy(&mut self, collection: &str, policy: Policy) {
        self.policies.insert(collection.to_string(), policy);
    }

    fn state(&self, r: &impl Read) -> Result<State> {
        load_state(r)?.ok_or_else(|| Error::invalid("sync is not set up on this database"))
    }

    fn synced(&self, collection: &str) -> bool {
        !collection.starts_with(RESERVED_PREFIX)
            && self.opts.collections.as_ref().is_none_or(|l| l.iter().any(|c| c == collection))
    }

    pub fn device_id(&self) -> Result<DeviceId> {
        self.state(&self.db.read()?)?.device()
    }

    pub fn replica_id(&self) -> Result<ReplicaId> {
        Ok(self.state(&self.db.read()?)?.replica)
    }

    /// What this device knows; send it to a peer so the peer can [`export`](Self::export).
    pub fn cursor(&self) -> Result<Cursor> {
        let st = self.state(&self.db.read()?)?;
        Ok(Cursor { device: st.device()?, known: st.known })
    }

    /// Accept bundles signed by `device` (again, if it was revoked).
    pub fn trust(&self, device: DeviceId, name: &str) -> Result<()> {
        self.db.update(|tx| {
            if device == self.state(tx)?.device()? {
                return Err(Error::invalid("a device does not need to trust itself"));
            }
            let mut p = load_peer(tx, &device)?.unwrap_or(Peer {
                device,
                name: String::new(),
                revoked: false,
                heard: false,
                known: VersionVector::new(),
            });
            p.name = name.to_string();
            p.revoked = false;
            tx.put(PEERS, &device.hex(), &peer_to_value(&p)).map(|_| ())
        })
    }

    /// Stop accepting bundles from `device`. It keeps whatever it already received. Its
    /// knowledge no longer holds tombstones back. Returns whether it was trusted.
    pub fn revoke(&self, device: DeviceId) -> Result<bool> {
        self.db.update(|tx| match load_peer(tx, &device)? {
            None => Ok(false),
            Some(mut p) => {
                let was = !p.revoked;
                p.revoked = true;
                tx.put(PEERS, &device.hex(), &peer_to_value(&p))?;
                Ok(was)
            }
        })
    }

    pub fn peers(&self) -> Result<Vec<Peer>> {
        all_peers(&self.db.read()?)
    }

    /// Give this database a new device key and replica id. Required on a copy of a synced
    /// database that is to become a second device (ADR 0013, section 6). The new device must
    /// be trusted again by its peers, and must trust the device it was copied from.
    pub fn new_identity(&self) -> Result<DeviceId> {
        self.db.update(|tx| {
            let mut st = self.state(tx)?;
            self.stamp(tx, &mut st)?;
            st.seed = Zeroizing::new(bundle::random()?);
            st.replica = ReplicaId(bundle::random()?);
            st.counter = 0;
            st.confirmed = 0;
            save_state(tx, &st)?;
            st.device()
        })
    }

    pub fn status(&self) -> Result<SyncStatus> {
        let r = self.db.read()?;
        let st = self.state(&r)?;
        let metas = all_metas(&r)?;
        Ok(SyncStatus {
            device: st.device()?,
            replica: st.replica,
            counter: st.counter,
            known: st.known.clone(),
            records: metas.len(),
            tombstones: metas.iter().filter(|(_, m)| !m.exists).count(),
            purge_floor: st.floor.clone(),
            peers: all_peers(&r)?,
        })
    }

    /// Pick up local changes made since the last pass (any writer: `Db::put`, the CLI, …)
    /// and give them dots. Export and apply do this themselves; returns how many records
    /// were stamped.
    pub fn stamp_local_changes(&self) -> Result<usize> {
        self.db.update(|tx| {
            let mut st = self.state(tx)?;
            let n = self.stamp(tx, &mut st)?;
            save_state(tx, &st)?;
            Ok(n)
        })
    }

    fn stamp(&self, tx: &mut WriteTxn<'_>, st: &mut State) -> Result<usize> {
        let head = tx.feed_head()?;
        let mut todo: BTreeSet<(String, String)> = BTreeSet::new();
        let mut full = st.cursor.is_none();
        if let Some(mut at) = st.cursor {
            loop {
                match tx.feed_read(&at, 4096)? {
                    FeedBatch::Changes { commits, last, .. } => {
                        if commits.is_empty() {
                            break;
                        }
                        for c in commits {
                            for ch in c.changes {
                                match ch {
                                    Change::RecordPut { collection, id, .. }
                                    | Change::RecordDeleted { collection, id, .. }
                                        if self.synced(&collection) =>
                                    {
                                        todo.insert((collection, id));
                                    }
                                    _ => {}
                                }
                            }
                        }
                        at = last;
                    }
                    FeedBatch::FellBehind { .. } | FeedBatch::Diverged { .. } => {
                        full = true;
                        break;
                    }
                }
            }
        }
        if full {
            todo.clear();
            for c in tx.collections()? {
                if !self.synced(&c) {
                    continue;
                }
                let mut after: Option<String> = None;
                loop {
                    let page = tx.scan(&c, after.as_deref(), MAX_SCAN_LIMIT)?;
                    let Some(last) = page.last() else { break };
                    after = Some(last.id.clone());
                    todo.extend(page.into_iter().map(|r| (c.clone(), r.id)));
                }
            }
            for (_, m) in all_metas(tx)? {
                if self.synced(&m.collection) {
                    todo.insert((m.collection, m.id));
                }
            }
        }
        let mut n = 0;
        for (c, id) in todo {
            if self.check_one(tx, st, &c, &id)? {
                n += 1;
            }
        }
        st.cursor = Some(head);
        tx.feed_register(FEED_CONSUMER, &head)?;
        Ok(n)
    }

    /// Stamp one record if it differs from its metadata.
    fn check_one(&self, tx: &mut WriteTxn<'_>, st: &mut State, c: &str, id: &str) -> Result<bool> {
        let rec = tx.get(c, id)?;
        let key = meta_key(c, id);
        let meta = load_meta(tx, &key)?;
        let (exists, hash) = match &rec {
            Some(r) => (true, hash_value(&r.value)?),
            None => (false, [0; 32]),
        };
        match &meta {
            Some(m) if m.exists == exists && m.hash == hash => return Ok(false),
            None if !exists => return Ok(false),
            _ => {}
        }
        st.counter += 1;
        st.hlc = hlc_tick(st.hlc, (self.opts.clock)());
        st.known.raise(st.replica, st.counter);
        let mut context = meta.as_ref().map(|m| m.context.clone()).unwrap_or_default();
        context.set(st.replica, st.counter);
        let new = Meta {
            collection: c.to_string(),
            id: id.to_string(),
            exists,
            hash,
            time: st.hlc,
            writer: st.replica,
            context,
        };
        write_meta(tx, &key, meta.as_ref(), Some(&new))?;
        Ok(true)
    }

    /// Everything this device has that `cursor` does not cover, up to `max_entries` records,
    /// addressed to `cursor.device`.
    pub fn export(&self, cursor: &Cursor, max_entries: usize) -> Result<Exported> {
        let max_entries = max_entries.max(1);
        self.db.update(|tx| {
            let mut st = self.state(tx)?;
            self.stamp(tx, &mut st)?;
            save_state(tx, &st)?;
            if !st.floor.leq(&cursor.known) {
                return Err(Error::conflict(format!(
                    "fell behind: device {} has not seen deletions that were purged here; seed it again from a fresh copy",
                    cursor.device
                )));
            }
            let mut keys: Vec<String> = Vec::new();
            let mut seen: HashSet<String> = HashSet::new();
            let mut claim = cursor.known.clone();
            let mut more = false;
            'replicas: for (r, &have) in st.known.iter() {
                let from = cursor.known.get(r);
                if have <= from {
                    continue;
                }
                let prefix = r.hex();
                let mut after = dot_id(r, from);
                'pages: loop {
                    let page = tx.scan(DOTS, Some(&after), 1024)?;
                    if page.is_empty() {
                        break;
                    }
                    for rec in &page {
                        if !rec.id.starts_with(&prefix) {
                            break 'pages;
                        }
                        let counter = u64::from_str_radix(&rec.id[32..], 16)
                            .map_err(|_| Error::corrupt("malformed sync dot index entry"))?;
                        // Dots beyond what this device fully knows of `r` (records that came in a
                        // cut-short bundle) wait until it knows everything up to them.
                        if counter > have {
                            break 'pages;
                        }
                        let Value::Str(mk) = &rec.value else {
                            return Err(Error::corrupt("malformed sync dot index entry"));
                        };
                        if !seen.contains(mk) {
                            if keys.len() >= max_entries {
                                more = true;
                                break 'replicas;
                            }
                            seen.insert(mk.clone());
                            keys.push(mk.clone());
                        }
                        claim.raise(*r, counter);
                        after = rec.id.clone();
                    }
                }
                claim.raise(*r, have);
            }
            let mut entries = Vec::with_capacity(keys.len());
            for k in &keys {
                let m = load_meta(tx, k)?.ok_or_else(|| Error::corrupt("sync dot index points to missing metadata"))?;
                let value = if m.exists {
                    Some(
                        tx.get(&m.collection, &m.id)?
                            .ok_or_else(|| Error::corrupt("synchronised record missing after stamping"))?
                            .value,
                    )
                } else {
                    None
                };
                entries.push(Entry {
                    collection: m.collection,
                    id: m.id,
                    value,
                    time: m.time,
                    writer: m.writer,
                    context: m.context,
                });
            }
            let header = Header {
                sender: st.device()?,
                replica: st.replica,
                counter: st.counter,
                sender_known: st.known.clone(),
                recipient: Some(cursor.device),
                cursor: cursor.known.clone(),
                claim,
                more,
                encrypted: self.opts.group_key.is_some(),
                entries: entries.len() as u64,
            };
            let bytes = bundle::seal(&header, &entries, &st.keypair()?, self.opts.group_key.as_ref())?;
            Ok(Exported { bytes, entries: entries.len(), more })
        })
    }

    /// Export for a peer using what it knew in the last bundle applied from it (or nothing,
    /// if none was).
    pub fn export_for(&self, peer: DeviceId, max_entries: usize) -> Result<Exported> {
        let known = load_peer(&self.db.read()?, &peer)?.map(|p| p.known).unwrap_or_default();
        self.export(&Cursor { device: peer, known }, max_entries)
    }

    /// Apply a bundle. One transaction: either all of it or none of it.
    pub fn apply(&self, bytes: &[u8]) -> Result<Applied> {
        let unverified = bundle::parse(bytes)?;
        let sender = unverified.header.sender;
        let (me, trusted) = {
            let r = self.db.read()?;
            let me = self.state(&r)?.device()?;
            let trusted = sender == me || load_peer(&r, &sender)?.is_some_and(|p| !p.revoked);
            (me, trusted)
        };
        if !trusted {
            return Err(Error::Unauthorized(format!(
                "sync bundle from device {sender}, which is not trusted or was revoked"
            )));
        }
        let (h, entries) = unverified.open(self.opts.group_key.as_ref())?;
        if sender == me {
            return Ok(Applied::Diverged {
                reason: "the bundle is signed with this device's own key: the database was copied to another \
                         device without new_identity"
                    .into(),
            });
        }
        if self.opts.require_encryption && !h.encrypted {
            return Err(Error::Unauthorized("this device accepts encrypted sync bundles only".into()));
        }
        if let Some(to) = h.recipient {
            if to != me {
                return Err(Error::invalid(format!("the bundle is addressed to device {to}, not this one")));
            }
        }
        // The claim starts from the cursor and only raises what the sender knows.
        let claim_ok = h.claim.iter().all(|(r, c)| *c <= h.cursor.get(r).max(h.sender_known.get(r)));
        if !h.cursor.leq(&h.claim) || !claim_ok || h.sender_known.get(&h.replica) != h.counter {
            return Err(Error::corrupt("sync bundle header is inconsistent"));
        }
        for e in &entries {
            if !self.synced(&e.collection) {
                return Err(Error::invalid(format!(
                    "the bundle writes to collection {:?}, which this device does not synchronise",
                    e.collection
                )));
            }
            // (A context may hold dots beyond the sender's knowledge vector: a cut-short bundle
            // brings whole records but claims only the replicas it finished.)
            if e.context.get(&e.writer) == 0 {
                return Err(Error::corrupt("sync bundle entry has an inconsistent causal context"));
            }
        }
        self.db.update(|tx| {
            let mut st = self.state(tx)?;
            self.stamp(tx, &mut st)?;
            if h.replica == st.replica {
                return Err(Error::Unauthorized("the bundle claims to come from this device's own replica".into()));
            }
            match tx.get(REPLICAS, &h.replica.hex())? {
                Some(rec) => {
                    if rec.value != Value::Bytes(sender.0.to_vec()) {
                        return Err(Error::Unauthorized(format!(
                            "replica {} belongs to another device than {sender}",
                            h.replica
                        )));
                    }
                }
                None => {
                    tx.put(REPLICAS, &h.replica.hex(), &Value::Bytes(sender.0.to_vec()))?;
                }
            }
            if h.counter < st.known.get(&h.replica) {
                save_state(tx, &st)?;
                return Ok(Applied::Stale {
                    reason: format!(
                        "device {sender} is behind what this device already has from it: its replica {} is at change \
                         {}, this device has its change {}. Either the bundle was delayed (harmless) or the sender was \
                         restored from an older copy or is a copy of another device (it finds out at its next import)",
                        h.replica,
                        h.counter,
                        st.known.get(&h.replica)
                    ),
                });
            }
            let mine = h.sender_known.get(&st.replica);
            if mine > st.counter {
                let (old, new, restamped) = self.recover(tx, &mut st)?;
                save_state(tx, &st)?;
                return Ok(Applied::Restored { old, new, restamped });
            }
            st.confirmed = st.confirmed.max(mine);
            let mut peer =
                load_peer(tx, &sender)?.ok_or_else(|| Error::Unauthorized("sender is not trusted".into()))?;
            peer.heard = true;
            peer.known = h.sender_known.clone();
            tx.put(PEERS, &sender.hex(), &peer_to_value(&peer))?;
            if !h.cursor.leq(&st.known) {
                save_state(tx, &st)?;
                return Ok(Applied::NotYet {
                    reason: "the bundle was made for a cursor ahead of what this device knows: a bundle before it \
                             is missing"
                        .into(),
                });
            }
            let mut report = ApplyReport { more: h.more, ..ApplyReport::default() };
            for e in &entries {
                match self.apply_entry(tx, &mut st, e)? {
                    Outcome::Applied => report.applied += 1,
                    Outcome::Skipped => report.skipped += 1,
                    Outcome::Conflict { remote_won } => {
                        report.conflicts += 1;
                        if remote_won {
                            report.applied += 1;
                        }
                    }
                }
            }
            st.known.join(&h.claim);
            save_state(tx, &st)?;
            Ok(Applied::Applied(report))
        })
    }

    fn apply_entry(&self, tx: &mut WriteTxn<'_>, st: &mut State, e: &Entry) -> Result<Outcome> {
        // Every write that led to this state is already incorporated here (or was replaced
        // by something newer): nothing to do. This makes duplicates and replays harmless and
        // keeps a deleted record deleted after its tombstone was purged.
        if e.context.leq(&st.known) {
            return Ok(Outcome::Skipped);
        }
        st.hlc = st.hlc.max(e.time);
        let key = meta_key(&e.collection, &e.id);
        let local = load_meta(tx, &key)?;
        let hash = match &e.value {
            Some(v) => hash_value(v)?,
            None => [0; 32],
        };
        match &local {
            Some(l) if e.context.leq(&l.context) => Ok(Outcome::Skipped),
            Some(l) if !l.context.leq(&e.context) => {
                let local_value = if l.exists { tx.get(&e.collection, &e.id)?.map(|r| r.value) } else { None };
                let remote_won = self.remote_wins(l, local_value.as_ref(), e, &hash);
                let mut context = l.context.clone();
                context.join(&e.context);
                if remote_won {
                    self.take(tx, e, hash, context, local.as_ref())?;
                } else {
                    let mut m = l.clone();
                    m.context = context;
                    write_meta(tx, &key, Some(l), Some(&m))?;
                }
                Ok(Outcome::Conflict { remote_won })
            }
            _ => {
                self.take(tx, e, hash, e.context.clone(), local.as_ref())?;
                Ok(Outcome::Applied)
            }
        }
    }

    fn remote_wins(&self, l: &Meta, local_value: Option<&Value>, e: &Entry, hash: &[u8; 32]) -> bool {
        let a = Candidate { value: local_value, time: l.time, writer: l.writer };
        let b = Candidate { value: e.value.as_ref(), time: e.time, writer: e.writer };
        let custom = match self.policies.get(&e.collection) {
            Some(Policy::Custom(r)) => r.pick(&e.collection, &e.id, &a, &b),
            _ => Ordering::Equal,
        };
        let ord = custom
            .then((l.time, l.writer).cmp(&(e.time, e.writer)))
            .then(l.exists.cmp(&e.value.is_some()))
            .then(l.hash.cmp(hash));
        ord == Ordering::Less
    }

    fn take(
        &self,
        tx: &mut WriteTxn<'_>,
        e: &Entry,
        hash: [u8; 32],
        context: VersionVector,
        old: Option<&Meta>,
    ) -> Result<()> {
        match &e.value {
            Some(v) => {
                tx.put(&e.collection, &e.id, v)?;
            }
            None => {
                tx.delete(&e.collection, &e.id)?;
            }
        }
        let m = Meta {
            collection: e.collection.clone(),
            id: e.id.clone(),
            exists: e.value.is_some(),
            hash,
            time: e.time,
            writer: e.writer,
            context,
        };
        write_meta(tx, &meta_key(&e.collection, &e.id), old, Some(&m))
    }

    /// This device was restored from an older copy (a peer knows more of its own changes
    /// than it has). Take a new replica id and move every change of the old replica that no
    /// peer has confirmed to the new one (ADR 0013, section 6).
    fn recover(&self, tx: &mut WriteTxn<'_>, st: &mut State) -> Result<(ReplicaId, ReplicaId, usize)> {
        let old = st.replica;
        let new = ReplicaId(bundle::random()?);
        let confirmed = st.confirmed;
        st.replica = new;
        st.counter = 0;
        let mut restamped = 0;
        for (key, m) in all_metas(tx)? {
            if m.context.get(&old) <= confirmed {
                continue;
            }
            let mut n = m.clone();
            // Every write of the old replica up to `confirmed` is in this copy, so the record
            // descends from all of them that touched it; the later ones are in doubt.
            n.context.set(old, confirmed);
            st.counter += 1;
            n.context.set(new, st.counter);
            if n.writer == old {
                n.writer = new;
            }
            write_meta(tx, &key, Some(&m), Some(&n))?;
            restamped += 1;
        }
        st.known.set(old, confirmed);
        st.known.set(new, st.counter);
        st.confirmed = 0;
        Ok((old, new, restamped))
    }

    /// Remove tombstones that every trusted device has confirmed (and that are old enough),
    /// and, with `max_age_ms`, any older than that. Returns how many were removed.
    pub fn purge_tombstones(&self) -> Result<usize> {
        let now = (self.opts.clock)();
        let ret = self.opts.tombstones;
        self.db.update(|tx| {
            let mut st = self.state(tx)?;
            self.stamp(tx, &mut st)?;
            let peers: Vec<Peer> = all_peers(tx)?.into_iter().filter(|p| !p.revoked).collect();
            let mut n = 0;
            for (key, m) in all_metas(tx)? {
                if m.exists {
                    continue;
                }
                let age = now.saturating_sub(hlc_ms(m.time));
                if age < ret.min_age_ms {
                    continue;
                }
                let everyone = peers.iter().all(|p| p.heard && m.context.leq(&p.known));
                let too_old = ret.max_age_ms.is_some_and(|max| age >= max);
                if everyone || too_old {
                    if !everyone {
                        st.floor.join(&m.context);
                    }
                    write_meta(tx, &key, Some(&m), None)?;
                    n += 1;
                }
            }
            save_state(tx, &st)?;
            Ok(n)
        })
    }
}

/// What [`sync_pair`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncSummary {
    pub bundles: usize,
    pub applied: usize,
    pub conflicts: usize,
    pub restored: usize,
}

/// Two-way sync of two replicas in this process until neither has anything the other lacks.
/// Each bundle carries at most `max_entries` records and is applied in its own transaction,
/// so an interrupted sync keeps what was applied and continues from there.
pub fn sync_pair(a: &Replica<'_>, b: &Replica<'_>, max_entries: usize) -> Result<SyncSummary> {
    let mut s = SyncSummary::default();
    let mut diverged_rounds = 0;
    for _ in 0..100_000 {
        let mut progress = false;
        let mut diverged = None;
        for (x, y) in [(a, b), (b, a)] {
            let ex = x.export(&y.cursor()?, max_entries)?;
            s.bundles += 1;
            match y.apply(&ex.bytes)? {
                Applied::Applied(r) => {
                    s.applied += r.applied;
                    s.conflicts += r.conflicts;
                    progress |= ex.more;
                }
                Applied::Restored { .. } => {
                    s.restored += 1;
                    progress = true;
                }
                Applied::Stale { reason } | Applied::Diverged { reason } => diverged = Some(reason),
                Applied::NotYet { reason } => return Err(Error::conflict(reason)),
            }
        }
        if let Some(reason) = diverged {
            diverged_rounds += 1;
            if diverged_rounds > 2 {
                return Err(Error::conflict(format!("diverged: {reason}")));
            }
            progress = true;
        }
        if !progress {
            return Ok(s);
        }
    }
    Err(Error::conflict("sync did not finish"))
}
