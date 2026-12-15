//! Change feed: a durable, bounded log of what every write transaction changed (ADR 0011).
//!
//! Off by default. [`Db::enable_change_feed`] sets feature flag bit 1 (older builds then
//! refuse the file, as they do for indexes) and from then on every write transaction that
//! changes something gets the next **commit sequence number** and writes, in the same
//! transaction, one header and one entry per change. Because it is the same transaction, the
//! log is exactly as atomic and durable as the data on every backend, encrypted or not.
//!
//! An entry names what changed (collection and record id, stream and event, agent, task) and
//! its version. It does not copy the value: a consumer reads the value from the database,
//! ideally from the same [`crate::Snapshot`] it read the feed from (ADR 0011 explains why).
//!
//! A [`FeedPosition`] is (database id, commit seq, commit token). The token is random per
//! commit, so a position names one exact commit of one exact history. If the database is
//! restored from an older copy, or loses commits, and is written again, the commit at that
//! sequence number has a different token and the position is reported as
//! [`FeedBatch::Diverged`]: the consumer must rebuild.
//!
//! Registered consumers ([`WriteTxn::feed_register`]) hold back trimming until they
//! acknowledge. Retention keeps at least `keep_commits` commits; if `max_commits` is set and
//! a registered consumer is so far behind that keeping its changes would exceed it, the
//! oldest commits are dropped anyway and that consumer is marked as fallen behind.

use crate::{meta_key, read_u64, write_u64, Db, Read, WriteTxn, MAX_SCAN_LIMIT};
use driply_storage::{random, KvRead, KvWrite};
use driply_types::{prefix_end, tag, validate_id, Error, KeyBuf, Result, Value};
use std::fmt;

/// Feature flag bit 1: this file keeps a change feed. A build that does not know the bit
/// refuses the file, so no build can write to it without logging the change.
pub const FEATURE_CHANGE_FEED: u64 = 1 << 1;

/// Trimming waits until this many commits beyond `keep_commits` have piled up, so that most
/// commits do no trimming work at all.
const TRIM_SLACK: u64 = 64;
/// Log keys one commit deletes at most while trimming (a single commit is never split).
const TRIM_BUDGET: usize = 4096;
/// Keys deleted per transaction by `disable_change_feed` and the leftover purge.
const PURGE_BATCH: usize = 10_000;

/// Random identity given to a database the first time its change feed is enabled. (A new
/// file is created exactly as before ADR 0011, without one.) A copy made by `Db::backup` or
/// by copying the file has the same identity: it names a history, not a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DatabaseId(pub [u8; 16]);

impl fmt::Display for DatabaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl DatabaseId {
    /// Parse the 32 hexadecimal characters `Display` writes.
    pub fn parse(s: &str) -> Result<DatabaseId> {
        let bad = || Error::invalid(format!("{s:?} is not a database id (32 hexadecimal characters)"));
        if s.len() != 32 || !s.is_ascii() {
            return Err(bad());
        }
        let mut out = [0u8; 16];
        for (i, b) in out.iter_mut().enumerate() {
            *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| bad())?;
        }
        Ok(DatabaseId(out))
    }
}

/// A point in one database's commit history: "everything up to and including commit `seq`".
/// Consumers store it (for example next to their own index) and pass it back to read on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FeedPosition {
    pub database: DatabaseId,
    pub seq: u64,
    /// Random value written with commit `seq`. Two different histories that both reach `seq`
    /// have different tokens there (with overwhelming probability: 1 in 2^64 per check).
    pub token: u64,
}

impl FeedPosition {
    /// 32 bytes: database id, seq (big-endian), token (big-endian). For storing.
    pub fn to_bytes(&self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[..16].copy_from_slice(&self.database.0);
        out[16..24].copy_from_slice(&self.seq.to_be_bytes());
        out[24..].copy_from_slice(&self.token.to_be_bytes());
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<FeedPosition> {
        let b: &[u8; 32] = bytes.try_into().map_err(|_| Error::invalid("a feed position is 32 bytes"))?;
        Ok(FeedPosition {
            database: DatabaseId(b[..16].try_into().unwrap()),
            seq: u64::from_be_bytes(b[16..24].try_into().unwrap()),
            token: u64::from_be_bytes(b[24..].try_into().unwrap()),
        })
    }
}

/// One thing a commit changed. Values are not copied: read them from the database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// The record was created or replaced and is now at `version`.
    RecordPut { collection: String, id: String, version: u64 },
    /// The record was deleted; `version` is the version it had.
    RecordDeleted { collection: String, id: String, version: u64 },
    /// An event was appended to a stream with sequence number `seq`.
    EventAppended { stream: String, event_id: String, seq: u64 },
    /// Events with sequence numbers up to `through` were deleted from the stream.
    EventsTrimmed { stream: String, through: u64 },
    /// A stream consumer's offset was set to `offset` (acknowledge or reset).
    ConsumerMoved { stream: String, consumer: String, offset: u64 },
    /// An agent checkpoint is now at `version`.
    Checkpoint { agent: String, version: u64 },
    /// A task was created or changed and is now at `version`.
    Task { id: String, version: u64 },
}

impl Change {
    fn parts(&self) -> (i64, &str, &str, u64) {
        match self {
            Change::RecordPut { collection, id, version } => (1, collection, id, *version),
            Change::RecordDeleted { collection, id, version } => (2, collection, id, *version),
            Change::EventAppended { stream, event_id, seq } => (3, stream, event_id, *seq),
            Change::EventsTrimmed { stream, through } => (4, stream, "", *through),
            Change::ConsumerMoved { stream, consumer, offset } => (5, stream, consumer, *offset),
            Change::Checkpoint { agent, version } => (6, "", agent, *version),
            Change::Task { id, version } => (7, "", id, *version),
        }
    }

    /// `[kind, name, id, number]` in the project's value encoding. Frozen by a test.
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let (kind, name, id, n) = self.parts();
        Value::List(vec![Value::Int(kind), Value::Str(name.into()), Value::Str(id.into()), Value::Int(n as i64)])
            .encode()
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Change> {
        let bad = || Error::corrupt("malformed change feed entry");
        let Value::List(parts) = Value::decode(bytes)? else { return Err(bad()) };
        let [Value::Int(kind), Value::Str(name), Value::Str(id), Value::Int(n)] =
            <[Value; 4]>::try_from(parts).map_err(|_| bad())?
        else {
            return Err(bad());
        };
        let n = n as u64;
        Ok(match kind {
            1 => Change::RecordPut { collection: name, id, version: n },
            2 => Change::RecordDeleted { collection: name, id, version: n },
            3 => Change::EventAppended { stream: name, event_id: id, seq: n },
            4 => Change::EventsTrimmed { stream: name, through: n },
            5 => Change::ConsumerMoved { stream: name, consumer: id, offset: n },
            6 => Change::Checkpoint { agent: id, version: n },
            7 => Change::Task { id, version: n },
            _ => return Err(bad()),
        })
    }

    /// Changes to the same thing inside one transaction keep only the last one: a consumer
    /// reads the current value anyway. Appends and trims are all kept.
    pub(crate) fn merge_key(&self) -> Option<(i64, String, String)> {
        let (kind, name, id, _) = self.parts();
        let class = match kind {
            1 | 2 => 1,
            5..=7 => kind,
            _ => return None,
        };
        Some((class, name.to_string(), id.to_string()))
    }
}

/// Everything one write transaction changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedCommit {
    pub seq: u64,
    pub token: u64,
    pub changes: Vec<Change>,
}

/// The answer to "what changed after this position?".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedBatch {
    /// Whole commits in order (possibly none). `last` is the position after the last one
    /// returned (the position asked about if none); `head` is the newest commit there is.
    Changes { commits: Vec<FeedCommit>, last: FeedPosition, head: u64 },
    /// The changes right after the position were trimmed away. Rebuild from a snapshot and
    /// continue from its position.
    FellBehind { oldest_available: u64 },
    /// The position is not part of this database's history: another database, or this one
    /// went back in time (restored from an older copy, or commits lost) and possibly was
    /// written again. Rebuild from a snapshot and continue from its position.
    Diverged { reason: String },
}

/// How much of the log is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedRetention {
    /// Keep at least this many of the newest commits, even when every registered consumer has
    /// acknowledged them (readers that are not registered rely on this). At least 1.
    pub keep_commits: u64,
    /// Never keep more than this many commits. If a registered consumer has not acknowledged
    /// that far back, the oldest are dropped anyway and the consumer is marked as fallen
    /// behind. `None`: never drop what a registered consumer has not acknowledged (the log
    /// then grows for as long as a consumer lags).
    pub max_commits: Option<u64>,
}

impl Default for FeedRetention {
    fn default() -> Self {
        FeedRetention { keep_commits: 10_000, max_commits: Some(1_000_000) }
    }
}

/// A registered consumer and the position it acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedConsumer {
    pub name: String,
    pub position: FeedPosition,
    /// Commits it had not acknowledged were dropped (retention `max_commits`). It must
    /// rebuild and register again.
    pub fell_behind: bool,
}

/// What `Db::feed_status` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedStatus {
    pub head: FeedPosition,
    /// Oldest commit still in the log.
    pub oldest_available: u64,
    pub retention: FeedRetention,
    pub consumers: Vec<FeedConsumer>,
    /// Commits in the log right now.
    pub retained_commits: u64,
}

// ---------------------------------------------------------------------------
// Storage layout
// ---------------------------------------------------------------------------

/// `meta/feed`: five big-endian u64 values. Kept when the feed is disabled, so that
/// sequence numbers continue if it is enabled again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FeedMeta {
    head: u64,
    oldest: u64,
    /// Token of commit `oldest - 1` if it was trimmed away (so a position there can still be
    /// checked); 0 when none was.
    trimmed_token: u64,
    keep: u64,
    /// 0 = no maximum.
    max: u64,
}

impl FeedMeta {
    fn encode(&self) -> Vec<u8> {
        [self.head, self.oldest, self.trimmed_token, self.keep, self.max].iter().flat_map(|n| n.to_be_bytes()).collect()
    }
    fn decode(b: &[u8]) -> Result<FeedMeta> {
        if b.len() != 40 {
            return Err(Error::corrupt("change feed state is not 40 bytes"));
        }
        let n = |i: usize| u64::from_be_bytes(b[i * 8..i * 8 + 8].try_into().unwrap());
        Ok(FeedMeta { head: n(0), oldest: n(1), trimmed_token: n(2), keep: n(3), max: n(4) })
    }
    fn retention(&self) -> FeedRetention {
        FeedRetention { keep_commits: self.keep, max_commits: (self.max != 0).then_some(self.max) }
    }
}

fn commit_key(ws: u64, seq: u64) -> Vec<u8> {
    KeyBuf::new(tag::FEED_COMMIT, ws).u64(seq).build()
}
fn change_key(ws: u64, seq: u64, index: u32) -> Vec<u8> {
    KeyBuf::new(tag::FEED_CHANGE, ws).u64(seq).u32(index).build()
}
fn changes_of(ws: u64, seq: u64) -> (Vec<u8>, Vec<u8>) {
    let start = KeyBuf::new(tag::FEED_CHANGE, ws).u64(seq).build();
    let end = prefix_end(&start);
    (start, end)
}
fn consumer_key(ws: u64, name: &str) -> Vec<u8> {
    KeyBuf::new(tag::FEED_CONSUMER, ws).tail(name.as_bytes()).build()
}

/// Header of a commit: token (8 bytes) and number of changes (4 bytes), big-endian.
fn encode_header(token: u64, count: u32) -> Vec<u8> {
    let mut v = token.to_be_bytes().to_vec();
    v.extend_from_slice(&count.to_be_bytes());
    v
}
fn decode_header(b: &[u8]) -> Result<(u64, u32)> {
    if b.len() != 12 {
        return Err(Error::corrupt("change feed commit header is not 12 bytes"));
    }
    Ok((u64::from_be_bytes(b[..8].try_into().unwrap()), u32::from_be_bytes(b[8..].try_into().unwrap())))
}

/// Consumer: acknowledged seq, its token, fell-behind flag (17 bytes).
fn encode_consumer(seq: u64, token: u64, fell_behind: bool) -> Vec<u8> {
    let mut v = seq.to_be_bytes().to_vec();
    v.extend_from_slice(&token.to_be_bytes());
    v.push(u8::from(fell_behind));
    v
}
fn decode_consumer(b: &[u8]) -> Result<(u64, u64, bool)> {
    if b.len() != 17 || b[16] > 1 {
        return Err(Error::corrupt("change feed consumer entry is malformed"));
    }
    Ok((u64::from_be_bytes(b[..8].try_into().unwrap()), u64::from_be_bytes(b[8..16].try_into().unwrap()), b[16] == 1))
}

fn load_meta(kv: &dyn KvRead) -> Result<Option<FeedMeta>> {
    kv.get(&meta_key("feed"))?.map(|b| FeedMeta::decode(&b)).transpose()
}

pub(crate) fn load_database_id(kv: &dyn KvRead) -> Result<Option<DatabaseId>> {
    match kv.get(&meta_key("database_id"))? {
        None => Ok(None),
        Some(b) => {
            Ok(Some(DatabaseId(b.as_slice().try_into().map_err(|_| Error::corrupt("database id is not 16 bytes"))?)))
        }
    }
}

pub(crate) fn new_database_id(kv: &mut dyn KvWrite) -> Result<DatabaseId> {
    let id = DatabaseId(random::<16>()?);
    kv.put(&meta_key("database_id"), &id.0)?;
    Ok(id)
}

fn feature_on(kv: &dyn KvRead) -> Result<bool> {
    Ok(read_u64(kv, &meta_key("feature_flags"))?.unwrap_or(0) & FEATURE_CHANGE_FEED != 0)
}

/// The feed's state in this view, or an error saying it is off.
fn enabled_meta(kv: &dyn KvRead) -> Result<(FeedMeta, DatabaseId)> {
    let not_enabled = || Error::invalid("the change feed is not enabled on this database (Db::enable_change_feed)");
    if !feature_on(kv)? {
        return Err(not_enabled());
    }
    let meta = load_meta(kv)?.ok_or_else(|| Error::corrupt("change feed is enabled but has no state"))?;
    let id =
        load_database_id(kv)?.ok_or_else(|| Error::corrupt("change feed is enabled but the database has no id"))?;
    Ok((meta, id))
}

fn header_token(kv: &dyn KvRead, ws: u64, seq: u64) -> Result<u64> {
    let h = kv
        .get(&commit_key(ws, seq))?
        .ok_or_else(|| Error::corrupt(format!("change feed commit {seq} is missing from the log")))?;
    Ok(decode_header(&h)?.0)
}

enum Check {
    Valid,
    FellBehind(u64),
    Diverged(String),
}

fn check(kv: &dyn KvRead, ws: u64, meta: &FeedMeta, id: DatabaseId, at: &FeedPosition) -> Result<Check> {
    if at.database != id {
        return Ok(Check::Diverged(format!(
            "the position belongs to database {}, not to this one ({id})",
            at.database
        )));
    }
    if at.seq > meta.head {
        return Ok(Check::Diverged(format!(
            "the position is at commit {} but this database's last commit is {}: it was restored from an older \
             copy or lost commits",
            at.seq, meta.head
        )));
    }
    let token = if at.seq >= meta.oldest {
        header_token(kv, ws, at.seq)?
    } else if at.seq + 1 == meta.oldest && meta.trimmed_token != 0 {
        meta.trimmed_token
    } else {
        return Ok(Check::FellBehind(meta.oldest));
    };
    if token != at.token {
        return Ok(Check::Diverged(format!(
            "commit {} in this database is not the commit the position refers to: the database went back in time \
             (restored from an older copy, or commits lost) and was written again since",
            at.seq
        )));
    }
    Ok(Check::Valid)
}

fn read_commit(kv: &dyn KvRead, ws: u64, seq: u64) -> Result<FeedCommit> {
    let h = kv
        .get(&commit_key(ws, seq))?
        .ok_or_else(|| Error::corrupt(format!("change feed commit {seq} is missing from the log")))?;
    let (token, count) = decode_header(&h)?;
    let (mut start, end) = changes_of(ws, seq);
    let mut changes = Vec::with_capacity(count as usize);
    loop {
        let page = kv.scan(&start, &end, MAX_SCAN_LIMIT, false)?;
        for (_, v) in &page {
            changes.push(Change::decode(v)?);
        }
        match page.last() {
            Some((k, _)) if page.len() == MAX_SCAN_LIMIT => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    if changes.len() != count as usize {
        return Err(Error::corrupt(format!(
            "change feed commit {seq} says {count} changes but {} are stored",
            changes.len()
        )));
    }
    Ok(FeedCommit { seq, token, changes })
}

/// Change feed reads, on read transactions, write transactions and snapshots alike.
pub trait FeedRead: Read {
    /// Whether this database keeps a change feed.
    fn feed_enabled(&self) -> Result<bool> {
        feature_on(self.kv())
    }

    /// The database's identity; `None` until the change feed is first enabled.
    fn database_id(&self) -> Result<Option<DatabaseId>> {
        load_database_id(self.kv())
    }

    /// Position of the newest commit in this view. Error if the feed is off.
    fn feed_head(&self) -> Result<FeedPosition> {
        let (meta, id) = enabled_meta(self.kv())?;
        let token = if meta.head >= meta.oldest { header_token(self.kv(), self.workspace(), meta.head)? } else { 0 };
        Ok(FeedPosition { database: id, seq: meta.head, token })
    }

    /// Whole commits after `after`, oldest first, up to about `max_changes` changes. A commit
    /// is never split: the first one is returned even if it alone has more changes. At most
    /// [`MAX_SCAN_LIMIT`] commits per call.
    ///
    /// Read this from a [`crate::Snapshot`] and fetch the values from the same snapshot to get
    /// a consistent cut; `last` is then the position of that cut.
    fn feed_read(&self, after: &FeedPosition, max_changes: usize) -> Result<FeedBatch> {
        let kv = self.kv();
        let ws = self.workspace();
        let (meta, id) = enabled_meta(kv)?;
        match check(kv, ws, &meta, id, after)? {
            Check::Valid => {}
            Check::FellBehind(oldest_available) => return Ok(FeedBatch::FellBehind { oldest_available }),
            Check::Diverged(reason) => return Ok(FeedBatch::Diverged { reason }),
        }
        let mut commits = Vec::new();
        let mut total = 0usize;
        let mut last = *after;
        let mut seq = after.seq;
        while seq < meta.head && commits.len() < MAX_SCAN_LIMIT && total < max_changes.max(1) {
            seq += 1;
            let h = kv
                .get(&commit_key(ws, seq))?
                .ok_or_else(|| Error::corrupt(format!("change feed commit {seq} is missing from the log")))?;
            let (_, count) = decode_header(&h)?;
            if !commits.is_empty() && total + count as usize > max_changes {
                break;
            }
            let commit = read_commit(kv, ws, seq)?;
            total += commit.changes.len();
            last = FeedPosition { database: id, seq, token: commit.token };
            commits.push(commit);
        }
        Ok(FeedBatch::Changes { commits, last, head: meta.head })
    }

    fn feed_consumer(&self, name: &str) -> Result<Option<FeedConsumer>> {
        validate_id("feed consumer", name)?;
        let (_, id) = enabled_meta(self.kv())?;
        match self.kv().get(&consumer_key(self.workspace(), name))? {
            None => Ok(None),
            Some(b) => {
                let (seq, token, fell_behind) = decode_consumer(&b)?;
                Ok(Some(FeedConsumer {
                    name: name.to_string(),
                    position: FeedPosition { database: id, seq, token },
                    fell_behind,
                }))
            }
        }
    }

    fn feed_consumers(&self) -> Result<Vec<FeedConsumer>> {
        let (_, id) = enabled_meta(self.kv())?;
        consumers(self.kv(), self.workspace(), id)
    }

    /// Head, retention, oldest commit kept and consumers. `None` if the feed is off.
    fn feed_status(&self) -> Result<Option<FeedStatus>> {
        if !self.feed_enabled()? {
            return Ok(None);
        }
        let (meta, id) = enabled_meta(self.kv())?;
        Ok(Some(FeedStatus {
            head: self.feed_head()?,
            oldest_available: meta.oldest,
            retention: meta.retention(),
            consumers: consumers(self.kv(), self.workspace(), id)?,
            retained_commits: (meta.head + 1).saturating_sub(meta.oldest),
        }))
    }
}

impl<T: Read + ?Sized> FeedRead for T {}

fn consumers(kv: &dyn KvRead, ws: u64, id: DatabaseId) -> Result<Vec<FeedConsumer>> {
    let prefix = KeyBuf::new(tag::FEED_CONSUMER, ws).build();
    kv.scan(&prefix, &prefix_end(&prefix), MAX_SCAN_LIMIT, false)?
        .into_iter()
        .map(|(k, v)| {
            let (seq, token, fell_behind) = decode_consumer(&v)?;
            let name = String::from_utf8(k[prefix.len()..].to_vec())
                .map_err(|_| Error::corrupt("feed consumer name is not UTF-8"))?;
            Ok(FeedConsumer { name, position: FeedPosition { database: id, seq, token }, fell_behind })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// Called by `WriteTxn::commit` when the transaction changed something and the feed is on:
/// assigns the next commit sequence number and writes the header and entries.
pub(crate) fn record_commit(kv: &mut dyn KvWrite, ws: u64, changes: &[Change]) -> Result<u64> {
    let mut meta = load_meta(kv)?.ok_or_else(|| Error::corrupt("change feed is enabled but has no state"))?;
    let seq = meta.head.checked_add(1).ok_or_else(|| Error::corrupt("no commit sequence numbers left"))?;
    let count = u32::try_from(changes.len())
        .map_err(|_| Error::QuotaExhausted("one transaction cannot change more than 4 billion things".into()))?;
    let token = u64::from_be_bytes(random::<8>()?);
    kv.put(&commit_key(ws, seq), &encode_header(token, count))?;
    for (i, c) in changes.iter().enumerate() {
        kv.put(&change_key(ws, seq, i as u32), &c.encode()?)?;
    }
    meta.head = seq;
    let retained = meta.head + 1 - meta.oldest;
    let over_max = meta.max != 0 && retained > meta.max;
    if over_max || retained > meta.keep.saturating_add(TRIM_SLACK) {
        trim(kv, ws, &mut meta, TRIM_BUDGET)?;
    }
    kv.put(&meta_key("feed"), &meta.encode())?;
    Ok(seq)
}

/// Drop old commits as retention allows, deleting at most about `budget` keys (whole
/// commits only). Returns how many commits were dropped.
fn trim(kv: &mut dyn KvWrite, ws: u64, meta: &mut FeedMeta, budget: usize) -> Result<u64> {
    let mut target = meta.head.saturating_sub(meta.keep.max(1));
    let id =
        load_database_id(kv)?.ok_or_else(|| Error::corrupt("change feed is enabled but the database has no id"))?;
    let registered = consumers(kv, ws, id)?;
    if let Some(min_ack) = registered.iter().filter(|c| !c.fell_behind).map(|c| c.position.seq).min() {
        target = target.min(min_ack);
    }
    if meta.max != 0 {
        // Keep at most `max` commits, whoever has not read them.
        target = target.max(meta.head.saturating_sub(meta.max));
    }
    let mut dropped = 0u64;
    let mut deleted = 0usize;
    while meta.oldest <= target && deleted < budget {
        let seq = meta.oldest;
        let token = header_token(kv, ws, seq)?;
        let (start, end) = changes_of(ws, seq);
        loop {
            let page = kv.scan(&start, &end, MAX_SCAN_LIMIT, false)?;
            for (k, _) in &page {
                kv.delete(k)?;
            }
            deleted += page.len();
            if page.len() < MAX_SCAN_LIMIT {
                break;
            }
        }
        kv.delete(&commit_key(ws, seq))?;
        deleted += 1;
        meta.trimmed_token = token;
        meta.oldest = seq + 1;
        dropped += 1;
    }
    // Registered consumers whose acknowledged commit can no longer be checked fell behind.
    if dropped > 0 {
        for c in registered.iter().filter(|c| !c.fell_behind && c.position.seq + 1 < meta.oldest) {
            kv.put(&consumer_key(ws, &c.name), &encode_consumer(c.position.seq, c.position.token, true))?;
        }
    }
    Ok(dropped)
}

fn validate_retention(r: &FeedRetention) -> Result<()> {
    if r.keep_commits == 0 {
        return Err(Error::invalid("feed retention must keep at least 1 commit"));
    }
    if let Some(max) = r.max_commits {
        if max < r.keep_commits {
            return Err(Error::invalid(format!(
                "feed retention max_commits ({max}) must be at least keep_commits ({})",
                r.keep_commits
            )));
        }
    }
    Ok(())
}

/// Delete up to `batch` leftover log keys (commits, entries, consumers). Returns how many.
fn purge_some(kv: &mut dyn KvWrite, ws: u64, batch: usize) -> Result<usize> {
    let mut deleted = 0;
    for t in [tag::FEED_CHANGE, tag::FEED_COMMIT, tag::FEED_CONSUMER] {
        let prefix = KeyBuf::new(t, ws).build();
        let page = kv.scan(&prefix, &prefix_end(&prefix), batch - deleted, false)?;
        for (k, _) in &page {
            kv.delete(k)?;
        }
        deleted += page.len();
        if deleted >= batch {
            break;
        }
    }
    Ok(deleted)
}

impl WriteTxn<'_> {
    /// Remember a change for the feed, if the feed is on. Called after the write succeeded.
    pub(crate) fn note(&mut self, change: Change) -> Result<()> {
        if self.feature_flags()? & FEATURE_CHANGE_FEED == 0 {
            return Ok(());
        }
        if let Some(key) = change.merge_key() {
            if let Some(&i) = self.feed_slots.get(&key) {
                self.feed_changes[i] = change;
                return Ok(());
            }
            self.feed_slots.insert(key, self.feed_changes.len());
        }
        self.feed_changes.push(change);
        Ok(())
    }

    /// Register (or re-register) a consumer that has processed everything up to `at`.
    /// Commits after `at` are kept for it until it acknowledges them. `at` must be a valid
    /// position of this database (typically `Snapshot::feed_head` of the snapshot the
    /// consumer rebuilt from). Registering clears a fell-behind mark.
    pub fn feed_register(&mut self, name: &str, at: &FeedPosition) -> Result<()> {
        validate_id("feed consumer", name)?;
        self.require_valid(at)?;
        self.kv.put(&consumer_key(self.ws, name), &encode_consumer(at.seq, at.token, false))
    }

    /// Record that `name` has processed everything up to `at`. Never moves backwards (an
    /// older position is ignored). Refused if the consumer is not registered or fell behind.
    pub fn feed_ack(&mut self, name: &str, at: &FeedPosition) -> Result<()> {
        let current = self
            .feed_consumer(name)?
            .ok_or_else(|| Error::invalid(format!("feed consumer {name:?} is not registered")))?;
        if current.fell_behind {
            return Err(Error::conflict(format!(
                "feed consumer {name:?} fell behind (changes it had not acknowledged were dropped); rebuild and \
                 register it again"
            )));
        }
        self.require_valid(at)?;
        if at.seq <= current.position.seq {
            return Ok(());
        }
        self.kv.put(&consumer_key(self.ws, name), &encode_consumer(at.seq, at.token, false))
    }

    /// Remove a registered consumer. Returns whether it existed.
    pub fn feed_unregister(&mut self, name: &str) -> Result<bool> {
        validate_id("feed consumer", name)?;
        enabled_meta(&*self.kv)?;
        self.kv.delete(&consumer_key(self.ws, name))
    }

    fn require_valid(&self, at: &FeedPosition) -> Result<()> {
        let (meta, id) = enabled_meta(&*self.kv)?;
        match check(&*self.kv, self.ws, &meta, id, at)? {
            Check::Valid => Ok(()),
            Check::FellBehind(oldest) => Err(Error::conflict(format!(
                "feed position {} is older than the oldest commit kept ({oldest})",
                at.seq
            ))),
            Check::Diverged(reason) => Err(Error::conflict(reason)),
        }
    }
}

impl Db {
    /// Turn the change feed on (or change its retention if it is on). Returns the position
    /// from which changes are recorded: everything after it is in the feed.
    ///
    /// Sets feature flag bit 1, so builds without change feed support refuse the file
    /// from now on; [`Db::disable_change_feed`] makes it readable by them again.
    pub fn enable_change_feed(&self, retention: FeedRetention) -> Result<FeedPosition> {
        validate_retention(&retention)?;
        let ws = self.workspace();
        if self.read()?.feed_enabled()? {
            self.update(|t| {
                let mut meta = load_meta(&*t.kv)?.ok_or_else(|| Error::corrupt("change feed has no state"))?;
                meta.keep = retention.keep_commits;
                meta.max = retention.max_commits.unwrap_or(0);
                t.kv.put(&meta_key("feed"), &meta.encode())
            })?;
            return self.read()?.feed_head();
        }
        // Leftovers of an interrupted disable go first, in batches.
        while self.update(|t| purge_some(&mut *t.kv, ws, PURGE_BATCH))? > 0 {}
        self.update(|t| {
            if feature_on(&*t.kv)? {
                return Err(Error::conflict("the change feed was enabled by someone else meanwhile"));
            }
            if load_database_id(&*t.kv)?.is_none() {
                new_database_id(&mut *t.kv)?;
            }
            let previous = load_meta(&*t.kv)?.map_or(0, |m| m.head);
            let seq = previous.checked_add(1).ok_or_else(|| Error::corrupt("no commit sequence numbers left"))?;
            let token = u64::from_be_bytes(random::<8>()?);
            // The enabling commit itself has no changes; its header makes it a valid position.
            t.kv.put(&commit_key(ws, seq), &encode_header(token, 0))?;
            let meta = FeedMeta {
                head: seq,
                oldest: seq,
                trimmed_token: 0,
                keep: retention.keep_commits,
                max: retention.max_commits.unwrap_or(0),
            };
            t.kv.put(&meta_key("feed"), &meta.encode())?;
            let key = meta_key("feature_flags");
            let flags = read_u64(&*t.kv, &key)?.unwrap_or(0);
            write_u64(&mut *t.kv, &key, flags | FEATURE_CHANGE_FEED)?;
            t.flags = Some(flags | FEATURE_CHANGE_FEED);
            Ok(())
        })?;
        self.read()?.feed_head()
    }

    /// Turn the change feed off and delete the log and its consumers (in batches). Refused
    /// while consumers are registered unless `force`. Sequence numbers and the database id
    /// are kept. If interrupted, calling it again (or enabling) finishes the clean-up.
    pub fn disable_change_feed(&self, force: bool) -> Result<()> {
        let ws = self.workspace();
        self.update(|t| {
            if !feature_on(&*t.kv)? {
                return Ok(());
            }
            let (_, id) = enabled_meta(&*t.kv)?;
            let registered = consumers(&*t.kv, ws, id)?;
            if !registered.is_empty() && !force {
                let names: Vec<_> = registered.iter().map(|c| c.name.as_str()).collect();
                return Err(Error::conflict(format!(
                    "feed consumers {names:?} are registered; unregister them or force"
                )));
            }
            let key = meta_key("feature_flags");
            let flags = read_u64(&*t.kv, &key)?.unwrap_or(0);
            write_u64(&mut *t.kv, &key, flags & !FEATURE_CHANGE_FEED)?;
            t.flags = Some(flags & !FEATURE_CHANGE_FEED);
            Ok(())
        })?;
        while self.update(|t| purge_some(&mut *t.kv, ws, PURGE_BATCH))? > 0 {}
        Ok(())
    }

    /// Apply retention now, in batches, instead of waiting for later commits to do it.
    /// Returns how many commits were dropped.
    pub fn trim_change_feed(&self) -> Result<u64> {
        let ws = self.workspace();
        let mut total = 0;
        loop {
            let n = self.update(|t| {
                let mut meta = enabled_meta(&*t.kv)?.0;
                let n = trim(&mut *t.kv, ws, &mut meta, TRIM_BUDGET)?;
                if n > 0 {
                    t.kv.put(&meta_key("feed"), &meta.encode())?;
                }
                Ok(n)
            })?;
            if n == 0 {
                return Ok(total);
            }
            total += n;
        }
    }

    /// Head, retention and consumers; `None` if the feed is off.
    pub fn feed_status(&self) -> Result<Option<FeedStatus>> {
        self.read()?.feed_status()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Written by hand from the layout above. If this fails, the stored form of the feed
    /// changed and files written before would be misread.
    #[test]
    fn stored_forms_are_frozen() {
        assert_eq!(hex(&encode_header(0x0102030405060708, 3)), "010203040506070800000003");
        assert_eq!(hex(&encode_consumer(5, 9, true)), "0000000000000005000000000000000901");
        let meta = FeedMeta { head: 1, oldest: 2, trimmed_token: 3, keep: 4, max: 0 };
        assert_eq!(
            hex(&meta.encode()),
            "0000000000000001000000000000000200000000000000030000000000000004\
             0000000000000000"
        );
        assert_eq!(hex(&commit_key(1, 7)), "4000000000000000010000000000000007");
        assert_eq!(
            hex(&change_key(1, 7, 2)),
            "41000000000000000100000000000000070000000\
2"
        );
        assert_eq!(hex(&consumer_key(1, "ix")), "4200000000000000016978");
        let c = Change::RecordPut { collection: "c".into(), id: "a".into(), version: 2 };
        assert_eq!(
            c.encode().unwrap(),
            Value::List(vec![1.into(), "c".into(), "a".into(), 2.into()]).encode().unwrap()
        );
    }

    #[test]
    fn changes_round_trip_and_bad_entries_are_corruption() {
        let all = [
            Change::RecordPut { collection: "c".into(), id: "a".into(), version: 2 },
            Change::RecordDeleted { collection: "c".into(), id: "a".into(), version: 3 },
            Change::EventAppended { stream: "s".into(), event_id: "e".into(), seq: u64::MAX },
            Change::EventsTrimmed { stream: "s".into(), through: 4 },
            Change::ConsumerMoved { stream: "s".into(), consumer: "r".into(), offset: 5 },
            Change::Checkpoint { agent: "ag".into(), version: 6 },
            Change::Task { id: "t".into(), version: 7 },
        ];
        for c in all {
            assert_eq!(Change::decode(&c.encode().unwrap()).unwrap(), c);
        }
        for bad in [
            Value::Int(1),
            Value::List(vec![]),
            Value::List(vec![9.into(), "".into(), "".into(), 0.into()]),
            Value::List(vec![1.into(), 1.into(), "".into(), 0.into()]),
        ] {
            assert!(matches!(Change::decode(&bad.encode().unwrap()), Err(Error::Corruption(_))), "{bad:?}");
        }
    }

    #[test]
    fn positions_and_ids_round_trip() {
        let p = FeedPosition { database: DatabaseId([0xAB; 16]), seq: 42, token: 7 };
        assert_eq!(FeedPosition::from_bytes(&p.to_bytes()).unwrap(), p);
        assert!(FeedPosition::from_bytes(&[0; 31]).is_err());
        let id = DatabaseId([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 255]);
        assert_eq!(id.to_string(), "0102030405060708090a0b0c0d0e0fff");
        assert_eq!(DatabaseId::parse(&id.to_string()).unwrap(), id);
        assert!(DatabaseId::parse("xyz").is_err());
        assert!(DatabaseId::parse(&"g".repeat(32)).is_err());
    }
}
