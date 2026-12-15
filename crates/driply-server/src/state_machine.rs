//! The Raft state machine of one group: a bounded set of `driply-core` workspace
//! databases plus one small group database for membership.
//!
//! Directory layout of one node's replica of one group:
//!
//! ```text
//! <dir>/state/CURRENT              which generation is live (a number)
//! <dir>/state/gen-<n>/group.drip   membership and its log position
//! <dir>/state/gen-<n>/ws-<id>.drip one file per workspace
//! <dir>/snapshot/snap-*.snap       the newest snapshot built or installed here
//! ```
//!
//! How apply stays correct across restarts: each command runs in one write transaction
//! on its workspace, and that same transaction stores the log position of the command.
//! Apply is serial and every commit is synced, so the highest stored position across
//! all files is the last applied entry. A command at or below its workspace's stored
//! position is skipped, so replaying an entry is harmless.
//!
//! How a snapshot is installed without a half-installed state: it is unpacked into a new
//! generation directory, and only then is `CURRENT` switched by one atomic rename.

use crate::command::range_digest;
use crate::{io_err, Command, CommandResult, LogId, Op, OpResult, ReadCheck, TypeConfig, COMMAND_VERSION};
use driply_core::{Db, Error, Options, Read as _, StateRead as _, StreamRead as _, Value, WriteTxn};
use futures_util::{Stream, TryStreamExt};
use openraft::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

/// Reserved collection holding replication bookkeeping in every database of a group.
/// SPIKE NOTE: a real collection that a client could name. The server needs a keyspace
/// in core that the public API cannot reach (design doc, section 3).
const RAFT: &str = "_raft";
/// Reserved collection: command ID -> stored result, for retries.
const CMD: &str = "_cmd";
const APPLIED: &str = "applied";
const MEMBERSHIP: &str = "membership";
const CLOCK: &str = "clock";
const EPOCH: &str = "epoch";

const SNAPSHOT_MAGIC: &[u8; 10] = b"DRIPSNAP1\n";

type Membership = StoredMembershipOf<TypeConfig>;
type SnapshotMeta = SnapshotMetaOf<TypeConfig>;

// ---------------------------------------------------------------------------
// One command, one write transaction
// ---------------------------------------------------------------------------

/// Why a command stopped before finishing.
enum Stop {
    /// A deterministic refusal: every replica reaches the same verdict from the same
    /// state. Nothing is written except the bookkeeping; the client gets the code.
    Reject { code: &'static str, message: String },
    /// This replica cannot apply the entry (I/O failure, corruption, a command version it
    /// does not know). Apply stops; the node must not go on and diverge.
    Fatal(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Stop {
        match e {
            Error::Conflict(_) | Error::InvalidInput(_) | Error::Unauthorized(_) | Error::QuotaExhausted(_) => {
                Stop::Reject { code: e.code(), message: e.to_string() }
            }
            other => Stop::Fatal(other),
        }
    }
}

fn reject(code: &'static str, message: impl Into<String>) -> Stop {
    Stop::Reject { code, message: message.into() }
}

/// A value sent by a client. Undecodable bytes are the client's mistake, not corruption
/// of this replica, so they reject the command instead of stopping apply.
fn client_value(bytes: &[u8]) -> Result<Value, Stop> {
    Value::decode(bytes).map_err(|e| reject("invalid_input", format!("value in command does not decode: {e}")))
}

fn user_name(kind: &str, name: &str) -> Result<(), Stop> {
    if name.starts_with('_') {
        return Err(reject("invalid_input", format!("{kind} names starting with '_' are reserved")));
    }
    Ok(())
}

fn read_json<T: serde::de::DeserializeOwned>(tx: &impl driply_core::Read, id: &str) -> Result<Option<T>, Error> {
    match tx.get(RAFT, id)? {
        None => Ok(None),
        Some(record) => match &record.value {
            Value::Str(s) => serde_json::from_str(s).map(Some).map_err(|e| Error::Corruption(e.to_string())),
            _ => Err(Error::Corruption(format!("{RAFT}/{id} is not a string"))),
        },
    }
}

fn write_json<T: serde::Serialize>(tx: &mut WriteTxn<'_>, id: &str, value: &T) -> Result<(), Error> {
    let s = serde_json::to_string(value).map_err(|e| Error::InvalidInput(e.to_string()))?;
    tx.put(RAFT, id, &Value::Str(s)).map(|_| ())
}

fn read_u64(tx: &impl driply_core::Read, id: &str) -> Result<Option<u64>, Error> {
    Ok(tx.get(RAFT, id)?.and_then(|r| r.value.as_int()).map(|i| i as u64))
}

fn stored_result(tx: &impl driply_core::Read, command_id: &str) -> Result<Option<CommandResult>, Error> {
    match tx.get(CMD, command_id)? {
        None => Ok(None),
        Some(record) => match &record.value {
            Value::Str(s) => serde_json::from_str(s).map(Some).map_err(|e| Error::Corruption(e.to_string())),
            _ => Err(Error::Corruption("stored command result is not a string".into())),
        },
    }
}

fn check_read(tx: &WriteTxn<'_>, read: &ReadCheck) -> Result<(), Stop> {
    match read {
        ReadCheck::Point { collection, id, version } => {
            let current = tx.get(collection, id)?.map_or(0, |r| r.version);
            if current != *version {
                return Err(reject("conflict", format!("{collection}/{id} changed since the transaction read it")));
            }
        }
        ReadCheck::Range { collection, after, limit, digest } => {
            let rows = tx.scan(collection, after.as_deref(), *limit as usize)?;
            if range_digest(rows.iter().map(|r| (r.id.as_str(), r.version))) != *digest {
                return Err(reject("conflict", format!("a scan of {collection} changed since the transaction ran it")));
            }
        }
    }
    Ok(())
}

fn run(tx: &mut WriteTxn<'_>, cmd: &Command) -> Result<Vec<OpResult>, Stop> {
    if cmd.version != COMMAND_VERSION {
        // Rejecting would let an old binary skip what a new binary applies. Stop instead;
        // the cluster version gate exists so this never happens (design doc, section 2).
        return Err(Stop::Fatal(Error::InvalidInput(format!("command version {} is not known", cmd.version))));
    }
    if let Some(previous) = stored_result(tx, &cmd.command_id)? {
        return Err(Stop::Reject { code: "retry", message: serde_json::to_string(&previous).unwrap_or_default() });
    }
    let epoch = read_u64(tx, EPOCH)?.unwrap_or(1);
    if cmd.epoch != epoch {
        return Err(reject("moved", format!("workspace is at ownership epoch {epoch}")));
    }
    // Validate the whole read set against the state this command applies to, before
    // any write. This is what makes committed transactions serializable.
    for read in &cmd.reads {
        check_read(tx, read)?;
    }
    // Time never moves backwards, whatever clock the current leader has.
    let last = read_u64(tx, CLOCK)?.unwrap_or(0);
    let now = cmd.now_ms.max(last);
    if now != last {
        tx.put(RAFT, CLOCK, &Value::Int(now as i64))?;
    }
    let mut results = Vec::with_capacity(cmd.ops.len());
    for op in &cmd.ops {
        results.push(match op {
            Op::Put { collection, id, value } => {
                user_name("collection", collection)?;
                OpResult::Version(tx.put(collection, id, &client_value(value)?)?)
            }
            Op::PutIf { collection, id, expected_version, value } => {
                user_name("collection", collection)?;
                OpResult::Version(tx.put_if(collection, id, *expected_version, &client_value(value)?)?)
            }
            Op::Delete { collection, id } => {
                user_name("collection", collection)?;
                OpResult::Deleted(tx.delete(collection, id)?)
            }
            Op::Append { stream, event_id, payload } => {
                user_name("stream", stream)?;
                let a = tx.append(stream, event_id, &client_value(payload)?)?;
                OpResult::Appended { seq: a.seq, duplicate: a.duplicate }
            }
            Op::Checkpoint { agent, expected_version, payload } => {
                OpResult::Version(tx.checkpoint(agent, *expected_version, &client_value(payload)?)?)
            }
            Op::TaskCreate { id, payload } => task_result(tx.task_create(id, &client_value(payload)?)?),
            Op::TaskLease { id, worker, ttl_ms, intent } => {
                task_result(tx.task_lease(id, worker, *ttl_ms, now, &client_value(intent)?)?)
            }
        });
    }
    Ok(results)
}

fn task_result(t: driply_core::Task) -> OpResult {
    OpResult::Task { version: t.version, fencing_token: t.fencing_token, lease_expires_ms: t.lease_expires_ms }
}

/// What [`apply_command`] did, for counters and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// The command ran (or was rejected) now.
    Now,
    /// The entry was already reflected in this database; nothing was written.
    SkippedReplay,
}

/// Apply one command to its workspace database in one write transaction, together with
/// the entry's log position and the stored result for retries.
///
/// `Err` means this replica cannot continue (I/O, corruption, unknown version).
pub fn apply_command(db: &Db, log_id: &LogId, cmd: &Command) -> Result<(CommandResult, Applied), Error> {
    let mut tx = db.write()?;
    if let Some(done) = read_json::<LogId>(&tx, APPLIED)? {
        if done.index() >= log_id.index() {
            let stored = stored_result(&tx, &cmd.command_id).ok().flatten();
            return Ok((stored.unwrap_or(CommandResult::NoCommand), Applied::SkippedReplay));
        }
    }
    let result = match run(&mut tx, cmd) {
        Ok(results) => CommandResult::Applied { results },
        Err(Stop::Fatal(e)) => return Err(e),
        Err(Stop::Reject { code, message }) => {
            // Drop whatever the failed command wrote; keep only the bookkeeping.
            drop(tx);
            tx = db.write()?;
            if code == "retry" {
                // Same command ID as an earlier entry: hand back the first result.
                let previous: CommandResult =
                    serde_json::from_str(&message).map_err(|e| Error::Corruption(e.to_string()))?;
                write_json(&mut tx, APPLIED, log_id)?;
                tx.commit()?;
                return Ok((previous, Applied::Now));
            }
            CommandResult::Rejected { code: code.to_string(), message }
        }
    };
    let stored = serde_json::to_string(&result).map_err(|e| Error::InvalidInput(e.to_string()))?;
    match tx.put(CMD, &cmd.command_id, &Value::Str(stored)) {
        // A command ID that is not a valid record ID cannot be remembered; its command
        // was rejected above for the same reason, so there is nothing to protect.
        Ok(_) | Err(Error::InvalidInput(_)) => {}
        Err(e) => return Err(e),
    }
    write_json(&mut tx, APPLIED, log_id)?;
    tx.commit()?;
    Ok((result, Applied::Now))
}

// ---------------------------------------------------------------------------
// The group
// ---------------------------------------------------------------------------

/// A snapshot as OpenRaft hands it around: one file on this node's disk.
#[derive(Debug, Clone)]
pub struct SnapshotFile {
    pub path: PathBuf,
}

#[derive(Debug, Default)]
pub struct Counters {
    pub commands_applied: AtomicU64,
    pub replays_skipped: AtomicU64,
    pub snapshots_built: AtomicU64,
    pub snapshots_installed: AtomicU64,
}

struct Inner {
    dir: PathBuf,
    generation: u64,
    group: Db,
    workspaces: BTreeMap<u64, Db>,
    last_applied: Option<LogId>,
    last_membership: Membership,
    snapshot_seq: u64,
}

#[derive(Clone)]
pub struct GroupStateMachine {
    inner: Arc<Mutex<Inner>>,
    counters: Arc<Counters>,
}

fn later(a: Option<LogId>, b: Option<LogId>) -> Option<LogId> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if y.index() > x.index() { y } else { x }),
        (x, None) => x,
        (None, y) => y,
    }
}

fn ws_file(id: u64) -> String {
    format!("ws-{id}.drip")
}

fn parse_ws_file(name: &str) -> Option<u64> {
    name.strip_prefix("ws-")?.strip_suffix(".drip")?.parse().ok()
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = fs::File::create(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

impl Inner {
    fn state_dir(&self) -> PathBuf {
        self.dir.join("state")
    }
    fn gen_dir(&self, generation: u64) -> PathBuf {
        self.state_dir().join(format!("gen-{generation}"))
    }
    fn snapshot_dir(&self) -> PathBuf {
        self.dir.join("snapshot")
    }

    fn open(dir: &Path) -> io::Result<Inner> {
        let state = dir.join("state");
        let snapshots = dir.join("snapshot");
        fs::create_dir_all(&state)?;
        fs::create_dir_all(&snapshots)?;
        let generation: u64 = match fs::read_to_string(state.join("CURRENT")) {
            Ok(s) => s.trim().parse().map_err(io_err)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        // Leftovers of an interrupted install or snapshot build are not state: remove them.
        for entry in fs::read_dir(&state)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("gen-") && name != format!("gen-{generation}") {
                let _ = fs::remove_dir_all(entry.path());
            }
        }
        let mut snapshot_seq = 0;
        for entry in fs::read_dir(&snapshots)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            match snapshot_name_seq(&name) {
                Some(seq) => snapshot_seq = snapshot_seq.max(seq),
                None if entry.path().is_dir() => {
                    let _ = fs::remove_dir_all(entry.path());
                }
                None => {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        let gen_dir = state.join(format!("gen-{generation}"));
        fs::create_dir_all(&gen_dir)?;
        let (group, workspaces) = open_generation(&gen_dir)?;
        let mut inner = Inner {
            dir: dir.to_path_buf(),
            generation,
            group,
            workspaces,
            last_applied: None,
            last_membership: Membership::default(),
            snapshot_seq,
        };
        inner.load_positions()?;
        Ok(inner)
    }

    /// Recover the last applied position and the membership from what is on disk.
    fn load_positions(&mut self) -> io::Result<()> {
        let group = self.group.read().map_err(io_err)?;
        let mut last = read_json::<LogId>(&group, APPLIED).map_err(io_err)?;
        self.last_membership = read_json::<Membership>(&group, MEMBERSHIP).map_err(io_err)?.unwrap_or_default();
        drop(group);
        for db in self.workspaces.values() {
            let tx = db.read().map_err(io_err)?;
            last = later(last, read_json::<LogId>(&tx, APPLIED).map_err(io_err)?);
        }
        self.last_applied = last;
        Ok(())
    }

    fn workspace(&mut self, id: u64) -> io::Result<&Db> {
        if !self.workspaces.contains_key(&id) {
            // SPIKE NOTE: a workspace appears with its first command. In the server a
            // workspace is created by an explicit, authorized group command.
            let path = self.gen_dir(self.generation).join(ws_file(id));
            let db = Db::open(path, Options { workspace: Some(id), ..Options::default() }).map_err(io_err)?;
            self.workspaces.insert(id, db);
        }
        Ok(&self.workspaces[&id])
    }

    fn save_membership(&mut self, log_id: &LogId, membership: &Membership) -> io::Result<()> {
        self.group
            .update(|tx| {
                write_json(tx, MEMBERSHIP, membership)?;
                write_json(tx, APPLIED, log_id)
            })
            .map_err(io_err)
    }

    /// Copy every database of the group into one snapshot file. Runs between two
    /// applies with the group locked, so all copies are of the same log position.
    fn build_snapshot(&mut self) -> io::Result<(SnapshotMeta, PathBuf)> {
        self.snapshot_seq += 1;
        let seq = self.snapshot_seq;
        let work = self.snapshot_dir().join(format!("build-{seq}"));
        let _ = fs::remove_dir_all(&work);
        fs::create_dir_all(&work)?;
        let mut files = vec!["group.drip".to_string()];
        self.group.backup(work.join("group.drip")).map_err(io_err)?;
        for (id, db) in &self.workspaces {
            db.backup(work.join(ws_file(*id))).map_err(io_err)?;
            files.push(ws_file(*id));
        }
        let meta = SnapshotMeta { last_log_id: self.last_applied, last_membership: self.last_membership.clone() };
        let name = snapshot_name(self.last_applied.map_or(0, |id| id.index()), seq);
        let tmp = self.snapshot_dir().join(format!("{name}.tmp"));
        let dest = self.snapshot_dir().join(&name);
        pack_snapshot(&work, &files, &meta, &tmp)?;
        fs::rename(&tmp, &dest)?;
        let _ = fs::remove_dir_all(&work);
        self.keep_only_snapshot(&name);
        Ok((meta, dest))
    }

    fn keep_only_snapshot(&self, keep: &str) {
        if let Ok(entries) = fs::read_dir(self.snapshot_dir()) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if snapshot_name_seq(&name).is_some() && name != keep {
                    // Best effort: a file still being sent to a follower stays until the next build.
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
    }

    fn current_snapshot(&self) -> io::Result<Option<(SnapshotMeta, PathBuf)>> {
        let mut newest: Option<String> = None;
        for entry in fs::read_dir(self.snapshot_dir())? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if snapshot_name_seq(&name).is_some() && newest.as_deref().is_none_or(|n| name.as_str() > n) {
                newest = Some(name);
            }
        }
        match newest {
            None => Ok(None),
            Some(name) => {
                let path = self.snapshot_dir().join(name);
                let meta = read_snapshot_meta(&mut fs::File::open(&path)?)?;
                Ok(Some((meta, path)))
            }
        }
    }

    /// Replace the whole group state with a snapshot. The switch is the rename of
    /// `CURRENT`: before it the old state is intact, after it the new one is complete.
    fn install(&mut self, meta: &SnapshotMeta, file: &Path) -> io::Result<()> {
        let next = self.generation + 1;
        let target = self.gen_dir(next);
        let _ = fs::remove_dir_all(&target);
        fs::create_dir_all(&target)?;
        unpack_snapshot(file, &target)?;
        {
            // Record the snapshot's own position and membership in the new group
            // database, so a restart right after the switch reports them.
            let group = Db::open(target.join("group.drip"), Options::default()).map_err(io_err)?;
            group
                .update(|tx| {
                    write_json(tx, MEMBERSHIP, &meta.last_membership)?;
                    match &meta.last_log_id {
                        Some(id) => write_json(tx, APPLIED, id),
                        None => Ok(()),
                    }
                })
                .map_err(io_err)?;
        }
        let current_tmp = self.state_dir().join("CURRENT.tmp");
        write_synced(&current_tmp, next.to_string().as_bytes())?;
        fs::rename(&current_tmp, self.state_dir().join("CURRENT"))?;

        // From here the new generation is the state. Close the old files, open the new.
        let old = self.generation;
        self.workspaces.clear();
        let (group, workspaces) = open_generation(&target)?;
        self.group = group; // drops (closes) the old group database
        self.workspaces = workspaces;
        self.generation = next;
        self.load_positions()?;
        let _ = fs::remove_dir_all(self.gen_dir(old));

        // Keep the received file as this node's current snapshot.
        self.snapshot_seq += 1;
        let name = snapshot_name(meta.last_log_id.map_or(0, |id| id.index()), self.snapshot_seq);
        fs::rename(file, self.snapshot_dir().join(&name))?;
        self.keep_only_snapshot(&name);
        Ok(())
    }
}

fn open_generation(gen_dir: &Path) -> io::Result<(Db, BTreeMap<u64, Db>)> {
    let group = Db::open(gen_dir.join("group.drip"), Options::default()).map_err(io_err)?;
    let mut workspaces = BTreeMap::new();
    for entry in fs::read_dir(gen_dir)? {
        let entry = entry?;
        if let Some(id) = parse_ws_file(&entry.file_name().to_string_lossy()) {
            let options = Options { workspace: Some(id), create: false, ..Options::default() };
            workspaces.insert(id, Db::open(entry.path(), options).map_err(io_err)?);
        }
    }
    Ok((group, workspaces))
}

// --- snapshot file: magic, meta (JSON), then the database files one after another ---

fn snapshot_name(index: u64, seq: u64) -> String {
    format!("snap-{index:020}-{seq:010}.snap")
}

fn snapshot_name_seq(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("snap-")?.strip_suffix(".snap")?;
    let (index, seq) = rest.split_once('-')?;
    index.parse::<u64>().ok()?;
    seq.parse().ok()
}

fn pack_snapshot(work: &Path, files: &[String], meta: &SnapshotMeta, dest: &Path) -> io::Result<()> {
    let mut out = io::BufWriter::new(fs::File::create(dest)?);
    let meta_bytes = serde_json::to_vec(meta).map_err(io_err)?;
    out.write_all(SNAPSHOT_MAGIC)?;
    out.write_all(&(meta_bytes.len() as u32).to_be_bytes())?;
    out.write_all(&meta_bytes)?;
    out.write_all(&(files.len() as u32).to_be_bytes())?;
    for name in files {
        let mut src = fs::File::open(work.join(name))?;
        out.write_all(&(name.len() as u16).to_be_bytes())?;
        out.write_all(name.as_bytes())?;
        out.write_all(&src.metadata()?.len().to_be_bytes())?;
        io::copy(&mut src, &mut out)?;
    }
    out.into_inner().map_err(io_err)?.sync_all()
}

fn read_exact_vec(input: &mut impl io::Read, len: usize, limit: usize) -> io::Result<Vec<u8>> {
    if len > limit {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot header field is too large"));
    }
    let mut buf = vec![0u8; len];
    input.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_u32(input: &mut impl io::Read) -> io::Result<u32> {
    let mut b = [0u8; 4];
    input.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b))
}

fn read_snapshot_meta(input: &mut impl io::Read) -> io::Result<SnapshotMeta> {
    let mut magic = [0u8; 10];
    input.read_exact(&mut magic)?;
    if &magic != SNAPSHOT_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a Driply group snapshot"));
    }
    let len = read_u32(input)? as usize;
    serde_json::from_slice(&read_exact_vec(input, len, 1 << 20)?).map_err(io_err)
}

fn unpack_snapshot(file: &Path, target: &Path) -> io::Result<()> {
    let mut input = io::BufReader::new(fs::File::open(file)?);
    read_snapshot_meta(&mut input)?;
    let count = read_u32(&mut input)?;
    let mut saw_group = false;
    for _ in 0..count {
        let mut len2 = [0u8; 2];
        input.read_exact(&mut len2)?;
        let name = String::from_utf8(read_exact_vec(&mut input, u16::from_be_bytes(len2) as usize, 64)?)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "snapshot file name is not UTF-8"))?;
        // The file comes from another node: accept only the names this code writes.
        if name == "group.drip" {
            saw_group = true;
        } else if parse_ws_file(&name).is_none_or(|id| ws_file(id) != name) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected file name in snapshot"));
        }
        let mut len8 = [0u8; 8];
        input.read_exact(&mut len8)?;
        let len = u64::from_be_bytes(len8);
        let mut out = fs::File::create(target.join(&name))?;
        if io::copy(&mut (&mut input).take(len), &mut out)? != len {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "snapshot is truncated"));
        }
        out.sync_all()?;
    }
    if !saw_group {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot has no group database"));
    }
    Ok(())
}

impl GroupStateMachine {
    /// Open (or create) this node's replica of a group under `dir`.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<GroupStateMachine> {
        let inner = Inner::open(dir.as_ref())?;
        Ok(GroupStateMachine { inner: Arc::new(Mutex::new(inner)), counters: Arc::new(Counters::default()) })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock leaves files as the last commit left them, which
        // is a state apply can continue from; do not turn it into a second panic.
        self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    pub fn last_applied(&self) -> Option<LogId> {
        self.lock().last_applied
    }

    pub fn workspace_ids(&self) -> Vec<u64> {
        self.lock().workspaces.keys().copied().collect()
    }

    /// Read from one workspace of this replica. This is a local read: it is not
    /// linearizable unless the caller first confirmed leadership through Raft.
    pub fn view<T>(
        &self,
        workspace: u64,
        f: impl FnOnce(&driply_core::ReadTxn<'_>) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let inner = self.lock();
        match inner.workspaces.get(&workspace) {
            None => Ok(None),
            Some(db) => db.view(f).map(Some),
        }
    }

    /// Everything a client could read from one workspace, as text lines, for comparing
    /// replicas in tests. Includes the replication bookkeeping collections.
    pub fn dump(&self, workspace: u64) -> Result<Vec<String>, Error> {
        let out = self.view(workspace, |tx| {
            let mut lines = Vec::new();
            for collection in tx.collections()? {
                let mut after: Option<String> = None;
                loop {
                    let page = tx.scan(&collection, after.as_deref(), 1000)?;
                    for r in &page {
                        lines.push(format!("record {collection}/{} v{} {:?}", r.id, r.version, r.value));
                    }
                    match page.last() {
                        Some(last) if page.len() == 1000 => after = Some(last.id.clone()),
                        _ => break,
                    }
                }
            }
            for stream in tx.streams()? {
                let head = tx.stream_head(&stream)?;
                lines.push(format!("stream {stream} head {head}"));
                let mut after = 0;
                loop {
                    let page = tx.events(&stream, after, 1000)?;
                    for e in &page {
                        lines.push(format!("event {stream}/{} {} {:?}", e.seq, e.event_id, e.payload));
                    }
                    match page.last() {
                        Some(last) if page.len() == 1000 => after = last.seq,
                        _ => break,
                    }
                }
            }
            Ok(lines)
        })?;
        Ok(out.unwrap_or_default())
    }

    /// Task state, for tests of leases and fencing tokens.
    pub fn task(&self, workspace: u64, id: &str) -> Result<Option<driply_core::Task>, Error> {
        Ok(self.view(workspace, |tx| tx.task(id))?.flatten())
    }
}

/// OpenRaft asks for a builder between two applies and runs it on another task. The
/// copy is taken when the builder is created, so it reflects one log position; the
/// builder only hands the finished file over.
pub struct SnapshotBuilder {
    built: Option<io::Result<(SnapshotMeta, PathBuf)>>,
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, SnapshotFile>, io::Error> {
        let (meta, path) = self.built.take().ok_or_else(|| io_err("snapshot builder used twice"))??;
        Ok(SnapshotOf::<TypeConfig, SnapshotFile> { meta, snapshot: SnapshotFile { path } })
    }
}

impl RaftStateMachine<TypeConfig> for GroupStateMachine {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, Membership), io::Error> {
        let inner = self.lock();
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let response = {
                let mut inner = self.lock();
                let log_id = entry.log_id;
                let response = match &entry.payload {
                    // Not stored: if this is the last entry before a restart, OpenRaft
                    // applies the blank again, which does nothing.
                    EntryPayload::Blank => CommandResult::NoCommand,
                    EntryPayload::Membership(m) => {
                        let membership = Membership::new(Some(log_id), m.clone());
                        inner.save_membership(&log_id, &membership)?;
                        inner.last_membership = membership;
                        CommandResult::NoCommand
                    }
                    EntryPayload::Normal(cmd) => {
                        let db = inner.workspace(cmd.workspace)?;
                        let (result, how) = apply_command(db, &log_id, cmd).map_err(io_err)?;
                        let counter = match how {
                            Applied::Now => &self.counters.commands_applied,
                            Applied::SkippedReplay => &self.counters.replays_skipped,
                        };
                        counter.fetch_add(1, Ordering::Relaxed);
                        result
                    }
                };
                inner.last_applied = later(inner.last_applied, Some(log_id));
                response
            };
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> SnapshotBuilder {
        let built = self.lock().build_snapshot();
        if built.is_ok() {
            self.counters.snapshots_built.fetch_add(1, Ordering::Relaxed);
        }
        SnapshotBuilder { built: Some(built) }
    }

    async fn install_snapshot(&mut self, meta: &SnapshotMeta, snapshot: SnapshotFile) -> Result<(), io::Error> {
        self.lock().install(meta, &snapshot.path)?;
        self.counters.snapshots_installed.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<SnapshotOf<TypeConfig, SnapshotFile>>, io::Error> {
        Ok(self
            .lock()
            .current_snapshot()?
            .map(|(meta, path)| SnapshotOf::<TypeConfig, SnapshotFile> { meta, snapshot: SnapshotFile { path } }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log_id(index: u64) -> LogId {
        serde_json::from_str(&format!(r#"{{"leader_id":{{"term":1,"node_id":1}},"index":{index}}}"#)).unwrap()
    }

    fn temp_db(name: &str) -> (PathBuf, Db) {
        let path = std::env::temp_dir().join(format!("driply-server-unit-{}-{name}.drip", std::process::id()));
        let _ = fs::remove_file(&path);
        let db = Db::open(&path, Options { workspace: Some(7), ..Options::default() }).unwrap();
        (path, db)
    }

    fn put(id: &str, n: i64) -> Op {
        Op::Put { collection: "k".into(), id: id.into(), value: Value::Int(n).encode().unwrap() }
    }

    #[test]
    fn applying_the_same_entry_twice_changes_nothing_the_second_time() {
        let (path, db) = temp_db("replay");
        let cmd = Command::batch(7, "c1", 10, vec![put("a", 1)]);
        let (first, how) = apply_command(&db, &log_id(5), &cmd).unwrap();
        assert_eq!(how, Applied::Now);
        // The same entry again, as after a restart that lost track of it.
        let (second, how) = apply_command(&db, &log_id(5), &cmd).unwrap();
        assert_eq!(how, Applied::SkippedReplay);
        assert_eq!(first, second);
        assert_eq!(db.get("k", "a").unwrap().unwrap().version, 1, "the put ran once");
        // An older entry is skipped too, even with a command ID never seen.
        let older = Command::batch(7, "c0", 10, vec![put("a", 2)]);
        assert_eq!(apply_command(&db, &log_id(4), &older).unwrap().1, Applied::SkippedReplay);
        assert_eq!(db.get("k", "a").unwrap().unwrap().value, Value::Int(1));
        drop(db);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn lease_time_never_moves_backwards_when_a_later_command_carries_an_earlier_clock() {
        let (path, db) = temp_db("clock");
        let create = Op::TaskCreate { id: "t".into(), payload: Value::Null.encode().unwrap() };
        apply_command(&db, &log_id(1), &Command::batch(7, "c1", 10_000, vec![create])).unwrap();
        // A new leader whose clock is 9 seconds behind proposes the lease.
        let lease =
            Op::TaskLease { id: "t".into(), worker: "w".into(), ttl_ms: 100, intent: Value::Null.encode().unwrap() };
        let (r, _) = apply_command(&db, &log_id(2), &Command::batch(7, "c2", 1_000, vec![lease])).unwrap();
        let CommandResult::Applied { results } = r else { panic!("{r:?}") };
        let OpResult::Task { lease_expires_ms, .. } = results[0] else { panic!("{results:?}") };
        assert_eq!(lease_expires_ms, 10_100, "the lease was timed from the latest time already applied");
        drop(db);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn an_unknown_command_version_stops_apply_instead_of_being_skipped() {
        let (path, db) = temp_db("version");
        let mut cmd = Command::batch(7, "c1", 10, vec![put("a", 1)]);
        cmd.version = COMMAND_VERSION + 1;
        assert!(apply_command(&db, &log_id(1), &cmd).is_err());
        assert!(db.get("k", "a").unwrap().is_none());
        drop(db);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn a_scan_in_the_read_set_conflicts_when_a_row_appears_in_its_range() {
        let (path, db) = temp_db("range");
        apply_command(&db, &log_id(1), &Command::batch(7, "c1", 10, vec![put("a", 1), put("c", 3)])).unwrap();
        // A transaction scanned the collection and saw a and c.
        let digest = range_digest([("a", 1u64), ("c", 1u64)].into_iter());
        let read = ReadCheck::Range { collection: "k".into(), after: None, limit: 100, digest };
        // Meanwhile another command inserts b (a phantom for that scan).
        apply_command(&db, &log_id(2), &Command::batch(7, "c2", 10, vec![put("b", 2)])).unwrap();
        let mut commit = Command::batch(7, "c3", 10, vec![put("sum", 4)]);
        commit.reads = vec![read];
        let (r, _) = apply_command(&db, &log_id(3), &commit).unwrap();
        assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "conflict"), "{r:?}");
        assert!(db.get("k", "sum").unwrap().is_none());
        drop(db);
        let _ = fs::remove_file(path);
    }
}
