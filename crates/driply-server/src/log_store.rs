//! OpenRaft's log in one redb file: entries by index, plus the vote and the purge marker.
//!
//! Durability: `append`, `save_vote`, `truncate_after` and `purge` each commit one redb
//! transaction with redb's default durability (the file is synced before commit
//! returns), and only then report completion. OpenRaft requires exactly that: a vote or
//! an entry it has been told is stored must survive a crash. `tests/crash.rs` cuts the
//! power at every file operation of each of these and checks it.
//!
//! This file is opened with redb directly, not through `driply-storage`: the log is not
//! a workspace database and needs none of its catalog. It is created owner-only (through
//! [`Vfs::open_log`]).
//!
//! **Encryption at rest** (ADR 0003's machinery, see `crate::at_rest`). When the node has
//! keys, the log is created with a random data key, stored wrapped under the log's
//! key-encryption key in the `meta` table (the same header a database uses), in the very
//! transaction that creates the tables. Every entry, the vote and the purge marker are
//! then stored sealed (XChaCha20-Poly1305), with their storage key as authenticated data
//! (`log/<index>`, `meta/vote`, `meta/last_purged`): a value moved to another index or
//! copied from another log is refused. Someone holding the file still sees how many
//! entries there are, their indexes and their sizes. A log without a header opened with
//! keys, or one with a header opened without keys, is refused.
//!
//! The store works with any async runtime: the same code runs on tokio in the server
//! and on OpenRaft's simulated runtime in the deterministic simulation.

use crate::at_rest::{storage_err, AtRest};
use crate::vfs::{OsFs, Vfs};
use crate::{io_err, LogId, Types};
use driply_storage::DataKey;
use openraft::alias::{EntryOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{AsyncRuntime, OptionalSend};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const VOTE: &str = "vote";
const PURGED: &str = "last_purged";
/// The wrapped data key, in `meta`. Stored as it is: it is itself encrypted.
const ENCRYPTION: &str = "encryption";

type Entry = EntryOf<crate::TypeConfig>;
type Vote = VoteOf<crate::TypeConfig>;

#[derive(Clone)]
pub struct RedbLogStore {
    db: Arc<redb::Database>,
    /// `None`: plaintext, for a store opened without keys (tests only).
    key: Option<Arc<DataKey>>,
}

fn entry_key(index: u64) -> Vec<u8> {
    let mut k = b"log/".to_vec();
    k.extend_from_slice(&index.to_be_bytes());
    k
}

fn meta_key(name: &str) -> Vec<u8> {
    format!("meta/{name}").into_bytes()
}

impl RedbLogStore {
    /// Open (or create) the log on the real filesystem.
    pub fn open(path: impl AsRef<Path>, at_rest: &AtRest) -> io::Result<RedbLogStore> {
        RedbLogStore::open_on(&OsFs, path.as_ref(), at_rest)
    }

    /// Open (or create) the log through `vfs`. A new log is made under a temporary name,
    /// initialized, closed and renamed into place, and the rename is synced before this
    /// returns: a power cut can neither leave a half-made file under the real name nor
    /// make an acknowledged log disappear. With keys, the wrapped data key is written by
    /// that same first transaction, so no log ever exists half encrypted.
    pub fn open_on(vfs: &dyn Vfs, path: &Path, at_rest: &AtRest) -> io::Result<RedbLogStore> {
        if !vfs.exists(path) {
            let mut tmp_name = path.as_os_str().to_owned();
            tmp_name.push(".new");
            let tmp = std::path::PathBuf::from(tmp_name);
            if vfs.exists(&tmp) {
                vfs.remove_file(&tmp)?;
            }
            {
                let db = vfs.open_log(&tmp)?;
                let txn = db.begin_write().map_err(io_err)?;
                txn.open_table(LOG).map_err(io_err)?;
                {
                    let mut meta = txn.open_table(META).map_err(io_err)?;
                    if let Some(kek) = at_rest.log() {
                        let (_, header) = DataKey::create(kek).map_err(storage_err)?;
                        meta.insert(ENCRYPTION, header.as_slice()).map_err(io_err)?;
                    }
                }
                txn.commit().map_err(io_err)?;
            }
            vfs.rename(&tmp, path)?;
            if let Some(dir) = path.parent() {
                vfs.sync_dir(dir)?;
            }
        }
        let db = vfs.open_log(path)?;
        let header: Option<Vec<u8>> = {
            let txn = db.begin_read().map_err(io_err)?;
            let meta = txn.open_table(META).map_err(io_err)?;
            let header = meta.get(ENCRYPTION).map_err(io_err)?.map(|v| v.value().to_vec());
            header
        };
        let key = match (header, at_rest.log()) {
            (Some(header), Some(kek)) => Some(Arc::new(DataKey::unwrap(&header, &kek.key).map_err(storage_err)?)),
            (None, None) => None,
            (Some(_), None) => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "this Raft log is encrypted and this node has no key for it",
                ))
            }
            (None, Some(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "this Raft log is not encrypted (written by an earlier pilot build, or without keys), and a \
                     node with keys refuses it; start the node on an empty data directory",
                ))
            }
        };
        Ok(RedbLogStore { db: Arc::new(db), key })
    }

    /// Whether stored values are sealed.
    pub fn is_encrypted(&self) -> bool {
        self.key.is_some()
    }

    fn seal(&self, storage_key: &[u8], plain: Vec<u8>) -> io::Result<Vec<u8>> {
        match &self.key {
            Some(k) => k.seal(storage_key, &plain).map_err(storage_err),
            None => Ok(plain),
        }
    }

    fn open_value(&self, storage_key: &[u8], stored: &[u8]) -> io::Result<Vec<u8>> {
        match &self.key {
            Some(k) => k.open(storage_key, stored).map_err(storage_err),
            None => Ok(stored.to_vec()),
        }
    }

    fn decode_entry(&self, index: u64, stored: &[u8]) -> io::Result<Entry> {
        let entry: Entry = crate::codec::decode(&self.open_value(&entry_key(index), stored)?).map_err(io_err)?;
        if entry.index() != index {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "a log entry is stored under the wrong index"));
        }
        Ok(entry)
    }

    fn read_meta<T: serde::de::DeserializeOwned>(&self, key: &str) -> io::Result<Option<T>> {
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(META).map_err(io_err)?;
        let Some(bytes) = table.get(key).map_err(io_err)? else {
            return Ok(None);
        };
        let plain = self.open_value(&meta_key(key), bytes.value())?;
        crate::codec::decode(&plain).map(Some).map_err(io_err)
    }

    /// Number of entries currently stored. For tests and metrics.
    pub fn len(&self) -> io::Result<u64> {
        let txn = self.db.begin_read().map_err(io_err)?;
        txn.open_table(LOG).map_err(io_err)?.len().map_err(io_err)
    }

    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Every stored entry's index, in order. For tests that check the log has no holes.
    pub fn indexes(&self) -> io::Result<Vec<u64>> {
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(LOG).map_err(io_err)?;
        let mut out = Vec::new();
        for row in table.iter().map_err(io_err)? {
            out.push(row.map_err(io_err)?.0.value());
        }
        Ok(out)
    }

    /// Stored entries in `range`. Same as OpenRaft's `try_get_log_entries`, without a runtime.
    pub fn entries(&self, range: impl RangeBounds<u64>) -> io::Result<Vec<Entry>> {
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(LOG).map_err(io_err)?;
        let mut out = Vec::new();
        for row in table.range((range.start_bound().cloned(), range.end_bound().cloned())).map_err(io_err)? {
            let (index, bytes) = row.map_err(io_err)?;
            out.push(self.decode_entry(index.value(), bytes.value())?);
        }
        Ok(out)
    }

    /// The stored vote. Same as OpenRaft's `read_vote`, without a runtime.
    pub fn vote(&self) -> io::Result<Option<Vote>> {
        self.read_meta(VOTE)
    }

    /// Last purged and last stored log IDs. Same as OpenRaft's `get_log_state`.
    pub fn state(&self) -> io::Result<(Option<LogId>, Option<LogId>)> {
        let last_purged: Option<LogId> = self.read_meta(PURGED)?;
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(LOG).map_err(io_err)?;
        let last = match table.last().map_err(io_err)? {
            Some((index, bytes)) => Some(self.decode_entry(index.value(), bytes.value())?.log_id()),
            None => last_purged,
        };
        Ok((last_purged, last))
    }

    /// Store a vote durably.
    pub fn store_vote(&self, vote: &Vote) -> io::Result<()> {
        let bytes = self.seal(&meta_key(VOTE), crate::codec::encode(vote).map_err(io_err)?)?;
        let txn = self.db.begin_write().map_err(io_err)?;
        txn.open_table(META).map_err(io_err)?.insert(VOTE, bytes.as_slice()).map_err(io_err)?;
        txn.commit().map_err(io_err)
    }

    /// Store entries durably, in one transaction.
    pub fn store_entries(&self, entries: impl IntoIterator<Item = Entry>) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(io_err)?;
        {
            let mut table = txn.open_table(LOG).map_err(io_err)?;
            for entry in entries {
                let bytes = self.seal(&entry_key(entry.index()), crate::codec::encode(&entry).map_err(io_err)?)?;
                table.insert(entry.index(), bytes.as_slice()).map_err(io_err)?;
            }
        }
        // The commit syncs the file. Only after that is the batch reported as stored.
        txn.commit().map_err(io_err)
    }

    /// Remove every entry after `last_log_id` (all of them for `None`).
    pub fn truncate(&self, last_log_id: Option<LogId>) -> io::Result<()> {
        let first_removed = last_log_id.map_or(0, |id| id.index() + 1);
        let txn = self.db.begin_write().map_err(io_err)?;
        {
            let mut table = txn.open_table(LOG).map_err(io_err)?;
            table.retain_in(first_removed.., |_, _| false).map_err(io_err)?;
        }
        txn.commit().map_err(io_err)
    }

    /// Remove every entry up to and including `log_id`, and remember that it was removed.
    pub fn purge_upto(&self, log_id: LogId) -> io::Result<()> {
        let marker = self.seal(&meta_key(PURGED), crate::codec::encode(&log_id).map_err(io_err)?)?;
        let txn = self.db.begin_write().map_err(io_err)?;
        {
            // Marker and removal in one transaction: a crash cannot leave a hole whose
            // lower edge is unknown.
            txn.open_table(META).map_err(io_err)?.insert(PURGED, marker.as_slice()).map_err(io_err)?;
            let mut table = txn.open_table(LOG).map_err(io_err)?;
            table.retain_in(..=log_id.index(), |_, _| false).map_err(io_err)?;
        }
        txn.commit().map_err(io_err)
    }
}

impl<RT: AsyncRuntime> RaftLogReader<Types<RT>> for RedbLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<Types<RT>>>, io::Error> {
        self.entries(range)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<Types<RT>>>, io::Error> {
        self.vote()
    }
}

impl<RT: AsyncRuntime> RaftLogStorage<Types<RT>> for RedbLogStore {
    type LogReader = RedbLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<Types<RT>>, io::Error> {
        let (last_purged_log_id, last_log_id) = self.state()?;
        Ok(LogState { last_purged_log_id, last_log_id })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Types<RT>>) -> Result<(), io::Error> {
        self.store_vote(vote)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types<RT>>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<Types<RT>>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.store_entries(entries)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        self.truncate(last_log_id)
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        self.purge_upto(log_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Op};
    use openraft::EntryPayload;

    fn log_id(term: u64, index: u64) -> LogId {
        serde_json::from_str(&format!(r#"{{"leader_id":{{"term":{term},"node_id":1}},"index":{index}}}"#)).unwrap()
    }

    fn entry(index: u64) -> Entry {
        let op = Op::Put { collection: "c".into(), id: format!("{index}"), value: vec![index as u8; 8] };
        openraft::impls::Entry {
            log_id: log_id(1, index),
            payload: EntryPayload::Normal(Command::batch(1, format!("cmd-{index}"), 1, vec![op])),
        }
    }

    #[test]
    fn a_log_written_as_json_by_an_earlier_build_is_still_read() {
        let dir = std::env::temp_dir().join(format!("driply-log-json-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = RedbLogStore::open(dir.join("log.redb"), &AtRest::plaintext()).unwrap();
        // What an earlier build wrote: JSON entries and a JSON vote.
        let vote = openraft::impls::Vote::new_committed(1, 1);
        {
            let txn = store.db.begin_write().unwrap();
            {
                let mut log = txn.open_table(LOG).unwrap();
                for i in 1..=3 {
                    log.insert(i, serde_json::to_vec(&entry(i)).unwrap().as_slice()).unwrap();
                }
                let mut meta = txn.open_table(META).unwrap();
                meta.insert(VOTE, serde_json::to_vec(&vote).unwrap().as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }
        // This build appends in its own format; old and new entries read alike.
        store.store_entries([entry(4)]).unwrap();
        let got = store.entries(1..=4).unwrap();
        let want: Vec<Entry> = (1..=4).map(entry).collect();
        assert_eq!(got, want);
        assert_eq!(store.vote().unwrap(), Some(vote));
        assert_eq!(store.state().unwrap().1, Some(log_id(1, 4)));
        let txn = store.db.begin_read().unwrap();
        let log = txn.open_table(LOG).unwrap();
        assert_eq!(log.get(1).unwrap().unwrap().value()[0], b'{');
        assert_eq!(log.get(4).unwrap().unwrap().value()[0], crate::codec::MAGIC);
        drop((log, txn, store));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
