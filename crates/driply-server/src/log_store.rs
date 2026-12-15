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
//! [`Vfs::open_log`]). NOT YET ENCRYPTED: the entries hold client values in plaintext.
//! The server needs an encrypting layer under this file (docs/server-design.md, section
//! 15, item C6).
//!
//! The store works with any async runtime: the same code runs on tokio in the server
//! and on OpenRaft's simulated runtime in the deterministic simulation.

use crate::vfs::{OsFs, Vfs};
use crate::{io_err, LogId, Types};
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

type Entry = EntryOf<crate::TypeConfig>;
type Vote = VoteOf<crate::TypeConfig>;

#[derive(Clone)]
pub struct RedbLogStore {
    db: Arc<redb::Database>,
}

impl RedbLogStore {
    /// Open (or create) the log on the real filesystem.
    pub fn open(path: impl AsRef<Path>) -> io::Result<RedbLogStore> {
        RedbLogStore::open_on(&OsFs, path.as_ref())
    }

    /// Open (or create) the log through `vfs`. A new log is made under a temporary name,
    /// initialized, closed and renamed into place, and the rename is synced before this
    /// returns: a power cut can neither leave a half-made file under the real name nor
    /// make an acknowledged log disappear.
    pub fn open_on(vfs: &dyn Vfs, path: &Path) -> io::Result<RedbLogStore> {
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
                txn.open_table(META).map_err(io_err)?;
                txn.commit().map_err(io_err)?;
            }
            vfs.rename(&tmp, path)?;
            if let Some(dir) = path.parent() {
                vfs.sync_dir(dir)?;
            }
        }
        let db = vfs.open_log(path)?;
        Ok(RedbLogStore { db: Arc::new(db) })
    }

    fn read_meta<T: serde::de::DeserializeOwned>(&self, key: &str) -> io::Result<Option<T>> {
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(META).map_err(io_err)?;
        let Some(bytes) = table.get(key).map_err(io_err)? else {
            return Ok(None);
        };
        serde_json::from_slice(bytes.value()).map(Some).map_err(io_err)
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
            let (_, bytes) = row.map_err(io_err)?;
            out.push(serde_json::from_slice(bytes.value()).map_err(io_err)?);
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
            Some((_, bytes)) => {
                let entry: Entry = serde_json::from_slice(bytes.value()).map_err(io_err)?;
                Some(entry.log_id())
            }
            None => last_purged,
        };
        Ok((last_purged, last))
    }

    /// Store a vote durably.
    pub fn store_vote(&self, vote: &Vote) -> io::Result<()> {
        let bytes = serde_json::to_vec(vote).map_err(io_err)?;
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
                let bytes = serde_json::to_vec(&entry).map_err(io_err)?;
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
        let marker = serde_json::to_vec(&log_id).map_err(io_err)?;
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
