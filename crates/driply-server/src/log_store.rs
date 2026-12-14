//! OpenRaft's log in one redb file: entries by index, plus the vote and the purge marker.
//!
//! Durability: `append`, `save_vote`, `truncate_after` and `purge` each commit one redb
//! transaction with redb's default durability (the file is synced before commit
//! returns), and only then report completion. OpenRaft requires exactly that: a vote or
//! an entry it has been told is stored must survive a crash.
//!
//! This file is opened with redb directly, not through `driply-storage`: the log is not
//! a workspace database and needs none of its catalog. SPIKE NOTE: it is therefore not
//! encrypted and not created owner-only; the server must do both (design doc, section 9).

use crate::{io_err, LogId, TypeConfig};
use openraft::alias::{EntryOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::OptionalSend;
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

#[derive(Clone)]
pub struct RedbLogStore {
    db: Arc<redb::Database>,
}

impl RedbLogStore {
    pub fn open(path: impl AsRef<Path>) -> io::Result<RedbLogStore> {
        let db = redb::Database::builder().create(path.as_ref()).map_err(io_err)?;
        let txn = db.begin_write().map_err(io_err)?;
        txn.open_table(LOG).map_err(io_err)?;
        txn.open_table(META).map_err(io_err)?;
        txn.commit().map_err(io_err)?;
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
}

impl RaftLogReader<TypeConfig> for RedbLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(LOG).map_err(io_err)?;
        let mut out = Vec::new();
        for row in table.range((range.start_bound().cloned(), range.end_bound().cloned())).map_err(io_err)? {
            let (_, bytes) = row.map_err(io_err)?;
            out.push(serde_json::from_slice(bytes.value()).map_err(io_err)?);
        }
        Ok(out)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        self.read_meta(VOTE)
    }
}

impl RaftLogStorage<TypeConfig> for RedbLogStore {
    type LogReader = RedbLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let last_purged_log_id: Option<LogId> = self.read_meta(PURGED)?;
        let txn = self.db.begin_read().map_err(io_err)?;
        let table = txn.open_table(LOG).map_err(io_err)?;
        let last_log_id = match table.last().map_err(io_err)? {
            Some((_, bytes)) => {
                let entry: EntryOf<TypeConfig> = serde_json::from_slice(bytes.value()).map_err(io_err)?;
                Some(entry.log_id())
            }
            None => last_purged_log_id,
        };
        Ok(LogState { last_purged_log_id, last_log_id })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        let bytes = serde_json::to_vec(vote).map_err(io_err)?;
        let txn = self.db.begin_write().map_err(io_err)?;
        txn.open_table(META).map_err(io_err)?.insert(VOTE, bytes.as_slice()).map_err(io_err)?;
        txn.commit().map_err(io_err)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let txn = self.db.begin_write().map_err(io_err)?;
        {
            let mut table = txn.open_table(LOG).map_err(io_err)?;
            for entry in entries {
                let bytes = serde_json::to_vec(&entry).map_err(io_err)?;
                table.insert(entry.index(), bytes.as_slice()).map_err(io_err)?;
            }
        }
        // The commit syncs the file. Only after that is the batch reported as stored.
        txn.commit().map_err(io_err)?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let first_removed = last_log_id.map_or(0, |id| id.index() + 1);
        let txn = self.db.begin_write().map_err(io_err)?;
        {
            let mut table = txn.open_table(LOG).map_err(io_err)?;
            table.retain_in(first_removed.., |_, _| false).map_err(io_err)?;
        }
        txn.commit().map_err(io_err)
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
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
