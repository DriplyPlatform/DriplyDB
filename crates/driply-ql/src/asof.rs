//! `as_of`: run a query on the database as it was at a change-feed position (ADR 0015).
//!
//! The change feed (ADR 0011) records which records each commit changed, not their old
//! values. So a past state can be read only when it is still there to read:
//!
//! 1. a [`Snapshot`] passed in [`crate::QueryContext::snapshots`] whose newest commit is
//!    the position: the query runs on it;
//! 2. the position is the newest commit of the transaction's own view: the query runs as
//!    usual;
//! 3. the feed shows that no record of the queried collection changed after the
//!    position: the collection is the same now as then, so the query runs on the current
//!    view.
//!
//! Anything else is refused with an error that says why. Inside a write transaction only
//! the first way is open, because that transaction's own changes are not in the feed yet.

use crate::ExecOptions;
use driply_core::{Change, FeedBatch, FeedPosition, FeedRead, Read, Snapshot};
use driply_types::{Error, Result};

/// How an `as_of` query reached the past state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AsOfAnswer {
    /// The position is the newest commit of the transaction's view.
    Current,
    /// No record of the collection changed after the position; this many later commits
    /// were checked in the change feed.
    Unchanged { commits: u64 },
    /// Read from a snapshot taken at the position.
    Snapshot { id: u64, label: String },
}

impl AsOfAnswer {
    pub fn describe(&self) -> String {
        match self {
            AsOfAnswer::Current => "the position is the newest commit; read as usual".into(),
            AsOfAnswer::Unchanged { commits } => format!(
                "no record of the collection changed in the {commits} commits after the position; read the current state"
            ),
            AsOfAnswer::Snapshot { id, label } => format!("read from snapshot {id} ({label}), taken at the position"),
        }
    }
}

/// A change-feed position as `as_of` takes it: 64 hexadecimal characters (database id,
/// commit number and commit token, see [`FeedPosition::to_bytes`]).
pub fn position_text(position: &FeedPosition) -> String {
    position.to_bytes().iter().map(|b| format!("{b:02x}")).collect()
}

/// Read what [`position_text`] writes.
pub fn parse_position(text: &str) -> Result<FeedPosition> {
    let bad = || Error::invalid("`as_of` takes a change-feed position: 64 hexadecimal characters (see position_text)");
    if text.len() != 64 || !text.is_ascii() {
        return Err(bad());
    }
    let mut bytes = [0u8; 32];
    for (i, b) in bytes.iter_mut().enumerate() {
        *b = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).map_err(|_| bad())?;
    }
    FeedPosition::from_bytes(&bytes)
}

/// Where to run an `as_of` query: `None` is the transaction itself.
pub(crate) fn resolve<'s, T: Read + ?Sized>(
    tx: &T,
    position: &FeedPosition,
    collection: &str,
    snapshots: &'s [Snapshot],
    opts: &ExecOptions,
) -> Result<(Option<&'s Snapshot>, AsOfAnswer)> {
    for s in snapshots {
        // A closed or expired snapshot, or one without a feed, simply does not match.
        if s.is_open() && s.feed_enabled().unwrap_or(false) && s.feed_head().ok().as_ref() == Some(position) {
            return Ok((Some(s), AsOfAnswer::Snapshot { id: s.id(), label: s.label().to_string() }));
        }
    }
    if tx.name_cache().is_none() {
        return Err(Error::invalid(
            "`as_of` cannot read the past inside a write transaction: its own changes are not in the change feed \
             yet. Run it on a read transaction, or pass a snapshot taken at the position",
        ));
    }
    if !tx.feed_enabled()? {
        return Err(Error::invalid(
            "`as_of` needs the change feed (Db::enable_change_feed), or a snapshot taken at the position",
        ));
    }
    if tx.feed_head()? == *position {
        return Ok((None, AsOfAnswer::Current));
    }
    let mut after = *position;
    let mut commits = 0u64;
    let mut read = 0usize;
    loop {
        match tx.feed_read(&after, 1000)? {
            FeedBatch::Diverged { reason } => {
                return Err(Error::invalid(format!(
                    "`as_of`: the position is not in this database's history: {reason}"
                )))
            }
            FeedBatch::FellBehind { oldest_available } => {
                return Err(Error::invalid(format!(
                    "`as_of`: the commits after this position were trimmed from the change feed (the oldest kept is \
                     {oldest_available}), so whether {collection:?} changed since cannot be told. Keep a snapshot \
                     taken at the position to read it"
                )))
            }
            FeedBatch::Changes { commits: batch, last, head } => {
                for c in &batch {
                    commits += 1;
                    read += c.changes.len().max(1);
                    let changed = c.changes.iter().find_map(|ch| match ch {
                        Change::RecordPut { collection: name, id, .. }
                        | Change::RecordDeleted { collection: name, id, .. }
                            if name == collection =>
                        {
                            Some(id)
                        }
                        _ => None,
                    });
                    if let Some(id) = changed {
                        return Err(Error::invalid(format!(
                            "`as_of`: {collection:?} changed after this position (record {id:?} in commit {}). The \
                             change feed keeps which records changed, not their old values (ADR 0011), so that state \
                             cannot be rebuilt. Take a snapshot at the position (Db::snapshot) and pass it in \
                             QueryContext::snapshots",
                            c.seq
                        )));
                    }
                }
                if read > opts.max_scan_rows {
                    return Err(Error::QuotaExhausted(format!(
                        "`as_of` would read more than {} change-feed entries to check this position; pass a snapshot \
                         taken at the position or raise max_scan_rows",
                        opts.max_scan_rows
                    )));
                }
                if batch.is_empty() || last.seq >= head {
                    return Ok((None, AsOfAnswer::Unchanged { commits }));
                }
                after = last;
            }
        }
    }
}
