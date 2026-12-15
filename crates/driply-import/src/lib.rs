//! driply-import: bring data into a Driply database from files (DRIP-018).
//!
//! Sources: JSON Lines, a JSON array, CSV, and (with the `sqlite` feature) a table of
//! a SQLite database file.
//!
//! What an import guarantees:
//!
//! * **Restartable.** Rows are written in batches. Each batch and the job's
//!   checkpoint are committed in one transaction, so a crash or kill at any moment
//!   leaves a database that holds a whole number of batches and a checkpoint that
//!   says exactly which. Running the same import again continues from there with no
//!   duplicates and no gaps.
//! * **Verified.** After the last batch the source is read a second time and the
//!   target collection is scanned; record counts and content checksums must agree
//!   with what was recorded while importing.
//! * **Explicit about problems.** Rows that cannot be imported are reported with
//!   their row number, byte offset and reason, and the import stops once more than
//!   `max_errors` have been seen. What happens to an ID that already exists is
//!   chosen by the caller: fail, skip or overwrite.
//! * **Bounded memory.** The source is streamed; one record is in memory at a time
//!   and a record larger than `max_record_bytes` is rejected without being loaded.
//!
//! What it does not do: it is not atomic as a whole (a failed import leaves the
//! batches committed so far in the collection), and it assumes nothing else writes
//! to the target collection while it runs (if something does, verification fails).

#![forbid(unsafe_code)]

mod checksum;
mod csv;
mod job;
mod json;
mod source;
#[cfg(feature = "sqlite")]
mod sqlite;

pub use job::{dry_run, import, scan_bytes, Failure, Progress, Report, Verification, JOBS_COLLECTION};
pub use source::{ColumnInfo, ColumnType, Conflict, CsvOptions, Format, IdMode, ImportOptions, RejectedRow};
