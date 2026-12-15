//! The import job: batches, the checkpoint, resuming, conflicts, dry run and verification.
//!
//! Every batch of rows is written in ONE write transaction together with the job's
//! checkpoint (a record in the `_import` collection saying how far into the source
//! the import has got, with running counts and checksums). The transaction either
//! commits whole or not at all, so after a crash or a kill the checkpoint always
//! describes exactly the rows that are in the database. Running the same import
//! again reads the checkpoint and continues from there: no row is imported twice
//! and none is left out.

use crate::checksum::{file_fingerprint, hex, record_digest};
use crate::source::{
    open_file, prepare, resolve_format, ColumnInfo, Conflict, Format, ImportOptions, Opened, Prepared, RejectedRow,
};
use driply_core::{Db, Read, WriteTxn};
use driply_types::{validate_id, validate_name, Error, Result, Value};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Instant;

/// Collection that holds one checkpoint record per import job.
pub const JOBS_COLLECTION: &str = "_import";
/// Rejected rows kept in the report (all of them go to the rejects file, if one is given).
const SAMPLE: usize = 20;
/// Bytes a stored record takes on top of its ID and encoded value: the key prefix
/// (tag, workspace, collection) and the version envelope.
const RECORD_OVERHEAD: u64 = 13 + 10;

/// Result of comparing source and target after the last batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verification {
    pub ok: bool,
    /// Rows the second read of the source accepted, and the checksum over them.
    pub source_rows: u64,
    pub source_checksum: String,
    /// The same two numbers as recorded while importing.
    pub imported_rows: u64,
    pub imported_checksum: String,
    /// Records in the target collection now, and the checksum over them.
    pub target_records: u64,
    pub target_checksum: String,
    /// What the target should hold: what was there before, plus what the import added and replaced.
    pub expected_records: u64,
    pub expected_checksum: String,
    /// True when the collection was empty before and nothing was skipped or replaced,
    /// so the source checksum and the target checksum are compared directly.
    pub direct: bool,
}

/// What an import (or dry run) did.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    /// `complete`, `already_complete`, `failed` or `dry_run`.
    pub status: &'static str,
    pub job: String,
    pub source: String,
    pub format: &'static str,
    pub collection: String,
    pub conflict: &'static str,
    /// Row the run continued after, when it resumed an interrupted job.
    pub resumed_after_row: Option<u64>,
    /// Rows read from the source and committed (or, in a dry run, examined).
    pub rows_read: u64,
    pub inserted: u64,
    pub overwritten: u64,
    /// Rows left out because a record with that ID already existed (`--conflict skip`).
    pub skipped: u64,
    pub rejected: u64,
    /// The first rejected rows.
    pub rejects: Vec<RejectedRow>,
    pub rejects_file: Option<String>,
    pub batches: u64,
    pub columns: Vec<ColumnInfo>,
    pub table: Option<String>,
    pub verification: Option<Verification>,
    /// Dry run only: rows whose ID already exists in the target.
    pub conflicts: u64,
    /// Dry run only: logical bytes the import would add (keys plus stored values).
    pub estimated_bytes: u64,
    /// Dry run only: reasons the real import would stop. Empty means it would go through.
    pub would_fail: Vec<String>,
    pub elapsed_ms: u64,
    /// Rows this run read per second (not counting verification).
    pub rows_per_second: u64,
}

impl Report {
    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::json;
        let mut out = json!({
            "status": self.status, "job": self.job, "source": self.source, "format": self.format,
            "collection": self.collection, "conflict": self.conflict,
            "rows_read": self.rows_read, "inserted": self.inserted, "overwritten": self.overwritten,
            "skipped": self.skipped, "rejected": self.rejected,
            "rejects": self.rejects.iter()
                .map(|r| json!({ "row": r.row, "byte_offset": r.byte_offset, "reason": r.reason }))
                .collect::<Vec<_>>(),
            "batches": self.batches, "elapsed_ms": self.elapsed_ms, "rows_per_second": self.rows_per_second,
        });
        let map = out.as_object_mut().expect("built as an object");
        if let Some(row) = self.resumed_after_row {
            map.insert("resumed_after_row".into(), json!(row));
        }
        if let Some(file) = &self.rejects_file {
            map.insert("rejects_file".into(), json!(file));
        }
        if let Some(table) = &self.table {
            map.insert("table".into(), json!(table));
        }
        if !self.columns.is_empty() {
            let columns: Vec<_> = self
                .columns
                .iter()
                .map(|c| json!({ "name": c.name, "type": c.column_type, "chosen": c.chosen }))
                .collect();
            map.insert("columns".into(), json!(columns));
        }
        if let Some(v) = &self.verification {
            map.insert(
                "verification".into(),
                json!({
                    "ok": v.ok, "direct": v.direct,
                    "source_rows": v.source_rows, "source_checksum": v.source_checksum,
                    "imported_rows": v.imported_rows, "imported_checksum": v.imported_checksum,
                    "target_records": v.target_records, "target_checksum": v.target_checksum,
                    "expected_records": v.expected_records, "expected_checksum": v.expected_checksum,
                }),
            );
        }
        if self.status == "dry_run" {
            map.insert("conflicts".into(), json!(self.conflicts));
            map.insert("estimated_bytes".into(), json!(self.estimated_bytes));
            map.insert("would_fail".into(), json!(self.would_fail));
        }
        out
    }
}

/// An import that stopped. `report` says what had been committed by then; those
/// rows stay in the database and the same command continues after them.
#[derive(Debug, Clone)]
pub struct Failure {
    pub error: Error,
    pub report: Box<Report>,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for Failure {}

/// Sent after every committed batch.
#[derive(Debug, Clone, Copy)]
pub struct Progress {
    pub rows_read: u64,
    pub inserted: u64,
    pub overwritten: u64,
    pub skipped: u64,
    pub rejected: u64,
    pub batches: u64,
}

/// The job's checkpoint, stored as one record and replaced in the same transaction as each batch.
#[derive(Debug, Clone, Default, PartialEq)]
struct State {
    source_fp: String,
    config_fp: String,
    /// Where to continue in the source; `None` before the first row.
    token: Option<u64>,
    rows_read: u64,
    /// Rows that passed every check, and the checksum over them.
    accepted: u64,
    source_sum: u64,
    inserted: u64,
    overwritten: u64,
    skipped: u64,
    rejected: u64,
    /// What the target collection should hold after the batches so far.
    expected_count: u64,
    expected_sum: u64,
    /// Records in the collection before the job started.
    baseline_count: u64,
    batches: u64,
    /// Length of the rejects file as of the last committed batch.
    rejects_len: u64,
    sample: Vec<RejectedRow>,
    /// The whole source has been read and committed.
    source_done: bool,
    /// Verification passed (or was switched off) and the job is finished.
    complete: bool,
}

fn int(n: u64) -> Value {
    Value::Int(n as i64)
}

impl State {
    fn to_value(&self) -> Value {
        Value::map([
            ("v", Value::Int(1)),
            ("source_fp", Value::from(self.source_fp.as_str())),
            ("config_fp", Value::from(self.config_fp.as_str())),
            ("token", self.token.map_or(Value::Null, int)),
            ("rows_read", int(self.rows_read)),
            ("accepted", int(self.accepted)),
            ("source_sum", int(self.source_sum)),
            ("inserted", int(self.inserted)),
            ("overwritten", int(self.overwritten)),
            ("skipped", int(self.skipped)),
            ("rejected", int(self.rejected)),
            ("expected_count", int(self.expected_count)),
            ("expected_sum", int(self.expected_sum)),
            ("baseline_count", int(self.baseline_count)),
            ("batches", int(self.batches)),
            ("rejects_len", int(self.rejects_len)),
            (
                "sample",
                Value::List(
                    self.sample
                        .iter()
                        .map(|r| {
                            Value::map([
                                ("row", int(r.row)),
                                ("byte_offset", int(r.byte_offset)),
                                ("reason", Value::from(r.reason.as_str())),
                            ])
                        })
                        .collect(),
                ),
            ),
            ("source_done", Value::Bool(self.source_done)),
            ("complete", Value::Bool(self.complete)),
        ])
    }

    fn from_value(v: &Value) -> Result<State> {
        let bad = || Error::corrupt("the import checkpoint record is not in the expected shape");
        let num = |name: &str| v.get(name).and_then(Value::as_int).map(|i| i as u64).ok_or_else(bad);
        let text = |name: &str| v.get(name).and_then(Value::as_str).map(str::to_string).ok_or_else(bad);
        let flag = |name: &str| match v.get(name) {
            Some(Value::Bool(b)) => Ok(*b),
            _ => Err(bad()),
        };
        if num("v")? != 1 {
            return Err(Error::invalid("the import checkpoint was written by a different version of the importer"));
        }
        let sample = match v.get("sample") {
            Some(Value::List(items)) => items
                .iter()
                .map(|r| {
                    Ok(RejectedRow {
                        row: r.get("row").and_then(Value::as_int).ok_or_else(bad)? as u64,
                        byte_offset: r.get("byte_offset").and_then(Value::as_int).ok_or_else(bad)? as u64,
                        reason: r.get("reason").and_then(Value::as_str).ok_or_else(bad)?.to_string(),
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            _ => return Err(bad()),
        };
        Ok(State {
            source_fp: text("source_fp")?,
            config_fp: text("config_fp")?,
            token: match v.get("token") {
                Some(Value::Null) => None,
                Some(Value::Int(i)) => Some(*i as u64),
                _ => return Err(bad()),
            },
            rows_read: num("rows_read")?,
            accepted: num("accepted")?,
            source_sum: num("source_sum")?,
            inserted: num("inserted")?,
            overwritten: num("overwritten")?,
            skipped: num("skipped")?,
            rejected: num("rejected")?,
            expected_count: num("expected_count")?,
            expected_sum: num("expected_sum")?,
            baseline_count: num("baseline_count")?,
            batches: num("batches")?,
            rejects_len: num("rejects_len")?,
            sample,
            source_done: flag("source_done")?,
            complete: flag("complete")?,
        })
    }

    fn reject(&mut self, r: &RejectedRow) {
        self.rejected += 1;
        if self.sample.len() < SAMPLE {
            self.sample.push(r.clone());
        }
    }
}

/// Everything that decides how source rows turn into records. A resumed job must
/// use the same settings, or its checkpoint would not describe the same rows.
fn config_fingerprint(opts: &ImportOptions, format: Format) -> String {
    format!(
        "v1|{}|{}|{:?}|{:?}|{:?}|{:?}|{}",
        format.as_str(),
        opts.collection,
        opts.id,
        opts.csv,
        opts.types,
        opts.table,
        opts.max_record_bytes
    )
}

fn job_name(opts: &ImportOptions) -> Result<String> {
    let job = opts.job.clone().unwrap_or_else(|| opts.collection.clone());
    validate_id("import job name", &job)?;
    Ok(job)
}

fn check_options(opts: &ImportOptions) -> Result<()> {
    validate_name("collection", &opts.collection)?;
    if opts.collection == JOBS_COLLECTION {
        return Err(Error::invalid(format!(
            "{JOBS_COLLECTION} holds the importer's own checkpoints; choose another collection"
        )));
    }
    if opts.batch_rows == 0 || opts.batch_bytes == 0 || opts.max_record_bytes == 0 {
        return Err(Error::invalid("batch size and record limit must be greater than zero"));
    }
    if let Some(rejects) = &opts.rejects_file {
        // Compare the real locations, so `x.csv` and `./x.csv` count as the same file.
        let same = match (std::fs::canonicalize(rejects), std::fs::canonicalize(&opts.source)) {
            (Ok(a), Ok(b)) => a == b,
            _ => false,
        };
        if same {
            return Err(Error::invalid("the rejects file and the source are the same file"));
        }
    }
    Ok(())
}

/// First line of a rejects file: says which job and source the file belongs to, so
/// the importer can tell its own file (left by a run that died) from someone else's.
fn rejects_header(job: &str, source_fp: &str) -> String {
    let mut line = serde_json::json!({ "driply_import_rejects": job, "source": source_fp }).to_string();
    line.push('\n');
    line
}

/// Open the rejects file and return it with its length, positioned at the end.
///
/// `keep` is how many bytes the last committed batch had written (0 for a new job).
/// A new job creates the file, readable by its owner only. An existing file is
/// reused only if it starts with this job's header line: then it is cut back to
/// `keep`, which drops lines written by a batch that never committed. Any other
/// existing file is left alone and the import refuses to start.
fn open_rejects(path: &Path, header: &str, keep: u64) -> Result<(std::fs::File, u64)> {
    let describe =
        |what: &str, e: std::io::Error| Error::Io(format!("cannot {what} the rejects file {}: {e}", path.display()));
    let keep = keep.max(header.len() as u64);
    match driply_core::owner_only::create_new(path) {
        Ok(mut file) => {
            if keep > header.len() as u64 {
                return Err(Error::Io(format!(
                    "the rejects file {} of the interrupted run is missing; put it back, or run without --rejects",
                    path.display()
                )));
            }
            file.write_all(header.as_bytes()).and_then(|()| file.sync_data()).map_err(|e| describe("write", e))?;
            Ok((file, keep))
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let mut file =
                std::fs::OpenOptions::new().read(true).write(true).open(path).map_err(|e| describe("reopen", e))?;
            let mut start = vec![0u8; header.len()];
            let n = crate::source::read_up_to(&mut file, &mut start)?;
            if &start[..n] != header.as_bytes() {
                return Err(Error::Io(format!(
                    "the rejects file {} already exists and does not belong to this import; choose another name",
                    path.display()
                )));
            }
            file.set_len(keep).and_then(|()| file.seek(SeekFrom::Start(keep))).map_err(|e| describe("reopen", e))?;
            Ok((file, keep))
        }
        Err(e) => Err(describe("create", e)),
    }
}

fn rejects_line(r: &RejectedRow) -> String {
    let mut line = serde_json::json!({ "row": r.row, "byte_offset": r.byte_offset, "reason": r.reason }).to_string();
    line.push('\n');
    line
}

/// Count and checksum of every record in the collection, from one snapshot.
fn scan_target(db: &Db, collection: &str) -> Result<(u64, u64)> {
    let snapshot = db.read()?;
    let (mut count, mut sum) = (0u64, 0u64);
    let mut after: Option<String> = None;
    loop {
        let page = snapshot.scan(collection, after.as_deref(), driply_core::MAX_SCAN_LIMIT)?;
        for record in &page {
            sum = sum.wrapping_add(record_digest(&record.id, &record.value.encode()?));
        }
        count += page.len() as u64;
        if page.len() < driply_core::MAX_SCAN_LIMIT {
            return Ok((count, sum));
        }
        after = page.last().map(|r| r.id.clone());
    }
}

/// Write one accepted row according to the conflict rule and update the bookkeeping.
fn apply(tx: &mut WriteTxn<'_>, state: &mut State, p: &Prepared, opts: &ImportOptions) -> Result<()> {
    let row = state.rows_read;
    state.accepted += 1;
    state.source_sum = state.source_sum.wrapping_add(p.digest);
    match tx.put_if(&opts.collection, &p.id, 0, &p.value) {
        Ok(_) => {
            state.inserted += 1;
            state.expected_count += 1;
            state.expected_sum = state.expected_sum.wrapping_add(p.digest);
            Ok(())
        }
        Err(Error::Conflict(_)) => match opts.conflict {
            Conflict::Fail => Err(Error::conflict(format!(
                "{}/{} already exists (source row {row}); pass --conflict skip or --conflict overwrite to continue past existing records",
                opts.collection, p.id
            ))),
            Conflict::Skip => {
                state.skipped += 1;
                Ok(())
            }
            Conflict::Overwrite => {
                let old = tx
                    .get(&opts.collection, &p.id)?
                    .ok_or_else(|| Error::corrupt("a record reported as existing could not be read"))?;
                let old_digest = record_digest(&old.id, &old.value.encode()?);
                tx.put(&opts.collection, &p.id, &p.value)?;
                state.overwritten += 1;
                state.expected_sum = state.expected_sum.wrapping_sub(old_digest).wrapping_add(p.digest);
                Ok(())
            }
        },
        Err(e) => Err(e),
    }
}

struct Run<'a> {
    opts: &'a ImportOptions,
    job: String,
    format: Format,
    started: Instant,
    resumed_after_row: Option<u64>,
    columns: Vec<ColumnInfo>,
    table: Option<String>,
    rows_at_start: u64,
}

impl Run<'_> {
    fn report(&self, status: &'static str, state: &State, verification: Option<Verification>) -> Report {
        let elapsed = self.started.elapsed();
        let rows = state.rows_read.saturating_sub(self.rows_at_start);
        Report {
            status,
            job: self.job.clone(),
            source: self.opts.source.display().to_string(),
            format: self.format.as_str(),
            collection: self.opts.collection.clone(),
            conflict: self.opts.conflict.as_str(),
            resumed_after_row: self.resumed_after_row,
            rows_read: state.rows_read,
            inserted: state.inserted,
            overwritten: state.overwritten,
            skipped: state.skipped,
            rejected: state.rejected,
            rejects: state.sample.clone(),
            rejects_file: self.opts.rejects_file.as_ref().map(|p| p.display().to_string()),
            batches: state.batches,
            columns: self.columns.clone(),
            table: self.table.clone(),
            verification,
            conflicts: 0,
            estimated_bytes: 0,
            would_fail: Vec::new(),
            elapsed_ms: elapsed.as_millis() as u64,
            rows_per_second: (rows as f64 / elapsed.as_secs_f64().max(1e-9)) as u64,
        }
    }

    fn fail(&self, error: Error, state: &State) -> Failure {
        Failure { error, report: Box::new(self.report("failed", state, None)) }
    }
}

/// Add to an error what the user needs to know about the state the import is in.
fn with_progress(e: Error, committed_rows: u64) -> Error {
    let note = format!(
        "{}; {committed_rows} source rows are committed and the same command continues after them",
        e.message()
    );
    match e {
        Error::Conflict(_) => Error::Conflict(note),
        Error::InvalidInput(_) => Error::InvalidInput(note),
        Error::Unauthorized(_) => Error::Unauthorized(note),
        Error::QuotaExhausted(_) => Error::QuotaExhausted(note),
        Error::Corruption(_) => Error::Corruption(note),
        Error::Io(_) => Error::Io(note),
        Error::Cancelled(_) => Error::Cancelled(note),
    }
}

/// Import the source into `db`. See the crate documentation for what is guaranteed.
///
/// `progress` is called after every committed batch.
pub fn import(
    db: &Db,
    opts: &ImportOptions,
    progress: &mut dyn FnMut(&Progress),
) -> std::result::Result<Report, Failure> {
    let started = Instant::now();
    let mut run = Run {
        opts,
        job: opts.job.clone().unwrap_or_else(|| opts.collection.clone()),
        format: opts.format,
        started,
        resumed_after_row: None,
        columns: Vec::new(),
        table: None,
        rows_at_start: 0,
    };
    let empty = State::default();
    macro_rules! early {
        ($e:expr) => {
            match $e {
                Ok(v) => v,
                Err(e) => return Err(run.fail(e, &empty)),
            }
        };
    }
    early!(check_options(opts));
    run.job = early!(job_name(opts));
    run.format = early!(resolve_format(opts));
    let source_fp = early!(file_fingerprint(&opts.source));
    let config_fp = config_fingerprint(opts, run.format);

    let existing = match early!(db.get(JOBS_COLLECTION, &run.job)) {
        Some(record) => Some(early!(State::from_value(&record.value))),
        None => None,
    };
    let same = |s: &State| s.source_fp == source_fp && s.config_fp == config_fp;
    let mut state = match existing {
        Some(s) if !opts.restart && same(&s) => {
            if s.complete {
                return Ok(run.report("already_complete", &s, None));
            }
            run.resumed_after_row = Some(s.rows_read);
            s
        }
        Some(s) if !opts.restart && !s.complete => {
            return Err(run.fail(
                Error::invalid(format!(
                    "import job {:?} was interrupted after {} rows and its source file or options differ from this command. \
                     Run it again with the original file and options to finish it, or pass --restart to drop its checkpoint \
                     (rows it already imported stay in the collection)",
                    run.job, s.rows_read
                )),
                &empty,
            ));
        }
        _ => {
            // A new job. Note what the collection holds now, so the final check can
            // tell the import's records from the ones that were already there.
            let (count, sum) = early!(scan_target(db, &opts.collection));
            State {
                source_fp,
                config_fp,
                expected_count: count,
                expected_sum: sum,
                baseline_count: count,
                ..State::default()
            }
        }
    };
    run.rows_at_start = state.rows_read;

    // Open the source before anything is created or written, so a source that cannot
    // be read leaves no trace.
    let opened = if state.source_done {
        None
    } else {
        match open_file(opts, state.token.map(|t| (state.rows_read, t))) {
            Ok(o) => Some(o),
            Err(e) => return Err(run.fail(e, &state)),
        }
    };

    // The rejects file: created by a new job, cut back to the last committed batch
    // by a resumed one (see `open_rejects`).
    let mut rejects = match &opts.rejects_file {
        None => None,
        Some(path) => {
            let header = rejects_header(&run.job, &state.source_fp);
            let keep = if run.resumed_after_row.is_some() { state.rejects_len } else { 0 };
            let (file, len) = match open_rejects(path, &header, keep) {
                Ok(v) => v,
                Err(e) => return Err(run.fail(e, &state)),
            };
            state.rejects_len = len;
            Some(file)
        }
    };

    if let Some(Opened { mut source, id, columns, table, .. }) = opened {
        run.columns = columns;
        run.table = table;
        loop {
            // `state` only moves forward when the batch commits; `next` is the candidate.
            let mut next = state.clone();
            let mut pending_rejects = String::new();
            let mut work = || -> Result<()> {
                let mut tx = db.write()?;
                let (mut rows, mut bytes) = (0usize, 0usize);
                while rows < opts.batch_rows && bytes < opts.batch_bytes {
                    let Some(row) = source.next_row()? else {
                        next.source_done = true;
                        break;
                    };
                    (next.rows_read, next.token) = (row.number, Some(row.token));
                    rows += 1;
                    match prepare(row, &id, opts.max_record_bytes) {
                        Ok(p) => {
                            bytes += p.encoded_len + p.id.len();
                            apply(&mut tx, &mut next, &p, opts)?;
                        }
                        Err(r) => {
                            next.reject(&r);
                            if rejects.is_some() {
                                pending_rejects.push_str(&rejects_line(&r));
                            }
                            if next.rejected > opts.max_errors {
                                return Err(Error::invalid(format!(
                                    "{} rows were rejected, more than --max-errors {} allows; the latest is row {}: {}",
                                    next.rejected, opts.max_errors, r.row, r.reason
                                )));
                            }
                        }
                    }
                }
                // The rejects of this batch reach the disk before the checkpoint that counts them.
                if let Some(file) = rejects.as_mut() {
                    if !pending_rejects.is_empty() {
                        file.write_all(pending_rejects.as_bytes())?;
                        file.sync_data()?;
                        next.rejects_len += pending_rejects.len() as u64;
                    }
                }
                next.batches += 1;
                tx.put(JOBS_COLLECTION, &run.job, &next.to_value())?;
                tx.commit()
            };
            if let Err(e) = work() {
                // Nothing of this batch was committed. Show its rejects in the report all the same.
                let mut shown = state.clone();
                shown.sample = next.sample;
                shown.rejected = next.rejected;
                return Err(run.fail(with_progress(e, state.rows_read), &shown));
            }
            state = next;
            progress(&Progress {
                rows_read: state.rows_read,
                inserted: state.inserted,
                overwritten: state.overwritten,
                skipped: state.skipped,
                rejected: state.rejected,
                batches: state.batches,
            });
            if state.source_done {
                break;
            }
        }
    } else if let Ok(opened) = open_file(opts, None) {
        run.columns = opened.columns;
        run.table = opened.table;
    }
    let import_elapsed = started.elapsed();

    let verification = if opts.verify {
        let v = match verify(db, opts, &state) {
            Ok(v) => v,
            Err(e) => return Err(run.fail(e, &state)),
        };
        if !v.ok {
            let error = Error::conflict(format!(
                "verification failed: source rows {} (checksum {}) against {} ({}) recorded while importing; \
                 target holds {} records (checksum {}), expected {} ({}). The source file or the collection \
                 was probably changed while the import ran",
                v.source_rows,
                v.source_checksum,
                v.imported_rows,
                v.imported_checksum,
                v.target_records,
                v.target_checksum,
                v.expected_records,
                v.expected_checksum
            ));
            let mut failure = run.fail(error, &state);
            failure.report.verification = Some(v);
            return Err(failure);
        }
        Some(v)
    } else {
        None
    };

    state.complete = true;
    if let Err(e) = db.update(|tx| tx.put(JOBS_COLLECTION, &run.job, &state.to_value()).map(|_| ())) {
        return Err(run.fail(e, &state));
    }
    let mut report = run.report("complete", &state, verification);
    let rows = state.rows_read.saturating_sub(run.rows_at_start);
    report.rows_per_second = (rows as f64 / import_elapsed.as_secs_f64().max(1e-9)) as u64;
    Ok(report)
}

/// Read the source again from the start and scan the target, and compare both with
/// what the checkpoint recorded.
fn verify(db: &Db, opts: &ImportOptions, state: &State) -> Result<Verification> {
    let Opened { mut source, id, .. } = open_file(opts, None)?;
    let (mut rows, mut sum, mut rejected) = (0u64, 0u64, 0u64);
    while let Some(row) = source.next_row()? {
        match prepare(row, &id, opts.max_record_bytes) {
            Ok(p) => {
                rows += 1;
                sum = sum.wrapping_add(p.digest);
            }
            Err(_) => rejected += 1,
        }
    }
    drop(source);
    let (target_records, target_sum) = scan_target(db, &opts.collection)?;
    let source_ok = rows == state.accepted && sum == state.source_sum && rejected == state.rejected;
    let target_ok = target_records == state.expected_count && target_sum == state.expected_sum;
    Ok(Verification {
        ok: source_ok && target_ok,
        source_rows: rows,
        source_checksum: hex(sum),
        imported_rows: state.accepted,
        imported_checksum: hex(state.source_sum),
        target_records,
        target_checksum: hex(target_sum),
        expected_records: state.expected_count,
        expected_checksum: hex(state.expected_sum),
        direct: state.baseline_count == 0 && state.skipped == 0 && state.overwritten == 0,
    })
}

/// Read and check the whole source without writing anything.
///
/// `db` is the target if it exists (used to find IDs that are already taken);
/// `quota_bytes` is the quota the real import would run under. Every row is
/// examined, however many are rejected: the report's `would_fail` lists the
/// reasons the real import would stop. Duplicate IDs inside the source itself
/// are not detected here (that would need every ID in memory); the real import
/// treats the second one as a conflict.
pub fn dry_run(
    db: Option<&Db>,
    opts: &ImportOptions,
    quota_bytes: Option<u64>,
) -> std::result::Result<Report, Failure> {
    let mut run = Run {
        opts,
        job: opts.job.clone().unwrap_or_else(|| opts.collection.clone()),
        format: opts.format,
        started: Instant::now(),
        resumed_after_row: None,
        columns: Vec::new(),
        table: None,
        rows_at_start: 0,
    };
    let mut state = State::default();
    let mut inner = || -> Result<(u64, u64, Option<std::fs::File>)> {
        check_options(opts)?;
        run.job = job_name(opts)?;
        let Opened { mut source, id, columns, table, format } = open_file(opts, None)?;
        (run.format, run.columns, run.table) = (format, columns, table);
        let mut rejects = match &opts.rejects_file {
            Some(path) => Some(open_rejects(path, &rejects_header(&run.job, &file_fingerprint(&opts.source)?), 0)?.0),
            None => None,
        };
        let snapshot = match db {
            Some(db) => Some(db.read()?),
            None => None,
        };
        let (mut conflicts, mut bytes) = (0u64, 0u64);
        while let Some(row) = source.next_row()? {
            state.rows_read = row.number;
            match prepare(row, &id, opts.max_record_bytes) {
                Ok(p) => {
                    let exists = match &snapshot {
                        Some(s) => s.get(&opts.collection, &p.id)?.is_some(),
                        None => false,
                    };
                    match (exists, opts.conflict) {
                        (false, _) => {
                            state.inserted += 1;
                            bytes += p.id.len() as u64 + p.encoded_len as u64 + RECORD_OVERHEAD;
                        }
                        (true, Conflict::Overwrite) => state.overwritten += 1,
                        (true, Conflict::Skip) => state.skipped += 1,
                        (true, Conflict::Fail) => {}
                    }
                    conflicts += u64::from(exists);
                }
                Err(r) => {
                    state.reject(&r);
                    if let Some(file) = rejects.as_mut() {
                        file.write_all(rejects_line(&r).as_bytes())?;
                    }
                }
            }
        }
        Ok((conflicts, bytes, rejects))
    };
    let (conflicts, bytes, _rejects) = match inner() {
        Ok(v) => v,
        Err(e) => return Err(run.fail(e, &state)),
    };
    let mut would_fail = Vec::new();
    if state.rejected > opts.max_errors {
        would_fail
            .push(format!("{} rows would be rejected and --max-errors allows {}", state.rejected, opts.max_errors));
    }
    if conflicts > 0 && opts.conflict == Conflict::Fail {
        would_fail.push(format!("{conflicts} rows have an ID that already exists and --conflict is fail"));
    }
    if let Some(quota) = quota_bytes {
        let used = match db.map(Db::info) {
            Some(Ok(info)) => info.logical_bytes,
            Some(Err(e)) => return Err(run.fail(e, &state)),
            None => 0,
        };
        if used.saturating_add(bytes) > quota {
            would_fail.push(format!(
                "the storage quota of {quota} bytes would be exceeded: {used} bytes are in use and the import adds about {bytes}"
            ));
        }
    }
    let mut report = run.report("dry_run", &state, None);
    (report.conflicts, report.estimated_bytes, report.would_fail) = (conflicts, bytes, would_fail);
    Ok(report)
}

/// Run the reader for `format` over bytes held in memory and count accepted and
/// rejected rows. For tests of hostile input; not part of the supported API.
#[doc(hidden)]
pub fn scan_bytes(format: Format, bytes: Vec<u8>, opts: &ImportOptions) -> Result<(u64, u64)> {
    let Opened { mut source, id, .. } = crate::source::open_reader(format, std::io::Cursor::new(bytes), opts, None)?;
    let (mut accepted, mut rejected) = (0u64, 0u64);
    while let Some(row) = source.next_row()? {
        match prepare(row, &id, opts.max_record_bytes) {
            Ok(_) => accepted += 1,
            Err(_) => rejected += 1,
        }
    }
    Ok((accepted, rejected))
}
