//! Operations added in ABI minor version 1: secondary indexes, DriplyQL `explain`,
//! and data import. Safe Rust, like `ops.rs`; `abi.rs` calls these.
//!
//! Index changes and imports run on a database handle only, never inside a
//! caller's transaction: both work in batches, each batch its own transaction, so
//! other writers get their turn in between and an interruption loses at most one
//! batch (ADR 0006, `driply-import`). Listing and checking indexes are reads and
//! take either kind of handle.

use crate::error::Fail;
use crate::json::{self, Fields};
use crate::ops::{query_inputs, Target};
use crate::registry;
use crate::txn::Out;
use driply_core::{IndexCheck, IndexInfo, IndexOptions, IndexRead};
use driply_import::{ColumnType, Conflict, Format, IdMode, ImportOptions, Progress};
use driply_types::Error;
use serde_json::{json, Value as Json};

// --- secondary indexes ------------------------------------------------------

fn index_info(i: &IndexInfo) -> Json {
    json!({ "collection": i.collection, "name": i.name, "field": i.field, "state": i.state.as_str() })
}

fn index_check(c: &IndexCheck) -> Json {
    json!({
        "collection": c.collection,
        "name": c.name,
        "state": c.state.as_str(),
        "consistent": c.is_consistent(),
        "records": c.records,
        "entries": c.entries,
        "missing": c.missing,
        "stale": c.stale,
        "examples": c.examples,
    })
}

/// Declare an index and (unless `build` is false) build it over the records
/// already there. `reveal_values_in_encrypted_file` must be given as `true` to
/// index an encrypted database: the indexed values end up where encryption does
/// not reach (threat model T34).
pub(crate) fn index_create(
    db: u64,
    collection: &str,
    name: &str,
    field: &str,
    options: Option<&str>,
) -> Result<(), Fail> {
    let mut f = Fields::parse("index options", options)?;
    let reveal = f.bool("reveal_values_in_encrypted_file")?.unwrap_or(false);
    let build = f.bool("build")?.unwrap_or(true);
    f.finish()?;
    let options = IndexOptions { reveal_values_in_encrypted_file: reveal };
    registry::db(db)?.with_db(|d| {
        if build {
            d.create_index(collection, name, field, &options)?;
        } else {
            d.update(|t| t.create_index(collection, name, field, &options))?;
        }
        Ok(())
    })
}

pub(crate) fn index_build(db: u64, collection: &str, name: &str) -> Result<(), Fail> {
    registry::db(db)?.with_db(|d| Ok(d.build_index(collection, name)?))
}

pub(crate) fn index_drop(db: u64, collection: &str, name: &str) -> Result<bool, Fail> {
    registry::db(db)?.with_db(|d| Ok(d.drop_index(collection, name)?))
}

/// The collections to look at: the one given, or every collection.
fn collections(r: &dyn driply_core::Read, collection: &Option<String>) -> driply_types::Result<Vec<String>> {
    match collection {
        Some(c) => Ok(vec![c.clone()]),
        None => r.collections(),
    }
}

pub(crate) fn index_list(target: &Target, collection: Option<String>) -> Result<Out, Fail> {
    target.read(Box::new(move |r| {
        let mut out = Vec::new();
        for c in collections(r, &collection)? {
            out.extend(r.indexes(&c)?.iter().map(index_info));
        }
        Ok(Out::data(json::to_bytes(&json!({ "indexes": out }))))
    }))
}

pub(crate) fn index_verify(target: &Target, collection: Option<String>) -> Result<Out, Fail> {
    target.read(Box::new(move |r| {
        let mut checks = Vec::new();
        for c in collections(r, &collection)? {
            for index in r.indexes(&c)? {
                checks.push(r.verify_index(&c, &index.name)?);
            }
        }
        let ok = checks.iter().all(IndexCheck::is_consistent);
        let checks: Vec<_> = checks.iter().map(index_check).collect();
        Ok(Out::data(json::to_bytes(&json!({ "ok": ok, "indexes": checks }))))
    }))
}

// --- explain ----------------------------------------------------------------

/// The plan DriplyQL would use for a query, without running it.
pub(crate) fn explain(target: &Target, text: String, params: Option<&str>, options: Option<&str>) -> Result<Out, Fail> {
    let (params, opts) = query_inputs(params, options)?;
    target.read(Box::new(move |r| {
        let query = driply_ql::parse(&text)?;
        let plan = driply_ql::explain(r, &query, &params, &opts)?;
        Ok(Out::data(json::to_bytes(&json!({ "plan": plan }))))
    }))
}

// --- import -----------------------------------------------------------------

fn parse_import_options(text: &str) -> Result<ImportOptions, Error> {
    let mut f = Fields::parse("import options", Some(text))?;
    let source = f.required_string("source")?;
    let collection = f.required_string("collection")?;
    let mut o = ImportOptions::new(source, collection);
    if let Some(format) = f.string("format")? {
        o.format = Format::parse(&format)?;
    }
    o.job = f.string("job")?;
    if let Some(id) = f.string("id")? {
        o.id = IdMode::parse(&id)?;
    }
    if let Some(conflict) = f.string("conflict")? {
        o.conflict = Conflict::parse(&conflict)?;
    }
    if let Some(n) = f.u64("max_errors")? {
        o.max_errors = n;
    }
    if let Some(n) = f.usize("batch_rows")? {
        o.batch_rows = n;
    }
    if let Some(n) = f.usize("batch_bytes")? {
        o.batch_bytes = n;
    }
    if let Some(n) = f.usize("max_record_bytes")? {
        o.max_record_bytes = n;
    }
    if let Some(verify) = f.bool("verify")? {
        o.verify = verify;
    }
    if let Some(restart) = f.bool("restart")? {
        o.restart = restart;
    }
    o.rejects_file = f.string("rejects_file")?.map(Into::into);
    o.table = f.string("table")?;
    if let Some(mut csv) = f.object("csv", "import options.csv")? {
        if let Some(d) = csv.string("delimiter")? {
            match d.as_bytes() {
                [byte] if byte.is_ascii() => o.csv.delimiter = Some(*byte),
                _ => return Err(Error::invalid("import options.csv: \"delimiter\" must be one ASCII character")),
            }
        }
        if let Some(header) = csv.bool("header")? {
            o.csv.header = header;
        }
        if let Some(n) = csv.usize("infer_rows")? {
            o.csv.infer_rows = n;
        }
        o.csv.null_token = csv.string("null_token")?;
        csv.finish()?;
    }
    if let Some(types) = f.object("types", "import options.types")? {
        for (column, kind) in types.into_strings()? {
            o.types.push((column, ColumnType::parse(&kind)?));
        }
    }
    f.finish()?;
    Ok(o)
}

fn progress_json(p: &Progress) -> Vec<u8> {
    json::to_bytes(&json!({
        "rows_read": p.rows_read,
        "inserted": p.inserted,
        "overwritten": p.overwritten,
        "skipped": p.skipped,
        "rejected": p.rejected,
        "batches": p.batches,
    }))
}

/// What an import or dry run produced: the report (also on failure, when the
/// import got far enough to write one) and the error, if any.
pub(crate) struct Imported {
    pub report: Option<Vec<u8>>,
    pub result: Result<(), Fail>,
}

impl Imported {
    fn from(outcome: Result<driply_import::Report, driply_import::Failure>) -> Imported {
        match outcome {
            Ok(report) => Imported { report: Some(json::to_bytes(&report.to_json())), result: Ok(()) },
            Err(failure) => {
                Imported { report: Some(json::to_bytes(&failure.report.to_json())), result: Err(failure.error.into()) }
            }
        }
    }
    fn failed(fail: Fail) -> Imported {
        Imported { report: None, result: Err(fail) }
    }
}

/// Run an import. `progress` receives the progress JSON after every committed batch.
pub(crate) fn import(db: u64, options: &str, progress: &mut dyn FnMut(&[u8])) -> Imported {
    let opts = match parse_import_options(options) {
        Ok(opts) => opts,
        Err(e) => return Imported::failed(e.into()),
    };
    let shared = match registry::db(db) {
        Ok(shared) => shared,
        Err(fail) => return Imported::failed(fail),
    };
    let mut outcome = None;
    let ran = shared.with_db(|d| {
        let mut report = |p: &Progress| progress(&progress_json(p));
        outcome = Some(driply_import::import(d, &opts, &mut report));
        Ok(())
    });
    match (ran, outcome) {
        (Err(fail), _) => Imported::failed(fail),
        (Ok(()), Some(outcome)) => Imported::from(outcome),
        (Ok(()), None) => Imported::failed(Fail::internal("the import did not run")),
    }
}

/// Read the whole source and report what an import would do, without writing.
/// Uses the quota the database was opened with.
pub(crate) fn import_dry_run(db: u64, options: &str) -> Imported {
    let opts = match parse_import_options(options) {
        Ok(opts) => opts,
        Err(e) => return Imported::failed(e.into()),
    };
    let shared = match registry::db(db) {
        Ok(shared) => shared,
        Err(fail) => return Imported::failed(fail),
    };
    let mut outcome = None;
    let ran = shared.with_db(|d| {
        outcome = Some(driply_import::dry_run(Some(d), &opts, shared.quota_bytes));
        Ok(())
    });
    match (ran, outcome) {
        (Err(fail), _) => Imported::failed(fail),
        (Ok(()), Some(outcome)) => Imported::from(outcome),
        (Ok(()), None) => Imported::failed(Fail::internal("the dry run did not run")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_options_are_read_strictly() {
        let o = parse_import_options(
            r#"{"source":"a.csv","collection":"c","format":"csv","id":"field:key","conflict":"skip",
                "max_errors":3,"batch_rows":5,"verify":false,"restart":true,"job":"j",
                "csv":{"delimiter":";","header":false,"infer_rows":0,"null_token":"NA"},
                "types":{"age":"int","tags":"json"}}"#,
        )
        .unwrap();
        assert_eq!(o.format, Format::Csv);
        assert_eq!(o.id, IdMode::Field("key".into()));
        assert_eq!(o.conflict, Conflict::Skip);
        assert_eq!((o.max_errors, o.batch_rows, o.verify, o.restart), (3, 5, false, true));
        assert_eq!(o.job.as_deref(), Some("j"));
        assert_eq!(o.csv.delimiter, Some(b';'));
        assert!(!o.csv.header);
        assert_eq!(o.types, vec![("age".into(), ColumnType::Int), ("tags".into(), ColumnType::Json)]);

        for bad in [
            r#"{"collection":"c"}"#,
            r#"{"source":"a","collection":"c","colour":1}"#,
            r#"{"source":"a","collection":"c","format":"xml"}"#,
            r#"{"source":"a","collection":"c","csv":{"delimiter":";;"}}"#,
            r#"{"source":"a","collection":"c","csv":{"delimiter":"é"}}"#,
            r#"{"source":"a","collection":"c","csv":{"quote":"x"}}"#,
            r#"{"source":"a","collection":"c","types":{"a":"decimal"}}"#,
            r#"{"source":"a","collection":"c","types":{"a":1}}"#,
            r#"{"source":"a","collection":"c","max_errors":-1}"#,
            r#"["source"]"#,
        ] {
            assert!(parse_import_options(bad).is_err(), "{bad}");
        }
    }
}
