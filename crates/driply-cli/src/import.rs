//! `driply <DB> import <source-file> <collection> [options]`: bring a JSON, CSV or
//! SQLite file into a collection (DRIP-018). The work is done by `driply-import`;
//! this module only reads the options and prints the report.

use driply_core::{Db, Error, Options, Result};
use driply_import::{ColumnType, Conflict, Format, IdMode, ImportOptions};
use std::path::Path;

pub const USAGE: &str = "\
usage: driply [global options] <DB> import <source-file> <collection> [options]

Imports a JSON Lines file, a JSON array, a CSV file or one table of a SQLite
database into <collection>. Rows are committed in batches together with a
checkpoint, so an import that is interrupted (crash, kill, error) continues where
it stopped when the same command is run again: no duplicates, no gaps. When the
last batch is in, the source is read again and compared with the collection
(record counts and a content checksum). The report is printed as JSON.

  --format jsonl|json|csv|sqlite  default: from the file extension
  --id field:NAME|row|pk|rowid    where the record ID comes from. Default: the field
                                  `id` (JSON, CSV); the primary key, or the rowid if
                                  there is none (SQLite). `row` numbers the rows.
  --conflict fail|skip|overwrite  when a record with that ID already exists
                                  (default fail: the import stops)
  --max-errors N                  rejected rows tolerated before stopping (default 0)
  --rejects FILE                  write every rejected row (number, byte offset,
                                  reason) to a new file, one JSON object per line
  --dry-run                       read and check everything, write nothing
  --no-verify                     skip the comparison of source and target at the end
  --batch-rows N                  rows per atomic batch (default 10000)
  --max-record-mib N              largest single record accepted (default 16)
  --quota-bytes N                 storage quota for this run; exceeding it stops the
                                  import with a quota_exhausted error
  --job NAME                      name of the checkpoint (default: the collection)
  --restart                       forget an interrupted job of that name and start
                                  again (rows it already imported stay)
  --progress                      print a line to stderr after every batch

CSV
  --delimiter C                   one character, or `tab` (default `,`; tab for .tsv)
  --no-header                     the first line is data; columns are col1, col2, ...
  --types a=int,b=string          column types: string, int, float, bool, json.
                                  Other columns are guessed from the first rows
  --infer-rows N                  rows looked at when guessing (default 1000)
  --no-infer                      do not guess: untyped columns are strings
  --null TEXT                     cells with exactly this text become null

SQLite (needs a build with SQLite support)
  --table NAME                    table to import (optional if there is only one)
  --types a=bool,b=json           read 0/1 as bool, or JSON text as a nested value";

struct Parsed {
    opts: ImportOptions,
    dry_run: bool,
    progress: bool,
    quota: Option<u64>,
}

fn number<T: std::str::FromStr>(flag: &str, text: &str) -> Result<T> {
    text.parse().map_err(|_| Error::invalid(format!("{flag} needs a non-negative whole number, got {text:?}")))
}

fn parse(args: &[&str]) -> Result<Parsed> {
    let mut positional = Vec::new();
    let mut flags: Vec<(&str, Option<&str>)> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let arg = args[i];
        i += 1;
        if !arg.starts_with("--") {
            positional.push(arg);
            continue;
        }
        let takes_value =
            !matches!(arg, "--dry-run" | "--no-verify" | "--restart" | "--progress" | "--no-header" | "--no-infer");
        if takes_value {
            let value = args.get(i).copied().ok_or_else(|| Error::invalid(format!("{arg} needs a value")))?;
            i += 1;
            flags.push((arg, Some(value)));
        } else {
            flags.push((arg, None));
        }
    }
    let [source, collection] = positional.as_slice() else {
        return Err(Error::invalid("import needs exactly a source file and a collection"));
    };
    let mut p = Parsed { opts: ImportOptions::new(*source, *collection), dry_run: false, progress: false, quota: None };
    for (flag, value) in flags {
        let v = value.unwrap_or("");
        match flag {
            "--format" => p.opts.format = Format::parse(v)?,
            "--id" => p.opts.id = IdMode::parse(v)?,
            "--conflict" => p.opts.conflict = Conflict::parse(v)?,
            "--max-errors" => p.opts.max_errors = number(flag, v)?,
            "--rejects" => p.opts.rejects_file = Some(v.into()),
            "--dry-run" => p.dry_run = true,
            "--no-verify" => p.opts.verify = false,
            "--batch-rows" => p.opts.batch_rows = number(flag, v)?,
            "--max-record-mib" => {
                let mib: usize = number(flag, v)?;
                if !(1..=2047).contains(&mib) {
                    return Err(Error::invalid("--max-record-mib must be between 1 and 2047"));
                }
                p.opts.max_record_bytes = mib << 20;
            }
            "--quota-bytes" => p.quota = Some(number(flag, v)?),
            "--job" => p.opts.job = Some(v.to_string()),
            "--restart" => p.opts.restart = true,
            "--progress" => p.progress = true,
            "--delimiter" => {
                p.opts.csv.delimiter = Some(match v {
                    "tab" | "\\t" => b'\t',
                    one if one.len() == 1 => one.as_bytes()[0],
                    _ => return Err(Error::invalid("--delimiter needs one ASCII character, or `tab`")),
                })
            }
            "--no-header" => p.opts.csv.header = false,
            "--infer-rows" => p.opts.csv.infer_rows = number(flag, v)?,
            "--no-infer" => p.opts.csv.infer_rows = 0,
            "--null" => p.opts.csv.null_token = Some(v.to_string()),
            "--types" => {
                for pair in v.split(',').filter(|s| !s.is_empty()) {
                    let (name, ty) = pair
                        .rsplit_once('=')
                        .ok_or_else(|| Error::invalid(format!("--types entry {pair:?} must look like column=type")))?;
                    p.opts.types.push((name.to_string(), ColumnType::parse(ty)?));
                }
            }
            "--table" => p.opts.table = Some(v.to_string()),
            other => return Err(Error::invalid(format!("unknown import option {other}"))),
        }
    }
    Ok(p)
}

/// Whether two paths name the same existing file.
fn same_file(a: &Path, b: &Path) -> bool {
    matches!((std::fs::canonicalize(a), std::fs::canonicalize(b)), (Ok(x), Ok(y)) if x == y)
}

fn print(report: &driply_import::Report) {
    println!("{}", serde_json::to_string_pretty(&report.to_json()).unwrap_or_default());
}

/// Run the subcommand and return the process exit status: 0 done, 1 failed, 2 bad usage.
pub fn run(db_path: &str, mut options: Options, args: &[&str]) -> i32 {
    let parsed = match parse(args) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: {e}\n\n{USAGE}");
            return 2;
        }
    };
    let db_file = Path::new(db_path);
    // Importing a database file into itself, or writing rejects over it, is never meant.
    if same_file(db_file, &parsed.opts.source) {
        eprintln!("error: invalid_input: the source file and the database are the same file");
        return 1;
    }
    if parsed.opts.rejects_file.as_deref().is_some_and(|r| same_file(db_file, r)) {
        eprintln!("error: invalid_input: the rejects file and the database are the same file");
        return 1;
    }

    if parsed.dry_run {
        // A dry run never creates the database; without one there is nothing to conflict with.
        let db = if db_file.is_file() {
            match Db::open(db_file, Options { create: false, ..options }) {
                Ok(db) => Some(db),
                Err(e) => {
                    eprintln!("error: {e}");
                    return 1;
                }
            }
        } else {
            None
        };
        return match driply_import::dry_run(db.as_ref(), &parsed.opts, parsed.quota) {
            Ok(report) => {
                print(&report);
                for reason in &report.would_fail {
                    eprintln!("the import would stop: {reason}");
                }
                i32::from(!report.would_fail.is_empty())
            }
            Err(failure) => {
                print(&failure.report);
                eprintln!("error: {}", failure.error);
                1
            }
        };
    }

    options.quota_bytes = parsed.quota;
    let db = match Db::open(db_file, options) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("error: {e}");
            return 1;
        }
    };
    let show = parsed.progress;
    let mut progress = |p: &driply_import::Progress| {
        if show {
            eprintln!(
                "progress: batch={} rows={} inserted={} overwritten={} skipped={} rejected={}",
                p.batches, p.rows_read, p.inserted, p.overwritten, p.skipped, p.rejected
            );
        }
    };
    match driply_import::import(&db, &parsed.opts, &mut progress) {
        Ok(report) => {
            print(&report);
            0
        }
        Err(failure) => {
            print(&failure.report);
            eprintln!("error: {}", failure.error);
            1
        }
    }
}
