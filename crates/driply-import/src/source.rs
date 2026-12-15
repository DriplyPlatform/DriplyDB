//! Options, the row type every source produces, and the checks shared by all sources.

use driply_types::{validate_id, Error, Result, Value};
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};

/// What kind of file the source is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Decide from the file extension (and, for `.json`, from the first character).
    Auto,
    /// One JSON value per line.
    JsonLines,
    /// One JSON array whose elements are the records.
    JsonArray,
    Csv,
    /// A SQLite database file; one table becomes one collection.
    Sqlite,
}

impl Format {
    pub fn as_str(&self) -> &'static str {
        match self {
            Format::Auto => "auto",
            Format::JsonLines => "jsonl",
            Format::JsonArray => "json",
            Format::Csv => "csv",
            Format::Sqlite => "sqlite",
        }
    }
    pub fn parse(s: &str) -> Result<Format> {
        Ok(match s {
            "auto" => Format::Auto,
            "jsonl" | "ndjson" => Format::JsonLines,
            "json" => Format::JsonArray,
            "csv" => Format::Csv,
            "sqlite" => Format::Sqlite,
            other => return Err(Error::invalid(format!("unknown format {other:?} (use jsonl, json, csv or sqlite)"))),
        })
    }
}

/// Where a record's ID comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdMode {
    /// SQLite: the primary key (the rowid when the table has none). JSON and CSV: the field `id`.
    Default,
    /// The value of this field or column. It must be a string or an integer.
    Field(String),
    /// The row's position in the source, as 12 digits (`000000000001` is the first row).
    Row,
    /// SQLite only: the table's primary key; several columns are joined with `/`.
    PrimaryKey,
    /// SQLite only: the table's rowid.
    Rowid,
}

impl IdMode {
    pub fn parse(s: &str) -> Result<IdMode> {
        Ok(match s {
            "row" => IdMode::Row,
            "pk" => IdMode::PrimaryKey,
            "rowid" => IdMode::Rowid,
            other => match other.strip_prefix("field:") {
                Some(name) if !name.is_empty() => IdMode::Field(name.to_string()),
                _ => return Err(Error::invalid(format!("unknown --id {other:?} (use field:NAME, row, pk or rowid)"))),
            },
        })
    }
}

/// What to do when a record with the same ID is already in the collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conflict {
    /// Stop the import with a `conflict` error.
    Fail,
    /// Keep the existing record and count the row as skipped.
    Skip,
    /// Replace the existing record.
    Overwrite,
}

impl Conflict {
    pub fn as_str(&self) -> &'static str {
        match self {
            Conflict::Fail => "fail",
            Conflict::Skip => "skip",
            Conflict::Overwrite => "overwrite",
        }
    }
    pub fn parse(s: &str) -> Result<Conflict> {
        Ok(match s {
            "fail" => Conflict::Fail,
            "skip" => Conflict::Skip,
            "overwrite" => Conflict::Overwrite,
            other => return Err(Error::invalid(format!("unknown --conflict {other:?} (use fail, skip or overwrite)"))),
        })
    }
}

/// The type a CSV column or SQLite column is converted to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Str,
    Int,
    Float,
    Bool,
    /// The text is parsed as JSON (objects and lists become nested values).
    Json,
}

impl ColumnType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ColumnType::Str => "string",
            ColumnType::Int => "int",
            ColumnType::Float => "float",
            ColumnType::Bool => "bool",
            ColumnType::Json => "json",
        }
    }
    pub fn parse(s: &str) -> Result<ColumnType> {
        Ok(match s {
            "string" | "str" | "text" => ColumnType::Str,
            "int" | "integer" => ColumnType::Int,
            "float" | "real" | "number" => ColumnType::Float,
            "bool" | "boolean" => ColumnType::Bool,
            "json" => ColumnType::Json,
            other => {
                return Err(Error::invalid(format!(
                    "unknown column type {other:?} (use string, int, float, bool or json)"
                )))
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvOptions {
    /// Field separator. `None` means a comma, or a tab for a `.tsv` file.
    pub delimiter: Option<u8>,
    /// The first record holds the column names. Without it columns are `col1`, `col2`, ...
    pub header: bool,
    /// How many rows to look at when guessing column types. 0 turns guessing off:
    /// every column without an explicit type is a string.
    pub infer_rows: usize,
    /// A cell with exactly this text becomes null, whatever the column type.
    pub null_token: Option<String>,
}

impl Default for CsvOptions {
    fn default() -> Self {
        CsvOptions { delimiter: None, header: true, infer_rows: 1000, null_token: None }
    }
}

/// Everything an import needs to know. Start from [`ImportOptions::new`].
#[derive(Debug, Clone)]
pub struct ImportOptions {
    pub source: PathBuf,
    pub format: Format,
    /// Target collection.
    pub collection: String,
    /// Name of the import job, the key of its checkpoint. Defaults to the collection name.
    pub job: Option<String>,
    pub id: IdMode,
    pub conflict: Conflict,
    /// How many rejected rows are tolerated. One more stops the import.
    pub max_errors: u64,
    /// Rows per atomic batch.
    pub batch_rows: usize,
    /// A batch is also committed once it holds about this many bytes.
    pub batch_bytes: usize,
    /// Largest single record (line, CSV record, JSON array element, SQLite row) accepted.
    pub max_record_bytes: usize,
    /// After the last batch, read the source and the target again and compare them.
    pub verify: bool,
    /// Throw away the checkpoint of an earlier job with this name and start again.
    /// Records the earlier run already imported stay in the collection.
    pub restart: bool,
    /// Write every rejected row (row number, byte offset, reason) to this file as JSON lines.
    pub rejects_file: Option<PathBuf>,
    pub csv: CsvOptions,
    /// Explicit column types (CSV and SQLite), by column name.
    pub types: Vec<(String, ColumnType)>,
    /// SQLite: the table to import. May be omitted when the file has exactly one table.
    pub table: Option<String>,
}

impl ImportOptions {
    pub fn new(source: impl Into<PathBuf>, collection: impl Into<String>) -> ImportOptions {
        ImportOptions {
            source: source.into(),
            format: Format::Auto,
            collection: collection.into(),
            job: None,
            id: IdMode::Default,
            conflict: Conflict::Fail,
            max_errors: 0,
            batch_rows: 10_000,
            batch_bytes: 32 << 20,
            max_record_bytes: 16 << 20,
            verify: true,
            restart: false,
            rejects_file: None,
            csv: CsvOptions::default(),
            types: Vec::new(),
            table: None,
        }
    }
}

/// One record read from the source.
pub(crate) struct Row {
    /// 1-based position in the source.
    pub number: u64,
    /// Byte offset where the record starts (0 for SQLite).
    pub offset: u64,
    /// Where to continue after this row when an import is resumed.
    pub token: u64,
    /// ID chosen by the source itself (SQLite primary key or rowid).
    pub id: Option<String>,
    /// The document, or why the row cannot be used.
    pub data: std::result::Result<Value, String>,
}

/// A stream of rows. An `Err` means the source cannot be read any further.
pub(crate) trait Source {
    fn next_row(&mut self) -> Result<Option<Row>>;
}

/// A column of a CSV file or SQLite table and how its type was chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
    pub name: String,
    pub column_type: String,
    /// `given` (explicit option), `inferred` (from the first rows), `default` or `declared`.
    pub chosen: &'static str,
}

/// How IDs are derived once the format is known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolvedId {
    Field(String),
    Row,
    /// The source fills in `Row::id`.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    FromSource,
}

pub(crate) struct Opened {
    pub source: Box<dyn Source>,
    pub format: Format,
    pub id: ResolvedId,
    pub columns: Vec<ColumnInfo>,
    pub table: Option<String>,
}

/// A row that passed every check and is ready to be written.
pub(crate) struct Prepared {
    pub id: String,
    pub value: Value,
    pub encoded_len: usize,
    pub digest: u64,
}

/// A row that cannot be imported, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedRow {
    pub row: u64,
    pub byte_offset: u64,
    pub reason: String,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Shorten text taken from the input before it goes into a message.
pub(crate) fn excerpt(text: &str) -> String {
    const MAX: usize = 60;
    if text.len() <= MAX {
        return format!("{text:?}");
    }
    let mut end = MAX;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{:?}...", &text[..end])
}

pub(crate) fn id_from_value(v: &Value) -> std::result::Result<String, String> {
    match v {
        Value::Str(s) => Ok(s.clone()),
        Value::Int(i) => Ok(i.to_string()),
        Value::Bytes(b) => Ok(hex(b)),
        other => Err(format!("the id must be a string or an integer, found {}", other.type_name())),
    }
}

/// Check one row and work out its ID, stored size and checksum.
pub(crate) fn prepare(
    row: Row,
    id: &ResolvedId,
    max_record_bytes: usize,
) -> std::result::Result<Prepared, RejectedRow> {
    let (number, offset) = (row.number, row.offset);
    let reject = |reason: String| RejectedRow { row: number, byte_offset: offset, reason };
    let value = row.data.map_err(&reject)?;
    let id = match id {
        ResolvedId::FromSource => row.id.ok_or_else(|| reject("the source gave no id for this row".into()))?,
        ResolvedId::Row => format!("{number:012}"),
        ResolvedId::Field(name) => match &value {
            Value::Map(m) => match m.get(name) {
                Some(v) => id_from_value(v).map_err(&reject)?,
                None => return Err(reject(format!("no field {name:?} to use as the id"))),
            },
            other => {
                return Err(reject(format!(
                    "the row is a {}, not an object, so it has no field {name:?}",
                    other.type_name()
                )))
            }
        },
    };
    validate_id("record id", &id).map_err(|e| reject(format!("{} ({})", e.message(), excerpt(&id))))?;
    let encoded = value.encode().map_err(|e| reject(e.message().to_string()))?;
    if encoded.len() > max_record_bytes {
        return Err(reject(format!(
            "the record is {} bytes, more than the limit of {max_record_bytes}",
            encoded.len()
        )));
    }
    Ok(Prepared { digest: crate::checksum::record_digest(&id, &encoded), encoded_len: encoded.len(), id, value })
}

pub(crate) fn resolve_format(opts: &ImportOptions) -> Result<Format> {
    if opts.format != Format::Auto {
        return Ok(opts.format);
    }
    let ext = opts.source.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
    Ok(match ext.as_str() {
        "jsonl" | "ndjson" => Format::JsonLines,
        "csv" | "tsv" => Format::Csv,
        "db" | "sqlite" | "sqlite3" => Format::Sqlite,
        "json" => {
            // An array if the first character that is not white space is `[`.
            let mut head = [0u8; 4096];
            let n = read_up_to(&mut open_regular_file(&opts.source)?, &mut head)?;
            let text = head[..n].strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&head[..n]);
            match text.iter().find(|b| !b.is_ascii_whitespace()) {
                Some(b'[') => Format::JsonArray,
                _ => Format::JsonLines,
            }
        }
        _ => {
            return Err(Error::invalid(format!(
                "cannot tell the format of {} from its name; pass --format jsonl, json, csv or sqlite",
                opts.source.display()
            )))
        }
    })
}

pub(crate) fn read_up_to(r: &mut impl Read, buf: &mut [u8]) -> Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(n)
}

/// Open the source for reading. Only regular files are accepted: a directory, a
/// device (`NUL`, `CON`, `/dev/zero`) or a pipe is refused before anything is read.
pub(crate) fn open_regular_file(path: &Path) -> Result<std::fs::File> {
    let file = std::fs::File::open(path).map_err(|e| Error::Io(format!("cannot open {}: {e}", path.display())))?;
    let meta = file.metadata().map_err(|e| Error::Io(format!("cannot inspect {}: {e}", path.display())))?;
    if !meta.is_file() {
        return Err(Error::invalid(format!("{} is not a regular file", path.display())));
    }
    Ok(file)
}

/// Open a JSON or CSV source over any seekable reader.
pub(crate) fn open_reader<R: Read + Seek + 'static>(
    format: Format,
    reader: R,
    opts: &ImportOptions,
    resume: Option<(u64, u64)>,
) -> Result<Opened> {
    let id = match &opts.id {
        IdMode::Default => ResolvedId::Field("id".into()),
        IdMode::Field(name) => ResolvedId::Field(name.clone()),
        IdMode::Row => ResolvedId::Row,
        IdMode::PrimaryKey | IdMode::Rowid => {
            return Err(Error::invalid("--id pk and --id rowid only apply to SQLite sources"))
        }
    };
    if format != Format::Sqlite && opts.table.is_some() {
        return Err(Error::invalid("--table only applies to SQLite sources"));
    }
    let max = opts.max_record_bytes;
    match format {
        Format::JsonLines | Format::JsonArray => {
            if !opts.types.is_empty() {
                return Err(Error::invalid(
                    "--types only applies to CSV and SQLite sources; JSON carries its own types",
                ));
            }
            let source: Box<dyn Source> = if format == Format::JsonLines {
                Box::new(crate::json::JsonLines::new(reader, max, resume)?)
            } else {
                Box::new(crate::json::JsonArray::new(reader, max, resume)?)
            };
            Ok(Opened { source, format, id, columns: Vec::new(), table: None })
        }
        Format::Csv => {
            let tsv = opts.source.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("tsv"));
            let delimiter = opts.csv.delimiter.unwrap_or(if tsv { b'\t' } else { b',' });
            let source = crate::csv::CsvSource::new(reader, delimiter, &opts.csv, &opts.types, max, resume)?;
            if let ResolvedId::Field(name) = &id {
                if !source.columns().iter().any(|c| &c.name == name) {
                    return Err(Error::invalid(format!(
                        "the CSV file has no column {name:?} to use as the record id; pass --id field:NAME or --id row"
                    )));
                }
            }
            let columns = source.columns().to_vec();
            Ok(Opened { source: Box::new(source), format, id, columns, table: None })
        }
        Format::Sqlite | Format::Auto => Err(Error::invalid("this source must be opened from a file")),
    }
}

/// Open the source named in the options, continuing after `resume` (rows consumed, token) if given.
pub(crate) fn open_file(opts: &ImportOptions, resume: Option<(u64, u64)>) -> Result<Opened> {
    let format = resolve_format(opts)?;
    if format == Format::Sqlite {
        #[cfg(feature = "sqlite")]
        return crate::sqlite::open(opts, resume);
        #[cfg(not(feature = "sqlite"))]
        return Err(Error::invalid(
            "this build has no SQLite support (it was built without the `sqlite` feature); JSON and CSV still work",
        ));
    }
    open_reader(format, open_regular_file(&opts.source)?, opts, resume)
}
