//! SQLite source: one table of a SQLite database file becomes one collection.
//!
//! The file is opened read-only and treated as untrusted: only a plain table is
//! read (not a view or a virtual table), the table name is quoted, the file name
//! is never interpreted as a SQLite URI, and SQLite is told not to trust the
//! schema. Values keep the type SQLite stored them with: INTEGER -> int,
//! REAL -> float, TEXT -> string, BLOB -> bytes, NULL -> null.
//!
//! SQLite's row cursor borrows its connection, which does not fit a struct that
//! hands out rows one call at a time, so a small reader thread owns the connection
//! and passes rows over a bounded channel. Memory stays bounded by that channel.

use crate::source::{excerpt, ColumnInfo, ColumnType, IdMode, ImportOptions, Opened, ResolvedId, Row, Source};
use driply_types::{Error, Result, Value};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};
use std::collections::BTreeMap;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::thread::JoinHandle;

const MAGIC: &[u8; 16] = b"SQLite format 3\0";
/// Groups of rows waiting between the reader thread and the importer.
const QUEUE: usize = 4;

fn sql_err(what: &str, e: rusqlite::Error) -> Error {
    use rusqlite::ErrorCode::{DatabaseCorrupt, NotADatabase, TooBig};
    let code = match &e {
        rusqlite::Error::SqliteFailure(f, _) => Some(f.code),
        _ => None,
    };
    match code {
        Some(DatabaseCorrupt | NotADatabase) => Error::corrupt(format!("the SQLite file is damaged or not a database ({what}): {e}")),
        Some(TooBig) => Error::invalid(format!(
            "a value in the SQLite table is larger than the record limit ({what}): {e}; raise --max-record-mib to import it"
        )),
        _ => Error::invalid(format!("SQLite source: {what}: {e}")),
    }
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

enum IdFrom {
    /// The generic layer derives it (a field, or the row number).
    Elsewhere,
    Rowid,
    /// Indexes of the primary-key columns, in key order.
    Columns(Vec<usize>),
}

struct Plan {
    sql: String,
    /// Value for the statement's single parameter, if it has one.
    start: Option<i64>,
    rows_done: u64,
    /// The first result column is the rowid, not part of the record.
    leading_rowid: bool,
    columns: Vec<(String, Option<ColumnType>)>,
    id: IdFrom,
    max: usize,
}

enum Msg {
    Rows(Vec<Row>),
    End,
    Fatal(Error),
}

fn key_part(v: ValueRef<'_>) -> std::result::Result<String, String> {
    match v {
        ValueRef::Integer(i) => Ok(i.to_string()),
        ValueRef::Text(t) => {
            std::str::from_utf8(t).map(str::to_string).map_err(|_| "the primary key is not valid UTF-8".to_string())
        }
        ValueRef::Blob(b) => Ok(hex(b)),
        ValueRef::Real(_) => Err("the primary key is a floating-point number, which cannot be a record id".into()),
        ValueRef::Null => Err("the primary key is null".into()),
    }
}

fn convert(name: &str, v: ValueRef<'_>, ty: Option<ColumnType>) -> std::result::Result<Value, String> {
    let wrong = |what: &str, shown: String| format!("column {name:?}: {shown} is not {what}");
    let natural = match v {
        ValueRef::Null => return Ok(Value::Null),
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) => Value::Float(f),
        ValueRef::Text(t) => {
            Value::Str(std::str::from_utf8(t).map_err(|_| format!("column {name:?} is not valid UTF-8"))?.to_string())
        }
        ValueRef::Blob(b) => Value::Bytes(b.to_vec()),
    };
    let Some(ty) = ty else { return Ok(natural) };
    Ok(match (ty, natural) {
        (ColumnType::Str, Value::Int(i)) => Value::Str(i.to_string()),
        (ColumnType::Str, Value::Float(f)) => Value::Str(f.to_string()),
        (ColumnType::Str, v @ Value::Str(_)) => v,
        (ColumnType::Int, v @ Value::Int(_)) => v,
        (ColumnType::Int, Value::Str(s)) => {
            Value::Int(s.trim().parse().map_err(|_| wrong("a whole number", excerpt(&s)))?)
        }
        (ColumnType::Float, v @ Value::Float(_)) => v,
        (ColumnType::Float, Value::Int(i)) => Value::Float(i as f64),
        (ColumnType::Float, Value::Str(s)) => Value::Float(
            s.trim().parse::<f64>().ok().filter(|f| f.is_finite()).ok_or_else(|| wrong("a number", excerpt(&s)))?,
        ),
        (ColumnType::Bool, Value::Int(0)) => Value::Bool(false),
        (ColumnType::Bool, Value::Int(1)) => Value::Bool(true),
        (ColumnType::Bool, Value::Str(s)) if s.eq_ignore_ascii_case("true") => Value::Bool(true),
        (ColumnType::Bool, Value::Str(s)) if s.eq_ignore_ascii_case("false") => Value::Bool(false),
        (ColumnType::Json, Value::Str(s)) => {
            crate::json::parse_document(s.as_bytes()).map_err(|e| format!("column {name:?}: {e}"))?
        }
        (ty, other) => {
            return Err(format!("column {name:?}: a {} cannot be read as {}", other.type_name(), ty.as_str()))
        }
    })
}

/// Builds the row and reports roughly how many bytes it holds.
fn build_row(plan: &Plan, row: &rusqlite::Row<'_>, number: u64) -> rusqlite::Result<(Row, usize)> {
    let shift = usize::from(plan.leading_rowid);
    let rowid = if plan.leading_rowid { Some(row.get::<_, i64>(0)?) } else { None };
    let token = rowid.map_or(number, |r| r as u64);
    let id = match &plan.id {
        IdFrom::Elsewhere => Ok(None),
        IdFrom::Rowid => Ok(rowid.map(|r| r.to_string())),
        IdFrom::Columns(indexes) => {
            let mut parts = Vec::with_capacity(indexes.len());
            let mut problem = None;
            for &i in indexes {
                match key_part(row.get_ref(i + shift)?) {
                    Ok(p) => parts.push(p),
                    Err(e) => {
                        problem = Some(e);
                        break;
                    }
                }
            }
            match problem {
                Some(e) => Err(e),
                None => Ok(Some(parts.join("/"))),
            }
        }
    };
    let mut data = id.as_ref().map(|_| Value::Null).map_err(Clone::clone);
    let mut size = 0usize;
    if data.is_ok() {
        let mut map = BTreeMap::new();
        for (i, (name, ty)) in plan.columns.iter().enumerate() {
            let v = row.get_ref(i + shift)?;
            if let ValueRef::Text(b) | ValueRef::Blob(b) = v {
                size = size.saturating_add(b.len());
            }
            if size > plan.max {
                data = Err(format!("the row is larger than the record limit of {} bytes", plan.max));
                break;
            }
            match convert(name, v, *ty) {
                Ok(value) => {
                    map.insert(name.clone(), value);
                }
                Err(e) => {
                    data = Err(e);
                    break;
                }
            }
        }
        if data.is_ok() {
            data = Ok(Value::Map(map));
        }
    }
    Ok((Row { number, offset: 0, token, id: id.ok().flatten(), data }, size))
}

/// Rows travel to the importer in small groups: one channel hand-over per row
/// would cost more than reading the row.
const GROUP_ROWS: usize = 64;
const GROUP_BYTES: usize = 1 << 20;

fn read_rows(conn: &Connection, plan: &Plan, out: &SyncSender<Msg>) -> Result<()> {
    let mut stmt = conn.prepare(&plan.sql).map_err(|e| sql_err("preparing the query", e))?;
    let mut rows = match plan.start {
        Some(p) => stmt.query([p]),
        None => stmt.query([]),
    }
    .map_err(|e| sql_err("starting the query", e))?;
    let mut number = plan.rows_done;
    let mut group = Vec::with_capacity(GROUP_ROWS);
    let mut group_bytes = 0usize;
    loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(e) => {
                // Rows read before the failure are still good: hand them over first.
                let _ = out.send(Msg::Rows(group));
                return Err(sql_err(&format!("reading the row after row {number}"), e));
            }
        };
        number += 1;
        let (built, size) = match build_row(plan, row, number) {
            Ok(b) => b,
            Err(e) => {
                let _ = out.send(Msg::Rows(group));
                return Err(sql_err(&format!("reading row {number}"), e));
            }
        };
        group.push(built);
        group_bytes += size;
        if group.len() >= GROUP_ROWS || group_bytes >= GROUP_BYTES {
            group_bytes = 0;
            if out.send(Msg::Rows(std::mem::replace(&mut group, Vec::with_capacity(GROUP_ROWS)))).is_err() {
                return Ok(()); // the importer stopped listening
            }
        }
    }
    let _ = out.send(Msg::Rows(group));
    Ok(())
}

pub(crate) struct SqliteSource {
    rows: Option<Receiver<Msg>>,
    thread: Option<JoinHandle<()>>,
    ready: std::collections::VecDeque<Row>,
    finished: bool,
}

impl Source for SqliteSource {
    fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            if let Some(row) = self.ready.pop_front() {
                return Ok(Some(row));
            }
            if self.finished {
                return Ok(None);
            }
            match self.rows.as_ref().and_then(|r| r.recv().ok()) {
                Some(Msg::Rows(rows)) => self.ready.extend(rows),
                Some(Msg::End) => self.finished = true,
                Some(Msg::Fatal(e)) => {
                    self.finished = true;
                    return Err(e);
                }
                None => {
                    self.finished = true;
                    return Err(Error::Io("the SQLite reader stopped unexpectedly".into()));
                }
            }
        }
    }
}

impl Drop for SqliteSource {
    fn drop(&mut self) {
        // Closing the channel makes the reader's next send fail, so it ends and
        // releases the file before this returns.
        self.rows = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn user_tables(conn: &Connection) -> Result<Vec<String>> {
    let mut stmt = conn
        .prepare(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name LIMIT 50",
        )
        .map_err(|e| sql_err("listing tables", e))?;
    let names = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
        .map_err(|e| sql_err("listing tables", e))?;
    Ok(names)
}

pub(crate) fn open(opts: &ImportOptions, resume: Option<(u64, u64)>) -> Result<Opened> {
    let path = &opts.source;
    {
        let mut file = crate::source::open_regular_file(path)?;
        let mut head = [0u8; 16];
        let n = crate::source::read_up_to(&mut file, &mut head)?;
        if &head[..n] != MAGIC {
            return Err(Error::corrupt(format!("{} is not a SQLite database file", path.display())));
        }
    }
    // No SQLITE_OPEN_URI: a name such as `file:x?mode=rwc` is a plain file name here.
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .map_err(|e| sql_err("opening the file", e))?;
    conn.pragma_update(None, "trusted_schema", false).map_err(|e| sql_err("configuring", e))?;
    conn.pragma_update(None, "cell_size_check", true).map_err(|e| sql_err("configuring", e))?;
    let limit = i32::try_from(opts.max_record_bytes).unwrap_or(i32::MAX).max(1);
    conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH, limit).map_err(|e| sql_err("configuring", e))?;

    let table = match &opts.table {
        Some(t) => t.clone(),
        None => {
            let mut tables = user_tables(&conn)?;
            match tables.len() {
                1 => tables.remove(0),
                0 => return Err(Error::invalid(format!("{} has no tables", path.display()))),
                _ => {
                    return Err(Error::invalid(format!(
                        "{} has several tables; choose one with --table: {}",
                        path.display(),
                        tables.join(", ")
                    )))
                }
            }
        }
    };
    if table.contains('\0') {
        return Err(Error::invalid("the table name contains a NUL character"));
    }
    let definition: Option<(String, Option<String>)> = conn
        .query_row("SELECT type, sql FROM sqlite_schema WHERE name = ?1 AND type IN ('table', 'view')", [&table], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map(Some)
        .or_else(|e| if matches!(e, rusqlite::Error::QueryReturnedNoRows) { Ok(None) } else { Err(e) })
        .map_err(|e| sql_err("looking up the table", e))?;
    match definition {
        None => return Err(Error::invalid(format!("{} has no table named {table:?}", path.display()))),
        Some((kind, _)) if kind != "table" => {
            return Err(Error::invalid(format!("{table:?} is a {kind}, not a table; only tables can be imported")))
        }
        Some((_, sql)) => {
            let sql = sql.unwrap_or_default().to_ascii_uppercase();
            if sql.split_whitespace().take(2).collect::<Vec<_>>() == ["CREATE", "VIRTUAL"] {
                return Err(Error::invalid(format!(
                    "{table:?} is a virtual table; only ordinary tables can be imported"
                )));
            }
        }
    }
    let quoted = quote(&table);

    let names: Vec<String> = conn
        .prepare(&format!("SELECT * FROM {quoted} LIMIT 0"))
        .map(|s| s.column_names().map(str::to_string).collect())
        .map_err(|e| sql_err("reading the table's columns", e))?;
    let mut declared: Vec<(String, String, i64)> = Vec::new();
    {
        let mut stmt = conn
            .prepare("SELECT name, type, pk FROM pragma_table_xinfo(?1)")
            .map_err(|e| sql_err("reading the table's columns", e))?;
        let rows = stmt
            .query_map([&table], |r| Ok((r.get(0)?, r.get::<_, Option<String>>(1)?.unwrap_or_default(), r.get(2)?)))
            .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
            .map_err(|e| sql_err("reading the table's columns", e))?;
        declared.extend(rows);
    }
    for (name, _) in &opts.types {
        if !names.contains(name) {
            return Err(Error::invalid(format!("--types names column {name:?}, which table {table:?} does not have")));
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    if let Some(dup) = names.iter().find(|n| !seen.insert(n.as_str())) {
        return Err(Error::invalid(format!("table {table:?} has two columns named {dup:?}")));
    }
    let mut pk: Vec<(i64, usize)> = declared
        .iter()
        .filter(|(_, _, order)| *order > 0)
        .filter_map(|(name, _, order)| names.iter().position(|n| n == name).map(|i| (*order, i)))
        .collect();
    pk.sort();
    let pk: Vec<usize> = pk.into_iter().map(|(_, i)| i).collect();

    // A name that means "the rowid" and is not also a real column of the table.
    let rowid_alias = ["rowid", "_rowid_", "oid"]
        .into_iter()
        .find(|alias| !names.iter().any(|n| n.eq_ignore_ascii_case(alias)))
        .filter(|alias| conn.prepare(&format!("SELECT {alias} FROM {quoted} LIMIT 0")).is_ok());

    let (id, resolved) = match &opts.id {
        IdMode::Field(name) => {
            if !names.contains(name) {
                return Err(Error::invalid(format!("table {table:?} has no column {name:?} to use as the record id")));
            }
            (IdFrom::Elsewhere, ResolvedId::Field(name.clone()))
        }
        IdMode::Row => (IdFrom::Elsewhere, ResolvedId::Row),
        IdMode::Rowid => {
            if rowid_alias.is_none() {
                return Err(Error::invalid(format!("table {table:?} has no rowid; use --id pk or --id field:NAME")));
            }
            (IdFrom::Rowid, ResolvedId::FromSource)
        }
        IdMode::Default | IdMode::PrimaryKey => {
            if !pk.is_empty() {
                (IdFrom::Columns(pk.clone()), ResolvedId::FromSource)
            } else if rowid_alias.is_some() {
                (IdFrom::Rowid, ResolvedId::FromSource)
            } else {
                return Err(Error::invalid(format!("table {table:?} has neither a primary key nor a rowid")));
            }
        }
    };

    let (sql, start) = match rowid_alias {
        // Ordered by rowid, so a resumed import continues right after the last one it stored.
        Some(alias) => match resume {
            Some((_, token)) => {
                (format!("SELECT {alias}, * FROM {quoted} WHERE {alias} > ?1 ORDER BY {alias}"), Some(token as i64))
            }
            None => (format!("SELECT {alias}, * FROM {quoted} ORDER BY {alias}"), None),
        },
        // A WITHOUT ROWID table: ordered by its primary key; resuming skips the rows already done.
        None => {
            let order: Vec<String> = pk.iter().map(|&i| quote(&names[i])).collect();
            let skip = resume.map_or(0, |(rows, _)| rows as i64);
            (format!("SELECT * FROM {quoted} ORDER BY {} LIMIT -1 OFFSET ?1", order.join(", ")), Some(skip))
        }
    };
    let columns_info = names
        .iter()
        .map(|name| match opts.types.iter().find(|(n, _)| n == name) {
            Some((_, ty)) => ColumnInfo { name: name.clone(), column_type: ty.as_str().to_string(), chosen: "given" },
            None => ColumnInfo {
                name: name.clone(),
                column_type: declared.iter().find(|(n, _, _)| n == name).map(|(_, t, _)| t.clone()).unwrap_or_default(),
                chosen: "declared",
            },
        })
        .collect();
    let plan = Plan {
        sql,
        start,
        rows_done: resume.map_or(0, |(rows, _)| rows),
        leading_rowid: rowid_alias.is_some(),
        columns: names
            .iter()
            .map(|n| (n.clone(), opts.types.iter().find(|(t, _)| t == n).map(|(_, ty)| *ty)))
            .collect(),
        id,
        max: opts.max_record_bytes,
    };

    let (sender, receiver) = sync_channel(QUEUE);
    let thread = std::thread::Builder::new()
        .name("driply-import-sqlite".into())
        .spawn(move || {
            let last = match read_rows(&conn, &plan, &sender) {
                Ok(()) => Msg::End,
                Err(e) => Msg::Fatal(e),
            };
            let _ = sender.send(last);
        })
        .map_err(|e| Error::Io(format!("cannot start the SQLite reader thread: {e}")))?;
    Ok(Opened {
        source: Box::new(SqliteSource {
            rows: Some(receiver),
            thread: Some(thread),
            ready: std::collections::VecDeque::new(),
            finished: false,
        }),
        format: crate::source::Format::Sqlite,
        id: resolved,
        columns: columns_info,
        table: Some(table),
    })
}
