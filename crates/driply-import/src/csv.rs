//! CSV source: header row, quoted fields (with `""` for a quote and line breaks
//! inside quotes), a configurable delimiter, and column types that are either given
//! or guessed from the first rows.
//!
//! One record is held in memory at a time, and never more than the record limit:
//! a longer record is read to its end without being kept and becomes one rejected row.

use crate::source::{excerpt, ColumnInfo, ColumnType, CsvOptions, Row, Source};
use driply_types::{Error, Result, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};

const BUFFER: usize = 256 * 1024;
const QUOTE: u8 = b'"';

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    FieldStart,
    Unquoted,
    Quoted,
    /// Just saw a quote inside a quoted field: either the end of the field or half of `""`.
    QuoteSeen,
    /// Text after a closing quote; skip to the end of the line.
    Garbage,
}

/// Splits the input into records. Fields of the current record are in `data`, ending at `ends`.
struct Records<R> {
    r: BufReader<R>,
    offset: u64,
    delimiter: u8,
    max: usize,
    data: Vec<u8>,
    ends: Vec<usize>,
}

impl<R: Read + Seek> Records<R> {
    /// Read one record. `None` at the end of the file; otherwise the offset where the
    /// record started and, if it cannot be used, why.
    fn read(&mut self) -> Result<Option<(u64, Option<String>)>> {
        let start = self.offset;
        self.data.clear();
        self.ends.clear();
        let mut state = State::FieldStart;
        let (mut size, mut problem, mut any) = (0usize, None, false);
        'record: loop {
            let buf = self.r.fill_buf()?;
            if buf.is_empty() {
                if !any {
                    return Ok(None);
                }
                if state == State::Quoted {
                    problem = Some("the file ends inside a quoted field".to_string());
                }
                self.ends.push(self.data.len());
                break;
            }
            any = true;
            let mut used = 0;
            let mut done = false;
            for &b in buf {
                used += 1;
                size += 1;
                // Past the limit nothing more is kept, but the record is still followed to its end.
                let keep = size <= self.max;
                match state {
                    State::FieldStart | State::Unquoted => {
                        if b == self.delimiter {
                            if keep {
                                self.ends.push(self.data.len());
                            }
                            state = State::FieldStart;
                        } else if b == b'\n' {
                            if keep {
                                let field_start = self.ends.last().copied().unwrap_or(0);
                                if self.data.len() > field_start && self.data.last() == Some(&b'\r') {
                                    self.data.pop();
                                }
                                self.ends.push(self.data.len());
                            }
                            done = true;
                        } else if b == QUOTE && state == State::FieldStart {
                            state = State::Quoted;
                        } else {
                            if keep {
                                self.data.push(b);
                            }
                            state = State::Unquoted;
                        }
                    }
                    State::Quoted => {
                        if b == QUOTE {
                            state = State::QuoteSeen;
                        } else if keep {
                            self.data.push(b);
                        }
                    }
                    State::QuoteSeen => {
                        if b == QUOTE {
                            if keep {
                                self.data.push(QUOTE);
                            }
                            state = State::Quoted;
                        } else if b == self.delimiter {
                            if keep {
                                self.ends.push(self.data.len());
                            }
                            state = State::FieldStart;
                        } else if b == b'\n' {
                            if keep {
                                self.ends.push(self.data.len());
                            }
                            done = true;
                        } else if b != b'\r' {
                            problem = Some("text follows a closing quote".to_string());
                            state = State::Garbage;
                        }
                    }
                    State::Garbage => done = b == b'\n',
                }
                if done {
                    break;
                }
            }
            self.r.consume(used);
            self.offset += used as u64;
            if done {
                break 'record;
            }
        }
        if size > self.max {
            problem = Some(format!("the record is longer than the record limit of {} bytes", self.max));
        }
        Ok(Some((start, problem)))
    }

    fn field(&self, i: usize) -> &[u8] {
        let from = if i == 0 { 0 } else { self.ends[i - 1] };
        &self.data[from..self.ends[i]]
    }

    fn is_blank_line(&self) -> bool {
        self.ends.len() == 1 && self.data.is_empty()
    }
}

/// Whole number written the plain way: no plus sign, no leading zeros, fits 64 bits.
/// `007` and `+5` are kept as text when guessing, since turning them into 7 and 5 loses something.
fn plain_int(s: &str) -> Option<i64> {
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) || (digits.len() > 1 && digits.starts_with('0'))
    {
        return None;
    }
    if s == "-0" {
        return None;
    }
    s.parse().ok()
}

/// A finite decimal number, optionally with an exponent. Words such as `inf` and `nan` are not numbers here.
fn plain_float(s: &str) -> Option<f64> {
    let body = s.strip_prefix('-').unwrap_or(s);
    let first_ok = body.bytes().next().is_some_and(|b| b.is_ascii_digit() || b == b'.');
    if !first_ok || !body.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-')) {
        return None;
    }
    let int_part = body.split(['.', 'e', 'E']).next().unwrap_or("");
    if int_part.len() > 1 && int_part.starts_with('0') {
        return None;
    }
    s.parse::<f64>().ok().filter(|f| f.is_finite())
}

fn parse_bool(s: &str) -> Option<bool> {
    if s.eq_ignore_ascii_case("true") {
        Some(true)
    } else if s.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

struct Column {
    name: String,
    ty: ColumnType,
    chosen: &'static str,
}

fn convert(cell: &str, column: &Column) -> std::result::Result<Value, String> {
    let given = column.chosen == "given";
    let wrong = |what: &str| {
        let hint = if given {
            String::new()
        } else {
            format!(" (type guessed from the first rows; pass --types {}=string to keep text)", column.name)
        };
        format!("column {:?}: {} is not {what}{hint}", column.name, excerpt(cell))
    };
    if column.ty == ColumnType::Str {
        return Ok(Value::Str(cell.to_string()));
    }
    // An explicit type is forgiving about spaces, `+5` and `007`; a guessed one is not.
    let text = if given { cell.trim() } else { cell };
    if text.is_empty() {
        return Ok(Value::Null);
    }
    match column.ty {
        ColumnType::Int => {
            let parsed = if given { text.parse::<i64>().ok() } else { plain_int(text) };
            parsed.map(Value::Int).ok_or_else(|| wrong("a whole number"))
        }
        ColumnType::Float => {
            let parsed = if given { text.parse::<f64>().ok().filter(|f| f.is_finite()) } else { plain_float(text) };
            parsed.map(Value::Float).ok_or_else(|| wrong("a number"))
        }
        ColumnType::Bool => parse_bool(text).map(Value::Bool).ok_or_else(|| wrong("true or false")),
        ColumnType::Json => {
            crate::json::parse_document(text.as_bytes()).map_err(|e| format!("column {:?}: {e}", column.name))
        }
        ColumnType::Str => unreachable!("handled above"),
    }
}

pub(crate) struct CsvSource<R> {
    records: Records<R>,
    columns: Vec<Column>,
    info: Vec<ColumnInfo>,
    null_token: Option<String>,
    number: u64,
}

impl<R: Read + Seek> CsvSource<R> {
    pub fn new(
        reader: R,
        delimiter: u8,
        opts: &CsvOptions,
        types: &[(String, ColumnType)],
        max: usize,
        resume: Option<(u64, u64)>,
    ) -> Result<Self> {
        if matches!(delimiter, QUOTE | b'\n' | b'\r') {
            return Err(Error::invalid("the CSV delimiter cannot be a quote or a line break"));
        }
        let mut r = BufReader::with_capacity(BUFFER, reader);
        let bom = if r.fill_buf()?.starts_with(b"\xEF\xBB\xBF") { 3 } else { 0 };
        r.consume(bom);
        let mut records = Records { r, offset: bom as u64, delimiter, max, data: Vec::new(), ends: Vec::new() };

        // The first record gives the column names, or (without a header) just their number.
        let mut data_start = records.offset;
        let mut names = Vec::new();
        loop {
            match records.read()? {
                None => break,
                Some(_) if records.is_blank_line() => data_start = records.offset,
                Some((_, Some(problem))) => {
                    return Err(Error::invalid(format!("the CSV header is unusable: {problem}")))
                }
                Some(_) => {
                    for i in 0..records.ends.len() {
                        let name = if opts.header {
                            String::from_utf8(records.field(i).to_vec()).map_err(|_| {
                                Error::invalid(format!("the name of CSV column {} is not valid UTF-8", i + 1))
                            })?
                        } else {
                            format!("col{}", i + 1)
                        };
                        if name.is_empty() {
                            return Err(Error::invalid(format!("CSV column {} has an empty name", i + 1)));
                        }
                        if names.contains(&name) {
                            return Err(Error::invalid(format!("the CSV header names column {name:?} twice")));
                        }
                        names.push(name);
                    }
                    if opts.header {
                        data_start = records.offset;
                    }
                    break;
                }
            }
        }
        if names.is_empty() {
            return Err(Error::invalid(if opts.header {
                "the CSV file is empty: it has no header row"
            } else {
                "the CSV file is empty"
            }));
        }
        for (name, _) in types {
            if !names.contains(name) {
                return Err(Error::invalid(format!("--types names column {name:?}, which the file does not have")));
            }
        }
        let mut columns: Vec<Column> = names
            .into_iter()
            .map(|name| match types.iter().find(|(n, _)| *n == name) {
                Some((_, ty)) => Column { name, ty: *ty, chosen: "given" },
                None => Column { name, ty: ColumnType::Str, chosen: "default" },
            })
            .collect();

        // Guess the remaining types from the first rows, then go back to the first data row.
        if opts.infer_rows > 0 && columns.iter().any(|c| c.chosen == "default") {
            records.r.seek(SeekFrom::Start(data_start))?;
            records.offset = data_start;
            // Per column: could be bool, could be int, could be float, has a non-empty cell.
            let mut seen = vec![(true, true, true, false); columns.len()];
            let mut rows = 0;
            while rows < opts.infer_rows {
                let Some((_, problem)) = records.read()? else { break };
                if records.is_blank_line() {
                    continue;
                }
                rows += 1;
                if problem.is_some() || records.ends.len() != columns.len() {
                    continue; // a row that will be rejected says nothing about types
                }
                for (i, s) in seen.iter_mut().enumerate() {
                    let Ok(cell) = std::str::from_utf8(records.field(i)) else { continue };
                    if cell.is_empty() || opts.null_token.as_deref() == Some(cell) {
                        continue;
                    }
                    *s = (
                        s.0 && parse_bool(cell).is_some(),
                        s.1 && plain_int(cell).is_some(),
                        s.2 && plain_float(cell).is_some(),
                        true,
                    );
                }
            }
            for (column, (is_bool, is_int, is_float, any)) in columns.iter_mut().zip(seen) {
                if column.chosen != "default" || !any {
                    continue;
                }
                let ty = if is_bool {
                    ColumnType::Bool
                } else if is_int {
                    ColumnType::Int
                } else if is_float {
                    ColumnType::Float
                } else {
                    ColumnType::Str
                };
                (column.ty, column.chosen) = (ty, "inferred");
            }
        }

        let (number, position) = resume.unwrap_or((0, data_start));
        records.r.seek(SeekFrom::Start(position))?;
        records.offset = position;
        let info = columns
            .iter()
            .map(|c| ColumnInfo { name: c.name.clone(), column_type: c.ty.as_str().to_string(), chosen: c.chosen })
            .collect();
        Ok(CsvSource { records, columns, info, null_token: opts.null_token.clone(), number })
    }

    pub fn columns(&self) -> &[ColumnInfo] {
        &self.info
    }

    fn document(&self) -> std::result::Result<Value, String> {
        let found = self.records.ends.len();
        if found != self.columns.len() {
            return Err(format!("expected {} fields, found {found}", self.columns.len()));
        }
        let mut map = BTreeMap::new();
        for (i, column) in self.columns.iter().enumerate() {
            let cell = std::str::from_utf8(self.records.field(i))
                .map_err(|_| format!("column {:?} is not valid UTF-8", column.name))?;
            let value = if self.null_token.as_deref() == Some(cell) { Value::Null } else { convert(cell, column)? };
            map.insert(column.name.clone(), value);
        }
        Ok(Value::Map(map))
    }
}

impl<R: Read + Seek> Source for CsvSource<R> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            let Some((offset, problem)) = self.records.read()? else { return Ok(None) };
            if problem.is_none() && self.records.is_blank_line() {
                continue;
            }
            self.number += 1;
            let data = match problem {
                Some(p) => Err(p),
                None => self.document(),
            };
            return Ok(Some(Row { number: self.number, offset, token: self.records.offset, id: None, data }));
        }
    }
}
