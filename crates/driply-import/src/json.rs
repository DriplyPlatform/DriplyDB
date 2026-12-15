//! JSON sources: JSON Lines (one value per line) and one big JSON array.
//!
//! Neither reads the whole file. A line or array element is copied into a buffer
//! that never grows past the record limit; anything longer is skipped to its end
//! and reported as one rejected row.

use crate::source::{Row, Source};
use driply_types::{Error, Result, Value};
use serde_json::Value as Json;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};

const BUFFER: usize = 256 * 1024;
const BOM: &[u8] = b"\xEF\xBB\xBF";

pub(crate) fn json_to_value(j: Json) -> std::result::Result<Value, String> {
    Ok(match j {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            // Integers outside the signed 64-bit range become floats, as in most JSON readers.
            None => Value::Float(n.as_f64().ok_or_else(|| "number out of range".to_string())?),
        },
        Json::String(s) => Value::Str(s),
        Json::Array(items) => Value::List(items.into_iter().map(json_to_value).collect::<std::result::Result<_, _>>()?),
        Json::Object(m) => Value::Map(
            m.into_iter().map(|(k, v)| Ok((k, json_to_value(v)?))).collect::<std::result::Result<_, String>>()?,
        ),
    })
}

/// Parse one JSON document. Invalid JSON, invalid UTF-8 and nesting deeper than
/// serde_json's limit (128 levels) all come back as a reason, not a panic.
pub(crate) fn parse_document(bytes: &[u8]) -> std::result::Result<Value, String> {
    let json: Json = serde_json::from_slice(bytes).map_err(|e| format!("invalid JSON: {e}"))?;
    json_to_value(json)
}

fn start<R: Read + Seek>(reader: R, resume: Option<(u64, u64)>) -> Result<(BufReader<R>, u64, u64)> {
    let mut r = BufReader::with_capacity(BUFFER, reader);
    match resume {
        Some((rows, token)) => {
            r.seek(SeekFrom::Start(token))?;
            Ok((r, token, rows))
        }
        None => {
            let skip = if r.fill_buf()?.starts_with(BOM) { BOM.len() } else { 0 };
            r.consume(skip);
            Ok((r, skip as u64, 0))
        }
    }
}

pub(crate) struct JsonLines<R> {
    r: BufReader<R>,
    offset: u64,
    number: u64,
    max: usize,
    line: Vec<u8>,
}

impl<R: Read + Seek> JsonLines<R> {
    pub fn new(reader: R, max: usize, resume: Option<(u64, u64)>) -> Result<Self> {
        let (r, offset, number) = start(reader, resume)?;
        Ok(JsonLines { r, offset, number, max, line: Vec::new() })
    }

    /// Read through the next line feed. Returns bytes consumed and whether the line was too long.
    fn read_line(&mut self) -> Result<(u64, bool)> {
        self.line.clear();
        let (mut consumed, mut too_long) = (0u64, false);
        loop {
            let buf = self.r.fill_buf()?;
            if buf.is_empty() {
                break;
            }
            let (take, found) = match buf.iter().position(|&b| b == b'\n') {
                Some(i) => (i + 1, true),
                None => (buf.len(), false),
            };
            if !too_long {
                // Two spare bytes for the line ending.
                if self.line.len() + take > self.max.saturating_add(2) {
                    too_long = true;
                    self.line = Vec::new();
                } else {
                    self.line.extend_from_slice(&buf[..take]);
                }
            }
            self.r.consume(take);
            consumed += take as u64;
            if found {
                break;
            }
        }
        Ok((consumed, too_long))
    }
}

impl<R: Read + Seek> Source for JsonLines<R> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            let offset = self.offset;
            let (consumed, too_long) = self.read_line()?;
            if consumed == 0 {
                return Ok(None);
            }
            self.offset += consumed;
            let text = self.line.trim_ascii();
            if text.is_empty() && !too_long {
                continue; // blank line
            }
            self.number += 1;
            let data = if too_long || text.len() > self.max {
                Err(format!("the line is longer than the record limit of {} bytes", self.max))
            } else {
                parse_document(text)
            };
            return Ok(Some(Row { number: self.number, offset, token: self.offset, id: None, data }));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrayState {
    Start,
    BeforeFirst,
    BeforeElement,
    AfterElement,
    Done,
}

/// Streams the elements of one top-level JSON array. It finds where each element
/// ends by tracking strings and brackets, then hands the bytes to the JSON parser.
pub(crate) struct JsonArray<R> {
    r: BufReader<R>,
    offset: u64,
    number: u64,
    max: usize,
    state: ArrayState,
    element: Vec<u8>,
}

impl<R: Read + Seek> JsonArray<R> {
    pub fn new(reader: R, max: usize, resume: Option<(u64, u64)>) -> Result<Self> {
        let state = if resume.is_some() { ArrayState::AfterElement } else { ArrayState::Start };
        let (r, offset, number) = start(reader, resume)?;
        Ok(JsonArray { r, offset, number, max, state, element: Vec::new() })
    }

    fn bad(&self, what: &str) -> Error {
        Error::invalid(format!("the JSON array is malformed at byte {}: {what}", self.offset))
    }

    /// Move to the first byte of the next element. `false` means the array has ended.
    fn seek_element(&mut self) -> Result<bool> {
        loop {
            let Some(&b) = self.r.fill_buf()?.first() else {
                return match self.state {
                    ArrayState::Done => Ok(false),
                    ArrayState::Start => Err(self.bad("the file is empty; expected [")),
                    _ => Err(self.bad("the file ends before the closing ]")),
                };
            };
            if b.is_ascii_whitespace() {
                self.r.consume(1);
                self.offset += 1;
                continue;
            }
            let next = match (self.state, b) {
                (ArrayState::Start, b'[') => ArrayState::BeforeFirst,
                (ArrayState::Start, _) => return Err(self.bad("expected [ at the start")),
                (ArrayState::BeforeFirst | ArrayState::AfterElement, b']') => ArrayState::Done,
                (ArrayState::BeforeFirst | ArrayState::BeforeElement, b',') => return Err(self.bad("unexpected ,")),
                (ArrayState::BeforeElement, b']') => return Err(self.bad("] directly after a comma")),
                (ArrayState::BeforeFirst | ArrayState::BeforeElement, _) => return Ok(true),
                (ArrayState::AfterElement, b',') => ArrayState::BeforeElement,
                (ArrayState::AfterElement, _) => return Err(self.bad("expected , or ] after an element")),
                (ArrayState::Done, _) => return Err(self.bad("unexpected data after the closing ]")),
            };
            self.state = next;
            self.r.consume(1);
            self.offset += 1;
        }
    }

    /// Copy one element into `self.element`. Returns whether it was over the size limit.
    fn read_element(&mut self) -> Result<bool> {
        self.element.clear();
        let (mut depth, mut in_string, mut escaped, mut too_long) = (0usize, false, false, false);
        let mut first = true;
        // A number, `true`, `false` or `null` has no closing character: it ends at a separator.
        let mut bare = false;
        loop {
            let buf = self.r.fill_buf()?;
            if buf.is_empty() {
                if bare {
                    return Ok(too_long); // seek_element reports the missing ]
                }
                return Err(self.bad("the file ends inside an element"));
            }
            let (mut used, mut done) = (0usize, false);
            for &b in buf {
                if first {
                    first = false;
                    bare = !matches!(b, b'{' | b'[' | b'"');
                }
                if bare && (b.is_ascii_whitespace() || b == b',' || b == b']') {
                    done = true;
                    break;
                }
                used += 1;
                if in_string {
                    if escaped {
                        escaped = false;
                    } else if b == b'\\' {
                        escaped = true;
                    } else if b == b'"' {
                        in_string = false;
                        if depth == 0 {
                            done = true;
                            break;
                        }
                    }
                } else {
                    match b {
                        b'"' => in_string = true,
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => {
                            depth = depth.saturating_sub(1);
                            if depth == 0 {
                                done = true;
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
            if !too_long {
                if self.element.len() + used > self.max {
                    too_long = true;
                    self.element = Vec::new();
                } else {
                    self.element.extend_from_slice(&buf[..used]);
                }
            }
            self.r.consume(used);
            self.offset += used as u64;
            if done {
                return Ok(too_long);
            }
        }
    }
}

impl<R: Read + Seek> Source for JsonArray<R> {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if !self.seek_element()? {
            return Ok(None);
        }
        let offset = self.offset;
        let too_long = self.read_element()?;
        self.state = ArrayState::AfterElement;
        self.number += 1;
        let data = if too_long {
            Err(format!("the element is longer than the record limit of {} bytes", self.max))
        } else {
            parse_document(&self.element)
        };
        Ok(Some(Row { number: self.number, offset, token: self.offset, id: None, data }))
    }
}
