//! The byte format values travel in between JavaScript and this addon.
//!
//! JSON cannot carry what the engine stores: 64-bit integers (JavaScript numbers lose
//! precision above 2^53), bytes, NaN and infinity. So arguments and results cross the
//! boundary as one small tagged byte string, written and read by `sdk/node/src/wire.ts`
//! on the other side. It is internal to the package: the addon and the JavaScript
//! code that reads it are always shipped together, so it can change between versions
//! without breaking anyone. It is not the on-disk format.
//!
//! Each value is one tag byte followed by its body, all numbers little-endian:
//!
//! | tag | value | body |
//! |---|---|---|
//! | 0 | null | none |
//! | 1 | false | none |
//! | 2 | true | none |
//! | 3 | integer | 8 bytes, signed |
//! | 4 | float | 8 bytes, IEEE 754 double |
//! | 5 | text | u32 length, UTF-8 bytes |
//! | 6 | bytes | u32 length, the bytes |
//! | 7 | list | u32 count, that many values |
//! | 8 | map | u32 count, then per entry: u32 key length, UTF-8 key, value |
//!
//! Reading checks every length against the bytes that are left before allocating,
//! limits nesting, and refuses trailing bytes, so a damaged or hostile input is an
//! `invalid_input` error and never a crash or a huge allocation.

use driply_types::{Error, Result, Value};
use std::collections::BTreeMap;

const T_NULL: u8 = 0;
const T_FALSE: u8 = 1;
const T_TRUE: u8 = 2;
const T_INT: u8 = 3;
const T_FLOAT: u8 = 4;
const T_STR: u8 = 5;
const T_BYTES: u8 = 6;
const T_LIST: u8 = 7;
const T_MAP: u8 = 8;

/// Deepest nesting of lists and maps accepted. The JavaScript writer has the same
/// limit, so a self-referencing object is refused there before it gets here.
pub const MAX_DEPTH: usize = 128;

pub fn encode(v: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    write(&mut out, v);
    out
}

fn write_len(out: &mut Vec<u8>, n: usize) {
    // Values come from the engine, whose own limits keep every length far below 4 GiB.
    let n = u32::try_from(n).unwrap_or(u32::MAX);
    out.extend_from_slice(&n.to_le_bytes());
}

fn write(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => out.push(T_NULL),
        Value::Bool(false) => out.push(T_FALSE),
        Value::Bool(true) => out.push(T_TRUE),
        Value::Int(i) => {
            out.push(T_INT);
            out.extend_from_slice(&i.to_le_bytes());
        }
        Value::Float(f) => {
            out.push(T_FLOAT);
            out.extend_from_slice(&f.to_le_bytes());
        }
        Value::Str(s) => {
            out.push(T_STR);
            write_len(out, s.len());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Bytes(b) => {
            out.push(T_BYTES);
            write_len(out, b.len());
            out.extend_from_slice(b);
        }
        Value::List(items) => {
            out.push(T_LIST);
            write_len(out, items.len());
            for item in items {
                write(out, item);
            }
        }
        Value::Map(m) => {
            out.push(T_MAP);
            write_len(out, m.len());
            for (k, item) in m {
                write_len(out, k.len());
                out.extend_from_slice(k.as_bytes());
                write(out, item);
            }
        }
    }
}

pub fn decode(bytes: &[u8]) -> Result<Value> {
    let mut r = Reader { bytes, pos: 0 };
    let v = r.value(0)?;
    if r.pos != bytes.len() {
        return Err(bad("extra bytes after the value"));
    }
    Ok(v)
}

fn bad(what: &str) -> Error {
    Error::invalid(format!("malformed argument encoding: {what}"))
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).filter(|&end| end <= self.bytes.len()).ok_or_else(|| bad("truncated"))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn eight(&mut self) -> Result<[u8; 8]> {
        let mut b = [0u8; 8];
        b.copy_from_slice(self.take(8)?);
        Ok(b)
    }

    fn len(&mut self) -> Result<usize> {
        let mut b = [0u8; 4];
        b.copy_from_slice(self.take(4)?);
        Ok(u32::from_le_bytes(b) as usize)
    }

    fn text(&mut self) -> Result<String> {
        let n = self.len()?;
        let raw = self.take(n)?;
        String::from_utf8(raw.to_vec()).map_err(|_| bad("text is not valid UTF-8"))
    }

    /// A count of items, each at least one byte long: more than the bytes left is
    /// malformed, which also stops a forged count from reserving huge memory.
    fn count(&mut self) -> Result<usize> {
        let n = self.len()?;
        if n > self.bytes.len() - self.pos {
            return Err(bad("item count larger than the input"));
        }
        Ok(n)
    }

    fn value(&mut self, depth: usize) -> Result<Value> {
        let tag = self.take(1)?[0];
        Ok(match tag {
            T_NULL => Value::Null,
            T_FALSE => Value::Bool(false),
            T_TRUE => Value::Bool(true),
            T_INT => Value::Int(i64::from_le_bytes(self.eight()?)),
            T_FLOAT => Value::Float(f64::from_le_bytes(self.eight()?)),
            T_STR => Value::Str(self.text()?),
            T_BYTES => {
                let n = self.len()?;
                Value::Bytes(self.take(n)?.to_vec())
            }
            T_LIST | T_MAP => {
                if depth >= MAX_DEPTH {
                    return Err(Error::invalid(format!("value nested deeper than {MAX_DEPTH} levels")));
                }
                let n = self.count()?;
                if tag == T_LIST {
                    let mut items = Vec::with_capacity(n);
                    for _ in 0..n {
                        items.push(self.value(depth + 1)?);
                    }
                    Value::List(items)
                } else {
                    let mut m = BTreeMap::new();
                    for _ in 0..n {
                        let k = self.text()?;
                        let v = self.value(depth + 1)?;
                        if m.insert(k, v).is_some() {
                            return Err(bad("a map key appears twice"));
                        }
                    }
                    Value::Map(m)
                }
            }
            other => return Err(bad(&format!("unknown tag {other}"))),
        })
    }
}
