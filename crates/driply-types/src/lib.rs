//! driply-types: errors, values, key encoding and the versioned value envelope.
//!
//! Dependency-free on purpose (DRIP-001): everything else builds on these contracts.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Stable error categories (DRIP-001). Callers branch on the variant, not the text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Optimistic check failed: version mismatch, stale fencing token, lease held.
    Conflict(String),
    /// Malformed query, identifier, argument or unsupported file version.
    InvalidInput(String),
    /// Caller is not permitted to touch this workspace or collection.
    Unauthorized(String),
    /// A bound was hit: storage quota, scan limit, writer admission queue.
    QuotaExhausted(String),
    /// Stored bytes could not be decoded.
    Corruption(String),
    /// The operating system or storage backend failed.
    Io(String),
    /// Deadline passed or the caller cancelled.
    Cancelled(String),
}

impl Error {
    /// Stable machine-readable code, suitable for FFI and logs.
    pub fn code(&self) -> &'static str {
        match self {
            Error::Conflict(_) => "conflict",
            Error::InvalidInput(_) => "invalid_input",
            Error::Unauthorized(_) => "unauthorized",
            Error::QuotaExhausted(_) => "quota_exhausted",
            Error::Corruption(_) => "corruption",
            Error::Io(_) => "io",
            Error::Cancelled(_) => "cancelled",
        }
    }
    pub fn message(&self) -> &str {
        match self {
            Error::Conflict(m)
            | Error::InvalidInput(m)
            | Error::Unauthorized(m)
            | Error::QuotaExhausted(m)
            | Error::Corruption(m)
            | Error::Io(m)
            | Error::Cancelled(m) => m,
        }
    }
    pub fn invalid(msg: impl Into<String>) -> Self {
        Error::InvalidInput(msg.into())
    }
    pub fn conflict(msg: impl Into<String>) -> Self {
        Error::Conflict(msg.into())
    }
    pub fn corrupt(msg: impl Into<String>) -> Self {
        Error::Corruption(msg.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// A schemaless document value. `Map` is the usual top-level shape of a record.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
}

const T_NULL: u8 = 0;
const T_FALSE: u8 = 1;
const T_TRUE: u8 = 2;
const T_INT: u8 = 3;
const T_FLOAT: u8 = 4;
const T_STR: u8 = 5;
const T_BYTES: u8 = 6;
const T_LIST: u8 = 7;
const T_MAP: u8 = 8;

/// Nesting deeper than this is rejected on both encode and decode.
pub const MAX_VALUE_DEPTH: usize = 64;

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::Str(_) => "string",
            Value::Bytes(_) => "bytes",
            Value::List(_) => "list",
            Value::Map(_) => "map",
        }
    }

    pub fn map<I, K>(entries: I) -> Value
    where
        I: IntoIterator<Item = (K, Value)>,
        K: Into<String>,
    {
        Value::Map(entries.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }
    pub fn as_map(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Value::Map(m) => Some(m),
            _ => None,
        }
    }
    pub fn get(&self, field: &str) -> Option<&Value> {
        self.as_map().and_then(|m| m.get(field))
    }

    /// Compact binary encoding: one tag byte, little-endian fixed-width scalars,
    /// u32 length prefixes. Map keys are written in sorted order, so equal values
    /// always encode to equal bytes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(64);
        self.encode_into(&mut out, 0)?;
        Ok(out)
    }

    fn encode_into(&self, out: &mut Vec<u8>, depth: usize) -> Result<()> {
        if depth > MAX_VALUE_DEPTH {
            return Err(Error::invalid("value nested too deeply"));
        }
        match self {
            Value::Null => out.push(T_NULL),
            Value::Bool(false) => out.push(T_FALSE),
            Value::Bool(true) => out.push(T_TRUE),
            Value::Int(i) => {
                out.push(T_INT);
                out.extend_from_slice(&i.to_le_bytes());
            }
            Value::Float(f) => {
                out.push(T_FLOAT);
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
            Value::Str(s) => {
                out.push(T_STR);
                put_len(out, s.len())?;
                out.extend_from_slice(s.as_bytes());
            }
            Value::Bytes(b) => {
                out.push(T_BYTES);
                put_len(out, b.len())?;
                out.extend_from_slice(b);
            }
            Value::List(items) => {
                out.push(T_LIST);
                put_len(out, items.len())?;
                for item in items {
                    item.encode_into(out, depth + 1)?;
                }
            }
            Value::Map(m) => {
                out.push(T_MAP);
                put_len(out, m.len())?;
                for (k, v) in m {
                    put_len(out, k.len())?;
                    out.extend_from_slice(k.as_bytes());
                    v.encode_into(out, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    /// Decode a value. Malformed or trailing bytes yield `Error::Corruption`, never a panic.
    pub fn decode(bytes: &[u8]) -> Result<Value> {
        let mut r = Reader { buf: bytes, pos: 0 };
        let v = r.value(0)?;
        if r.pos != bytes.len() {
            return Err(Error::corrupt("trailing bytes after value"));
        }
        Ok(v)
    }
}

fn put_len(out: &mut Vec<u8>, len: usize) -> Result<()> {
    let len = u32::try_from(len).map_err(|_| Error::invalid("value component exceeds 4 GiB"))?;
    out.extend_from_slice(&len.to_le_bytes());
    Ok(())
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).filter(|e| *e <= self.buf.len());
        match end {
            Some(end) => {
                let s = &self.buf[self.pos..end];
                self.pos = end;
                Ok(s)
            }
            None => Err(Error::corrupt("value truncated")),
        }
    }
    fn len(&mut self) -> Result<usize> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
    }
    fn string(&mut self) -> Result<String> {
        let n = self.len()?;
        let b = self.take(n)?;
        String::from_utf8(b.to_vec()).map_err(|_| Error::corrupt("invalid UTF-8 in value"))
    }
    fn value(&mut self, depth: usize) -> Result<Value> {
        if depth > MAX_VALUE_DEPTH {
            return Err(Error::corrupt("value nested too deeply"));
        }
        let tag = self.take(1)?[0];
        Ok(match tag {
            T_NULL => Value::Null,
            T_FALSE => Value::Bool(false),
            T_TRUE => Value::Bool(true),
            T_INT => {
                let b = self.take(8)?;
                Value::Int(i64::from_le_bytes(b.try_into().unwrap()))
            }
            T_FLOAT => {
                let b = self.take(8)?;
                Value::Float(f64::from_bits(u64::from_le_bytes(b.try_into().unwrap())))
            }
            T_STR => Value::Str(self.string()?),
            T_BYTES => {
                let n = self.len()?;
                Value::Bytes(self.take(n)?.to_vec())
            }
            T_LIST => {
                let n = self.len()?;
                // Each element needs at least one byte; refuse absurd counts before allocating.
                if n > self.buf.len() - self.pos {
                    return Err(Error::corrupt("list length exceeds input"));
                }
                // Do not reserve for `n` up front: nested lists would each reserve for the whole
                // remaining input, multiplying memory by the nesting depth. Grow as items decode.
                let mut items = Vec::with_capacity(n.min(256));
                for _ in 0..n {
                    items.push(self.value(depth + 1)?);
                }
                Value::List(items)
            }
            T_MAP => {
                let n = self.len()?;
                let mut m = BTreeMap::new();
                for _ in 0..n {
                    let k = self.string()?;
                    let v = self.value(depth + 1)?;
                    m.insert(k, v);
                }
                Value::Map(m)
            }
            other => return Err(Error::corrupt(format!("unknown value tag {other}"))),
        })
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Str(s.to_string())
    }
}
impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Str(s)
    }
}
impl From<i64> for Value {
    fn from(i: i64) -> Self {
        Value::Int(i)
    }
}
impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Value::Bool(b)
    }
}

// ---------------------------------------------------------------------------
// Versioned value envelope (DRIP-002)
// ---------------------------------------------------------------------------

/// Schema version written into every stored value by this build.
pub const SCHEMA_VERSION: u16 = 1;
const ENVELOPE_HEADER: usize = 10;

/// `[schema_version u16 BE][record_version u64 BE][payload]`
pub fn encode_envelope(record_version: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(ENVELOPE_HEADER + payload.len());
    out.extend_from_slice(&SCHEMA_VERSION.to_be_bytes());
    out.extend_from_slice(&record_version.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Returns `(record_version, payload)`. Unknown schema versions are rejected.
pub fn decode_envelope(bytes: &[u8]) -> Result<(u64, &[u8])> {
    if bytes.len() < ENVELOPE_HEADER {
        return Err(Error::corrupt("stored value shorter than envelope header"));
    }
    let schema = u16::from_be_bytes([bytes[0], bytes[1]]);
    if schema != SCHEMA_VERSION {
        return Err(Error::corrupt(format!(
            "stored value has schema version {schema}; this build reads {SCHEMA_VERSION}"
        )));
    }
    let version = u64::from_be_bytes(bytes[2..10].try_into().unwrap());
    Ok((version, &bytes[ENVELOPE_HEADER..]))
}

// ---------------------------------------------------------------------------
// Key encoding (DRIP-002)
// ---------------------------------------------------------------------------

/// Namespace tags. The first byte of every key.
pub mod tag {
    pub const META: u8 = 0x01;
    pub const COLLECTION_NAME: u8 = 0x02;
    pub const STREAM_NAME: u8 = 0x03;
    /// Catalog entry of a secondary index: `tag | workspace | collection id | index name`.
    pub const INDEX_NAME: u8 = 0x04;
    pub const RECORD: u8 = 0x10;
    /// Secondary index entry: `tag | workspace | index id | encoded field value | record id`.
    pub const INDEX: u8 = 0x11;
    /// Statistics of a secondary index: `tag | workspace | index id | part` (ADR 0015).
    /// Part 0: counters kept exact by every write; part 1: the last analysis.
    pub const INDEX_STATS: u8 = 0x12;
    pub const EVENT: u8 = 0x20;
    pub const EVENT_ID: u8 = 0x21;
    pub const STREAM_HEAD: u8 = 0x22;
    pub const CONSUMER: u8 = 0x23;
    pub const CHECKPOINT: u8 = 0x30;
    pub const TASK: u8 = 0x31;
    /// Change feed commit header: `tag | workspace | commit seq` (ADR 0011).
    pub const FEED_COMMIT: u8 = 0x40;
    /// Change feed entry: `tag | workspace | commit seq | index in commit (u32)`.
    pub const FEED_CHANGE: u8 = 0x41;
    /// Registered change feed consumer: `tag | workspace | name`.
    pub const FEED_CONSUMER: u8 = 0x42;
    /// Compression settings of a collection: `tag | workspace | collection id` (ADR 0014).
    pub const COMPRESSION: u8 = 0x50;
    /// Compression dictionary: `tag | workspace | collection id | dictionary id` (ADR 0014).
    pub const DICTIONARY: u8 = 0x51;
    /// Value shared by records of one collection: `tag | workspace | collection id | hash` (ADR 0014).
    pub const SHARED_VALUE: u8 = 0x52;
}

/// Builds logical keys: `tag | workspace u64 BE | fixed-width parts | variable tail`.
///
/// Fixed-width numbers are big-endian so byte order equals numeric order. At most one
/// variable-length component is allowed and it is always last, which keeps the
/// encoding unambiguous without escaping.
#[derive(Debug, Clone)]
pub struct KeyBuf(Vec<u8>);

impl KeyBuf {
    pub fn new(tag: u8, workspace: u64) -> Self {
        let mut v = Vec::with_capacity(32);
        v.push(tag);
        v.extend_from_slice(&workspace.to_be_bytes());
        KeyBuf(v)
    }
    pub fn u32(mut self, n: u32) -> Self {
        self.0.extend_from_slice(&n.to_be_bytes());
        self
    }
    pub fn u64(mut self, n: u64) -> Self {
        self.0.extend_from_slice(&n.to_be_bytes());
        self
    }
    pub fn tail(mut self, bytes: &[u8]) -> Self {
        self.0.extend_from_slice(bytes);
        self
    }
    pub fn build(self) -> Vec<u8> {
        self.0
    }
}

/// Smallest key strictly greater than every key starting with `prefix`.
/// An all-0xFF prefix has no successor; callers never build one (tags are < 0xFF).
pub fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return end;
        }
    }
    vec![0xFF; prefix.len() + 1]
}

/// Maximum length of record IDs, event IDs, agent, task and consumer names.
pub const MAX_ID_LEN: usize = 512;
/// Maximum length of collection and stream names.
pub const MAX_NAME_LEN: usize = 64;

/// IDs are non-empty UTF-8 without control characters.
pub fn validate_id(kind: &str, id: &str) -> Result<()> {
    if id.is_empty() || id.len() > MAX_ID_LEN {
        return Err(Error::invalid(format!("{kind} must be 1..={MAX_ID_LEN} bytes")));
    }
    if id.chars().any(|c| c.is_control()) {
        return Err(Error::invalid(format!("{kind} must not contain control characters")));
    }
    Ok(())
}

/// Collection and stream names are identifiers: `[A-Za-z_][A-Za-z0-9_]*`.
pub fn validate_name(kind: &str, name: &str) -> Result<()> {
    let mut chars = name.chars();
    let ok_first = matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_');
    if !ok_first || name.len() > MAX_NAME_LEN || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(Error::invalid(format!(
            "{kind} name must match [A-Za-z_][A-Za-z0-9_]* and be at most {MAX_NAME_LEN} bytes: {name:?}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Value {
        Value::map([
            ("a", Value::Int(-7)),
            ("b", Value::Str("héllo".into())),
            ("c", Value::List(vec![Value::Null, Value::Bool(true), Value::Float(1.5)])),
            ("d", Value::Bytes(vec![0, 255])),
            ("e", Value::map([("x", Value::Bool(false))])),
        ])
    }

    #[test]
    fn value_round_trip() {
        let v = sample();
        assert_eq!(Value::decode(&v.encode().unwrap()).unwrap(), v);
    }

    #[test]
    fn truncated_and_garbage_input_is_an_error_not_a_panic() {
        let bytes = sample().encode().unwrap();
        for cut in 0..bytes.len() {
            assert!(matches!(Value::decode(&bytes[..cut]), Err(Error::Corruption(_))));
        }
        // Deterministic pseudo-random garbage.
        let mut x: u64 = 0x9E3779B97F4A7C15;
        for _ in 0..20_000 {
            let len = (x % 40) as usize;
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                buf.push((x % 11) as u8);
            }
            let _ = Value::decode(&buf);
        }
        let mut deep = [T_LIST, 1, 0, 0, 0].repeat(MAX_VALUE_DEPTH + 5);
        deep.push(T_NULL);
        assert!(Value::decode(&deep).is_err());
    }

    #[test]
    fn envelope_round_trip_and_rejects_unknown_schema() {
        let e = encode_envelope(42, b"payload");
        assert_eq!(decode_envelope(&e).unwrap(), (42, &b"payload"[..]));
        let mut bad = e.clone();
        bad[1] = 9;
        assert!(decode_envelope(&bad).is_err());
        assert!(decode_envelope(&e[..5]).is_err());
    }

    #[test]
    fn numeric_key_parts_sort_numerically() {
        let k = |n: u64| KeyBuf::new(tag::EVENT, 1).u32(3).u64(n).build();
        assert!(k(2) < k(10) && k(255) < k(256) && k(u64::MAX - 1) < k(u64::MAX));
        let p = KeyBuf::new(tag::RECORD, 1).u32(3).build();
        let end = prefix_end(&p);
        assert!(KeyBuf::new(tag::RECORD, 1).u32(3).tail(&[0xFF; 8]).build() < end);
        assert!(KeyBuf::new(tag::RECORD, 1).u32(4).build() >= end);
        assert_eq!(prefix_end(&[1, 0xFF]), vec![2]);
    }

    #[test]
    fn names_and_ids_are_validated() {
        assert!(validate_name("collection", "memory_1").is_ok());
        assert!(validate_name("collection", "1bad").is_err());
        assert!(validate_name("collection", "a-b").is_err());
        assert!(validate_name("collection", "").is_err());
        assert!(validate_id("record id", "a/b c").is_ok());
        assert!(validate_id("record id", "").is_err());
        assert!(validate_id("record id", "a\nb").is_err());
    }
}

/// Format freeze (DRIP-002). These byte strings were written down by hand from the
/// format description, not captured from the encoder. If one of these tests fails,
/// the on-disk format changed: bump `SCHEMA_VERSION`, write a migration, and only
/// then update the expected bytes. Never edit them to make a test pass.
#[cfg(test)]
mod golden_format {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn schema_version_is_one() {
        assert_eq!(SCHEMA_VERSION, 1);
    }

    #[test]
    fn value_encoding_is_frozen() {
        let cases: Vec<(Value, &str)> = vec![
            (Value::Null, "00"),
            (Value::Bool(false), "01"),
            (Value::Bool(true), "02"),
            (Value::Int(1), "030100000000000000"),
            (Value::Int(-1), "03ffffffffffffffff"),
            (Value::Float(1.5), "04000000000000f83f"),
            (Value::Str("hi".into()), "05020000006869"),
            (Value::Str("é".into()), "0502000000c3a9"),
            (Value::Bytes(vec![1, 2]), "06020000000102"),
            (Value::List(vec![Value::Null]), "070100000000"),
            (Value::List(vec![]), "0700000000"),
            (Value::map([("a", Value::Int(1))]), "08010000000100000061030100000000000000"),
            (Value::Map(Default::default()), "0800000000"),
        ];
        for (value, expected) in cases {
            let bytes = value.encode().unwrap();
            assert_eq!(hex(&bytes), expected, "encoding of {value:?}");
            assert_eq!(Value::decode(&bytes).unwrap(), value, "round trip of {value:?}");
        }
    }

    #[test]
    fn map_keys_encode_in_sorted_order_whatever_the_insert_order() {
        let a = Value::map([("b", Value::Null), ("a", Value::Null)]);
        let b = Value::map([("a", Value::Null), ("b", Value::Null)]);
        assert_eq!(a.encode().unwrap(), b.encode().unwrap());
        assert_eq!(hex(&a.encode().unwrap()), "0802000000010000006100010000006200");
    }

    #[test]
    fn envelope_layout_is_frozen() {
        // schema u16 BE = 0001, record version u64 BE = 258, then the payload.
        assert_eq!(hex(&encode_envelope(258, &[0xAA, 0xBB])), "00010000000000000102aabb");
        assert_eq!(hex(&encode_envelope(0, &[])), "00010000000000000000");
        let (version, payload) = decode_envelope(&[0, 1, 0, 0, 0, 0, 0, 0, 1, 2, 9]).unwrap();
        assert_eq!((version, payload), (258, &[9u8][..]));
    }

    #[test]
    fn envelope_rejects_unknown_schema_and_short_input() {
        let mut future = encode_envelope(1, b"x");
        future[1] = 2;
        assert_eq!(decode_envelope(&future).unwrap_err().code(), "corruption");
        assert_eq!(decode_envelope(&[0, 1, 0]).unwrap_err().code(), "corruption");
    }

    #[test]
    fn key_layout_and_tags_are_frozen() {
        assert_eq!(
            [
                tag::META,
                tag::COLLECTION_NAME,
                tag::STREAM_NAME,
                tag::RECORD,
                tag::EVENT,
                tag::EVENT_ID,
                tag::STREAM_HEAD,
                tag::CONSUMER,
                tag::CHECKPOINT,
                tag::TASK
            ],
            [0x01, 0x02, 0x03, 0x10, 0x20, 0x21, 0x22, 0x23, 0x30, 0x31]
        );
        // Added with secondary indexes (ADR 0006). Only files that declare an index use them.
        assert_eq!([tag::INDEX_NAME, tag::INDEX], [0x04, 0x11]);
        // Added with index statistics (ADR 0015). Only files whose indexes keep statistics use it.
        assert_eq!(tag::INDEX_STATS, 0x12);
        // tag, workspace u64 BE, u32 BE, u64 BE, then the variable tail.
        let key = KeyBuf::new(tag::RECORD, 1).u32(2).u64(3).tail(b"id").build();
        assert_eq!(hex(&key), "1000000000000000010000000200000000000000036964");
    }

    #[test]
    fn key_order_equals_numeric_order() {
        let k = |n: u64| KeyBuf::new(tag::EVENT, 1).u32(1).u64(n).build();
        assert!(k(2) < k(10) && k(255) < k(256) && k(256) < k(65_536));
    }
}

/// Deterministic mutation testing of the decoders. This is not coverage-guided
/// fuzzing (see the plan); it is a fast check that runs everywhere on every build.
#[cfg(test)]
mod hostile_input {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545F4914F6CDD1D)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    fn corpus() -> Vec<Vec<u8>> {
        let big = Value::map([
            ("s", Value::Str("héllo ☃".into())),
            ("i", Value::Int(i64::MIN)),
            ("f", Value::Float(f64::NAN)),
            ("b", Value::Bytes((0..=255u8).collect())),
            ("l", Value::List(vec![Value::Null, Value::Bool(true), Value::List(vec![Value::Int(1)])])),
            ("m", Value::map([("k", Value::map([("deep", Value::Null)]))])),
        ]);
        vec![
            big.encode().unwrap(),
            Value::Null.encode().unwrap(),
            Value::List((0..50).map(Value::Int).collect()).encode().unwrap(),
            encode_envelope(7, &big.encode().unwrap()),
        ]
    }

    #[test]
    fn decoders_never_panic_on_mutated_or_random_bytes() {
        let mut rng = Rng(0x5EED_0001);
        let seeds = corpus();
        let mut accepted = 0;
        let mut rejected = 0;
        for round in 0..200_000 {
            let mut bytes = if round % 4 == 0 {
                // pure noise
                (0..rng.below(80)).map(|_| rng.next() as u8).collect::<Vec<u8>>()
            } else {
                seeds[rng.below(seeds.len())].clone()
            };
            if round % 4 != 0 {
                for _ in 0..1 + rng.below(4) {
                    match rng.below(5) {
                        0 if !bytes.is_empty() => {
                            let i = rng.below(bytes.len());
                            bytes[i] = rng.next() as u8; // overwrite a byte
                        }
                        1 if !bytes.is_empty() => {
                            let i = rng.below(bytes.len());
                            bytes[i] ^= 1 << rng.below(8); // flip a bit
                        }
                        2 => {
                            let keep = rng.below(bytes.len() + 1);
                            bytes.truncate(keep); // cut short
                        }
                        3 => bytes.insert(rng.below(bytes.len() + 1), rng.next() as u8),
                        _ if bytes.len() >= 5 => {
                            // plant a huge length prefix somewhere
                            let i = rng.below(bytes.len() - 4);
                            bytes[i..i + 4].copy_from_slice(&u32::MAX.to_le_bytes());
                        }
                        _ => {}
                    }
                }
            }
            match Value::decode(&bytes) {
                Ok(v) => {
                    accepted += 1;
                    // Whatever the decoder accepts must be re-encodable and stable.
                    let again = v.encode().expect("accepted value must re-encode");
                    let back = Value::decode(&again).expect("re-encoded value must decode");
                    assert!(same(&v, &back), "decode(encode(v)) != v for {bytes:?}");
                }
                Err(e) => {
                    rejected += 1;
                    assert_eq!(e.code(), "corruption", "malformed input must be reported as corruption");
                }
            }
            if let Ok((_, payload)) = decode_envelope(&bytes) {
                let _ = Value::decode(payload);
            }
        }
        assert!(
            accepted > 1000 && rejected > 1000,
            "mutations should hit both outcomes: {accepted} ok, {rejected} rejected"
        );
    }

    /// Equality that treats NaN as equal to itself (derived `==` does not).
    fn same(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Float(x), Value::Float(y)) => x.to_bits() == y.to_bits(),
            (Value::List(x), Value::List(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q)),
            (Value::Map(x), Value::Map(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|((k1, v1), (k2, v2))| k1 == k2 && same(v1, v2))
            }
            _ => a == b,
        }
    }

    #[test]
    fn a_huge_declared_length_does_not_allocate_or_hang() {
        // A 14-byte input claiming a 4 GiB string, list and map.
        for tag in [5u8, 6, 7, 8] {
            let mut bytes = vec![tag];
            bytes.extend_from_slice(&u32::MAX.to_le_bytes());
            let started = std::time::Instant::now();
            assert_eq!(Value::decode(&bytes).unwrap_err().code(), "corruption");
            assert!(started.elapsed().as_millis() < 100);
        }
    }

    #[test]
    fn nesting_beyond_the_limit_is_rejected_on_decode() {
        let mut bytes = Vec::new();
        for _ in 0..(MAX_VALUE_DEPTH + 10) {
            bytes.extend_from_slice(&[7, 1, 0, 0, 0]); // list of one element
        }
        bytes.push(0);
        assert_eq!(Value::decode(&bytes).unwrap_err().code(), "corruption");
    }
}
