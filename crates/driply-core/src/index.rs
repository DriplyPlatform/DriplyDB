//! Secondary indexes on one field of a collection (DRIP-003, DRIP-004, ADR 0006).
//!
//! An index holds exactly one entry per record of its collection. The entry is a
//! storage key with an empty value:
//!
//! ```text
//! tag::INDEX | workspace u64 | index id u32 | encoded field value | record id
//! ```
//!
//! The field value is encoded so that the byte order of entries equals the order
//! DriplyQL's `sort` uses: missing field, null, false, true, integers, floats,
//! strings, bytes, lists, maps; equal values by record id. That makes one index
//! usable for equality, for ranges and for sorted reads.
//!
//! Entries are written in the same write transaction as the record they describe,
//! so a reader never sees a record without its entry or the reverse.
//!
//! What an index reveals: the indexed values are part of storage keys, and
//! encryption at rest covers values only (ADR 0003). On an encrypted database an
//! index is therefore refused unless the caller accepts that explicitly
//! ([`IndexOptions::reveal_values_in_encrypted_file`], threat model T34).
//!
//! Compound indexes (ADR 0015) cover up to [`MAX_INDEX_FIELDS`] fields. Their entry is
//! the encoded values one after the other, then the record id:
//!
//! ```text
//! tag::INDEX | workspace u64 | index id u32 | value 1 | value 2 | ... | record id
//! ```
//!
//! No encoding is a prefix of another, so the byte order of entries is the order of
//! the value tuples, and every prefix of fields is itself a sorted index.
//!
//! Indexes declared by this build also keep statistics (ADR 0015) under
//! `tag::INDEX_STATS`: exact counters (entries, and per field how many entries hold
//! each kind of value) written in the same transaction as the entries, and the result
//! of the last analysis (distinct values per prefix of fields, equi-depth bounds).

use crate::{meta_key, read_u64, record_key, tail_string, write_u64, Db, Read, WriteTxn};
use driply_storage::KvRead;
use driply_types::{
    decode_envelope, encode_envelope, prefix_end, tag, validate_id, validate_name, Error, KeyBuf, Result, Value,
};
use std::collections::BTreeMap;
use std::rc::Rc;

/// Feature-flag bit set in the catalog while the file declares at least one index.
/// Builds that do not know the bit refuse the file instead of writing records
/// without maintaining its indexes.
pub const FEATURE_SECONDARY_INDEXES: u64 = 1;
/// Feature-flag bit set while some index has more than one field or keeps statistics
/// (ADR 0015). A build that knows only bit 0 would maintain such an index wrongly (only
/// its first field, no counters), so it must refuse the file.
pub const FEATURE_INDEX_STATISTICS: u64 = 1 << 4;
/// Most fields one index may cover.
pub const MAX_INDEX_FIELDS: usize = 4;
/// Number of value kinds ([`IndexKind`]) the counters distinguish.
pub const INDEX_KINDS: usize = 9;
/// Most bounds an analysis keeps (an equi-depth histogram over the whole index).
pub const ANALYSIS_BOUNDS: usize = 64;
/// Every write to a collection updates each of its indexes, so the number is bounded.
pub const MAX_INDEXES_PER_COLLECTION: usize = 16;
/// Strings and byte strings longer than this are indexed by their first bytes only.
/// Queries stay exact (rows are re-checked); it only bounds the size of index keys.
pub const INDEX_VALUE_PREFIX_BYTES: usize = 64;

/// Records indexed per write transaction while building, and entries removed per
/// transaction while dropping, so neither holds the single writer for long.
const BUILD_BATCH: usize = 2_000;
const DROP_BATCH: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexState {
    /// Declared; existing records are still being added. Writes already maintain
    /// it, queries do not use it yet.
    Building,
    /// Complete. Queries may use it.
    Ready,
    /// Being removed. Nothing maintains or uses it.
    Dropping,
}

impl IndexState {
    pub fn as_str(&self) -> &'static str {
        match self {
            IndexState::Building => "building",
            IndexState::Ready => "ready",
            IndexState::Dropping => "dropping",
        }
    }
    fn parse(s: &str) -> Result<IndexState> {
        Ok(match s {
            "building" => IndexState::Building,
            "ready" => IndexState::Ready,
            "dropping" => IndexState::Dropping,
            _ => return Err(Error::corrupt("unknown index state")),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexInfo {
    pub collection: String,
    pub name: String,
    /// The first (for a single-field index: the only) field.
    pub field: String,
    /// Every field, in key order.
    pub fields: Vec<String>,
    pub state: IndexState,
    /// The index keeps statistics (counters and analysis, ADR 0015). Indexes declared
    /// before statistics existed do not, until [`Db::analyze_index`] is run on them.
    pub statistics: bool,
}

#[derive(Debug, Clone, Default)]
pub struct IndexOptions {
    /// Required to create an index in an encrypted database. The indexed field's
    /// values (the first [`INDEX_VALUE_PREFIX_BYTES`] bytes of long strings) are
    /// stored in storage keys, which are NOT encrypted: anyone who can read the
    /// file can read them. Leave it off unless that is acceptable for this field.
    pub reveal_values_in_encrypted_file: bool,
}

/// Result of [`WriteTxn::drop_index`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropProgress {
    NotFound,
    /// Some entries were removed; call again (in a new transaction) to continue.
    InProgress,
    Done,
}

/// Result of checking an index against its records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexCheck {
    pub collection: String,
    pub name: String,
    pub state: IndexState,
    /// Records looked at (for an index still building: those already covered).
    pub records: u64,
    pub entries: u64,
    /// Records with no entry, or none for their current value.
    pub missing: u64,
    /// Entries whose record is gone or now has another value.
    pub stale: u64,
    /// Up to ten of the problems, in words.
    pub examples: Vec<String>,
    /// The stored counters (ADR 0015) differ from what the entries add up to.
    pub counters_wrong: bool,
}

impl IndexCheck {
    pub fn is_consistent(&self) -> bool {
        self.missing == 0 && self.stale == 0 && !self.counters_wrong
    }
}

/// The value an index on `field` stores for a record: the field of a map record.
/// A record that is not a map counts as having the single field `value`, the same
/// way DriplyQL shows it. `None` means the field is missing.
pub fn indexed_value<'v>(record: &'v Value, field: &str) -> Option<&'v Value> {
    match record {
        Value::Map(m) => m.get(field),
        other => (field == "value").then_some(other),
    }
}

// ---------------------------------------------------------------------------
// Value encoding
// ---------------------------------------------------------------------------

/// The kind of value an entry holds: the first byte of its encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IndexKind {
    Missing = 0,
    Null = 1,
    Bool = 2,
    Int = 3,
    Float = 4,
    Str = 5,
    Bytes = 6,
    List = 7,
    Map = 8,
}

impl IndexKind {
    pub fn of(v: Option<&Value>) -> IndexKind {
        match v {
            None => IndexKind::Missing,
            Some(Value::Null) => IndexKind::Null,
            Some(Value::Bool(_)) => IndexKind::Bool,
            Some(Value::Int(_)) => IndexKind::Int,
            Some(Value::Float(_)) => IndexKind::Float,
            Some(Value::Str(_)) => IndexKind::Str,
            Some(Value::Bytes(_)) => IndexKind::Bytes,
            Some(Value::List(_)) => IndexKind::List,
            Some(Value::Map(_)) => IndexKind::Map,
        }
    }
}

const END_COMPLETE: u8 = 0x00;
const END_TRUNCATED: u8 = 0x01;
const ESCAPED_ZERO: u8 = 0xFF;

/// Bytes with 0x00 written as `00 FF`, ended by `00 00`, or by `00 01` when only the
/// first [`INDEX_VALUE_PREFIX_BYTES`] bytes were kept. Order-preserving: a shorter
/// string sorts before its extensions, and a cut string after the complete string
/// equal to its kept part.
fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let kept = &bytes[..bytes.len().min(INDEX_VALUE_PREFIX_BYTES)];
    for &b in kept {
        out.push(b);
        if b == 0 {
            out.push(ESCAPED_ZERO);
        }
    }
    out.push(0);
    out.push(if kept.len() < bytes.len() { END_TRUNCATED } else { END_COMPLETE });
}

/// Order-preserving encoding of a field value (`None` = the field is missing).
pub(crate) fn encode_value(v: Option<&Value>) -> Vec<u8> {
    let mut out = vec![IndexKind::of(v) as u8];
    match v {
        Some(Value::Bool(b)) => out.push(u8::from(*b)),
        // Flipping the sign bit makes two's complement order equal unsigned byte order.
        Some(Value::Int(i)) => out.extend_from_slice(&((*i as u64) ^ (1 << 63)).to_be_bytes()),
        // Same order as `f64::total_cmp`, which `sort` uses.
        Some(Value::Float(f)) => {
            let bits = f.to_bits();
            let ordered = if bits >> 63 == 1 { !bits } else { bits ^ (1 << 63) };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Some(Value::Str(s)) => push_bytes(&mut out, s.as_bytes()),
        Some(Value::Bytes(b)) => push_bytes(&mut out, b),
        // Lists and maps are not ordered among themselves: the kind byte is all there is.
        None | Some(Value::Null | Value::List(_) | Value::Map(_)) => {}
    }
    out
}

/// Length of the encoded value at the start of `suffix` (the rest is the record id).
fn value_len(suffix: &[u8]) -> Result<usize> {
    let bad = || Error::corrupt("malformed index entry");
    match *suffix.first().ok_or_else(bad)? {
        0 | 1 | 7 | 8 => Ok(1),
        2 => Ok(2),
        3 | 4 => Ok(9),
        5 | 6 => {
            let mut i = 1;
            loop {
                match (suffix.get(i), suffix.get(i + 1)) {
                    (Some(0), Some(&ESCAPED_ZERO)) => i += 2,
                    (Some(0), Some(&(END_COMPLETE | END_TRUNCATED))) => return Ok(i + 2),
                    (Some(0), _) | (None, _) => return Err(bad()),
                    (Some(_), _) => i += 1,
                }
            }
        }
        _ => Err(bad()),
    }
    .and_then(|n| if n <= suffix.len() { Ok(n) } else { Err(bad()) })
}

fn is_truncated(value_key: &[u8]) -> bool {
    matches!(value_key.first(), Some(5 | 6)) && value_key.last() == Some(&END_TRUNCATED)
}

/// Where each of the `fields` encoded values at the start of `suffix` ends.
fn value_ends(suffix: &[u8], fields: usize) -> Result<Vec<usize>> {
    let mut ends = Vec::with_capacity(fields);
    let mut at = 0;
    for _ in 0..fields {
        at += value_len(&suffix[at..])?;
        ends.push(at);
    }
    Ok(ends)
}

/// Comparison a range can be built for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

/// A contiguous part of an index, in the order of the value encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexRange {
    lo: Vec<u8>,
    hi: Vec<u8>,
    single: bool,
    exact: bool,
}

impl IndexRange {
    /// Every entry: one per record, missing fields included.
    pub fn all() -> IndexRange {
        IndexRange { lo: Vec::new(), hi: vec![0xFF], single: false, exact: true }
    }

    /// The entries that can satisfy `field <op> rhs` under DriplyQL's rules, for a field
    /// holding only missing, null or values of `rhs`'s type. `None` when the comparison
    /// is not one contiguous range (`!=` a value) or the type cannot be compared.
    pub fn for_filter(op: IndexOp, rhs: &Value) -> Option<IndexRange> {
        let range = |lo, hi, single, exact| Some(IndexRange { lo, hi, single, exact });
        if matches!(rhs, Value::Null) {
            return match op {
                IndexOp::Eq => range(vec![IndexKind::Null as u8], vec![IndexKind::Bool as u8], true, true),
                // Everything above null: any present, non-null value.
                IndexOp::Ne => range(vec![IndexKind::Bool as u8], vec![0xFF], false, true),
                _ => None,
            };
        }
        if !matches!(rhs, Value::Bool(_) | Value::Int(_) | Value::Str(_)) {
            return None;
        }
        let e = encode_value(Some(rhs));
        let (kind, cut) = (e[0], is_truncated(&e));
        let after = prefix_end(&e);
        // A cut value stands for many strings, so its group is always included and the
        // caller re-checks rows (`is_exact` is false).
        match op {
            IndexOp::Eq => range(e, after, true, !cut),
            IndexOp::Ne => None,
            IndexOp::Gt => range(if cut { e } else { after }, vec![kind + 1], false, !cut),
            IndexOp::Ge => range(e, vec![kind + 1], false, !cut),
            IndexOp::Lt => range(vec![kind], if cut { after } else { e }, false, !cut),
            IndexOp::Le => range(vec![kind], after, false, !cut),
        }
    }

    /// Entries in both ranges.
    pub fn intersect(&self, other: &IndexRange) -> IndexRange {
        IndexRange {
            lo: self.lo.clone().max(other.lo.clone()),
            hi: self.hi.clone().min(other.hi.clone()),
            single: self.single || other.single,
            exact: self.exact && other.exact,
        }
    }

    /// All entries share one encoded value, so they are in record-id order.
    pub fn is_single_value(&self) -> bool {
        self.single
    }

    /// The range holds exactly the matching entries. False when a compared string was
    /// longer than [`INDEX_VALUE_PREFIX_BYTES`]: the range is then a superset.
    pub fn is_exact(&self) -> bool {
        self.exact
    }

    /// The entries of this range holding exactly the encoded value `value_key`.
    pub fn only_value(&self, value_key: &[u8]) -> IndexRange {
        IndexRange { lo: value_key.to_vec(), hi: prefix_end(value_key), single: true, exact: self.exact }
    }

    /// This range without `value_key` and everything before it.
    pub fn above_value(&self, value_key: &[u8]) -> IndexRange {
        IndexRange { lo: prefix_end(value_key).max(self.lo.clone()), ..self.clone() }
    }

    /// This range without `value_key` and everything after it.
    pub fn below_value(&self, value_key: &[u8]) -> IndexRange {
        IndexRange { hi: value_key.to_vec().min(self.hi.clone()), ..self.clone() }
    }

    /// For a compound index of `fields` fields: the entries whose leading fields equal
    /// `equal` (in order) and whose next field is in `next` (a range built for one field
    /// by [`IndexRange::for_filter`] or [`IndexRange::all`]). `None` when an equal value
    /// cannot be part of an index range (floats, bytes, lists, maps) or there are too
    /// many of them.
    ///
    /// The result is in record-id order only when every field is fixed. Long strings
    /// among `equal` make it inexact (a superset), like a long string in `next`.
    pub fn prefixed(equal: &[Value], next: &IndexRange, fields: usize) -> Option<IndexRange> {
        if equal.len() >= fields {
            return None;
        }
        let (prefix, exact) = Self::equal_key(equal)?;
        let join = |part: &[u8]| [&prefix[..], part].concat();
        Some(IndexRange {
            lo: join(&next.lo),
            hi: join(&next.hi),
            single: next.single && equal.len() + 1 == fields,
            exact: exact && next.exact,
        })
    }

    /// The entries whose leading fields equal `equal`, whatever the other fields hold.
    pub fn equal_prefix(equal: &[Value], fields: usize) -> Option<IndexRange> {
        if equal.is_empty() || equal.len() > fields {
            return None;
        }
        let (prefix, exact) = Self::equal_key(equal)?;
        let hi = prefix_end(&prefix);
        Some(IndexRange { lo: prefix, hi, single: equal.len() == fields, exact })
    }

    fn equal_key(equal: &[Value]) -> Option<(Vec<u8>, bool)> {
        let mut key = Vec::new();
        let mut exact = true;
        for v in equal {
            if !matches!(v, Value::Null | Value::Bool(_) | Value::Int(_) | Value::Str(_)) {
                return None;
            }
            let e = encode_value(Some(v));
            exact &= !is_truncated(&e);
            key.extend_from_slice(&e);
        }
        Some((key, exact))
    }

    /// Whether the encoded values `value_key` (an [`IndexEntry::value_key`] or an
    /// analysis bound) fall inside the range.
    pub fn contains_value(&self, value_key: &[u8]) -> bool {
        self.lo.as_slice() <= value_key && value_key < self.hi.as_slice()
    }
}

// ---------------------------------------------------------------------------
// Catalog
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IndexDef {
    name: String,
    id: u32,
    /// One to [`MAX_INDEX_FIELDS`] fields, in key order.
    fields: Vec<String>,
    state: IndexState,
    /// While building: the last record id already indexed.
    cursor: Option<String>,
    /// Created with `reveal_values_in_encrypted_file`.
    reveal: bool,
    /// Keeps counters and analysis under `tag::INDEX_STATS` (ADR 0015).
    stats: bool,
}

impl IndexDef {
    /// Stored as before ADR 0015 for a single-field index without statistics, so such a
    /// definition reads the same in every build. `fields` and `stats` are only added
    /// when needed, and then feature bit 4 keeps older builds away.
    fn encode(&self) -> Result<Vec<u8>> {
        let mut body: BTreeMap<String, Value> = BTreeMap::from([
            ("id".to_string(), Value::Int(i64::from(self.id))),
            ("field".to_string(), Value::from(self.fields[0].as_str())),
            ("state".to_string(), Value::from(self.state.as_str())),
            ("cursor".to_string(), self.cursor.clone().map_or(Value::Null, Value::Str)),
            ("reveal".to_string(), Value::Bool(self.reveal)),
        ]);
        if self.fields.len() > 1 {
            body.insert("fields".into(), Value::List(self.fields.iter().map(|f| Value::from(f.as_str())).collect()));
        }
        if self.stats {
            body.insert("stats".into(), Value::Bool(true));
        }
        Ok(encode_envelope(1, &Value::Map(body).encode()?))
    }

    fn decode(name: String, stored: &[u8]) -> Result<IndexDef> {
        let bad = || Error::corrupt("malformed index catalog entry");
        let v = Value::decode(decode_envelope(stored)?.1)?;
        let first = v.get("field").and_then(Value::as_str).ok_or_else(bad)?.to_string();
        let fields = match v.get("fields") {
            None => vec![first],
            Some(Value::List(list)) => {
                let fields: Vec<String> =
                    list.iter().map(|f| f.as_str().map(str::to_string).ok_or_else(bad)).collect::<Result<_>>()?;
                if fields.is_empty() || fields.len() > MAX_INDEX_FIELDS || fields[0] != first {
                    return Err(bad());
                }
                fields
            }
            Some(_) => return Err(bad()),
        };
        Ok(IndexDef {
            name,
            id: v.get("id").and_then(Value::as_int).and_then(|i| u32::try_from(i).ok()).ok_or_else(bad)?,
            fields,
            state: IndexState::parse(v.get("state").and_then(Value::as_str).ok_or_else(bad)?)?,
            cursor: v.get("cursor").and_then(Value::as_str).map(str::to_string),
            reveal: matches!(v.get("reveal"), Some(Value::Bool(true))),
            stats: matches!(v.get("stats"), Some(Value::Bool(true))),
        })
    }

    /// Needs feature bit 4: more than one field, or statistics.
    fn needs_stats_flag(&self) -> bool {
        self.fields.len() > 1 || self.stats
    }

    fn info(&self, collection: &str) -> IndexInfo {
        IndexInfo {
            collection: collection.to_string(),
            name: self.name.clone(),
            field: self.fields[0].clone(),
            fields: self.fields.clone(),
            state: self.state,
            statistics: self.stats,
        }
    }

    /// The entry of record `id` holding `record`.
    fn entry_key(&self, prefix: &[u8], record: &Value, id: &str) -> Vec<u8> {
        let mut k = prefix.to_vec();
        for f in &self.fields {
            k.extend_from_slice(&encode_value(indexed_value(record, f)));
        }
        k.extend_from_slice(id.as_bytes());
        k
    }

    fn kinds(&self, record: &Value) -> Vec<IndexKind> {
        self.fields.iter().map(|f| IndexKind::of(indexed_value(record, f))).collect()
    }
}

// ---------------------------------------------------------------------------
// Statistics (ADR 0015)
// ---------------------------------------------------------------------------

/// Counters every write keeps exact, in the same transaction as the entries: they always
/// describe exactly the entries the index holds.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexCounters {
    /// Entries (for a ready index: records of the collection).
    pub entries: u64,
    /// Entries added or removed since the index was declared. Only grows; an analysis
    /// remembers it, so the share of the index changed since can be told.
    pub changes: u64,
    /// Per field, how many entries hold each [`IndexKind`] (indexed by `kind as usize`).
    pub kinds: Vec<[u64; INDEX_KINDS]>,
}

impl IndexCounters {
    fn new(fields: usize) -> IndexCounters {
        IndexCounters { entries: 0, changes: 0, kinds: vec![[0; INDEX_KINDS]; fields] }
    }

    /// Whether field number `pos` holds nothing but `kind`, null and missing.
    pub fn holds_only(&self, pos: usize, kind: IndexKind) -> bool {
        self.kinds.get(pos).is_some_and(|k| {
            k.iter().enumerate().all(|(i, &n)| {
                n == 0 || i == kind as usize || i == IndexKind::Null as usize || i == IndexKind::Missing as usize
            })
        })
    }

    fn add(&mut self, kinds: &[IndexKind], sign: i64) -> Result<()> {
        let bad = || Error::corrupt("index counters went out of range; check the index with verify");
        let step = |n: &mut u64| -> Result<()> {
            *n = if sign > 0 { n.checked_add(1) } else { n.checked_sub(1) }.ok_or_else(bad)?;
            Ok(())
        };
        if kinds.len() != self.kinds.len() {
            return Err(bad());
        }
        step(&mut self.entries)?;
        for (pos, kind) in kinds.iter().enumerate() {
            step(&mut self.kinds[pos][*kind as usize])?;
        }
        self.changes = self.changes.saturating_add(1);
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let per_field =
            self.kinds.iter().map(|k| Value::List(k.iter().map(|&n| Value::Int(n as i64)).collect())).collect();
        let body =
            Value::List(vec![Value::Int(self.entries as i64), Value::Int(self.changes as i64), Value::List(per_field)]);
        Ok(encode_envelope(1, &body.encode()?))
    }

    fn decode(stored: &[u8]) -> Result<IndexCounters> {
        let bad = || Error::corrupt("malformed index counters");
        let Value::List(parts) = Value::decode(decode_envelope(stored)?.1)? else { return Err(bad()) };
        let [Value::Int(entries), Value::Int(changes), Value::List(per_field)] =
            <[Value; 3]>::try_from(parts).map_err(|_| bad())?
        else {
            return Err(bad());
        };
        let mut kinds = Vec::with_capacity(per_field.len());
        for f in per_field {
            let Value::List(ns) = f else { return Err(bad()) };
            let ns: Vec<u64> =
                ns.iter().map(|n| n.as_int().map(|n| n as u64).ok_or_else(bad)).collect::<Result<_>>()?;
            kinds.push(<[u64; INDEX_KINDS]>::try_from(ns).map_err(|_| bad())?);
        }
        Ok(IndexCounters { entries: entries as u64, changes: changes as u64, kinds })
    }
}

/// What the last analysis of an index found. An estimate from the moment it was taken:
/// the planner uses it for costs only, never for whether an answer is right.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexAnalysis {
    /// Entries when analysed.
    pub entries: u64,
    /// [`IndexCounters::changes`] when analysed.
    pub changes_at: u64,
    /// `distinct[k]`: how many different values the first `k + 1` fields take together.
    /// Long strings count by their first [`INDEX_VALUE_PREFIX_BYTES`] bytes.
    pub distinct: Vec<u64>,
    /// Equi-depth bounds: the encoded values (all fields) of every
    /// `entries / bounds.len()`-th entry, in order. Holds field values: stored encrypted
    /// in an encrypted database, like every value (threat model T83).
    pub bounds: Vec<Vec<u8>>,
}

impl IndexAnalysis {
    /// Estimated entries in `range`, from the bounds; `None` without bounds.
    pub fn estimate(&self, range: &IndexRange) -> Option<f64> {
        if self.bounds.is_empty() {
            return None;
        }
        let per_bucket = self.entries as f64 / self.bounds.len() as f64;
        let inside = self.bounds.iter().filter(|b| range.contains_value(b)).count() as f64;
        // A range that holds no bound can still hold up to a bucket's worth; count half.
        Some((inside * per_bucket).max(per_bucket / 2.0))
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let ints = |v: &[u64]| Value::List(v.iter().map(|&n| Value::Int(n as i64)).collect());
        let body = Value::List(vec![
            Value::Int(self.entries as i64),
            Value::Int(self.changes_at as i64),
            ints(&self.distinct),
            Value::List(self.bounds.iter().map(|b| Value::Bytes(b.clone())).collect()),
        ]);
        Ok(encode_envelope(1, &body.encode()?))
    }

    fn decode(stored: &[u8]) -> Result<IndexAnalysis> {
        let bad = || Error::corrupt("malformed index analysis");
        let Value::List(parts) = Value::decode(decode_envelope(stored)?.1)? else { return Err(bad()) };
        let [Value::Int(entries), Value::Int(changes_at), Value::List(distinct), Value::List(bounds)] =
            <[Value; 4]>::try_from(parts).map_err(|_| bad())?
        else {
            return Err(bad());
        };
        Ok(IndexAnalysis {
            entries: entries as u64,
            changes_at: changes_at as u64,
            distinct: distinct.iter().map(|n| n.as_int().map(|n| n as u64).ok_or_else(bad)).collect::<Result<_>>()?,
            bounds: bounds
                .into_iter()
                .map(|b| match b {
                    Value::Bytes(b) => Ok(b),
                    _ => Err(bad()),
                })
                .collect::<Result<_>>()?,
        })
    }
}

/// Statistics of one index as read in a transaction.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexStats {
    /// `None` for an index without statistics (declared before ADR 0015 and never analysed).
    pub counters: Option<IndexCounters>,
    /// `None` until the index was analysed ([`Db::analyze_index`]; building does it).
    pub analysis: Option<IndexAnalysis>,
}

const COUNTERS: u8 = 0;
const ANALYSIS: u8 = 1;

fn stats_key(ws: u64, index: u32, part: u8) -> Vec<u8> {
    KeyBuf::new(tag::INDEX_STATS, ws).u32(index).tail(&[part]).build()
}

fn load_counters(kv: &dyn KvRead, ws: u64, index: u32) -> Result<Option<IndexCounters>> {
    kv.get(&stats_key(ws, index, COUNTERS))?.map(|b| IndexCounters::decode(&b)).transpose()
}

/// Read the whole index once (keys only) and count what an analysis and the counters hold.
fn analyse(kv: &dyn KvRead, prefix: &[u8], fields: usize) -> Result<(IndexCounters, IndexAnalysis)> {
    let mut counters = IndexCounters::new(fields);
    let mut distinct = vec![0u64; fields];
    let mut previous: Option<Vec<u8>> = None;
    let mut values: Vec<Vec<u8>> = Vec::new();
    let mut keep_every = 1u64;
    let (mut start, end) = (prefix.to_vec(), prefix_end(prefix));
    loop {
        let page = kv.scan(&start, &end, 1000, false)?;
        for (k, _) in &page {
            let suffix = &k[prefix.len()..];
            let ends = value_ends(suffix, fields)?;
            let mut kinds = Vec::with_capacity(fields);
            let mut at = 0;
            for e in &ends {
                kinds.push(kind_of_byte(suffix[at])?);
                at = *e;
            }
            counters.add(&kinds, 1)?;
            // The first field (counting from the left) whose value differs from the last
            // entry's starts a new distinct value for that prefix and every longer one.
            let new_from = match &previous {
                None => 0,
                Some(p) => {
                    let p_ends = value_ends(p, fields)?;
                    (0..fields).find(|&i| p[..p_ends[i]] != suffix[..ends[i]]).unwrap_or(fields)
                }
            };
            for d in distinct.iter_mut().skip(new_from) {
                *d += 1;
            }
            // Thin the samples as the index turns out larger, so memory stays bounded.
            if counters.entries.is_multiple_of(keep_every) {
                values.push(suffix[..ends[fields - 1]].to_vec());
                if values.len() >= 2 * ANALYSIS_BOUNDS * 8 {
                    values = values.into_iter().step_by(2).collect();
                    keep_every *= 2;
                }
            }
            previous = Some(suffix.to_vec());
        }
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    counters.changes = 0;
    let step = (values.len() / ANALYSIS_BOUNDS).max(1);
    let bounds: Vec<Vec<u8>> = values.iter().skip(step - 1).step_by(step).take(ANALYSIS_BOUNDS).cloned().collect();
    let analysis = IndexAnalysis { entries: counters.entries, changes_at: 0, distinct, bounds };
    Ok((counters, analysis))
}

fn kind_of_byte(b: u8) -> Result<IndexKind> {
    Ok(match b {
        0 => IndexKind::Missing,
        1 => IndexKind::Null,
        2 => IndexKind::Bool,
        3 => IndexKind::Int,
        4 => IndexKind::Float,
        5 => IndexKind::Str,
        6 => IndexKind::Bytes,
        7 => IndexKind::List,
        8 => IndexKind::Map,
        _ => return Err(Error::corrupt("malformed index entry")),
    })
}

fn catalog_prefix(ws: u64, collection: u32) -> Vec<u8> {
    KeyBuf::new(tag::INDEX_NAME, ws).u32(collection).build()
}

fn catalog_key(ws: u64, collection: u32, name: &str) -> Vec<u8> {
    KeyBuf::new(tag::INDEX_NAME, ws).u32(collection).tail(name.as_bytes()).build()
}

fn entry_prefix(ws: u64, index: u32) -> Vec<u8> {
    KeyBuf::new(tag::INDEX, ws).u32(index).build()
}

/// The entry of a single-field index (the frozen-format test writes one by hand).
#[cfg(test)]
fn entry_key(prefix: &[u8], value: Option<&Value>, id: &str) -> Vec<u8> {
    let mut k = prefix.to_vec();
    k.extend_from_slice(&encode_value(value));
    k.extend_from_slice(id.as_bytes());
    k
}

fn load_defs(kv: &dyn KvRead, ws: u64, collection: u32) -> Result<Vec<IndexDef>> {
    let prefix = catalog_prefix(ws, collection);
    kv.scan(&prefix, &prefix_end(&prefix), MAX_INDEXES_PER_COLLECTION + 1, false)?
        .into_iter()
        .map(|(k, v)| IndexDef::decode(tail_string(&k, prefix.len())?, &v))
        .collect()
}

/// Whether the workspace declares any index at all.
pub(crate) fn any_index(kv: &dyn KvRead, ws: u64) -> Result<bool> {
    let prefix = KeyBuf::new(tag::INDEX_NAME, ws).build();
    Ok(!kv.scan(&prefix, &prefix_end(&prefix), 1, false)?.is_empty())
}

/// Whether some index of the workspace needs feature bit 4.
fn any_index_needs_stats_flag(kv: &dyn KvRead, ws: u64) -> Result<bool> {
    let prefix = KeyBuf::new(tag::INDEX_NAME, ws).build();
    let (mut start, end) = (prefix.clone(), prefix_end(&prefix));
    loop {
        let page = kv.scan(&start, &end, 1000, false)?;
        for (k, v) in &page {
            // The name is after the collection id; it does not matter here.
            let name = String::from_utf8_lossy(&k[prefix.len().min(k.len())..]).into_owned();
            if IndexDef::decode(name, v)?.needs_stats_flag() {
                return Ok(true);
            }
        }
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => return Ok(false),
        }
    }
}

fn record_prefix(ws: u64, collection: u32) -> Vec<u8> {
    KeyBuf::new(tag::RECORD, ws).u32(collection).build()
}

fn validate_fields(fields: &[&str]) -> Result<()> {
    if fields.is_empty() || fields.len() > MAX_INDEX_FIELDS {
        return Err(Error::invalid(format!("an index covers 1 to {MAX_INDEX_FIELDS} fields, not {}", fields.len())));
    }
    for (i, field) in fields.iter().enumerate() {
        validate_id("index field", field)?;
        if matches!(*field, "id" | "_version") {
            return Err(Error::invalid(format!(
                "`{field}` is not a stored field and cannot be indexed (records are already ordered by id)"
            )));
        }
        if fields[..i].contains(field) {
            return Err(Error::invalid(format!("field {field:?} appears twice in the index")));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// An index resolved once, for repeated reads in the same transaction.
#[derive(Debug, Clone)]
pub struct IndexHandle {
    pub info: IndexInfo,
    prefix: Vec<u8>,
    id: u32,
}

/// One index entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub id: String,
    /// Encoded values followed by the record id. Pass it as `after` to continue reading.
    pub key: Vec<u8>,
    /// Where each field's encoded value ends in `key`.
    ends: Vec<usize>,
}

impl IndexEntry {
    /// The encoded values of all fields: equal for entries holding the same values.
    pub fn value_key(&self) -> &[u8] {
        &self.key[..*self.ends.last().expect("an index has a field")]
    }
    /// The encoded values of the first `fields` fields.
    pub fn group_key(&self, fields: usize) -> &[u8] {
        &self.key[..self.ends[fields.clamp(1, self.ends.len()) - 1]]
    }
    /// The last field's value is a string or byte string longer than
    /// [`INDEX_VALUE_PREFIX_BYTES`]; entries sharing this `value_key` may hold different values.
    pub fn is_truncated(&self) -> bool {
        self.is_truncated_at(self.ends.len() - 1)
    }
    /// Like [`IndexEntry::is_truncated`], for field number `pos`.
    pub fn is_truncated_at(&self, pos: usize) -> bool {
        let start = if pos == 0 { 0 } else { self.ends[pos - 1] };
        self.ends.get(pos).is_some_and(|&end| is_truncated(&self.key[start..end]))
    }
}

/// Index reads, on read and write transactions alike (a write transaction sees the
/// entries of its own uncommitted writes).
pub trait IndexRead: Read {
    /// The indexes declared on a collection, by name.
    fn indexes(&self, collection: &str) -> Result<Vec<IndexInfo>> {
        validate_name("collection", collection)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(Vec::new());
        };
        Ok(load_defs(self.kv(), self.workspace(), cid)?.iter().map(|d| d.info(collection)).collect())
    }

    /// Every index of a collection, resolved for reading, in one catalog read.
    fn index_handles(&self, collection: &str) -> Result<Vec<IndexHandle>> {
        validate_name("collection", collection)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(Vec::new());
        };
        let ws = self.workspace();
        Ok(load_defs(self.kv(), ws, cid)?
            .into_iter()
            .map(|d| IndexHandle { info: d.info(collection), prefix: entry_prefix(ws, d.id), id: d.id })
            .collect())
    }

    fn open_index(&self, collection: &str, name: &str) -> Result<Option<IndexHandle>> {
        validate_name("collection", collection)?;
        validate_name("index", name)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(None);
        };
        match self.kv().get(&catalog_key(self.workspace(), cid, name))? {
            None => Ok(None),
            Some(stored) => {
                let def = IndexDef::decode(name.to_string(), &stored)?;
                Ok(Some(IndexHandle {
                    info: def.info(collection),
                    prefix: entry_prefix(self.workspace(), def.id),
                    id: def.id,
                }))
            }
        }
    }

    /// Up to `limit` entries of `range` in index order (descending when `reverse`),
    /// strictly beyond the entry key `after` when given.
    fn index_entries(
        &self,
        index: &IndexHandle,
        range: &IndexRange,
        after: Option<&[u8]>,
        limit: usize,
        reverse: bool,
    ) -> Result<Vec<IndexEntry>> {
        let full = |suffix: &[u8]| [&index.prefix[..], suffix].concat();
        let (mut start, mut end) = (full(&range.lo), full(&range.hi));
        match after {
            Some(k) if reverse => end = full(k).min(end),
            Some(k) => {
                let mut next = full(k);
                next.push(0);
                start = next.max(start);
            }
            None => {}
        }
        let fields = index.info.fields.len();
        self.kv()
            .scan(&start, &end, limit.min(crate::MAX_SCAN_LIMIT), reverse)?
            .into_iter()
            .map(|(k, _)| {
                let key = k[index.prefix.len()..].to_vec();
                let ends = value_ends(&key, fields)?;
                let id = tail_string(&key, *ends.last().expect("an index has a field"))?;
                Ok(IndexEntry { id, key, ends })
            })
            .collect()
    }

    /// Whether the indexed field holds nothing but `kind`, null and missing in every
    /// record. Two bounded reads, whatever the size of the index. For a compound index
    /// this is about its first field.
    fn index_holds_only(&self, index: &IndexHandle, kind: IndexKind) -> Result<bool> {
        let k = (kind as u8).max(IndexKind::Null as u8);
        for (lo, hi) in [(IndexKind::Bool as u8, k), (k + 1, 0xFF)] {
            let (start, end) = ([&index.prefix[..], &[lo]].concat(), [&index.prefix[..], &[hi]].concat());
            if lo < hi && !self.kv().scan(&start, &end, 1, false)?.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether field number `pos` of the index holds nothing but `kind`, null and missing
    /// in every entry. The first field is checked with two bounded reads; later fields
    /// need the index's counters, and without them the answer is `None` (unknown).
    fn field_holds_only(&self, index: &IndexHandle, pos: usize, kind: IndexKind) -> Result<Option<bool>> {
        if pos == 0 {
            return self.index_holds_only(index, kind).map(Some);
        }
        if !index.info.statistics {
            return Ok(None);
        }
        Ok(load_counters(self.kv(), self.workspace(), index.id)?.map(|c| c.holds_only(pos, kind)))
    }

    /// The index's counters and last analysis (ADR 0015). Two small reads.
    fn index_stats(&self, index: &IndexHandle) -> Result<IndexStats> {
        if !index.info.statistics {
            return Ok(IndexStats::default());
        }
        let ws = self.workspace();
        Ok(IndexStats {
            counters: load_counters(self.kv(), ws, index.id)?,
            analysis: self
                .kv()
                .get(&stats_key(ws, index.id, ANALYSIS))?
                .map(|b| IndexAnalysis::decode(&b))
                .transpose()?,
        })
    }

    /// Read the whole index (keys only) and compute an analysis of it. Nothing is stored;
    /// [`Db::analyze_index`] stores it.
    fn analyze_entries(&self, index: &IndexHandle) -> Result<IndexAnalysis> {
        let (_, mut analysis) = analyse(self.kv(), &index.prefix, index.info.fields.len())?;
        if let Some(c) = load_counters(self.kv(), self.workspace(), index.id)? {
            analysis.changes_at = c.changes;
        }
        Ok(analysis)
    }

    /// Compare an index with its records, both ways: every record must have the entry
    /// for its current values, and every entry must belong to such a record. For an index
    /// with statistics, the counters must add up to the entries. Reads the whole
    /// collection and the whole index. A missing index is `InvalidInput`.
    fn verify_index(&self, collection: &str, name: &str) -> Result<IndexCheck> {
        validate_name("collection", collection)?;
        validate_name("index", name)?;
        let ws = self.workspace();
        let def = match self.lookup_name(tag::COLLECTION_NAME, collection)? {
            None => None,
            Some(cid) => self
                .kv()
                .get(&catalog_key(ws, cid, name))?
                .map(|stored| IndexDef::decode(name.to_string(), &stored).map(|d| (cid, d)))
                .transpose()?,
        };
        let Some((cid, def)) = def else {
            return Err(Error::invalid(format!("collection {collection:?} has no index {name:?}")));
        };
        let mut check = IndexCheck {
            collection: collection.to_string(),
            name: name.to_string(),
            state: def.state,
            records: 0,
            entries: 0,
            missing: 0,
            stale: 0,
            examples: Vec::new(),
            counters_wrong: false,
        };
        if def.state == IndexState::Dropping {
            return Ok(check);
        }
        let note = |check: &mut IndexCheck, text: String| {
            if check.examples.len() < 10 {
                check.examples.push(text);
            }
        };
        let iprefix = entry_prefix(ws, def.id);
        let rprefix = record_prefix(ws, cid);

        // Records -> entries. While building, only records up to the cursor are due.
        let covered_until = match (def.state, &def.cursor) {
            (IndexState::Building, None) => Some(rprefix.clone()),
            (IndexState::Building, Some(id)) => {
                let mut k = record_key(ws, cid, id);
                k.push(0);
                Some(k)
            }
            _ => None,
        };
        let rend = covered_until.unwrap_or_else(|| prefix_end(&rprefix));
        let mut start = rprefix.clone();
        loop {
            let page = self.kv().scan(&start, &rend, 1000, false)?;
            for (k, stored) in &page {
                check.records += 1;
                let id = tail_string(k, rprefix.len())?;
                let value = crate::compress::stored_value(self, cid, stored)?;
                if self.kv().get(&def.entry_key(&iprefix, &value, &id))?.is_none() {
                    check.missing += 1;
                    note(&mut check, format!("record {id:?} has no index entry for its current value"));
                }
            }
            match page.last() {
                Some((k, _)) if page.len() == 1000 => {
                    start = k.clone();
                    start.push(0);
                }
                _ => break,
            }
        }

        // Entries -> records.
        let fields = def.fields.len();
        let (mut start, iend) = (iprefix.clone(), prefix_end(&iprefix));
        loop {
            let page = self.kv().scan(&start, &iend, 1000, false)?;
            for (k, _) in &page {
                check.entries += 1;
                let suffix = &k[iprefix.len()..];
                let id = match value_ends(suffix, fields).and_then(|ends| tail_string(suffix, ends[fields - 1])) {
                    Ok(id) => id,
                    Err(_) => {
                        check.stale += 1;
                        note(&mut check, "an index entry cannot be decoded".to_string());
                        continue;
                    }
                };
                let current = match self.kv().get(&record_key(ws, cid, &id))? {
                    None => None,
                    Some(stored) => {
                        let value = crate::compress::stored_value(self, cid, &stored)?;
                        Some(def.entry_key(&iprefix, &value, &id))
                    }
                };
                match current {
                    Some(expected) if &expected == k => {}
                    Some(_) => {
                        check.stale += 1;
                        note(&mut check, format!("an entry for record {id:?} holds a value the record no longer has"));
                    }
                    None => {
                        check.stale += 1;
                        note(&mut check, format!("an entry points at record {id:?}, which does not exist"));
                    }
                }
            }
            match page.last() {
                Some((k, _)) if page.len() == 1000 => {
                    start = k.clone();
                    start.push(0);
                }
                _ => break,
            }
        }

        // Counters -> entries.
        if def.stats {
            let stored = load_counters(self.kv(), ws, def.id)?;
            let counted = analyse(self.kv(), &iprefix, fields).map(|(c, _)| c);
            let agree = match (&stored, &counted) {
                (Some(s), Ok(c)) => s.entries == c.entries && s.kinds == c.kinds,
                _ => false,
            };
            if !agree {
                check.counters_wrong = true;
                note(
                    &mut check,
                    match (stored, counted) {
                        (None, _) => "the index keeps statistics but its counters are missing".to_string(),
                        (Some(s), Ok(c)) => format!(
                            "the counters say {} entries (or other kinds of values) but the index holds {}",
                            s.entries, c.entries
                        ),
                        (Some(_), Err(_)) => "the counters cannot be checked: an entry cannot be decoded".to_string(),
                    },
                );
            }
        }
        Ok(check)
    }
}

impl<T: Read + ?Sized> IndexRead for T {}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// Index id, field count, kinds of the entry removed, kinds of the entry added.
type CountedChange = (u32, usize, Option<Vec<IndexKind>>, Option<Vec<IndexKind>>);

/// Index entries to remove and to add for one record change, and the counters to move.
#[derive(Default)]
pub(crate) struct IndexChanges {
    deletes: Vec<Vec<u8>>,
    puts: Vec<Vec<u8>>,
    /// Index id, field count, kinds of the entry removed, kinds of the entry added.
    counted: Vec<CountedChange>,
}

impl IndexChanges {
    /// Bytes charged against the quota: entries are keys with empty values.
    pub(crate) fn added(&self) -> usize {
        self.puts.iter().map(Vec::len).sum()
    }
    pub(crate) fn removed(&self) -> usize {
        self.deletes.iter().map(Vec::len).sum()
    }
}

impl WriteTxn<'_> {
    /// Definitions of the indexes on a collection, read once per transaction. Costs
    /// one small read per transaction for a file with no index at all.
    pub(crate) fn index_defs(&mut self, collection: u32) -> Result<Rc<Vec<IndexDef>>> {
        if let Some(defs) = self.index_defs.get(&collection) {
            return Ok(defs.clone());
        }
        let any = self.feature_flags()? & FEATURE_SECONDARY_INDEXES != 0;
        let defs = Rc::new(if any { load_defs(&*self.kv, self.ws, collection)? } else { Vec::new() });
        self.index_defs.insert(collection, defs.clone());
        Ok(defs)
    }

    /// What must change in the indexes when record `id` goes from `old` to `new`
    /// (`None` = does not exist). Nothing is written yet.
    pub(crate) fn index_changes(
        &self,
        defs: &[IndexDef],
        id: &str,
        old: Option<&Value>,
        new: Option<&Value>,
    ) -> Result<IndexChanges> {
        let mut changes = IndexChanges::default();
        for def in defs.iter().filter(|d| d.state != IndexState::Dropping) {
            let prefix = entry_prefix(self.ws, def.id);
            let (old_key, new_key) =
                (old.map(|v| def.entry_key(&prefix, v, id)), new.map(|v| def.entry_key(&prefix, v, id)));
            // A ready index has an entry for every record. One still building may not
            // have reached this record yet.
            let old_exists = match &old_key {
                None => false,
                Some(_) if def.state == IndexState::Ready => true,
                Some(k) => self.kv.get(k)?.is_some(),
            };
            if old_exists && old_key == new_key {
                continue;
            }
            if let Some(k) = old_key.filter(|_| old_exists) {
                changes.deletes.push(k);
            }
            if let Some(k) = new_key {
                changes.puts.push(k);
            }
            if def.stats {
                changes.counted.push((
                    def.id,
                    def.fields.len(),
                    old.filter(|_| old_exists).map(|v| def.kinds(v)),
                    new.map(|v| def.kinds(v)),
                ));
            }
        }
        Ok(changes)
    }

    pub(crate) fn apply_index_changes(&mut self, changes: IndexChanges) -> Result<()> {
        for k in &changes.deletes {
            self.kv.delete(k)?;
        }
        for k in &changes.puts {
            self.kv.put(k, &[])?;
        }
        for (index, fields, removed, added) in changes.counted {
            let mut c = self.counters(index, fields)?;
            if let Some(kinds) = removed {
                c.add(&kinds, -1)?;
            }
            if let Some(kinds) = added {
                c.add(&kinds, 1)?;
            }
            self.store_counters(index, c)?;
        }
        Ok(())
    }

    /// The counters of an index as this transaction last left them.
    fn counters(&mut self, index: u32, fields: usize) -> Result<IndexCounters> {
        if let Some(c) = self.index_counters.get(&index) {
            return Ok(c.clone());
        }
        Ok(load_counters(&*self.kv, self.ws, index)?.unwrap_or_else(|| IndexCounters::new(fields)))
    }

    /// Written at once (one small put), so every read in this transaction, through any
    /// wrapper, sees counters that agree with the entries.
    fn store_counters(&mut self, index: u32, c: IndexCounters) -> Result<()> {
        self.kv.put(&stats_key(self.ws, index, COUNTERS), &c.encode()?)?;
        self.index_counters.insert(index, c);
        Ok(())
    }

    fn set_flag(&mut self, bit: u64, on: bool) -> Result<()> {
        let key = meta_key("feature_flags");
        let flags = read_u64(&*self.kv, &key)?.unwrap_or(0);
        let next = if on { flags | bit } else { flags & !bit };
        if next != flags {
            write_u64(&mut *self.kv, &key, next)?;
        }
        self.flags = Some(next);
        Ok(())
    }

    fn store_def(&mut self, collection: u32, def: &IndexDef) -> Result<()> {
        self.kv.put(&catalog_key(self.ws, collection, &def.name), &def.encode()?)?;
        self.index_defs.remove(&collection);
        Ok(())
    }

    /// Declare an index on `field` of `collection` (created if it does not exist).
    ///
    /// From this point every write to the collection maintains the index, but queries
    /// use it only once it is built: call [`WriteTxn::build_index`] until it returns
    /// `true`, or use [`Db::create_index`], which does both.
    ///
    /// Every value is indexed, whatever its type; strings and byte strings by their first
    /// [`INDEX_VALUE_PREFIX_BYTES`] bytes. `Conflict` if the name is taken or an index on
    /// exactly this field already exists.
    pub fn create_index(&mut self, collection: &str, name: &str, field: &str, options: &IndexOptions) -> Result<()> {
        self.create_compound_index(collection, name, &[field], options)
    }

    /// Declare an index over several fields (ADR 0015): its entries are ordered by the
    /// first field, then the second, and so on, then record id. Queries use it for
    /// equality on leading fields followed by a range or a sort on the next one.
    /// `Conflict` if the name is taken or an index on exactly these fields exists.
    pub fn create_compound_index(
        &mut self,
        collection: &str,
        name: &str,
        fields: &[&str],
        options: &IndexOptions,
    ) -> Result<()> {
        validate_name("index", name)?;
        validate_fields(fields)?;
        if self.encrypted && !options.reveal_values_in_encrypted_file {
            return Err(Error::invalid(
                "this database is encrypted, and an index stores the indexed field's values where encryption \
                 does not reach (in storage keys). Anyone who can read the file could read them. To accept that \
                 for this field, create the index with reveal_values_in_encrypted_file (CLI: --reveal-values)",
            ));
        }
        let cid = self.ensure_name(tag::COLLECTION_NAME, "collection", collection)?;
        let defs = load_defs(&*self.kv, self.ws, cid)?;
        if let Some(d) =
            defs.iter().find(|d| d.name == name || d.fields.iter().map(String::as_str).eq(fields.iter().copied()))
        {
            return Err(Error::conflict(format!(
                "collection {collection:?} already has index {:?} on {}",
                d.name,
                d.fields.iter().map(|f| format!("{f:?}")).collect::<Vec<_>>().join(", ")
            )));
        }
        if defs.len() >= MAX_INDEXES_PER_COLLECTION {
            return Err(Error::QuotaExhausted(format!(
                "a collection can have at most {MAX_INDEXES_PER_COLLECTION} indexes"
            )));
        }
        let id = u32::try_from(self.bump("next_id")?)
            .map_err(|_| Error::QuotaExhausted("catalog id space exhausted".into()))?;
        let def = IndexDef {
            name: name.to_string(),
            id,
            fields: fields.iter().map(|f| f.to_string()).collect(),
            state: IndexState::Building,
            cursor: None,
            reveal: options.reveal_values_in_encrypted_file,
            stats: true,
        };
        self.store_def(cid, &def)?;
        self.store_counters(id, IndexCounters::new(fields.len()))?;
        self.set_flag(FEATURE_SECONDARY_INDEXES, true)?;
        self.set_flag(FEATURE_INDEX_STATISTICS, true)?;
        self.bump("catalog_version")?;
        Ok(())
    }

    /// Add up to `max_records` existing records to an index that is still building.
    /// Returns `true` once the index is complete and ready for queries.
    ///
    /// Progress is stored with each call's transaction, so after a crash or an error
    /// the next call continues where the last committed one stopped.
    pub fn build_index(&mut self, collection: &str, name: &str, max_records: usize) -> Result<bool> {
        validate_name("collection", collection)?;
        validate_name("index", name)?;
        let cid = self.lookup_name(tag::COLLECTION_NAME, collection)?;
        let stored = match cid {
            Some(cid) => self.kv.get(&catalog_key(self.ws, cid, name))?,
            None => None,
        };
        let (Some(cid), Some(stored)) = (cid, stored) else {
            return Err(Error::invalid(format!("collection {collection:?} has no index {name:?}")));
        };
        let mut def = IndexDef::decode(name.to_string(), &stored)?;
        match def.state {
            IndexState::Ready => return Ok(true),
            IndexState::Dropping => {
                return Err(Error::conflict(format!("index {name:?} is being dropped; finish dropping it first")))
            }
            IndexState::Building => {}
        }
        let max = max_records.clamp(1, crate::MAX_SCAN_LIMIT);
        let rprefix = record_prefix(self.ws, cid);
        let start = match &def.cursor {
            None => rprefix.clone(),
            Some(id) => {
                let mut k = record_key(self.ws, cid, id);
                k.push(0);
                k
            }
        };
        let page = self.kv.scan(&start, &prefix_end(&rprefix), max, false)?;
        let iprefix = entry_prefix(self.ws, def.id);
        let mut counters = if def.stats { Some(self.counters(def.id, def.fields.len())?) } else { None };
        for (k, stored) in &page {
            let id = tail_string(k, rprefix.len())?;
            let value = crate::compress::stored_value(self, cid, stored)?;
            let entry = def.entry_key(&iprefix, &value, &id);
            // A write since the index was declared may have added it already.
            if self.kv.get(&entry)?.is_none() {
                self.account(entry.len(), 0)?;
                self.kv.put(&entry, &[])?;
                if let Some(c) = &mut counters {
                    c.add(&def.kinds(&value), 1)?;
                }
            }
        }
        if let Some(c) = counters {
            self.store_counters(def.id, c)?;
        }
        let done = page.len() < max;
        if done {
            def.state = IndexState::Ready;
            def.cursor = None;
            self.bump("catalog_version")?;
        } else if let Some((k, _)) = page.last() {
            def.cursor = Some(tail_string(k, rprefix.len())?);
        }
        self.store_def(cid, &def)?;
        Ok(done)
    }

    /// Remove an index: up to `max_entries` of its entries now, and its catalog entry
    /// once none are left. From the first call on, nothing uses or maintains it.
    /// Call again in a new transaction while the result is `InProgress`.
    pub fn drop_index(&mut self, collection: &str, name: &str, max_entries: usize) -> Result<DropProgress> {
        validate_name("collection", collection)?;
        validate_name("index", name)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(DropProgress::NotFound);
        };
        let ckey = catalog_key(self.ws, cid, name);
        let Some(stored) = self.kv.get(&ckey)? else {
            return Ok(DropProgress::NotFound);
        };
        let mut def = IndexDef::decode(name.to_string(), &stored)?;
        if def.state != IndexState::Dropping {
            def.state = IndexState::Dropping;
            def.cursor = None;
            self.store_def(cid, &def)?;
            self.bump("catalog_version")?;
        }
        let max = max_entries.clamp(1, crate::MAX_SCAN_LIMIT);
        let iprefix = entry_prefix(self.ws, def.id);
        let page = self.kv.scan(&iprefix, &prefix_end(&iprefix), max, false)?;
        for (k, v) in &page {
            self.delete_tracked(k, v.len())?;
        }
        if page.len() == max {
            return Ok(DropProgress::InProgress);
        }
        self.kv.delete(&ckey)?;
        for part in [COUNTERS, ANALYSIS] {
            self.kv.delete(&stats_key(self.ws, def.id, part))?;
        }
        self.index_counters.remove(&def.id);
        self.index_defs.remove(&cid);
        if !any_index(&*self.kv, self.ws)? {
            // No index left: builds that do not know indexes can open the file again.
            self.set_flag(FEATURE_SECONDARY_INDEXES, false)?;
        }
        if !any_index_needs_stats_flag(&*self.kv, self.ws)? {
            self.set_flag(FEATURE_INDEX_STATISTICS, false)?;
        }
        self.bump("catalog_version")?;
        Ok(DropProgress::Done)
    }

    /// Store an analysis of index `name`, computed by [`IndexRead::analyze_entries`].
    /// An index without statistics (declared before ADR 0015) gets them now: its counters
    /// are counted from its entries in this transaction. Returns `false` if the index is
    /// gone or not ready.
    pub fn store_index_analysis(
        &mut self,
        collection: &str,
        name: &str,
        analysis: Option<&IndexAnalysis>,
    ) -> Result<bool> {
        validate_name("collection", collection)?;
        validate_name("index", name)?;
        let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else { return Ok(false) };
        let Some(stored) = self.kv.get(&catalog_key(self.ws, cid, name))? else { return Ok(false) };
        let mut def = IndexDef::decode(name.to_string(), &stored)?;
        if def.state != IndexState::Ready {
            return Ok(false);
        }
        let iprefix = entry_prefix(self.ws, def.id);
        let fresh;
        let analysis = if def.stats {
            match analysis {
                Some(a) => a,
                None => {
                    fresh = analyse(&*self.kv, &iprefix, def.fields.len())?.1;
                    &fresh
                }
            }
        } else {
            // Count everything here, inside the write transaction, so the counters are exact.
            let (counters, a) = analyse(&*self.kv, &iprefix, def.fields.len())?;
            def.stats = true;
            self.store_def(cid, &def)?;
            self.store_counters(def.id, counters)?;
            self.set_flag(FEATURE_INDEX_STATISTICS, true)?;
            fresh = a;
            &fresh
        };
        let mut a = analysis.clone();
        a.changes_at = self.counters(def.id, def.fields.len())?.changes;
        self.kv.put(&stats_key(self.ws, def.id, ANALYSIS), &a.encode()?)?;
        Ok(true)
    }
}

impl Db {
    /// Declare an index and build it over the records already there. Returns when it
    /// is ready for queries.
    ///
    /// The build runs in batches, each its own transaction, so other writers get their
    /// turn in between. If the process stops part-way the index stays in the `building`
    /// state (maintained by writes, not used by queries); [`Db::build_index`] finishes it.
    pub fn create_index(&self, collection: &str, name: &str, field: &str, options: &IndexOptions) -> Result<()> {
        self.create_compound_index(collection, name, &[field], options)
    }

    /// Like [`Db::create_index`], over several fields (see [`WriteTxn::create_compound_index`]).
    pub fn create_compound_index(
        &self,
        collection: &str,
        name: &str,
        fields: &[&str],
        options: &IndexOptions,
    ) -> Result<()> {
        self.update(|t| t.create_compound_index(collection, name, fields, options))?;
        self.build_index(collection, name)
    }

    /// Finish building an index, from wherever an earlier build stopped, then analyse it.
    /// Does nothing for an index that is already ready.
    pub fn build_index(&self, collection: &str, name: &str) -> Result<()> {
        let was = self.view(|r| r.open_index(collection, name))?.map(|h| h.info);
        while !self.update(|t| t.build_index(collection, name, BUILD_BATCH))? {}
        if was.is_some_and(|i| i.state == IndexState::Building && i.statistics) {
            self.analyze_index(collection, name)?;
        }
        Ok(())
    }

    /// Analyse an index (ADR 0015): count distinct values per prefix of its fields and
    /// keep equi-depth bounds, for the query planner's cost estimates. Reads the whole
    /// index in a read transaction, then stores the result in a short write transaction.
    /// An index declared before statistics existed gets its counters too; that is counted
    /// inside one write transaction. Returns whether the index exists and is ready.
    pub fn analyze_index(&self, collection: &str, name: &str) -> Result<bool> {
        let analysis = {
            let r = self.read()?;
            match r.open_index(collection, name)? {
                Some(h) if h.info.state == IndexState::Ready => {
                    if h.info.statistics {
                        Some(r.analyze_entries(&h)?)
                    } else {
                        None
                    }
                }
                _ => return Ok(false),
            }
        };
        self.update(|t| t.store_index_analysis(collection, name, analysis.as_ref()))
    }

    /// Remove an index and all its entries. Returns whether it existed. Runs in
    /// batches; if interrupted, the index is left in the `dropping` state and calling
    /// this again finishes the job.
    pub fn drop_index(&self, collection: &str, name: &str) -> Result<bool> {
        loop {
            match self.update(|t| t.drop_index(collection, name, DROP_BATCH))? {
                DropProgress::NotFound => return Ok(false),
                DropProgress::Done => return Ok(true),
                DropProgress::InProgress => {}
            }
        }
    }

    pub fn indexes(&self, collection: &str) -> Result<Vec<IndexInfo>> {
        self.read()?.indexes(collection)
    }

    /// Check every index of every collection against its records, in one snapshot.
    pub fn verify_indexes(&self) -> Result<Vec<IndexCheck>> {
        let r = self.read()?;
        let mut out = Vec::new();
        for collection in r.collections()? {
            for index in r.indexes(&collection)? {
                out.push(r.verify_index(&collection, &index.name)?);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Written down by hand from the description above, not captured from the encoder.
    /// If this fails, the index format changed: existing indexes would be misread.
    #[test]
    fn value_encoding_is_frozen() {
        let long = "x".repeat(INDEX_VALUE_PREFIX_BYTES + 1);
        let cases: Vec<(Option<Value>, String)> = vec![
            (None, "00".into()),
            (Some(Value::Null), "01".into()),
            (Some(Value::Bool(false)), "0200".into()),
            (Some(Value::Bool(true)), "0201".into()),
            (Some(Value::Int(0)), "038000000000000000".into()),
            (Some(Value::Int(-1)), "037fffffffffffffff".into()),
            (Some(Value::Int(i64::MIN)), "030000000000000000".into()),
            (Some(Value::Float(1.5)), "04bff8000000000000".into()),
            (Some(Value::Float(-1.5)), "044007ffffffffffff".into()),
            (Some(Value::Str("".into())), "050000".into()),
            (Some(Value::Str("a\0b".into())), "056100ff620000".into()),
            (Some(Value::Str(long)), format!("05{}0001", "78".repeat(INDEX_VALUE_PREFIX_BYTES))),
            (Some(Value::Bytes(vec![0xFF, 0])), "06ff00ff0000".into()),
            (Some(Value::List(vec![Value::Int(1)])), "07".into()),
            (Some(Value::Map(Default::default())), "08".into()),
        ];
        for (value, expected) in cases {
            assert_eq!(hex(&encode_value(value.as_ref())), expected, "encoding of {value:?}");
        }
        let key = entry_key(&entry_prefix(1, 2), Some(&Value::Bool(true)), "id");
        assert_eq!(hex(&key), "110000000000000001000000020201".to_string() + "6964");
    }

    /// The order `sort` defines in driply-ql, restated here on purpose.
    fn sort_order(a: &Option<Value>, b: &Option<Value>) -> Ordering {
        match (a, b) {
            (Some(Value::Bool(x)), Some(Value::Bool(y))) => x.cmp(y),
            (Some(Value::Int(x)), Some(Value::Int(y))) => x.cmp(y),
            (Some(Value::Float(x)), Some(Value::Float(y))) => x.total_cmp(y),
            (Some(Value::Str(x)), Some(Value::Str(y))) => x.cmp(y),
            (Some(Value::Bytes(x)), Some(Value::Bytes(y))) => x.cmp(y),
            _ => (IndexKind::of(a.as_ref()) as u8).cmp(&(IndexKind::of(b.as_ref()) as u8)),
        }
    }

    #[test]
    fn encoded_order_equals_sort_order_for_every_pair() {
        let cut = INDEX_VALUE_PREFIX_BYTES;
        let mut values: Vec<Option<Value>> =
            vec![None, Some(Value::Null), Some(Value::Bool(false)), Some(Value::Bool(true))];
        for i in [i64::MIN, i64::MIN + 1, -256, -255, -1, 0, 1, 255, 256, i64::MAX - 1, i64::MAX] {
            values.push(Some(Value::Int(i)));
        }
        for f in [
            f64::NEG_INFINITY,
            -2.0,
            -f64::MIN_POSITIVE,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            1.5,
            f64::INFINITY,
            f64::NAN,
            -f64::NAN,
        ] {
            values.push(Some(Value::Float(f)));
        }
        let strings = [
            "".to_string(),
            "\0".into(),
            "\0\0".into(),
            "\u{1}".into(),
            "a".into(),
            "a\0".into(),
            "a\0b".into(),
            "a\u{1}".into(),
            "ab".into(),
            "b".into(),
            "é".into(),
            "日本".into(),
            "\u{10FFFF}".into(),
            "x".repeat(cut - 1),
            "x".repeat(cut),
            "x".repeat(cut + 1),
            "x".repeat(cut) + "\0",
            "x".repeat(cut - 1) + "y",
            "x".repeat(cut - 1) + "\0z",
        ];
        for s in &strings {
            values.push(Some(Value::Str(s.clone())));
            values.push(Some(Value::Bytes(s.as_bytes().to_vec())));
        }
        values.push(Some(Value::Bytes(vec![0xFF; 3])));
        values.push(Some(Value::List(vec![])));
        values.push(Some(Value::List(vec![Value::Int(9)])));
        values.push(Some(Value::Map(Default::default())));
        for a in &values {
            for b in &values {
                let (ea, eb) = (encode_value(a.as_ref()), encode_value(b.as_ref()));
                let want = sort_order(a, b);
                // Values cut to the same prefix encode equally; the query layer orders those rows itself.
                let both_cut = is_truncated(&ea) && ea == eb;
                if both_cut || want == Ordering::Equal {
                    assert!(want == Ordering::Equal || both_cut);
                    if want == Ordering::Equal {
                        assert_eq!(ea, eb, "{a:?} and {b:?} are equal for sort but encode differently");
                    }
                } else {
                    assert_eq!(ea.cmp(&eb), want, "{a:?} vs {b:?}");
                }
                // No encoding is a prefix of a different one, so the record id that follows
                // cannot be confused with the value.
                assert!(ea == eb || !eb.starts_with(&ea), "{a:?} is a prefix of {b:?}");
                let mut with_id = ea.clone();
                with_id.extend_from_slice("some id".as_bytes());
                assert_eq!(value_len(&with_id).unwrap(), ea.len(), "{a:?}");
            }
        }
    }

    #[test]
    fn malformed_entries_are_corruption_not_a_panic() {
        for bad in [&[][..], &[9], &[2], &[3, 1, 2], &[5, b'a'], &[5, b'a', 0], &[5, 0, 7], &[6, 0, 0xFF]] {
            assert_eq!(value_len(bad).unwrap_err().code(), "corruption", "{bad:?}");
        }
    }

    #[test]
    fn ranges_select_what_the_comparison_selects() {
        let values: Vec<Value> = [-5i64, -1, 0, 1, 2, 7].into_iter().map(Value::Int).collect();
        let ops = [IndexOp::Eq, IndexOp::Gt, IndexOp::Ge, IndexOp::Lt, IndexOp::Le];
        for rhs in &values {
            for op in ops {
                let r = IndexRange::for_filter(op, rhs).unwrap();
                assert!(r.is_exact());
                assert_eq!(r.is_single_value(), op == IndexOp::Eq);
                for v in &values {
                    let (a, b) = (v.as_int().unwrap(), rhs.as_int().unwrap());
                    let want = match op {
                        IndexOp::Eq => a == b,
                        IndexOp::Gt => a > b,
                        IndexOp::Ge => a >= b,
                        IndexOp::Lt => a < b,
                        IndexOp::Le => a <= b,
                        IndexOp::Ne => unreachable!(),
                    };
                    let mut key = encode_value(Some(v));
                    key.extend_from_slice(b"id");
                    assert_eq!(r.lo <= key && key < r.hi, want, "{a} {op:?} {b}");
                }
                // Other kinds never fall inside a typed range.
                for other in [None, Some(Value::Null), Some(Value::Bool(true)), Some(Value::Str("1".into()))] {
                    let key = encode_value(other.as_ref());
                    assert!(!(r.lo <= key && key < r.hi), "{other:?} inside {op:?} {rhs:?}");
                }
            }
        }
        assert!(IndexRange::for_filter(IndexOp::Ne, &Value::Int(1)).is_none());
        assert!(IndexRange::for_filter(IndexOp::Gt, &Value::Null).is_none());
        assert!(IndexRange::for_filter(IndexOp::Eq, &Value::Float(1.0)).is_none());
        let not_null = IndexRange::for_filter(IndexOp::Ne, &Value::Null).unwrap();
        for (v, inside) in [
            (None, false),
            (Some(Value::Null), false),
            (Some(Value::Bool(false)), true),
            (Some(Value::Map(Default::default())), true),
        ] {
            let key = encode_value(v.as_ref());
            assert_eq!(not_null.lo <= key && key < not_null.hi, inside, "{v:?}");
        }
        let long = Value::Str("x".repeat(INDEX_VALUE_PREFIX_BYTES + 5));
        for op in ops {
            let r = IndexRange::for_filter(op, &long).unwrap();
            assert!(!r.is_exact());
            let key = encode_value(Some(&long));
            assert!(r.lo <= key && key < r.hi, "a cut value's own group must stay inside {op:?}");
        }
    }

    /// An index declared by a build from before statistics (no counters, bit 4 clear) is
    /// planned without them until `analyze_index` counts it and turns them on.
    #[test]
    fn analyze_index_adds_statistics_to_an_index_without_them() {
        let path = std::env::temp_dir().join(format!("driply-legacy-index-{}.drip", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let db = Db::open(&path, crate::Options::default()).unwrap();
        db.update(|tx| {
            for i in 0..50i64 {
                tx.put("c", &format!("r{i:02}"), &Value::map([("n", Value::Int(i % 7))]))?;
            }
            Ok(())
        })
        .unwrap();
        db.create_index("c", "by_n", "n", &IndexOptions::default()).unwrap();
        let flags = |db: &Db| db.update(|tx| read_u64(&*tx.kv, &meta_key("feature_flags"))).unwrap().unwrap_or(0);
        assert_eq!(flags(&db) & FEATURE_INDEX_STATISTICS, FEATURE_INDEX_STATISTICS);
        // What an older build would have written.
        db.update(|tx| {
            let cid = tx.lookup_name(tag::COLLECTION_NAME, "c")?.unwrap();
            let stored = tx.kv.get(&catalog_key(tx.ws, cid, "by_n"))?.unwrap();
            let mut def = IndexDef::decode("by_n".into(), &stored)?;
            def.stats = false;
            for part in [COUNTERS, ANALYSIS] {
                tx.kv.delete(&stats_key(tx.ws, def.id, part))?;
            }
            tx.store_def(cid, &def)?;
            tx.set_flag(FEATURE_INDEX_STATISTICS, false)
        })
        .unwrap();
        assert_eq!(flags(&db) & FEATURE_INDEX_STATISTICS, 0);
        let stats = |db: &Db| {
            let r = db.read().unwrap();
            let h = r.open_index("c", "by_n").unwrap().unwrap();
            r.index_stats(&h).unwrap()
        };
        assert!(stats(&db).counters.is_none() && stats(&db).analysis.is_none());
        // Writes without statistics keep the index right but count nothing.
        db.put("c", "r00", &Value::map([("n", Value::Str("x".into()))])).unwrap();
        assert!(stats(&db).counters.is_none());

        assert!(db.analyze_index("c", "by_n").unwrap());
        assert_eq!(flags(&db) & FEATURE_INDEX_STATISTICS, FEATURE_INDEX_STATISTICS);
        let s = stats(&db);
        let c = s.counters.unwrap();
        assert_eq!(c.entries, 50);
        assert_eq!(s.analysis.unwrap().entries, 50);
        // From now on writes keep the counters, and verification checks them.
        db.delete("c", "r01").unwrap();
        assert_eq!(stats(&db).counters.unwrap().entries, 49);
        assert!(db.verify_indexes().unwrap().iter().all(|c| c.is_consistent()));
        // Unknown names are not an error.
        assert!(!db.analyze_index("c", "nope").unwrap());
        drop(db);
        let _ = std::fs::remove_file(&path);
    }
}
