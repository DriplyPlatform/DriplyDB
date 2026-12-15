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

use crate::{meta_key, read_u64, record_key, tail_string, write_u64, Db, Read, WriteTxn};
use driply_storage::KvRead;
use driply_types::{
    decode_envelope, encode_envelope, prefix_end, tag, validate_id, validate_name, Error, KeyBuf, Result, Value,
};
use std::rc::Rc;

/// Feature-flag bit set in the catalog while the file declares at least one index.
/// Builds that do not know the bit refuse the file instead of writing records
/// without maintaining its indexes.
pub const FEATURE_SECONDARY_INDEXES: u64 = 1;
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
    pub field: String,
    pub state: IndexState,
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
}

impl IndexCheck {
    pub fn is_consistent(&self) -> bool {
        self.missing == 0 && self.stale == 0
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
}

// ---------------------------------------------------------------------------
// Catalog
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IndexDef {
    name: String,
    id: u32,
    field: String,
    state: IndexState,
    /// While building: the last record id already indexed.
    cursor: Option<String>,
    /// Created with `reveal_values_in_encrypted_file`.
    reveal: bool,
}

impl IndexDef {
    fn encode(&self) -> Result<Vec<u8>> {
        let body = Value::map([
            ("id", Value::Int(i64::from(self.id))),
            ("field", Value::from(self.field.as_str())),
            ("state", Value::from(self.state.as_str())),
            ("cursor", self.cursor.clone().map_or(Value::Null, Value::Str)),
            ("reveal", Value::Bool(self.reveal)),
        ])
        .encode()?;
        Ok(encode_envelope(1, &body))
    }

    fn decode(name: String, stored: &[u8]) -> Result<IndexDef> {
        let bad = || Error::corrupt("malformed index catalog entry");
        let v = Value::decode(decode_envelope(stored)?.1)?;
        Ok(IndexDef {
            name,
            id: v.get("id").and_then(Value::as_int).and_then(|i| u32::try_from(i).ok()).ok_or_else(bad)?,
            field: v.get("field").and_then(Value::as_str).ok_or_else(bad)?.to_string(),
            state: IndexState::parse(v.get("state").and_then(Value::as_str).ok_or_else(bad)?)?,
            cursor: v.get("cursor").and_then(Value::as_str).map(str::to_string),
            reveal: matches!(v.get("reveal"), Some(Value::Bool(true))),
        })
    }

    fn info(&self, collection: &str) -> IndexInfo {
        IndexInfo {
            collection: collection.to_string(),
            name: self.name.clone(),
            field: self.field.clone(),
            state: self.state,
        }
    }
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

fn record_prefix(ws: u64, collection: u32) -> Vec<u8> {
    KeyBuf::new(tag::RECORD, ws).u32(collection).build()
}

fn stored_value(stored: &[u8]) -> Result<Value> {
    Value::decode(decode_envelope(stored)?.1)
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// An index resolved once, for repeated reads in the same transaction.
#[derive(Debug, Clone)]
pub struct IndexHandle {
    pub info: IndexInfo,
    prefix: Vec<u8>,
}

/// One index entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub id: String,
    /// Encoded value followed by the record id. Pass it as `after` to continue reading.
    pub key: Vec<u8>,
    value_len: usize,
}

impl IndexEntry {
    /// The encoded value: equal for entries holding the same value.
    pub fn value_key(&self) -> &[u8] {
        &self.key[..self.value_len]
    }
    /// The value is a string or byte string longer than [`INDEX_VALUE_PREFIX_BYTES`];
    /// entries sharing this `value_key` may hold different values.
    pub fn is_truncated(&self) -> bool {
        is_truncated(self.value_key())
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
                Ok(Some(IndexHandle { info: def.info(collection), prefix: entry_prefix(self.workspace(), def.id) }))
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
        self.kv()
            .scan(&start, &end, limit.min(crate::MAX_SCAN_LIMIT), reverse)?
            .into_iter()
            .map(|(k, _)| {
                let key = k[index.prefix.len()..].to_vec();
                let value_len = value_len(&key)?;
                let id = tail_string(&key, value_len)?;
                Ok(IndexEntry { id, key, value_len })
            })
            .collect()
    }

    /// Whether the indexed field holds nothing but `kind`, null and missing in every
    /// record. Two bounded reads, whatever the size of the index.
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

    /// Compare an index with its records, both ways: every record must have the entry
    /// for its current value, and every entry must belong to such a record. Reads the
    /// whole collection and the whole index. A missing index is `InvalidInput`.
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
                let value = stored_value(stored)?;
                if self.kv().get(&entry_key(&iprefix, indexed_value(&value, &def.field), &id))?.is_none() {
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
        let (mut start, iend) = (iprefix.clone(), prefix_end(&iprefix));
        loop {
            let page = self.kv().scan(&start, &iend, 1000, false)?;
            for (k, _) in &page {
                check.entries += 1;
                let suffix = &k[iprefix.len()..];
                let id = match value_len(suffix).and_then(|n| tail_string(suffix, n)) {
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
                        let value = stored_value(&stored)?;
                        Some(entry_key(&iprefix, indexed_value(&value, &def.field), &id))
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
        Ok(check)
    }
}

impl<T: Read + ?Sized> IndexRead for T {}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// Index entries to remove and to add for one record change.
#[derive(Default)]
pub(crate) struct IndexChanges {
    deletes: Vec<Vec<u8>>,
    puts: Vec<Vec<u8>>,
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
        let any = match self.index_flag {
            Some(any) => any,
            None => {
                let flags = read_u64(&*self.kv, &meta_key("feature_flags"))?.unwrap_or(0);
                let any = flags & FEATURE_SECONDARY_INDEXES != 0;
                self.index_flag = Some(any);
                any
            }
        };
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
            let key = |v: &Value| entry_key(&prefix, indexed_value(v, &def.field), id);
            let (old_key, new_key) = (old.map(key), new.map(key));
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
        Ok(())
    }

    fn set_index_flag(&mut self, on: bool) -> Result<()> {
        let key = meta_key("feature_flags");
        let flags = read_u64(&*self.kv, &key)?.unwrap_or(0);
        let next = if on { flags | FEATURE_SECONDARY_INDEXES } else { flags & !FEATURE_SECONDARY_INDEXES };
        if next != flags {
            write_u64(&mut *self.kv, &key, next)?;
        }
        self.index_flag = Some(on);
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
    /// Single field only. Every value is indexed, whatever its type; strings and byte
    /// strings by their first [`INDEX_VALUE_PREFIX_BYTES`] bytes. `Conflict` if the name
    /// is taken or the field already has an index.
    pub fn create_index(&mut self, collection: &str, name: &str, field: &str, options: &IndexOptions) -> Result<()> {
        validate_name("index", name)?;
        validate_id("index field", field)?;
        if matches!(field, "id" | "_version") {
            return Err(Error::invalid(format!(
                "`{field}` is not a stored field and cannot be indexed (records are already ordered by id)"
            )));
        }
        if self.encrypted && !options.reveal_values_in_encrypted_file {
            return Err(Error::invalid(
                "this database is encrypted, and an index stores the indexed field's values where encryption \
                 does not reach (in storage keys). Anyone who can read the file could read them. To accept that \
                 for this field, create the index with reveal_values_in_encrypted_file (CLI: --reveal-values)",
            ));
        }
        let cid = self.ensure_name(tag::COLLECTION_NAME, "collection", collection)?;
        let defs = load_defs(&*self.kv, self.ws, cid)?;
        if let Some(d) = defs.iter().find(|d| d.name == name || d.field == field) {
            return Err(Error::conflict(format!(
                "collection {collection:?} already has index {:?} on field {:?}",
                d.name, d.field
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
            field: field.to_string(),
            state: IndexState::Building,
            cursor: None,
            reveal: options.reveal_values_in_encrypted_file,
        };
        self.store_def(cid, &def)?;
        self.set_index_flag(true)?;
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
        for (k, stored) in &page {
            let id = tail_string(k, rprefix.len())?;
            let value = stored_value(stored)?;
            let entry = entry_key(&iprefix, indexed_value(&value, &def.field), &id);
            // A write since the index was declared may have added it already.
            if self.kv.get(&entry)?.is_none() {
                self.account(entry.len(), 0)?;
                self.kv.put(&entry, &[])?;
            }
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
        self.index_defs.remove(&cid);
        if !any_index(&*self.kv, self.ws)? {
            // No index left: builds that do not know indexes can open the file again.
            self.set_index_flag(false)?;
        }
        self.bump("catalog_version")?;
        Ok(DropProgress::Done)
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
        self.update(|t| t.create_index(collection, name, field, options))?;
        self.build_index(collection, name)
    }

    /// Finish building an index, from wherever an earlier build stopped. Does nothing
    /// for an index that is already ready.
    pub fn build_index(&self, collection: &str, name: &str) -> Result<()> {
        while !self.update(|t| t.build_index(collection, name, BUILD_BATCH))? {}
        Ok(())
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
}
