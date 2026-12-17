//! Record value compression and shared values (DRIP-014, ADR 0014).
//!
//! Off by default and turned on per collection with [`WriteTxn::set_compression`]. Turning
//! it on sets feature flag bit 3 ([`FEATURE_COMPRESSION`]): builds that do not know the bit
//! refuse the file, and so does a build of this crate compiled without the `compression`
//! cargo feature. A file that never uses it stays byte-for-byte a v1 file.
//!
//! What changes in the stored form of a record (the key does not change):
//!
//! ```text
//! schema 1 (unchanged):   [0001][record version u64][Value bytes]
//! schema 2, inline:       [0002][record version u64][01][dictionary id u32][length u32][zstd frame]
//! schema 2, shared:       [0002][record version u64][02][content hash, 32 bytes]
//! ```
//!
//! A shared value lives once per collection under `tag 0x52 | workspace | collection id |
//! hash`, as `[reference count u64][codec u8][dictionary id u32][length u32][body]` (codec 0
//! = stored as is, 1 = zstd). The hash is HMAC-SHA-256 keyed with a random per-database key
//! (`meta/dedup_key`, a value, so encrypted with the rest), over the collection id and the
//! value bytes. Equal hashes are confirmed by comparing the bytes before a value is shared.
//!
//! Compression happens here, before the storage layer encrypts the stored form
//! (compress-then-encrypt, ADR 0003). Decompression never writes more than the length the
//! stored form declares, which is itself capped at [`MAX_UNPACKED_BYTES`]: damaged or hostile
//! bytes give `Corruption`, never a panic or an unbounded allocation.

use crate::{meta_key, read_u64, write_u64, Read, WriteTxn};
use driply_storage::KvRead;
use driply_types::{decode_envelope, encode_envelope, prefix_end, tag, validate_name, Error, KeyBuf, Result, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Arc, RwLock};

/// Feature-flag bit 3: the file has compressed or shared record values, or compression
/// settings (ADR 0014).
pub const FEATURE_COMPRESSION: u64 = 1 << 3;
/// Envelope schema of a packed (compressed or shared) record value.
pub const SCHEMA_PACKED: u16 = 2;
/// Largest value that is compressed or shared. Larger values are stored as they are; the
/// decoder refuses to produce more than this whatever the stored form claims.
pub const MAX_UNPACKED_BYTES: usize = 64 << 20;
/// Largest dictionary [`crate::Db::train_dictionary`] makes.
pub const MAX_DICTIONARY_BYTES: usize = 1 << 20;
/// Smallest value that may be shared: below it the reference costs about as much as it saves.
pub const MIN_SHARE_BYTES: usize = 256;

const KIND_INLINE: u8 = 1;
const KIND_SHARED: u8 = 2;
const CODEC_RAW: u8 = 0;
const CODEC_ZSTD: u8 = 1;
const HEADER: usize = 10;
const HASH: usize = 32;

/// How a collection's record values are stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Compression {
    /// zstd level, 1 (fastest) to 19 (smallest). Default 3.
    pub level: i32,
    /// Values whose encoding is shorter than this are stored as they are. Default 64.
    pub min_bytes: usize,
    /// Dictionary made by [`crate::Db::train_dictionary`] for this collection, if any.
    pub dictionary: Option<u32>,
    /// Values at least this long are stored once per collection and shared by every record
    /// holding the same bytes. `None` (the default) turns sharing off. At least
    /// [`MIN_SHARE_BYTES`].
    pub share_min_bytes: Option<usize>,
}

impl Default for Compression {
    fn default() -> Self {
        Compression { level: 3, min_bytes: 64, dictionary: None, share_min_bytes: None }
    }
}

impl Compression {
    fn encode(&self) -> Vec<u8> {
        let mut v = vec![1u8];
        v.extend_from_slice(&self.level.to_be_bytes());
        v.extend_from_slice(&(self.min_bytes.min(u32::MAX as usize) as u32).to_be_bytes());
        v.extend_from_slice(&self.dictionary.unwrap_or(0).to_be_bytes());
        v.extend_from_slice(&(self.share_min_bytes.unwrap_or(0).min(u32::MAX as usize) as u32).to_be_bytes());
        v
    }

    fn decode(b: &[u8]) -> Result<Compression> {
        if b.len() != 17 || b[0] != 1 {
            return Err(Error::corrupt("compression settings are damaged or from a newer build"));
        }
        let u = |i: usize| u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]]);
        Ok(Compression {
            level: u(1) as i32,
            min_bytes: u(5) as usize,
            dictionary: Some(u(9)).filter(|d| *d != 0),
            share_min_bytes: Some(u(13) as usize).filter(|n| *n != 0),
        })
    }
}

/// How the records of one collection are stored, from [`crate::Db::compression_stats`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompressionStats {
    pub records: u64,
    /// Records stored as they are (schema 1).
    pub plain: u64,
    /// Records compressed in place.
    pub compressed: u64,
    /// Records that point at a shared value.
    pub shared_refs: u64,
    /// Bytes of the records' encoded values, before compression.
    pub value_bytes: u64,
    /// Bytes stored for the records themselves (references count 32 bytes plus header).
    pub stored_bytes: u64,
    /// Shared values of this collection, and the bytes they take.
    pub shared_values: u64,
    pub shared_bytes: u64,
    /// Dictionaries kept for this collection.
    pub dictionaries: Vec<u32>,
}

/// What [`crate::Db::recompress`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RewriteReport {
    pub records: u64,
    /// Records whose stored form changed.
    pub rewritten: u64,
    /// Net change in stored bytes (negative = smaller).
    pub bytes_delta: i64,
}

pub(crate) fn settings_key(ws: u64, cid: u32) -> Vec<u8> {
    KeyBuf::new(tag::COMPRESSION, ws).u32(cid).build()
}

pub(crate) fn dictionary_key(ws: u64, cid: u32, id: u32) -> Vec<u8> {
    KeyBuf::new(tag::DICTIONARY, ws).u32(cid).u32(id).build()
}

fn shared_key(ws: u64, cid: u32, hash: &[u8]) -> Vec<u8> {
    KeyBuf::new(tag::SHARED_VALUE, ws).u32(cid).tail(hash).build()
}

// ---------------------------------------------------------------------------
// Dictionaries and their cache
// ---------------------------------------------------------------------------

/// A dictionary as read from the file, with the prepared zstd forms made on first use.
#[doc(hidden)]
pub struct Dict {
    #[cfg_attr(not(feature = "compression"), allow(dead_code))]
    bytes: Vec<u8>,
    #[cfg(feature = "compression")]
    ddict: std::sync::OnceLock<Option<zstd::zstd_safe::DDict<'static>>>,
    #[cfg(feature = "compression")]
    cdicts: std::sync::Mutex<HashMap<i32, Arc<zstd::zstd_safe::CDict<'static>>>>,
}

impl Dict {
    fn new(bytes: Vec<u8>) -> Dict {
        Dict {
            bytes,
            #[cfg(feature = "compression")]
            ddict: Default::default(),
            #[cfg(feature = "compression")]
            cdicts: Default::default(),
        }
    }
}

/// Dictionaries read by committed snapshots, shared by every reader of one `Db`.
///
/// A dictionary never changes once written and its id is never reused (the counter only
/// grows), so a cached entry cannot become wrong. Write transactions only read from it:
/// a dictionary they made themselves is not committed yet, and if they roll back, its id
/// will be given to another one.
#[doc(hidden)]
#[derive(Default)]
pub struct CodecCache(RwLock<HashMap<(u32, u32), Arc<Dict>>>);

impl CodecCache {
    const MAX_ENTRIES: usize = 256;

    pub(crate) fn get(&self, key: (u32, u32)) -> Option<Arc<Dict>> {
        self.0.read().ok()?.get(&key).cloned()
    }

    pub(crate) fn remember(&self, key: (u32, u32), d: Arc<Dict>) {
        if let Ok(mut map) = self.0.write() {
            if map.len() < Self::MAX_ENTRIES {
                map.insert(key, d);
            }
        }
    }
}

fn load_dict<R: Read + ?Sized>(r: &R, cid: u32, id: u32) -> Result<Arc<Dict>> {
    if let Some(d) = r.dict_lookup(cid, id) {
        return Ok(d);
    }
    let bytes = r
        .kv()
        .get(&dictionary_key(r.workspace(), cid, id))?
        .ok_or_else(|| Error::corrupt(format!("compression dictionary {id} is missing")))?;
    let d = Arc::new(Dict::new(bytes));
    r.dict_remember(cid, id, d.clone());
    Ok(d)
}

// ---------------------------------------------------------------------------
// zstd
// ---------------------------------------------------------------------------

#[cfg(feature = "compression")]
mod codec {
    use super::{Dict, MAX_UNPACKED_BYTES};
    use driply_types::{Error, Result};
    use std::cell::RefCell;
    use std::sync::Arc;
    use zstd::zstd_safe::{CCtx, CDict, DCtx, DDict};

    thread_local! {
        static CCTX: RefCell<Option<CCtx<'static>>> = const { RefCell::new(None) };
        static DCTX: RefCell<Option<DCtx<'static>>> = const { RefCell::new(None) };
    }

    fn zstd_error(what: &str, code: usize) -> Error {
        Error::corrupt(format!("{what}: {}", zstd::zstd_safe::get_error_name(code)))
    }

    pub(super) fn compress(level: i32, dict: Option<&Dict>, src: &[u8]) -> Result<Vec<u8>> {
        let cdict = match dict {
            None => None,
            Some(d) => Some(cdict(d, level)?),
        };
        let mut out = Vec::with_capacity(zstd::zstd_safe::compress_bound(src.len()));
        CCTX.with(|c| {
            let mut c = c.borrow_mut();
            if c.is_none() {
                *c = Some(CCtx::try_create().ok_or_else(|| Error::Io("zstd could not allocate a context".into()))?);
            }
            let cctx = c.as_mut().expect("just created");
            let res = match &cdict {
                None => cctx.compress(&mut out, src, level),
                Some(cd) => cctx.compress_using_cdict(&mut out, src, cd),
            };
            res.map_err(|code| Error::Io(format!("zstd compression failed: {}", zstd::zstd_safe::get_error_name(code))))
        })?;
        Ok(out)
    }

    fn cdict(d: &Dict, level: i32) -> Result<Arc<CDict<'static>>> {
        let mut map = d.cdicts.lock().map_err(|_| Error::Io("dictionary lock poisoned".into()))?;
        if let Some(c) = map.get(&level) {
            return Ok(c.clone());
        }
        let c = Arc::new(
            CDict::try_create(&d.bytes, level).ok_or_else(|| Error::corrupt("compression dictionary is not usable"))?,
        );
        map.insert(level, c.clone());
        Ok(c)
    }

    /// Decompress exactly `len` bytes. Anything else is `Corruption`.
    pub(super) fn decompress(frame: &[u8], len: usize, dict: Option<&Dict>) -> Result<Vec<u8>> {
        if len > MAX_UNPACKED_BYTES {
            return Err(Error::corrupt(format!("compressed value claims {len} bytes, more than the limit")));
        }
        let ddict: Option<&DDict<'static>> = match dict {
            None => None,
            Some(d) => Some(
                d.ddict
                    .get_or_init(|| DDict::try_create(&d.bytes))
                    .as_ref()
                    .ok_or_else(|| Error::corrupt("compression dictionary is not usable"))?,
            ),
        };
        // Frames written here always carry their length. One that does not, or claims
        // another, is refused before any output buffer is allocated.
        match zstd::zstd_safe::get_frame_content_size(frame) {
            Ok(Some(n)) if n == len as u64 => {}
            _ => return Err(Error::corrupt("compressed value does not declare the length it should")),
        }
        // The output buffer is the only memory the call may write: zstd stops with an
        // error when a frame would produce more than `len` bytes.
        let mut out = Vec::with_capacity(len);
        DCTX.with(|c| {
            let mut c = c.borrow_mut();
            if c.is_none() {
                *c = Some(DCtx::try_create().ok_or_else(|| Error::Io("zstd could not allocate a context".into()))?);
            }
            let dctx = c.as_mut().expect("just created");
            let res = match ddict {
                None => dctx.decompress(&mut out, frame),
                Some(dd) => dctx.decompress_using_ddict(&mut out, frame, dd),
            };
            res.map_err(|code| zstd_error("compressed value is damaged", code))
        })?;
        if out.len() != len {
            return Err(Error::corrupt("compressed value does not have the length it declares"));
        }
        Ok(out)
    }

    pub(super) fn train(samples: &[Vec<u8>], max_bytes: usize) -> Result<Vec<u8>> {
        zstd::dict::from_samples(samples, max_bytes)
            .map_err(|e| Error::invalid(format!("could not train a dictionary from these records: {e}")))
    }
}

#[cfg(not(feature = "compression"))]
mod codec {
    use super::Dict;
    use driply_types::{Error, Result};

    fn missing() -> Error {
        Error::invalid("this build has no compression support (cargo feature `compression` of driply-core)")
    }
    pub(super) fn compress(_: i32, _: Option<&Dict>, _: &[u8]) -> Result<Vec<u8>> {
        Err(missing())
    }
    pub(super) fn decompress(_: &[u8], _: usize, _: Option<&Dict>) -> Result<Vec<u8>> {
        Err(missing())
    }
    pub(super) fn train(_: &[Vec<u8>], _: usize) -> Result<Vec<u8>> {
        Err(missing())
    }
}

/// Whether this build can read and write compressed values.
pub const COMPRESSION_SUPPORTED: bool = cfg!(feature = "compression");

#[cfg(feature = "compression")]
fn content_hash(key: &[u8], cid: u32, value: &[u8]) -> Result<[u8; HASH]> {
    use hmac::{KeyInit, Mac};
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(key).map_err(|_| Error::corrupt("bad dedup key"))?;
    mac.update(&cid.to_be_bytes());
    mac.update(value);
    Ok(mac.finalize().into_bytes().into())
}

#[cfg(not(feature = "compression"))]
fn content_hash(_: &[u8], _: u32, _: &[u8]) -> Result<[u8; HASH]> {
    Err(Error::invalid("this build has no compression support (cargo feature `compression` of driply-core)"))
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// The record version, from the header only.
pub(crate) fn stored_version(stored: &[u8]) -> Result<u64> {
    if stored.len() >= HEADER && u16::from_be_bytes([stored[0], stored[1]]) == SCHEMA_PACKED {
        return Ok(u64::from_be_bytes(stored[2..10].try_into().expect("8 bytes")));
    }
    Ok(decode_envelope(stored)?.0)
}

/// The content hash a stored record points at, if it is a shared one.
fn shared_ref(stored: &[u8]) -> Option<&[u8]> {
    (stored.len() == HEADER + 1 + HASH
        && u16::from_be_bytes([stored[0], stored[1]]) == SCHEMA_PACKED
        && stored[HEADER] == KIND_SHARED)
        .then(|| &stored[HEADER + 1..])
}

fn u32_at(b: &[u8], i: usize) -> Result<u32> {
    b.get(i..i + 4)
        .map(|s| u32::from_be_bytes(s.try_into().expect("4 bytes")))
        .ok_or_else(|| Error::corrupt("compressed value is truncated"))
}

/// `[codec][dictionary][length][body]` back to the value bytes.
fn unpack_body<R: Read + ?Sized>(r: &R, cid: u32, b: &[u8]) -> Result<Vec<u8>> {
    let codec = *b.first().ok_or_else(|| Error::corrupt("compressed value is truncated"))?;
    unpack_parts(r, cid, codec, &b[1..])
}

/// `[dictionary u32][length u32][body]` under `codec` back to the value bytes.
fn unpack_parts<R: Read + ?Sized>(r: &R, cid: u32, codec: u8, b: &[u8]) -> Result<Vec<u8>> {
    let dict_id = u32_at(b, 0)?;
    let len = u32_at(b, 4)? as usize;
    let body = &b[8..];
    match codec {
        CODEC_RAW if body.len() == len => Ok(body.to_vec()),
        CODEC_RAW => Err(Error::corrupt("shared value does not have the length it declares")),
        CODEC_ZSTD => {
            let dict = if dict_id == 0 { None } else { Some(load_dict(r, cid, dict_id)?) };
            codec::decompress(body, len, dict.as_deref())
        }
        other => Err(Error::corrupt(format!("unknown value codec {other}"))),
    }
}

/// A stored record value back to `(record version, encoded Value)`.
pub(crate) fn unpack<'s, R: Read + ?Sized>(r: &R, cid: u32, stored: &'s [u8]) -> Result<(u64, Cow<'s, [u8]>)> {
    if stored.len() < HEADER || u16::from_be_bytes([stored[0], stored[1]]) != SCHEMA_PACKED {
        let (v, p) = decode_envelope(stored)?;
        return Ok((v, Cow::Borrowed(p)));
    }
    let version = u64::from_be_bytes(stored[2..10].try_into().expect("8 bytes"));
    let rest = &stored[HEADER..];
    match rest.first() {
        Some(&KIND_INLINE) => Ok((version, Cow::Owned(unpack_parts(r, cid, CODEC_ZSTD, &rest[1..])?))),
        Some(&KIND_SHARED) if rest.len() == 1 + HASH => {
            let key = shared_key(r.workspace(), cid, &rest[1..]);
            let held = r.kv().get(&key)?.ok_or_else(|| Error::corrupt("shared value is missing"))?;
            if held.len() < 8 {
                return Err(Error::corrupt("shared value is truncated"));
            }
            Ok((version, Cow::Owned(unpack_body(r, cid, &held[8..])?)))
        }
        _ => Err(Error::corrupt("compressed record has an unknown form")),
    }
}

/// A stored record value back to a `Value`.
pub(crate) fn stored_value<R: Read + ?Sized>(r: &R, cid: u32, stored: &[u8]) -> Result<Value> {
    Value::decode(&unpack(r, cid, stored)?.1)
}

/// The settings of collection `cid`, if any.
pub(crate) fn load_settings(kv: &dyn KvRead, ws: u64, cid: u32) -> Result<Option<Compression>> {
    kv.get(&settings_key(ws, cid))?.map(|b| Compression::decode(&b)).transpose()
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// A shared value changed by one operation: its key, its stored length before, its value after.
type SharedChange = (Vec<u8>, Option<usize>, Option<Vec<u8>>);

/// A stored form to write, and the shared values that change with it. Nothing is written
/// until [`WriteTxn::apply_packed`], so the quota can be checked first.
pub(crate) struct Packed {
    pub(crate) stored: Vec<u8>,
    /// Shared value key -> (length before this operation, value after it).
    shared: Vec<SharedChange>,
}

impl Packed {
    /// Bytes added and removed by the shared values, for the quota.
    pub(crate) fn shared_delta(&self) -> (usize, usize) {
        let (mut added, mut removed) = (0, 0);
        for (k, before, after) in &self.shared {
            removed += before.map_or(0, |n| n + k.len());
            added += after.as_ref().map_or(0, |v| v.len() + k.len());
        }
        (added, removed)
    }
}

impl WriteTxn<'_> {
    /// Settings of collection `cid`, read once per transaction. No read at all while the
    /// file has never used compression.
    pub(crate) fn compression_settings(&mut self, cid: u32) -> Result<Option<Rc<Compression>>> {
        if let Some(s) = self.compression.get(&cid) {
            return Ok(s.clone());
        }
        let on = self.feature_flags()? & FEATURE_COMPRESSION != 0;
        let s = if on { load_settings(&*self.kv, self.ws, cid)?.map(Rc::new) } else { None };
        self.compression.insert(cid, s.clone());
        Ok(s)
    }

    fn dedup_key(&mut self) -> Result<Vec<u8>> {
        let key = meta_key("dedup_key");
        if let Some(k) = self.kv.get(&key)? {
            return Ok(k);
        }
        let k = driply_storage::random::<32>()?.to_vec();
        self.kv.put(&key, &k)?;
        Ok(k)
    }

    /// The stored form of `payload` at `version` in collection `cid`, replacing `old`.
    /// `settings: None` stores it as it is.
    pub(crate) fn pack_record(
        &mut self,
        cid: u32,
        version: u64,
        payload: &[u8],
        old: Option<&[u8]>,
        settings: Option<&Compression>,
    ) -> Result<Packed> {
        let mut shared: Vec<SharedChange> = Vec::new();
        let stored = match settings {
            Some(s) if payload.len() >= s.min_bytes && payload.len() <= MAX_UNPACKED_BYTES => {
                let dict = match s.dictionary {
                    Some(id) => Some(load_dict(self, cid, id)?),
                    None => None,
                };
                let share = s.share_min_bytes.is_some_and(|m| payload.len() >= m);
                let dict_ref = dict.as_deref().map(|d| (s.dictionary.unwrap_or(0), d));
                match share.then(|| self.share(cid, payload, s.level, dict_ref, &mut shared)).transpose()? {
                    Some(Some(hash)) => {
                        let mut out = header(version);
                        out.push(KIND_SHARED);
                        out.extend_from_slice(&hash);
                        out
                    }
                    _ => {
                        let frame = codec::compress(s.level, dict.as_deref(), payload)?;
                        if 9 + frame.len() < payload.len() {
                            let mut out = header(version);
                            out.push(KIND_INLINE);
                            out.extend_from_slice(&s.dictionary.unwrap_or(0).to_be_bytes());
                            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                            out.extend_from_slice(&frame);
                            out
                        } else {
                            encode_envelope(version, payload)
                        }
                    }
                }
            }
            _ => encode_envelope(version, payload),
        };
        if let Some(hash) = old.and_then(shared_ref) {
            self.release(cid, hash, &mut shared)?;
        }
        Ok(Packed { stored, shared })
    }

    /// The current state of shared value `key`: from this operation's pending changes, or
    /// from the file.
    fn shared_state(&self, key: &[u8], pending: &mut Vec<SharedChange>) -> Result<usize> {
        if let Some(i) = pending.iter().position(|(k, _, _)| k == key) {
            return Ok(i);
        }
        let held = self.kv.get(key)?;
        pending.push((key.to_vec(), held.as_ref().map(|h| h.len()), held));
        Ok(pending.len() - 1)
    }

    /// Point at a shared copy of `payload`, making it if needed. `None` if a value with the
    /// same hash holds different bytes (then the caller stores it inline).
    fn share(
        &mut self,
        cid: u32,
        payload: &[u8],
        level: i32,
        dict: Option<(u32, &Dict)>,
        pending: &mut Vec<SharedChange>,
    ) -> Result<Option<[u8; HASH]>> {
        let dk = self.dedup_key()?;
        let hash = content_hash(&dk, cid, payload)?;
        let key = shared_key(self.ws, cid, &hash);
        let i = self.shared_state(&key, pending)?;
        match pending[i].2.take() {
            Some(held) => {
                if held.len() < 8 {
                    return Err(Error::corrupt("shared value is truncated"));
                }
                // Verify the bytes, not just the hash (DRIP-014).
                if unpack_body(self, cid, &held[8..])? != payload {
                    pending[i].2 = Some(held);
                    return Ok(None);
                }
                let refs = u64::from_be_bytes(held[..8].try_into().expect("8 bytes"));
                let refs = refs.checked_add(1).ok_or_else(|| Error::corrupt("shared value reference count"))?;
                let mut next = held;
                next[..8].copy_from_slice(&refs.to_be_bytes());
                pending[i].2 = Some(next);
            }
            None => {
                let frame = codec::compress(level, dict.map(|d| d.1), payload)?;
                let mut v = 1u64.to_be_bytes().to_vec();
                if frame.len() < payload.len() {
                    v.push(CODEC_ZSTD);
                    v.extend_from_slice(&dict.map_or(0, |d| d.0).to_be_bytes());
                    v.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    v.extend_from_slice(&frame);
                } else {
                    v.push(CODEC_RAW);
                    v.extend_from_slice(&0u32.to_be_bytes());
                    v.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    v.extend_from_slice(payload);
                }
                pending[i].2 = Some(v);
            }
        }
        Ok(Some(hash))
    }

    /// Drop one reference to shared value `hash`; it goes when none is left.
    fn release(
        &mut self,
        cid: u32,
        hash: &[u8],
        pending: &mut Vec<SharedChange>,
    ) -> Result<()> {
        let key = shared_key(self.ws, cid, hash);
        let i = self.shared_state(&key, pending)?;
        let held = pending[i].2.take().ok_or_else(|| Error::corrupt("record points at a missing shared value"))?;
        if held.len() < 8 {
            return Err(Error::corrupt("shared value is truncated"));
        }
        let refs = u64::from_be_bytes(held[..8].try_into().expect("8 bytes"));
        if refs > 1 {
            let mut next = held;
            next[..8].copy_from_slice(&(refs - 1).to_be_bytes());
            pending[i].2 = Some(next);
        }
        Ok(())
    }

    /// Write the shared values a [`Packed`] changes (the record itself is the caller's).
    pub(crate) fn apply_packed_shared(&mut self, packed: &Packed) -> Result<()> {
        for (k, before, after) in &packed.shared {
            match after {
                Some(v) => self.kv.put(k, v)?,
                None if before.is_some() => {
                    self.kv.delete(k)?;
                }
                None => {}
            }
        }
        Ok(())
    }

    /// What deleting a record stored as `old` does to the shared values.
    pub(crate) fn release_record(&mut self, cid: u32, old: &[u8]) -> Result<Packed> {
        let mut shared = Vec::new();
        if let Some(hash) = shared_ref(old) {
            self.release(cid, hash, &mut shared)?;
        }
        Ok(Packed { stored: Vec::new(), shared })
    }

    fn set_compression_flag(&mut self) -> Result<()> {
        let flags = self.feature_flags()?;
        if flags & FEATURE_COMPRESSION == 0 {
            if !COMPRESSION_SUPPORTED {
                return Err(Error::invalid(
                    "this build has no compression support (cargo feature `compression` of driply-core)",
                ));
            }
            write_u64(&mut *self.kv, &meta_key("feature_flags"), flags | FEATURE_COMPRESSION)?;
            self.flags = Some(flags | FEATURE_COMPRESSION);
        }
        Ok(())
    }

    /// Store new record values of `collection` compressed (and, if asked, shared), or with
    /// `None` stop doing so. Records already stored keep their form until they are written
    /// again or [`crate::Db::recompress`] rewrites them. Turning it on sets feature flag bit 3:
    /// builds that do not know it refuse the file from then on (ADR 0014).
    pub fn set_compression(&mut self, collection: &str, settings: Option<Compression>) -> Result<()> {
        validate_name("collection", collection)?;
        match settings {
            None => {
                let Some(cid) = self.lookup_name(tag::COLLECTION_NAME, collection)? else {
                    return Ok(());
                };
                self.kv.delete(&settings_key(self.ws, cid))?;
                self.compression.insert(cid, None);
            }
            Some(s) => {
                if !(1..=19).contains(&s.level) {
                    return Err(Error::invalid("compression level must be 1 to 19"));
                }
                if s.share_min_bytes.is_some_and(|n| n < MIN_SHARE_BYTES) {
                    return Err(Error::invalid(format!("share_min_bytes must be at least {MIN_SHARE_BYTES}")));
                }
                if s.min_bytes > u32::MAX as usize || s.share_min_bytes.is_some_and(|n| n > u32::MAX as usize) {
                    return Err(Error::invalid("size thresholds must fit in 32 bits"));
                }
                self.set_compression_flag()?;
                let cid = self.ensure_name(tag::COLLECTION_NAME, "collection", collection)?;
                if let Some(id) = s.dictionary {
                    if self.kv.get(&dictionary_key(self.ws, cid, id))?.is_none() {
                        return Err(Error::invalid(format!("collection {collection} has no dictionary {id}")));
                    }
                }
                self.kv.put(&settings_key(self.ws, cid), &s.encode())?;
                self.compression.insert(cid, Some(Rc::new(s)));
            }
        }
        Ok(())
    }

    /// Store a trained dictionary for `cid`; returns its id.
    pub(crate) fn add_dictionary(&mut self, cid: u32, bytes: &[u8]) -> Result<u32> {
        self.set_compression_flag()?;
        let id = u32::try_from(self.bump("next_dictionary_id")?)
            .map_err(|_| Error::QuotaExhausted("dictionary id space exhausted".into()))?;
        self.kv.put(&dictionary_key(self.ws, cid, id), bytes)?;
        Ok(id)
    }

    /// Rewrite the stored form of one record with the collection's current settings
    /// (`plain` forces the uncompressed form). The value, version, indexes and change feed
    /// are untouched. Returns the change in stored bytes, `None` if nothing changed.
    pub(crate) fn rewrite_record(&mut self, cid: u32, key: &[u8], plain: bool) -> Result<Option<i64>> {
        let Some(old) = self.kv.get(key)? else { return Ok(None) };
        let settings = if plain { None } else { self.compression_settings(cid)? };
        let (version, payload) = unpack(self, cid, &old)?;
        let payload = payload.into_owned();
        let packed = self.pack_record(cid, version, &payload, Some(&old), settings.as_deref())?;
        if packed.stored == old {
            return Ok(None);
        }
        let (sa, sr) = packed.shared_delta();
        self.account(key.len() + packed.stored.len() + sa, key.len() + old.len() + sr)?;
        self.kv.put(key, &packed.stored)?;
        self.apply_packed_shared(&packed)?;
        Ok(Some((packed.stored.len() + sa) as i64 - (old.len() + sr) as i64))
    }
}

/// Train a zstd dictionary from records' encoded values.
pub(crate) fn train(samples: &[Vec<u8>], max_bytes: usize) -> Result<Vec<u8>> {
    codec::train(samples, max_bytes.clamp(1024, MAX_DICTIONARY_BYTES))
}

fn header(version: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&SCHEMA_PACKED.to_be_bytes());
    out.extend_from_slice(&version.to_be_bytes());
    out
}

/// Statistics of how collection `cid`'s records are stored.
pub(crate) fn stats<R: Read + ?Sized>(r: &R, cid: u32) -> Result<CompressionStats> {
    let ws = r.workspace();
    let mut s = CompressionStats::default();
    let prefix = KeyBuf::new(tag::RECORD, ws).u32(cid).build();
    let end = prefix_end(&prefix);
    let mut start = prefix.clone();
    loop {
        let page = r.kv().scan(&start, &end, 1000, false)?;
        for (_, stored) in &page {
            s.records += 1;
            s.stored_bytes += stored.len() as u64;
            let (_, payload) = unpack(r, cid, stored)?;
            s.value_bytes += payload.len() as u64;
            if shared_ref(stored).is_some() {
                s.shared_refs += 1;
            } else if stored.len() >= 2 && u16::from_be_bytes([stored[0], stored[1]]) == SCHEMA_PACKED {
                s.compressed += 1;
            } else {
                s.plain += 1;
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
    let prefix = KeyBuf::new(tag::SHARED_VALUE, ws).u32(cid).build();
    let end = prefix_end(&prefix);
    let mut start = prefix.clone();
    loop {
        let page = r.kv().scan(&start, &end, 1000, false)?;
        for (k, v) in &page {
            s.shared_values += 1;
            s.shared_bytes += (k.len() + v.len()) as u64;
        }
        match page.last() {
            Some((k, _)) if page.len() == 1000 => {
                start = k.clone();
                start.push(0);
            }
            _ => break,
        }
    }
    s.dictionaries = dictionary_ids(r.kv(), ws, cid)?;
    Ok(s)
}

pub(crate) fn dictionary_ids(kv: &dyn KvRead, ws: u64, cid: u32) -> Result<Vec<u32>> {
    let prefix = KeyBuf::new(tag::DICTIONARY, ws).u32(cid).build();
    kv.scan(&prefix, &prefix_end(&prefix), crate::MAX_SCAN_LIMIT, false)?
        .into_iter()
        .map(|(k, _)| u32_at(&k, prefix.len()))
        .collect()
}

/// The dictionary ids the stored forms of collection `cid` refer to.
pub(crate) fn dictionaries_in_use(kv: &dyn KvRead, ws: u64, cid: u32) -> Result<Vec<u32>> {
    let mut used = std::collections::BTreeSet::new();
    if let Some(s) = load_settings(kv, ws, cid)? {
        used.extend(s.dictionary);
    }
    for t in [tag::RECORD, tag::SHARED_VALUE] {
        let prefix = KeyBuf::new(t, ws).u32(cid).build();
        let end = prefix_end(&prefix);
        let mut start = prefix.clone();
        loop {
            let page = kv.scan(&start, &end, 1000, false)?;
            for (_, v) in &page {
                let dict = if t == tag::RECORD {
                    (v.len() >= HEADER + 5
                        && u16::from_be_bytes([v[0], v[1]]) == SCHEMA_PACKED
                        && v[HEADER] == KIND_INLINE)
                        .then(|| u32_at(v, HEADER + 1))
                } else {
                    (v.len() >= 17 && v[8] == CODEC_ZSTD).then(|| u32_at(v, 9))
                };
                if let Some(d) = dict {
                    used.insert(d?);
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
    }
    used.remove(&0);
    Ok(used.into_iter().collect())
}

/// Whether the file has the compression bit.
pub(crate) fn flag_set(kv: &dyn KvRead) -> Result<bool> {
    Ok(read_u64(kv, &meta_key("feature_flags"))?.unwrap_or(0) & FEATURE_COMPRESSION != 0)
}

#[cfg(all(test, feature = "compression"))]
mod tests {
    use super::*;

    #[test]
    fn settings_round_trip_and_are_frozen() {
        let s = Compression { level: 7, min_bytes: 100, dictionary: Some(3), share_min_bytes: Some(4096) };
        let b = s.encode();
        assert_eq!(b, [1, 0, 0, 0, 7, 0, 0, 0, 100, 0, 0, 0, 3, 0, 0, 16, 0]);
        assert_eq!(Compression::decode(&b).unwrap(), s);
        assert_eq!(Compression::decode(&Compression::default().encode()).unwrap(), Compression::default());
        assert!(Compression::decode(&b[..16]).is_err());
    }

    #[test]
    fn decompress_refuses_more_than_declared_and_more_than_the_limit() {
        let data = vec![7u8; 100_000];
        let frame = codec::compress(3, None, &data).unwrap();
        assert!(frame.len() < 100);
        assert_eq!(codec::decompress(&frame, data.len(), None).unwrap(), data);
        // Declares less than the frame produces: refused, nothing written past the buffer.
        assert_eq!(codec::decompress(&frame, 1000, None).unwrap_err().code(), "corruption");
        // Declares more: refused (length mismatch).
        assert_eq!(codec::decompress(&frame, 100_001, None).unwrap_err().code(), "corruption");
        assert_eq!(codec::decompress(&frame, MAX_UNPACKED_BYTES + 1, None).unwrap_err().code(), "corruption");
        assert_eq!(codec::decompress(b"not zstd", 10, None).unwrap_err().code(), "corruption");
        assert_eq!(codec::decompress(&frame[..frame.len() - 1], data.len(), None).unwrap_err().code(), "corruption");
    }

    #[test]
    fn content_hash_depends_on_key_collection_and_bytes() {
        let a = content_hash(&[1; 32], 1, b"x").unwrap();
        assert_ne!(a, content_hash(&[2; 32], 1, b"x").unwrap());
        assert_ne!(a, content_hash(&[1; 32], 2, b"x").unwrap());
        assert_ne!(a, content_hash(&[1; 32], 1, b"y").unwrap());
        assert_eq!(a, content_hash(&[1; 32], 1, b"x").unwrap());
    }
}

// ---------------------------------------------------------------------------
// Database-level operations
// ---------------------------------------------------------------------------

impl crate::Db {
    /// Give the file's free space back (redb only; ADR 0014): pages move to the start of the
    /// file, partly filled ones are packed, and the file shrinks. Returns the file size
    /// before and after, or `None` where the engine has no compaction (SQLite, LMDB). Needs
    /// every [`crate::Snapshot`] of this handle to be closed (they are not waited for).
    ///
    /// Measured on 1,000,000 records of 128 bytes written in random key order: from 1.66 to
    /// 1.12 times the logical bytes (docs/bench/compression-1m.md). Leaves the pages full,
    /// so the next inserts split pages and write more until the tree settles again.
    pub fn compact(&mut self) -> Result<Option<(u64, u64)>> {
        self.readers.reap();
        let before = self.backend.disk_bytes()?;
        if !self.backend.compact()? {
            return Ok(None);
        }
        Ok(Some((before, self.backend.disk_bytes()?)))
    }

    /// See [`WriteTxn::set_compression`].
    pub fn set_compression(&self, collection: &str, settings: Option<Compression>) -> Result<()> {
        self.update(|t| t.set_compression(collection, settings))
    }

    /// Train a zstd dictionary from up to `samples` records of `collection` (their encoded
    /// values) and store it for that collection; returns its id, to put in
    /// [`Compression::dictionary`]. `max_bytes` caps its size (1 KiB to 1 MiB; zstd's usual
    /// choice is about 100 KiB).
    ///
    /// A dictionary holds pieces of the records it was trained on, verbatim, and outlives
    /// them: deleting a record does not remove its pieces from a dictionary. See
    /// [`crate::Db::drop_unused_dictionaries`] and ADR 0014.
    pub fn train_dictionary(&self, collection: &str, samples: usize, max_bytes: usize) -> Result<u32> {
        validate_name("collection", collection)?;
        let (cid, values) = {
            let r = self.read()?;
            let cid = r
                .lookup_name(tag::COLLECTION_NAME, collection)?
                .ok_or_else(|| Error::invalid(format!("collection {collection} does not exist")))?;
            let mut values = Vec::new();
            let prefix = KeyBuf::new(tag::RECORD, self.workspace).u32(cid).build();
            let end = prefix_end(&prefix);
            let mut start = prefix.clone();
            while values.len() < samples {
                let page = r.kv().scan(&start, &end, (samples - values.len()).min(1000), false)?;
                for (_, stored) in &page {
                    values.push(unpack(&r, cid, stored)?.1.into_owned());
                }
                match page.last() {
                    Some((k, _)) if !page.is_empty() => {
                        start = k.clone();
                        start.push(0);
                    }
                    _ => break,
                }
            }
            (cid, values)
        };
        let dict = train(&values, max_bytes)?;
        self.update(|t| t.add_dictionary(cid, &dict))
    }

    /// Rewrite every record of `collection` with its current settings (or uncompressed
    /// when it has none), `batch` records per commit. Values, versions, indexes and the
    /// change feed are not touched. Safe to interrupt and to run while others write.
    pub fn recompress(&self, collection: &str, batch: usize) -> Result<RewriteReport> {
        self.rewrite_collection(collection, batch, false)
    }

    fn rewrite_collection(&self, collection: &str, batch: usize, plain: bool) -> Result<RewriteReport> {
        validate_name("collection", collection)?;
        let mut report = RewriteReport::default();
        let Some(cid) = self.read()?.lookup_name(tag::COLLECTION_NAME, collection)? else {
            return Ok(report);
        };
        let prefix = KeyBuf::new(tag::RECORD, self.workspace).u32(cid).build();
        let end = prefix_end(&prefix);
        let mut start = prefix.clone();
        let batch = batch.clamp(1, crate::MAX_SCAN_LIMIT);
        loop {
            let done = self.update(|t| {
                let keys: Vec<Vec<u8>> = t.kv().scan(&start, &end, batch, false)?.into_iter().map(|(k, _)| k).collect();
                for k in &keys {
                    report.records += 1;
                    if let Some(d) = t.rewrite_record(cid, k, plain)? {
                        report.rewritten += 1;
                        report.bytes_delta += d;
                    }
                }
                Ok(match keys.last() {
                    Some(k) if keys.len() == batch => {
                        start = k.clone();
                        start.push(0);
                        false
                    }
                    _ => true,
                })
            })?;
            if done {
                return Ok(report);
            }
        }
    }

    /// Delete the dictionaries of `collection` that neither its settings nor any stored
    /// value uses. Returns their ids. Reads the whole collection. This is how the record
    /// pieces a dictionary holds are really removed: train a new one (or turn compression
    /// off), [`Db::recompress`], then call this.
    pub fn drop_unused_dictionaries(&self, collection: &str) -> Result<Vec<u32>> {
        validate_name("collection", collection)?;
        self.update(|t| {
            let Some(cid) = t.lookup_name(tag::COLLECTION_NAME, collection)? else {
                return Ok(Vec::new());
            };
            let used = dictionaries_in_use(t.kv(), t.ws, cid)?;
            let mut dropped = Vec::new();
            for id in dictionary_ids(t.kv(), t.ws, cid)? {
                if !used.contains(&id) {
                    t.kv.delete(&dictionary_key(t.ws, cid, id))?;
                    dropped.push(id);
                }
            }
            Ok(dropped)
        })
    }

    /// Turn compression off everywhere and give the file back to builds without it:
    /// remove every collection's settings, rewrite every packed record uncompressed
    /// (`batch` records per commit), delete dictionaries, shared values and the
    /// deduplication key, and clear feature flag bit 3. Safe to interrupt; call again to
    /// finish. Refused if someone turns compression on again meanwhile.
    pub fn remove_compression(&self, batch: usize) -> Result<RewriteReport> {
        if !flag_set(self.read()?.kv())? {
            return Ok(RewriteReport::default());
        }
        let collections = self.read()?.collections()?;
        self.update(|t| {
            for c in &collections {
                t.set_compression(c, None)?;
            }
            Ok(())
        })?;
        let mut report = RewriteReport::default();
        for c in &collections {
            let r = self.rewrite_collection(c, batch, true)?;
            report.records += r.records;
            report.rewritten += r.rewritten;
            report.bytes_delta += r.bytes_delta;
        }
        self.update(|t| {
            let ws = t.ws;
            let settings = KeyBuf::new(tag::COMPRESSION, ws).build();
            if !t.kv().scan(&settings, &prefix_end(&settings), 1, false)?.is_empty() {
                return Err(Error::conflict("compression was turned on again while it was being removed"));
            }
            if anything_packed_records(t.kv(), ws)? {
                return Err(Error::conflict("records were compressed again while compression was being removed"));
            }
            for t_ in [tag::DICTIONARY, tag::SHARED_VALUE] {
                let p = KeyBuf::new(t_, ws).build();
                loop {
                    let page = t.kv().scan(&p, &prefix_end(&p), 1000, false)?;
                    for (k, v) in &page {
                        if t_ == tag::SHARED_VALUE {
                            t.account(0, k.len() + v.len())?;
                        }
                        t.kv.delete(k)?;
                    }
                    if page.len() < 1000 {
                        break;
                    }
                }
            }
            t.kv.delete(&meta_key("dedup_key"))?;
            let flags = t.feature_flags()?;
            write_u64(&mut *t.kv, &meta_key("feature_flags"), flags & !FEATURE_COMPRESSION)?;
            t.flags = Some(flags & !FEATURE_COMPRESSION);
            Ok(())
        })?;
        Ok(report)
    }
}

/// Whether any record of the workspace is stored packed.
fn anything_packed_records(kv: &dyn KvRead, ws: u64) -> Result<bool> {
    let prefix = KeyBuf::new(tag::RECORD, ws).build();
    let end = prefix_end(&prefix);
    let mut start = prefix;
    loop {
        let page = kv.scan(&start, &end, 1000, false)?;
        if page.iter().any(|(_, v)| v.len() >= 2 && u16::from_be_bytes([v[0], v[1]]) == SCHEMA_PACKED) {
            return Ok(true);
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

/// Entry points for fuzzing the decoder of stored record values (`fuzz/fuzz_targets/
/// value_unpack.rs` and `tests/compression.rs`). Not part of the API.
#[doc(hidden)]
pub mod fuzzing {
    use super::*;

    /// A read view holding one shared value and one dictionary, under whatever key the
    /// stored form asks for.
    struct One<'a> {
        shared: Option<&'a [u8]>,
        dictionary: Option<&'a [u8]>,
    }

    impl KvRead for One<'_> {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            Ok(match key.first() {
                Some(&tag::SHARED_VALUE) => self.shared.map(<[u8]>::to_vec),
                Some(&tag::DICTIONARY) => self.dictionary.map(<[u8]>::to_vec),
                _ => None,
            })
        }
        fn scan(&self, _: &[u8], _: &[u8], _: usize, _: bool) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            Ok(Vec::new())
        }
    }

    impl Read for One<'_> {
        fn kv(&self) -> &dyn KvRead {
            self
        }
        fn workspace(&self) -> u64 {
            1
        }
    }

    /// Decode `stored` as a record value of a collection whose (only) shared value is
    /// `shared` and (only) dictionary is `dictionary`. Must return an error, never panic,
    /// for any input, and never allocate much more than [`MAX_UNPACKED_BYTES`].
    pub fn unpack(stored: &[u8], shared: Option<&[u8]>, dictionary: Option<&[u8]>) -> Result<(u64, Vec<u8>)> {
        let view = One { shared, dictionary };
        let (version, payload) = super::unpack(&view, 1, stored)?;
        Ok((version, payload.into_owned()))
    }

    /// Compress `payload` as a record value would be (inline form, version 1).
    pub fn pack(payload: &[u8], level: i32) -> Result<Vec<u8>> {
        let frame = codec::compress(level, None, payload)?;
        let mut out = header(1);
        out.push(KIND_INLINE);
        out.extend_from_slice(&0u32.to_be_bytes());
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&frame);
        Ok(out)
    }
}
