//! Wire forms: the cursor a device sends to ask for changes, and the signed bundle of changes.
//!
//! Bundle bytes:
//! `"DRIPSYNC"` · version (1) · header length (u32 BE) · header · body length (u32 BE) · body · signature (64)
//!
//! The header and the plaintext body use the project's value encoding. An encrypted body is a
//! 24-byte nonce followed by XChaCha20-Poly1305 ciphertext, with everything before the body as
//! associated data. The Ed25519 signature covers every byte before it.

use crate::ids::{DeviceId, ReplicaId, VersionVector};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use driply_core::{Error, Result, Value};
use ring::signature::{Ed25519KeyPair, UnparsedPublicKey, ED25519};
use std::collections::BTreeMap;

const MAGIC: &[u8; 8] = b"DRIPSYNC";
const CURSOR_MAGIC: &[u8; 8] = b"DRIPCURS";
pub(crate) const FORMAT: u8 = 1;
const SIG_LEN: usize = 64;
const NONCE_LEN: usize = 24;
/// Largest bundle accepted: 1 GiB. A bundle is held in memory whole.
pub const MAX_BUNDLE_BYTES: usize = 1 << 30;

/// What a device knows: sent to a peer so the peer can export what is missing.
/// Carries no secret; it does not need to be signed (a cursor that claims too much makes the
/// bundle built from it refused by its receiver, see `Applied::NotYet`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor {
    pub device: DeviceId,
    pub known: VersionVector,
}

impl Cursor {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut m = BTreeMap::new();
        m.insert("device".to_string(), Value::Bytes(self.device.0.to_vec()));
        m.insert("known".to_string(), self.known.to_value());
        let mut out = CURSOR_MAGIC.to_vec();
        out.push(FORMAT);
        out.extend(Value::Map(m).encode().expect("a cursor always encodes"));
        out
    }

    pub fn from_bytes(b: &[u8]) -> Result<Cursor> {
        if b.len() < 9 || &b[..8] != CURSOR_MAGIC || b[8] != FORMAT {
            return Err(Error::invalid("not a Driply sync cursor (or another format version)"));
        }
        let v = Value::decode(&b[9..])?;
        Ok(Cursor {
            device: DeviceId::from_slice(bytes(field(&v, "device")?)?)?,
            known: VersionVector::from_value(field(&v, "known")?)?,
        })
    }
}

/// One record's synchronised state in a bundle.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Entry {
    pub collection: String,
    pub id: String,
    /// `None`: deleted (a tombstone).
    pub value: Option<Value>,
    pub time: u64,
    pub writer: ReplicaId,
    pub context: VersionVector,
}

impl Entry {
    fn to_value(&self) -> Value {
        let mut m = BTreeMap::new();
        m.insert("c".to_string(), Value::Str(self.collection.clone()));
        m.insert("i".to_string(), Value::Str(self.id.clone()));
        m.insert("x".to_string(), Value::Bool(self.value.is_some()));
        m.insert("v".to_string(), self.value.clone().unwrap_or(Value::Null));
        m.insert("t".to_string(), Value::Int(self.time as i64));
        m.insert("w".to_string(), Value::Bytes(self.writer.0.to_vec()));
        m.insert("k".to_string(), self.context.to_value());
        Value::Map(m)
    }

    fn from_value(v: &Value) -> Result<Entry> {
        let exists = boolean(field(v, "x")?)?;
        Ok(Entry {
            collection: string(field(v, "c")?)?,
            id: string(field(v, "i")?)?,
            value: if exists { Some(field(v, "v")?.clone()) } else { None },
            time: int(field(v, "t")?)?,
            writer: ReplicaId::from_slice(bytes(field(v, "w")?)?)?,
            context: VersionVector::from_value(field(v, "k")?)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Header {
    pub sender: DeviceId,
    pub replica: ReplicaId,
    /// The sender replica's own counter when the bundle was made.
    pub counter: u64,
    /// Everything the sender knew.
    pub sender_known: VersionVector,
    pub recipient: Option<DeviceId>,
    /// What the bundle was made for: the recipient's knowledge as the sender believed it.
    pub cursor: VersionVector,
    /// Per replica, up to which counter this bundle is complete (at least `cursor`).
    pub claim: VersionVector,
    /// The sender had more for this cursor than it put in.
    pub more: bool,
    pub encrypted: bool,
    pub entries: u64,
}

impl Header {
    fn to_value(&self) -> Value {
        let mut m = BTreeMap::new();
        m.insert("sender".to_string(), Value::Bytes(self.sender.0.to_vec()));
        m.insert("replica".to_string(), Value::Bytes(self.replica.0.to_vec()));
        m.insert("counter".to_string(), Value::Int(self.counter as i64));
        m.insert("known".to_string(), self.sender_known.to_value());
        m.insert("to".to_string(), self.recipient.map_or(Value::Null, |d| Value::Bytes(d.0.to_vec())));
        m.insert("cursor".to_string(), self.cursor.to_value());
        m.insert("claim".to_string(), self.claim.to_value());
        m.insert("more".to_string(), Value::Bool(self.more));
        m.insert("enc".to_string(), Value::Bool(self.encrypted));
        m.insert("n".to_string(), Value::Int(self.entries as i64));
        Value::Map(m)
    }

    fn from_value(v: &Value) -> Result<Header> {
        Ok(Header {
            sender: DeviceId::from_slice(bytes(field(v, "sender")?)?)?,
            replica: ReplicaId::from_slice(bytes(field(v, "replica")?)?)?,
            counter: int(field(v, "counter")?)?,
            sender_known: VersionVector::from_value(field(v, "known")?)?,
            recipient: match field(v, "to")? {
                Value::Null => None,
                other => Some(DeviceId::from_slice(bytes(other)?)?),
            },
            cursor: VersionVector::from_value(field(v, "cursor")?)?,
            claim: VersionVector::from_value(field(v, "claim")?)?,
            more: boolean(field(v, "more")?)?,
            encrypted: boolean(field(v, "enc")?)?,
            entries: int(field(v, "n")?)?,
        })
    }
}

fn field<'a>(v: &'a Value, name: &str) -> Result<&'a Value> {
    let Value::Map(m) = v else { return Err(Error::corrupt("malformed sync data: not a map")) };
    m.get(name).ok_or_else(|| Error::corrupt(format!("malformed sync data: no {name:?}")))
}
fn bytes(v: &Value) -> Result<&[u8]> {
    match v {
        Value::Bytes(b) => Ok(b),
        _ => Err(Error::corrupt("malformed sync data: expected bytes")),
    }
}
fn string(v: &Value) -> Result<String> {
    match v {
        Value::Str(s) => Ok(s.clone()),
        _ => Err(Error::corrupt("malformed sync data: expected a string")),
    }
}
fn int(v: &Value) -> Result<u64> {
    match v {
        Value::Int(n) if *n >= 0 => Ok(*n as u64),
        _ => Err(Error::corrupt("malformed sync data: expected a non-negative integer")),
    }
}
fn boolean(v: &Value) -> Result<bool> {
    match v {
        Value::Bool(b) => Ok(*b),
        _ => Err(Error::corrupt("malformed sync data: expected a boolean")),
    }
}

fn cipher(key: &[u8; 32]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(&Key::from(*key))
}

pub(crate) fn random<const N: usize>() -> Result<[u8; N]> {
    use ring::rand::SecureRandom;
    let mut b = [0u8; N];
    ring::rand::SystemRandom::new()
        .fill(&mut b)
        .map_err(|_| Error::Io("operating system random source failed".into()))?;
    Ok(b)
}

/// Build and sign a bundle.
pub(crate) fn seal(
    header: &Header,
    entries: &[Entry],
    key: &Ed25519KeyPair,
    group_key: Option<&[u8; 32]>,
) -> Result<Vec<u8>> {
    let header_bytes = header.to_value().encode()?;
    let body = Value::List(entries.iter().map(Entry::to_value).collect()).encode()?;
    let mut out = MAGIC.to_vec();
    out.push(FORMAT);
    out.extend((header_bytes.len() as u32).to_be_bytes());
    out.extend(&header_bytes);
    let body = match (header.encrypted, group_key) {
        (false, _) => body,
        (true, Some(k)) => {
            let n = random::<NONCE_LEN>()?;
            let ct = cipher(k)
                .encrypt(&XNonce::from(n), Payload { msg: &body, aad: &out })
                .map_err(|_| Error::Io("could not encrypt a sync bundle".into()))?;
            let mut b = n.to_vec();
            b.extend(ct);
            b
        }
        (true, None) => return Err(Error::invalid("an encrypted bundle needs a group key")),
    };
    let body_len = u32::try_from(body.len()).map_err(|_| Error::QuotaExhausted("sync bundle too large".into()))?;
    out.extend(body_len.to_be_bytes());
    out.extend(&body);
    let sig = key.sign(&out);
    out.extend_from_slice(sig.as_ref());
    if out.len() > MAX_BUNDLE_BYTES {
        return Err(Error::QuotaExhausted("sync bundle too large: use a smaller max_entries".into()));
    }
    Ok(out)
}

/// A parsed bundle whose signature has not been checked yet.
pub(crate) struct Unverified<'a> {
    pub header: Header,
    signed: &'a [u8],
    signature: &'a [u8],
    aad: &'a [u8],
    body: &'a [u8],
}

pub(crate) fn parse(b: &[u8]) -> Result<Unverified<'_>> {
    let bad = |what: &str| Error::invalid(format!("not a valid Driply sync bundle: {what}"));
    if b.len() > MAX_BUNDLE_BYTES {
        return Err(bad("too large"));
    }
    if b.len() < 9 + 4 + 4 + SIG_LEN || &b[..8] != MAGIC {
        return Err(bad("bad magic or too short"));
    }
    if b[8] != FORMAT {
        return Err(bad(&format!("format version {} (this build reads {FORMAT})", b[8])));
    }
    let (signed, signature) = b.split_at(b.len() - SIG_LEN);
    let hlen = u32::from_be_bytes(signed[9..13].try_into().unwrap()) as usize;
    let hend = 13usize.checked_add(hlen).filter(|e| e + 4 <= signed.len()).ok_or_else(|| bad("bad header length"))?;
    let header_bytes = &signed[13..hend];
    let blen = u32::from_be_bytes(signed[hend..hend + 4].try_into().unwrap()) as usize;
    if hend + 4 + blen != signed.len() {
        return Err(bad("bad body length"));
    }
    let header =
        Header::from_value(&Value::decode(header_bytes).map_err(|_| bad("header"))?).map_err(|_| bad("header"))?;
    Ok(Unverified { header, signed, signature, aad: &signed[..hend], body: &signed[hend + 4..] })
}

impl Unverified<'_> {
    /// Check the signature against the sender's public key (the device id), then decrypt and
    /// decode the body.
    pub(crate) fn open(self, group_key: Option<&[u8; 32]>) -> Result<(Header, Vec<Entry>)> {
        UnparsedPublicKey::new(&ED25519, self.header.sender.0)
            .verify(self.signed, self.signature)
            .map_err(|_| Error::Unauthorized("sync bundle signature is not valid: it was changed or forged".into()))?;
        let plain;
        let body = if self.header.encrypted {
            let k = group_key
                .ok_or_else(|| Error::Unauthorized("the bundle is encrypted and no group key is set".into()))?;
            if self.body.len() < NONCE_LEN {
                return Err(Error::corrupt("encrypted sync bundle body too short"));
            }
            let n: [u8; NONCE_LEN] = self.body[..NONCE_LEN].try_into().unwrap();
            plain = cipher(k)
                .decrypt(&XNonce::from(n), Payload { msg: &self.body[NONCE_LEN..], aad: self.aad })
                .map_err(|_| Error::Unauthorized("the bundle cannot be decrypted with this group key".into()))?;
            &plain[..]
        } else {
            self.body
        };
        let Value::List(items) = Value::decode(body)? else {
            return Err(Error::corrupt("sync bundle body is not a list"));
        };
        if items.len() as u64 != self.header.entries {
            return Err(Error::corrupt("sync bundle entry count does not match its header"));
        }
        let entries = items.iter().map(Entry::from_value).collect::<Result<Vec<_>>>()?;
        Ok((self.header, entries))
    }
}
