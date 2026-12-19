//! Encryption at rest for every file a node writes: workspace and group databases, the
//! Raft log, snapshot files and backups.
//!
//! Nothing here is new cryptography. It is the machinery of ADR 0003, reused:
//!
//! - **Databases** (`ws-<id>.drip`, `group.drip`) are opened with
//!   [`driply_core::Options::encryption`], so `driply-storage`'s encryption layer seals
//!   every value exactly as for an embedded database.
//! - **The Raft log** (`raft.redb`) seals each stored entry, the vote and the purge marker
//!   with a [`DataKey`] (XChaCha20-Poly1305, random nonce, the storage key as authenticated
//!   data), as `driply-storage` does for values. The data key is created with the log and
//!   stored wrapped, exactly like a database's encryption header (`log_store.rs`).
//! - **Snapshot files and backups** are one byte stream, sealed in frames by
//!   [`SealingWriter`]: a wrapped-key header, then frames of at most 1 MiB, each sealed with
//!   the stream's own fresh data key under the frame's number as authenticated data. The
//!   last frame says it is the last, inside the ciphertext, so a truncated stream is refused
//!   as surely as an altered one.
//!
//! Every key-encryption key is derived from the cluster's server key file by purpose
//! ([`AtRest::from_master`]): one for databases, one for the Raft log, one for snapshots and
//! backups. Every node of a cluster holds the same key file (owner decision Q3), so a
//! snapshot built on one node installs on another as it is.
//!
//! What is still visible to someone holding the files, and why, is in
//! docs/server-design.md section 16 (S13): file sizes, the number of log entries, and, in
//! workspace files, what ADR 0003 leaves visible (names, IDs, sizes).

use driply_storage::{DataKey, Encryption};
use std::io::{self, Read, Write};
use std::sync::Arc;

/// First bytes of a sealed stream.
pub const SEALED_MAGIC: &[u8; 10] = b"DRIPSEAL1\n";
/// Plaintext bytes per sealed frame.
const FRAME: usize = 1024 * 1024;
/// A sealed frame is its plaintext plus the flag byte plus the seal overhead (41 bytes).
const MAX_SEALED_FRAME: usize = FRAME + 1 + 64;
const LAST: u8 = 1;
const MORE: u8 = 0;

/// The keys a node encrypts its files with, or none (tests that look at plaintext only).
#[derive(Clone)]
pub struct AtRest {
    keys: Option<Arc<Keys>>,
}

struct Keys {
    databases: Encryption,
    log: Encryption,
    snapshots: Encryption,
}

impl std::fmt::Debug for AtRest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.keys.is_some() { "AtRest(encrypted)" } else { "AtRest(plaintext)" })
    }
}

impl AtRest {
    /// Keys derived from the server key file's 32 bytes, one per purpose.
    pub fn from_master(master: &[u8]) -> AtRest {
        let key = |purpose: &str| Encryption::raw_key(crate::auth::derive(master, purpose));
        AtRest {
            keys: Some(Arc::new(Keys {
                databases: key("at-rest/databases"),
                log: key("at-rest/raft-log"),
                snapshots: key("at-rest/snapshots"),
            })),
        }
    }

    /// No encryption. Only for tests and tools that must see plaintext; a node started
    /// through [`crate::node::Node::start`] always encrypts.
    pub fn plaintext() -> AtRest {
        AtRest { keys: None }
    }

    pub fn is_encrypted(&self) -> bool {
        self.keys.is_some()
    }

    /// What workspace and group databases are opened with.
    pub fn databases(&self) -> Option<Encryption> {
        self.keys.as_ref().map(|k| k.databases.clone())
    }

    /// The key-encryption key of the Raft log.
    pub fn log(&self) -> Option<&Encryption> {
        self.keys.as_ref().map(|k| &k.log)
    }

    /// The key-encryption key of snapshot files and backups.
    pub fn snapshots(&self) -> Option<&Encryption> {
        self.keys.as_ref().map(|k| &k.snapshots)
    }
}

pub(crate) fn storage_err(e: driply_core::Error) -> io::Error {
    let kind = match &e {
        driply_core::Error::Unauthorized(_) => io::ErrorKind::PermissionDenied,
        driply_core::Error::Corruption(_) => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, e.to_string())
}

fn frame_key(purpose: &str, n: u64) -> Vec<u8> {
    let mut k = format!("driply-server/sealed-stream/v1/{purpose}/").into_bytes();
    k.extend_from_slice(&n.to_be_bytes());
    k
}

/// Writes a sealed stream into `inner`. Call [`SealingWriter::finish`]: a stream dropped
/// without it has no last frame and will be refused when read.
pub struct SealingWriter<W: Write> {
    inner: W,
    key: DataKey,
    purpose: String,
    frame: u64,
    buf: Vec<u8>,
}

impl<W: Write> SealingWriter<W> {
    /// Start a stream for `purpose` (bound into every frame) under a fresh data key.
    pub fn new(mut inner: W, kek: &Encryption, purpose: &str) -> io::Result<SealingWriter<W>> {
        let (key, header) = DataKey::create(kek).map_err(storage_err)?;
        inner.write_all(SEALED_MAGIC)?;
        inner.write_all(&(header.len() as u16).to_be_bytes())?;
        inner.write_all(&header)?;
        Ok(SealingWriter { inner, key, purpose: purpose.to_string(), frame: 0, buf: Vec::with_capacity(FRAME) })
    }

    fn emit(&mut self, flag: u8) -> io::Result<()> {
        let mut plain = Vec::with_capacity(self.buf.len() + 1);
        plain.push(flag);
        plain.append(&mut self.buf);
        let sealed = self.key.seal(&frame_key(&self.purpose, self.frame), &plain).map_err(storage_err)?;
        self.frame += 1;
        self.inner.write_all(&(sealed.len() as u32).to_be_bytes())?;
        self.inner.write_all(&sealed)
    }

    /// Write the last frame and hand back the inner writer (not yet synced).
    pub fn finish(mut self) -> io::Result<W> {
        self.emit(LAST)?;
        Ok(self.inner)
    }
}

impl<W: Write> Write for SealingWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let room = FRAME - self.buf.len();
        let n = data.len().min(room);
        self.buf.extend_from_slice(&data[..n]);
        if self.buf.len() == FRAME {
            self.emit(MORE)?;
        }
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Reads the plaintext of a sealed stream. Any altered, reordered, moved, truncated or
/// extended frame is an error; nothing is returned past a frame that does not open.
pub struct SealedReader<R: Read> {
    inner: R,
    key: DataKey,
    purpose: String,
    frame: u64,
    plain: Vec<u8>,
    pos: usize,
    done: bool,
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

impl<R: Read> SealedReader<R> {
    /// Open a stream whose magic has NOT been read yet.
    pub fn new(mut inner: R, kek: &Encryption, purpose: &str) -> io::Result<SealedReader<R>> {
        let mut magic = [0u8; 10];
        inner.read_exact(&mut magic)?;
        if &magic != SEALED_MAGIC {
            return Err(bad("not a sealed Driply stream"));
        }
        SealedReader::after_magic(inner, kek, purpose)
    }

    /// Open a stream whose magic the caller has already read and checked.
    pub fn after_magic(mut inner: R, kek: &Encryption, purpose: &str) -> io::Result<SealedReader<R>> {
        let mut len = [0u8; 2];
        inner.read_exact(&mut len)?;
        let len = u16::from_be_bytes(len) as usize;
        if len > 1024 {
            return Err(bad("sealed stream header is too large"));
        }
        let mut header = vec![0u8; len];
        inner.read_exact(&mut header)?;
        let key = DataKey::unwrap(&header, &kek.key).map_err(storage_err)?;
        Ok(SealedReader { inner, key, purpose: purpose.to_string(), frame: 0, plain: Vec::new(), pos: 0, done: false })
    }

    fn next_frame(&mut self) -> io::Result<()> {
        let mut len = [0u8; 4];
        match self.inner.read_exact(&mut len) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "sealed stream is truncated"))
            }
            Err(e) => return Err(e),
        }
        let len = u32::from_be_bytes(len) as usize;
        if len > MAX_SEALED_FRAME {
            return Err(bad("sealed frame is too large"));
        }
        let mut sealed = vec![0u8; len];
        self.inner.read_exact(&mut sealed)?;
        let mut plain = self.key.open(&frame_key(&self.purpose, self.frame), &sealed).map_err(storage_err)?;
        self.frame += 1;
        match plain.first() {
            Some(&LAST) => {
                // Nothing may follow the last frame.
                let mut probe = [0u8; 1];
                if self.inner.read(&mut probe)? != 0 {
                    return Err(bad("bytes follow the last frame of a sealed stream"));
                }
                self.done = true;
            }
            Some(&MORE) => {}
            _ => return Err(bad("sealed frame has no valid flag")),
        }
        plain.remove(0);
        self.plain = plain;
        self.pos = 0;
        Ok(())
    }
}

impl<R: Read> Read for SealedReader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.plain.len() {
            if self.done {
                return Ok(0);
            }
            self.next_frame()?;
        }
        let n = out.len().min(self.plain.len() - self.pos);
        out[..n].copy_from_slice(&self.plain[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Open a stream that is sealed when `kek` is given and plaintext (starting with
/// `plain_magic`) otherwise. A node that encrypts refuses a plaintext stream, and a node
/// without keys refuses a sealed one, so neither mistakes one for the other.
pub fn open_stream<'a>(
    mut input: Box<dyn Read + Send + 'a>,
    kek: Option<&Encryption>,
    purpose: &str,
    plain_magic: &[u8; 10],
) -> io::Result<Box<dyn Read + Send + 'a>> {
    let mut magic = [0u8; 10];
    input.read_exact(&mut magic)?;
    match kek {
        Some(kek) if &magic == SEALED_MAGIC => Ok(Box::new(SealedReader::after_magic(input, kek, purpose)?)),
        Some(_) if &magic == plain_magic => {
            Err(bad("this file is not encrypted, and this node only accepts encrypted snapshots and backups"))
        }
        None if &magic == SEALED_MAGIC => Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "this file is encrypted and this node has no key for it",
        )),
        None if &magic == plain_magic => Ok(Box::new(io::Cursor::new(magic).chain(input))),
        _ => Err(bad("not a Driply snapshot or backup")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kek(b: u8) -> Encryption {
        Encryption::raw_key([b; 32])
    }

    fn seal(data: &[u8], purpose: &str) -> Vec<u8> {
        let mut w = SealingWriter::new(Vec::new(), &kek(1), purpose).unwrap();
        w.write_all(data).unwrap();
        w.finish().unwrap()
    }

    fn unseal(bytes: &[u8], k: &Encryption, purpose: &str) -> io::Result<Vec<u8>> {
        let mut r = SealedReader::new(bytes, k, purpose)?;
        let mut out = Vec::new();
        r.read_to_end(&mut out)?;
        Ok(out)
    }

    fn data(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 7 % 251) as u8).collect()
    }

    #[test]
    fn a_sealed_stream_reads_back_at_every_size_around_a_frame() {
        for len in [0, 1, FRAME - 1, FRAME, FRAME + 1, 2 * FRAME + 5] {
            let d = data(len);
            let sealed = seal(&d, "snapshot");
            assert_eq!(unseal(&sealed, &kek(1), "snapshot").unwrap(), d, "length {len}");
        }
    }

    #[test]
    fn the_plaintext_does_not_appear_in_a_sealed_stream() {
        let secret = b"the-secret-value-0123456789";
        let mut d = data(5000);
        d.extend_from_slice(secret);
        let sealed = seal(&d, "snapshot");
        assert!(!sealed.windows(secret.len()).any(|w| w == secret));
        assert!(!sealed.windows(12).any(|w| w == &secret[..12]));
    }

    #[test]
    fn a_wrong_key_an_altered_byte_a_cut_an_extension_or_a_moved_stream_is_refused() {
        let d = data(FRAME + 100);
        let sealed = seal(&d, "snapshot");
        assert!(unseal(&sealed, &kek(2), "snapshot").is_err(), "wrong key");
        assert!(unseal(&sealed, &kek(1), "backup").is_err(), "stream of another purpose");
        // Every cut point at frame boundaries and inside frames.
        for cut in [sealed.len() - 1, sealed.len() - 100, 12 + 109 + 4 + FRAME + 1 + 41, 200, 20] {
            assert!(unseal(&sealed[..cut], &kek(1), "snapshot").is_err(), "cut at {cut}");
        }
        let mut longer = sealed.clone();
        longer.push(0);
        assert!(unseal(&longer, &kek(1), "snapshot").is_err(), "extended");
        // A flipped bit anywhere after the magic: header, lengths or frames.
        for i in (10..sealed.len()).step_by(sealed.len() / 29) {
            let mut altered = sealed.clone();
            altered[i] ^= 0x20;
            assert!(unseal(&altered, &kek(1), "snapshot").is_err(), "bit flip at {i}");
        }
        // Two frames swapped: the first frame of one stream cannot stand in for another's.
        let other = seal(&d, "snapshot");
        let head = 10 + 2 + 109;
        let mut mixed = sealed[..head].to_vec();
        mixed.extend_from_slice(&other[head..]);
        assert!(unseal(&mixed, &kek(1), "snapshot").is_err(), "frames from another stream");
    }

    #[test]
    fn a_node_with_keys_refuses_plaintext_and_a_node_without_refuses_sealed() {
        let plain = b"DRIPSNAP1\nrest".to_vec();
        let r = open_stream(Box::new(io::Cursor::new(plain.clone())), Some(&kek(1)), "snapshot", b"DRIPSNAP1\n");
        assert!(r.is_err());
        let mut out = Vec::new();
        open_stream(Box::new(io::Cursor::new(plain.clone())), None, "snapshot", b"DRIPSNAP1\n")
            .unwrap()
            .read_to_end(&mut out)
            .unwrap();
        assert_eq!(out, plain);
        let sealed = seal(b"x", "snapshot");
        assert!(open_stream(Box::new(io::Cursor::new(sealed)), None, "snapshot", b"DRIPSNAP1\n").is_err());
    }

    #[test]
    fn keys_for_different_purposes_differ() {
        // A data key wrapped under one purpose's key does not unwrap under another's, nor
        // under the same purpose of another server key.
        let a = AtRest::from_master(&[9; 32]);
        let b = AtRest::from_master(&[8; 32]);
        let (_, header) = DataKey::create(a.log().unwrap()).unwrap();
        assert!(DataKey::unwrap(&header, &a.log().unwrap().key).is_ok());
        assert!(DataKey::unwrap(&header, &a.snapshots().unwrap().key).is_err());
        assert!(DataKey::unwrap(&header, &a.databases().unwrap().key).is_err());
        assert!(DataKey::unwrap(&header, &b.log().unwrap().key).is_err());
    }
}
