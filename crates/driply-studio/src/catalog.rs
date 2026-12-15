//! Listings the core API does not offer yet: which agents have checkpoints, which
//! tasks exist, which consumers a stream has, and how many records a collection
//! holds.
//!
//! They read the key layout directly (driply-types `tag` and `KeyBuf`) through the
//! read transaction's `kv()` view. Decoding of the found entries still goes through
//! the core API (`checkpoint_get`, `task`, `consumer_offset`). If driply-core grows
//! listing functions, this file should switch to them.

use driply_core::{Error, Read, Result};
use driply_types::{prefix_end, tag, KeyBuf};

fn tail(key: &[u8], prefix_len: usize) -> Result<String> {
    String::from_utf8(key[prefix_len..].to_vec()).map_err(|_| Error::corrupt("key tail is not UTF-8"))
}

/// Names stored under `prefix`, in byte order, strictly after `after`.
fn names_after<R: Read + ?Sized>(r: &R, prefix: Vec<u8>, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
    let start = match after {
        None => prefix.clone(),
        Some(a) => {
            let mut k = prefix.clone();
            k.extend_from_slice(a.as_bytes());
            k.push(0);
            k
        }
    };
    r.kv().scan(&start, &prefix_end(&prefix), limit, false)?.iter().map(|(k, _)| tail(k, prefix.len())).collect()
}

/// Agents that have a checkpoint.
pub fn checkpoint_agents<R: Read + ?Sized>(r: &R, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
    names_after(r, KeyBuf::new(tag::CHECKPOINT, r.workspace()).build(), after, limit)
}

/// IDs of tasks of every status.
pub fn task_ids<R: Read + ?Sized>(r: &R, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
    names_after(r, KeyBuf::new(tag::TASK, r.workspace()).build(), after, limit)
}

/// Consumers of a stream with their acknowledged offsets.
pub fn consumers<R: Read + ?Sized>(r: &R, stream: &str, limit: usize) -> Result<Vec<(String, u64)>> {
    let Some(sid) = r.lookup_name(tag::STREAM_NAME, stream)? else {
        return Ok(Vec::new());
    };
    let prefix = KeyBuf::new(tag::CONSUMER, r.workspace()).u32(sid).build();
    r.kv()
        .scan(&prefix, &prefix_end(&prefix), limit, false)?
        .iter()
        .map(|(k, v)| {
            let arr: [u8; 8] = v.as_slice().try_into().map_err(|_| Error::corrupt("consumer offset is not 8 bytes"))?;
            Ok((tail(k, prefix.len())?, u64::from_be_bytes(arr)))
        })
        .collect()
}

/// Count entries under a key prefix, stopping at `cap`. Returns (count, reached_cap).
fn count_prefix<R: Read + ?Sized>(r: &R, prefix: Vec<u8>, cap: usize) -> Result<(usize, bool)> {
    const PAGE: usize = 1000;
    let end = prefix_end(&prefix);
    let (mut start, mut n) = (prefix, 0usize);
    loop {
        let page = r.kv().scan(&start, &end, PAGE.min(cap + 1 - n), false)?;
        n += page.len();
        if n > cap {
            return Ok((cap, true));
        }
        match page.last() {
            Some((k, _)) if page.len() == PAGE => {
                start = k.clone();
                start.push(0);
            }
            _ => return Ok((n, false)),
        }
    }
}

/// Records in a collection, counted up to `cap`.
pub fn count_records<R: Read + ?Sized>(r: &R, collection: &str, cap: usize) -> Result<(usize, bool)> {
    let Some(cid) = r.lookup_name(tag::COLLECTION_NAME, collection)? else {
        return Ok((0, false));
    };
    count_prefix(r, KeyBuf::new(tag::RECORD, r.workspace()).u32(cid).build(), cap)
}

pub fn count_checkpoints<R: Read + ?Sized>(r: &R, cap: usize) -> Result<(usize, bool)> {
    count_prefix(r, KeyBuf::new(tag::CHECKPOINT, r.workspace()).build(), cap)
}

pub fn count_tasks<R: Read + ?Sized>(r: &R, cap: usize) -> Result<(usize, bool)> {
    count_prefix(r, KeyBuf::new(tag::TASK, r.workspace()).build(), cap)
}
