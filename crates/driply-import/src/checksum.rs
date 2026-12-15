//! Content checksums used to compare what was read with what is stored.
//!
//! Each record gets a 64-bit digest of its ID and its encoded value. The digests of a
//! set of records are added together (wrapping), so the total does not depend on the
//! order the records are visited in, and a record can be taken out again by
//! subtracting its digest. This catches accidents (a lost, duplicated or altered
//! record); it is not a cryptographic hash and does not resist deliberate tampering.

use driply_types::Result;
use std::path::Path;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h = (h ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    h
}

/// Spread the bits (the splitmix64 finalizer), so that sums of digests stay well mixed.
fn mix(mut h: u64) -> u64 {
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

pub(crate) fn record_digest(id: &str, encoded_value: &[u8]) -> u64 {
    let h = fnv(FNV_OFFSET, &(id.len() as u64).to_le_bytes());
    mix(fnv(fnv(h, id.as_bytes()), encoded_value))
}

/// Identifies the source file between runs: its length and a digest of its first
/// mebibyte. A resumed import refuses a source whose fingerprint changed.
pub(crate) fn file_fingerprint(path: &Path) -> Result<String> {
    let mut file = crate::source::open_regular_file(path)?;
    let len = file.metadata()?.len();
    let mut head = vec![0u8; 1 << 20];
    let n = crate::source::read_up_to(&mut file, &mut head)?;
    Ok(format!("{len}:{:016x}", mix(fnv(FNV_OFFSET, &head[..n]))))
}

pub(crate) fn hex(sum: u64) -> String {
    format!("{sum:016x}")
}
