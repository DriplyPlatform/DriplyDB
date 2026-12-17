//! Device and replica identities, version vectors and the hybrid logical clock.

use driply_core::{Error, Result, Value};
use std::collections::BTreeMap;
use std::fmt;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex<const N: usize>(s: &str, what: &str) -> Result<[u8; N]> {
    let bad = || Error::invalid(format!("{s:?} is not a {what} ({} hexadecimal characters)", 2 * N));
    if s.len() != 2 * N || !s.is_ascii() {
        return Err(bad());
    }
    let mut out = [0u8; N];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| bad())?;
    }
    Ok(out)
}

/// A device: its Ed25519 public key. Bundles are signed with the matching private key.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DeviceId(pub [u8; 32]);

impl DeviceId {
    pub fn hex(&self) -> String {
        hex(&self.0)
    }
    pub fn parse(s: &str) -> Result<DeviceId> {
        Ok(DeviceId(unhex(s, "device id")?))
    }
    pub(crate) fn from_slice(b: &[u8]) -> Result<DeviceId> {
        Ok(DeviceId(b.try_into().map_err(|_| Error::corrupt("a device id is 32 bytes"))?))
    }
}

impl fmt::Display for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex())
    }
}

impl fmt::Debug for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeviceId({}…)", &self.hex()[..12])
    }
}

/// One history of writes on a device. A device gets a new one when it finds out that it was
/// restored from an older copy (ADR 0013, section 6).
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReplicaId(pub [u8; 16]);

impl ReplicaId {
    pub fn hex(&self) -> String {
        hex(&self.0)
    }
    pub fn parse(s: &str) -> Result<ReplicaId> {
        Ok(ReplicaId(unhex(s, "replica id")?))
    }
    pub(crate) fn from_slice(b: &[u8]) -> Result<ReplicaId> {
        Ok(ReplicaId(b.try_into().map_err(|_| Error::corrupt("a replica id is 16 bytes"))?))
    }
}

impl fmt::Display for ReplicaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex())
    }
}

impl fmt::Debug for ReplicaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ReplicaId({}…)", &self.hex()[..8])
    }
}

/// `{replica: highest counter}`. Used for a record's causal context and for what a device
/// knows. A missing replica counts as 0.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct VersionVector(BTreeMap<ReplicaId, u64>);

impl fmt::Debug for VersionVector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.0.iter().map(|(r, c)| (r.hex()[..8].to_string(), c))).finish()
    }
}

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn get(&self, r: &ReplicaId) -> u64 {
        self.0.get(r).copied().unwrap_or(0)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&ReplicaId, &u64)> {
        self.0.iter()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// Set the counter of `r` (0 removes it).
    pub fn set(&mut self, r: ReplicaId, c: u64) {
        if c == 0 {
            self.0.remove(&r);
        } else {
            self.0.insert(r, c);
        }
    }
    pub fn raise(&mut self, r: ReplicaId, c: u64) {
        if c > self.get(&r) {
            self.0.insert(r, c);
        }
    }
    pub fn remove(&mut self, r: &ReplicaId) -> u64 {
        self.0.remove(r).unwrap_or(0)
    }
    /// Every entry of `self` is at most the same entry of `other`.
    pub fn leq(&self, other: &VersionVector) -> bool {
        self.0.iter().all(|(r, c)| *c <= other.get(r))
    }
    pub fn join(&mut self, other: &VersionVector) {
        for (r, c) in &other.0 {
            self.raise(*r, *c);
        }
    }

    pub(crate) fn to_value(&self) -> Value {
        Value::Map(self.0.iter().map(|(r, c)| (r.hex(), Value::Int(*c as i64))).collect())
    }

    pub(crate) fn from_value(v: &Value) -> Result<VersionVector> {
        let Value::Map(m) = v else { return Err(Error::corrupt("a version vector is not a map")) };
        let mut out = VersionVector::new();
        for (k, c) in m {
            let Value::Int(c) = c else { return Err(Error::corrupt("a version vector counter is not an integer")) };
            if *c <= 0 {
                return Err(Error::corrupt("a version vector counter is not positive"));
            }
            out.0.insert(
                ReplicaId::parse(k).map_err(|_| Error::corrupt("bad replica id in a version vector"))?,
                *c as u64,
            );
        }
        Ok(out)
    }
}

/// Hybrid logical clock: wall-clock milliseconds shifted left 16 bits, plus a counter for
/// several events in one millisecond or a clock that went backwards.
pub(crate) fn hlc_tick(last: u64, now_ms: u64) -> u64 {
    let physical = now_ms.min(u64::MAX >> 17) << 16;
    if physical > last {
        physical
    } else {
        last + 1
    }
}

/// Milliseconds part of a hybrid logical clock time.
pub(crate) fn hlc_ms(t: u64) -> u64 {
    t >> 16
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(b: u8) -> ReplicaId {
        ReplicaId([b; 16])
    }

    #[test]
    fn vectors_compare_join_and_round_trip() {
        let mut a = VersionVector::new();
        a.set(r(1), 3);
        let mut b = VersionVector::new();
        b.set(r(1), 2);
        b.set(r(2), 1);
        assert!(!a.leq(&b) && !b.leq(&a), "concurrent");
        let mut j = a.clone();
        j.join(&b);
        assert!(a.leq(&j) && b.leq(&j));
        assert_eq!(j.get(&r(1)), 3);
        assert_eq!(VersionVector::from_value(&j.to_value()).unwrap(), j);
        assert!(VersionVector::new().leq(&a));
        assert_eq!(ReplicaId::parse(&r(7).hex()).unwrap(), r(7));
        assert!(ReplicaId::parse("zz").is_err());
    }

    #[test]
    fn the_clock_never_goes_back() {
        let t1 = hlc_tick(0, 1000);
        assert_eq!(hlc_ms(t1), 1000);
        let t2 = hlc_tick(t1, 900);
        assert!(t2 > t1);
        let t3 = hlc_tick(t2, 1000);
        assert!(t3 > t2);
        let t4 = hlc_tick(t3, 1001);
        assert_eq!(hlc_ms(t4), 1001);
    }
}
