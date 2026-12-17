//! Quantized exact vector engines (DRIP-014, ADR 0014): every stored vector is compared
//! with the query, as in [`crate::ExactEngine`], but held in fewer bits.
//!
//! * [`Int8Engine`]: each vector scaled to length 1, then to signed bytes with one scale per
//!   vector. About a quarter of the memory of 32-bit floats. The query stays in floats.
//! * [`BinaryEngine`]: one bit per dimension (its sign), compared by Hamming distance. A
//!   thirty-second of the memory; recall falls a lot (measured in
//!   `docs/bench/compression-1m.md`).
//!
//! Scores are approximate cosine similarities. Both are pure Rust.

use crate::bytes::Reader;
use crate::vector::VectorEngineImpl;
use driply_types::{Error, Result};
use std::collections::HashMap;

const FREE: u64 = u64::MAX;

fn normalized(v: &[f32]) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        v.iter().map(|x| x / norm).collect()
    } else {
        v.to_vec()
    }
}

/// Slots of fixed-size codes, reused when a vector is removed.
struct Slots {
    width: usize,
    codes: Vec<u8>,
    keys: Vec<u64>,
    slot_of: HashMap<u64, usize>,
    free: Vec<usize>,
}

impl Slots {
    fn new(width: usize) -> Slots {
        Slots { width, codes: Vec::new(), keys: Vec::new(), slot_of: HashMap::new(), free: Vec::new() }
    }

    fn put(&mut self, key: u64, code: &[u8]) {
        self.remove(key);
        let slot = match self.free.pop() {
            Some(s) => {
                self.codes[s * self.width..(s + 1) * self.width].copy_from_slice(code);
                self.keys[s] = key;
                s
            }
            None => {
                self.codes.extend_from_slice(code);
                self.keys.push(key);
                self.keys.len() - 1
            }
        };
        self.slot_of.insert(key, slot);
    }

    fn remove(&mut self, key: u64) {
        if let Some(slot) = self.slot_of.remove(&key) {
            self.keys[slot] = FREE;
            self.free.push(slot);
        }
    }

    fn top(
        &self,
        limit: usize,
        keep: &(dyn Fn(u64) -> bool + Sync),
        score: impl Fn(&[u8]) -> f32,
    ) -> Vec<(u64, f32)> {
        let mut scored: Vec<(f32, u64)> = (0..self.keys.len())
            .filter(|s| self.keys[*s] != FREE && keep(self.keys[*s]))
            .map(|s| (score(&self.codes[s * self.width..(s + 1) * self.width]), self.keys[s]))
            .collect();
        scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        scored.truncate(limit);
        scored.into_iter().map(|(s, k)| (k, s)).collect()
    }

    fn save(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + self.slot_of.len() * (8 + self.width));
        out.extend_from_slice(&(self.slot_of.len() as u64).to_le_bytes());
        for (slot, key) in self.keys.iter().enumerate() {
            if *key != FREE {
                out.extend_from_slice(&key.to_le_bytes());
                out.extend_from_slice(&self.codes[slot * self.width..(slot + 1) * self.width]);
            }
        }
        out
    }

    fn load(width: usize, bytes: &[u8], what: &str) -> Result<Slots> {
        let bad = || Error::corrupt(format!("{what} vector index data is damaged"));
        let mut r = Reader::new(bytes);
        let n = r.count(8 + width)?;
        let mut s = Slots::new(width);
        s.codes.reserve(n * width);
        for _ in 0..n {
            let key = r.u64()?;
            let code = r.take(width)?;
            if key == FREE || s.slot_of.insert(key, s.keys.len()).is_some() {
                return Err(bad());
            }
            s.keys.push(key);
            s.codes.extend_from_slice(code);
        }
        if !r.at_end() {
            return Err(bad());
        }
        Ok(s)
    }
}

/// Signed-byte codes, one scale per vector: `[scale f32 LE][d bytes]`.
pub struct Int8Engine {
    dimensions: usize,
    slots: Slots,
}

/// The int8 code of `v`: scale (f32 LE) then one signed byte per dimension.
pub fn int8_code(v: &[f32]) -> Vec<u8> {
    let v = normalized(v);
    let max = v.iter().fold(0f32, |m, x| m.max(x.abs()));
    let scale = if max > 0.0 { max / 127.0 } else { 1.0 };
    let mut out = scale.to_le_bytes().to_vec();
    out.extend(v.iter().map(|x| (x / scale).round().clamp(-127.0, 127.0) as i8 as u8));
    out
}

/// Approximate cosine similarity of a normalized float query and an int8 code.
pub fn int8_score(query: &[f32], code: &[u8]) -> f32 {
    let scale = f32::from_le_bytes([code[0], code[1], code[2], code[3]]);
    let q = &code[4..];
    let mut acc = [0f32; 8];
    let (cq, rq) = (query.as_chunks::<8>(), q.as_chunks::<8>());
    let tail: f32 = cq.1.iter().zip(rq.1).map(|(x, y)| x * (*y as i8) as f32).sum();
    for (x, y) in cq.0.iter().zip(rq.0) {
        for i in 0..8 {
            acc[i] += x[i] * (y[i] as i8) as f32;
        }
    }
    (acc.iter().sum::<f32>() + tail) * scale
}

impl VectorEngineImpl for Int8Engine {
    const NAME: &'static str = "exact-int8";
    const EXACT: bool = false;

    fn create(dimensions: usize) -> Result<Self> {
        Ok(Int8Engine { dimensions, slots: Slots::new(4 + dimensions) })
    }

    fn add(&mut self, key: u64, vector: &[f32]) -> Result<()> {
        if key == FREE || vector.len() != self.dimensions {
            return Err(Error::invalid("vector key or size not accepted by the int8 index"));
        }
        self.slots.put(key, &int8_code(vector));
        Ok(())
    }

    fn remove(&mut self, key: u64) -> Result<()> {
        self.slots.remove(key);
        Ok(())
    }

    fn search(&self, query: &[f32], limit: usize, keep: &(dyn Fn(u64) -> bool + Sync)) -> Result<Vec<(u64, f32)>> {
        let q = normalized(query);
        Ok(self.slots.top(limit, keep, |code| int8_score(&q, code)))
    }

    fn len(&self) -> usize {
        self.slots.slot_of.len()
    }

    fn save(&self) -> Result<Vec<u8>> {
        Ok(self.slots.save())
    }

    fn load(dimensions: usize, bytes: &[u8]) -> Result<Self> {
        Ok(Int8Engine { dimensions, slots: Slots::load(4 + dimensions, bytes, "int8")? })
    }
}

/// One bit per dimension: the sign.
pub struct BinaryEngine {
    dimensions: usize,
    slots: Slots,
}

/// The sign bits of `v`, least significant bit first, padded to whole bytes.
pub fn binary_code(v: &[f32]) -> Vec<u8> {
    let mut out = vec![0u8; v.len().div_ceil(8)];
    for (i, x) in v.iter().enumerate() {
        if *x > 0.0 {
            out[i / 8] |= 1 << (i % 8);
        }
    }
    out
}

/// `1 - 2 * hamming / dimensions`: 1 for equal signs, -1 for opposite.
pub fn binary_score(query: &[u8], code: &[u8], dimensions: usize) -> f32 {
    let mut diff = 0u32;
    let (cq, rq) = (query.as_chunks::<8>(), code.as_chunks::<8>());
    for (a, b) in cq.0.iter().zip(rq.0) {
        diff += (u64::from_le_bytes(*a) ^ u64::from_le_bytes(*b)).count_ones();
    }
    for (a, b) in cq.1.iter().zip(rq.1) {
        diff += (a ^ b).count_ones();
    }
    1.0 - 2.0 * diff as f32 / dimensions as f32
}

impl VectorEngineImpl for BinaryEngine {
    const NAME: &'static str = "exact-binary";
    const EXACT: bool = false;

    fn create(dimensions: usize) -> Result<Self> {
        Ok(BinaryEngine { dimensions, slots: Slots::new(dimensions.div_ceil(8)) })
    }

    fn add(&mut self, key: u64, vector: &[f32]) -> Result<()> {
        if key == FREE || vector.len() != self.dimensions {
            return Err(Error::invalid("vector key or size not accepted by the binary index"));
        }
        self.slots.put(key, &binary_code(vector));
        Ok(())
    }

    fn remove(&mut self, key: u64) -> Result<()> {
        self.slots.remove(key);
        Ok(())
    }

    fn search(&self, query: &[f32], limit: usize, keep: &(dyn Fn(u64) -> bool + Sync)) -> Result<Vec<(u64, f32)>> {
        let q = binary_code(query);
        let d = self.dimensions;
        Ok(self.slots.top(limit, keep, |code| binary_score(&q, code, d)))
    }

    fn len(&self) -> usize {
        self.slots.slot_of.len()
    }

    fn save(&self) -> Result<Vec<u8>> {
        Ok(self.slots.save())
    }

    fn load(dimensions: usize, bytes: &[u8]) -> Result<Self> {
        Ok(BinaryEngine { dimensions, slots: Slots::load(dimensions.div_ceil(8), bytes, "binary")? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(_: u64) -> bool {
        true
    }

    #[test]
    fn int8_scores_are_close_to_cosine_and_order_is_kept() {
        let a = [1.0, 0.0, 0.0, 0.0, 0.5, 0.0, 0.0, 0.0, 0.1];
        let b = [0.9, 0.1, 0.0, 0.0, 0.4, 0.0, 0.0, 0.0, 0.0];
        let c = [-1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let mut e = Int8Engine::create(9).unwrap();
        e.add(1, &a).unwrap();
        e.add(2, &b).unwrap();
        e.add(3, &c).unwrap();
        let found = e.search(&a, 3, &all).unwrap();
        assert_eq!(found.iter().map(|x| x.0).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert!((found[0].1 - 1.0).abs() < 0.02, "{found:?}");
        assert!((found[2].1 + 0.89).abs() < 0.03, "{found:?}");
        let back = Int8Engine::load(9, &e.save().unwrap()).unwrap();
        assert_eq!(back.search(&a, 3, &all).unwrap(), found);
        e.remove(2).unwrap();
        assert_eq!(e.len(), 2);
        assert!(Int8Engine::load(9, &e.save().unwrap()[..20]).is_err());
    }

    #[test]
    fn binary_scores_count_agreeing_signs() {
        let mut e = BinaryEngine::create(10).unwrap();
        let a = [1.0f32; 10];
        let mut b = [1.0f32; 10];
        b[0] = -1.0;
        e.add(1, &a).unwrap();
        e.add(2, &b).unwrap();
        let found = e.search(&a, 2, &|k| k != 99).unwrap();
        assert_eq!(found, vec![(1, 1.0), (2, 0.8)]);
        assert_eq!(e.search(&a, 2, &|k| k == 2).unwrap(), vec![(2, 0.8)]);
        let back = BinaryEngine::load(10, &e.save().unwrap()).unwrap();
        assert_eq!(back.len(), 2);
        assert!(e.add(3, &[1.0; 9]).is_err());
    }
}
