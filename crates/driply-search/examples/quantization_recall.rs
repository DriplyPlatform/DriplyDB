//! Recall and memory of quantized vectors against 32-bit floats (DRIP-014, ADR 0014).
//!
//! ```text
//! cargo run --release -p driply-search --example quantization_recall -- [N] [DIMS] [QUERIES]
//! cargo run --release -p driply-search --example quantization_recall -- --files corpus.f32 queries.f32 [DIMS]
//! ```
//!
//! Without `--files`, the vectors are synthetic: N points around 256 random cluster centres
//! with per-cluster spread, plus queries made the same way (not copies of stored points).
//! With `--files`, the two files hold little-endian f32 vectors as written by
//! `tools/embed-corpus` (see `docs/bench/search-real-embeddings.md`).
//!
//! For each engine: bytes per stored vector, query time, and recall@10 (the share of the
//! true ten nearest by cosine that it returns), against Driply's exact engine. "binary +
//! int8 rescoring" ranks by Hamming distance first, keeps the best `10 x factor`, and
//! re-ranks those by their int8 score: what a two-level index would do.

use driply_search::{
    binary_code, binary_score, int8_code, int8_score, BinaryEngine, ExactEngine, Int8Engine, VectorEngineImpl,
};
use std::collections::HashSet;
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }
    fn unit(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 24) as f32
    }
    /// Roughly normal (sum of uniforms).
    fn normal(&mut self) -> f32 {
        (0..4).map(|_| self.unit()).sum::<f32>() - 2.0
    }
}

fn load(path: &str, dims: usize) -> Vec<Vec<f32>> {
    let raw = std::fs::read(path).unwrap_or_else(|e| panic!("{path}: {e}"));
    raw.chunks_exact(dims * 4).map(|v| v.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)).collect()).collect()
}

fn synthetic(n: usize, dims: usize, queries: usize) -> (Vec<Vec<f32>>, Vec<Vec<f32>>) {
    let mut rng = Rng(0x00DD_BA11);
    // Anisotropic like real embeddings: every vector shares a common offset, dimensions
    // have different scales, and points sit around cluster centres.
    let common: Vec<f32> = (0..dims).map(|_| rng.normal() * 0.6).collect();
    let scale: Vec<f32> = (0..dims).map(|i| 0.3 + 1.5 / (1.0 + i as f32 / 32.0)).collect();
    let centres: Vec<Vec<f32>> =
        (0..256).map(|_| (0..dims).map(|i| common[i] + rng.normal() * scale[i]).collect()).collect();
    let point = |rng: &mut Rng| -> Vec<f32> {
        let c = &centres[(rng.next() % centres.len() as u64) as usize];
        let spread = 0.4 + rng.unit() * 0.8;
        c.iter().zip(&scale).map(|(x, s)| x + rng.normal() * s * spread).collect()
    };
    let data = (0..n).map(|_| point(&mut rng)).collect();
    let q = (0..queries).map(|_| point(&mut rng)).collect();
    (data, q)
}

fn all(_: u64) -> bool {
    true
}

fn recall(truth: &[Vec<u64>], found: &[Vec<u64>]) -> f64 {
    let mut hit = 0;
    let mut total = 0;
    for (t, f) in truth.iter().zip(found) {
        let f: HashSet<_> = f.iter().collect();
        hit += t.iter().filter(|k| f.contains(k)).count();
        total += t.len();
    }
    hit as f64 / total as f64
}

fn run<E: VectorEngineImpl>(data: &[Vec<f32>], queries: &[Vec<f32>], dims: usize) -> (Vec<Vec<u64>>, f64, usize) {
    let mut e = E::create(dims).unwrap();
    for (i, v) in data.iter().enumerate() {
        e.add(i as u64, v).unwrap();
    }
    let bytes = e.save().unwrap().len();
    let t = Instant::now();
    let found: Vec<Vec<u64>> =
        queries.iter().map(|q| e.search(q, 10, &all).unwrap().into_iter().map(|x| x.0).collect()).collect();
    (found, t.elapsed().as_secs_f64() * 1e3 / queries.len() as f64, bytes)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (data, queries, dims, source) = if args.first().map(String::as_str) == Some("--files") {
        let dims: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1024);
        (load(&args[1], dims), load(&args[2], dims), dims, format!("files {} / {}", args[1], args[2]))
    } else {
        let n: usize = args.first().and_then(|s| s.parse().ok()).unwrap_or(50_000);
        let dims: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(1024);
        let q: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(500);
        let (d, qs) = synthetic(n, dims, q);
        (d, qs, dims, "synthetic clustered vectors".to_string())
    };
    println!(
        "{source}: {} vectors x {dims} dims, {} queries, recall@10 against exact f32\n",
        data.len(),
        queries.len()
    );
    println!("{:<34} {:>14} {:>14} {:>12}", "engine", "bytes/vector", "ms/query", "recall@10");

    let (truth, ms, bytes) = run::<ExactEngine>(&data, &queries, dims);
    let per = |b: usize| (b - 8) as f64 / data.len() as f64 - 8.0; // minus the count and each key
    println!("{:<34} {:>14.0} {:>14.2} {:>12.4}", "exact f32 (default)", per(bytes), ms, 1.0);
    let (found, ms, bytes) = run::<Int8Engine>(&data, &queries, dims);
    println!("{:<34} {:>14.0} {:>14.2} {:>12.4}", "exact int8", per(bytes), ms, recall(&truth, &found));
    let (found, ms, bytes) = run::<BinaryEngine>(&data, &queries, dims);
    println!("{:<34} {:>14.0} {:>14.2} {:>12.4}", "exact binary", per(bytes), ms, recall(&truth, &found));

    // Two-level: binary first, int8 to re-rank.
    let bins: Vec<Vec<u8>> = data.iter().map(|v| binary_code(v)).collect();
    let ints: Vec<Vec<u8>> = data.iter().map(|v| int8_code(v)).collect();
    for factor in [4usize, 10, 30] {
        let t = Instant::now();
        let found: Vec<Vec<u64>> = queries
            .iter()
            .map(|q| {
                let norm = q.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-12);
                let qn: Vec<f32> = q.iter().map(|x| x / norm).collect();
                let qb = binary_code(q);
                let mut first: Vec<(f32, usize)> =
                    bins.iter().enumerate().map(|(i, b)| (binary_score(&qb, b, dims), i)).collect();
                first.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
                first.truncate(10 * factor);
                let mut second: Vec<(f32, usize)> =
                    first.into_iter().map(|(_, i)| (int8_score(&qn, &ints[i]), i)).collect();
                second.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
                second.into_iter().take(10).map(|(_, i)| i as u64).collect()
            })
            .collect();
        let ms = t.elapsed().as_secs_f64() * 1e3 / queries.len() as f64;
        let bytes = dims.div_ceil(8) + 4 + dims;
        println!(
            "{:<34} {:>14} {:>14.2} {:>12.4}",
            format!("binary + int8 rescoring (x{factor})"),
            bytes,
            ms,
            recall(&truth, &found)
        );
    }
}
