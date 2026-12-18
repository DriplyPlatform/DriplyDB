//! Exact vs USearch on real embeddings (docs/bench/search-real-embeddings.md).
//!
//! ```text
//! cargo run --release -p driply-search --features usearch --example real_recall -- \
//!     <corpus.f32> <queries.f32> [dims] [--grow N]
//! ```
//!
//! The two files hold vectors as little-endian f32, `dims` (default 1024) per vector,
//! normalised to length 1, as written by `tools/embed-corpus`. Nothing about the text is
//! needed here.
//!
//! What it measures:
//! * the true ten nearest chunks of every query, with Driply's exact vector index (the
//!   same code a search runs), and how long that takes per query;
//! * for several USearch settings (graph connectivity, expansion while adding and while
//!   searching, stored precision, metric): build time, memory, query time, and recall@10,
//!   the share of the true ten nearest that USearch returns;
//! * Driply's own USearch configuration through its index code, as a check that the
//!   raw-crate numbers describe what Driply does;
//! * self-recall: how often a stored vector, used as the query, finds itself (the
//!   near-duplicate weakness noted in ADR 0008), and how many near-duplicates the corpus has;
//! * with `--grow N`: exact query time on N vectors (the corpus repeated with small
//!   random changes), because exact search time grows with the number of vectors
//!   whatever the text; it says nothing about recall at that size.

use driply_search::{
    Chunk, DocInput, ExactVectorIndex, Filter, IndexPart, Storage, UsearchVectorIndex, VectorIndex, Watermark,
};
use std::time::{Duration, Instant};
use usearch::{Index, IndexOptions, MetricKind, ScalarKind};

fn load(path: &str, dims: usize) -> Vec<Vec<f32>> {
    let raw = std::fs::read(path).unwrap_or_else(|e| panic!("{path}: {e}"));
    assert_eq!(raw.len() % (dims * 4), 0, "{path} is not a whole number of {dims}-dimensional vectors");
    raw.chunks_exact(dims * 4).map(|v| v.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)).collect()).collect()
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    sorted[((sorted.len() as f64 - 1.0) * p).round() as usize]
}

fn ms(d: Duration) -> String {
    format!("{:.2}", d.as_secs_f64() * 1000.0)
}

/// Fill a Driply vector index part with one chunk per vector, ids "0", "1", ...
fn fill(part: &dyn IndexPart, corpus: &[Vec<f32>]) {
    let acl = vec!["*".to_string()];
    for (i, v) in corpus.iter().enumerate() {
        let id = i.to_string();
        let chunks = [Chunk { start: 0, end: 0, vector: v.clone() }];
        part.upsert(&DocInput { collection: "c", id: &id, revision: 1, acl: &acl, text: "", chunks: &chunks }).unwrap();
    }
    part.commit(Watermark::at(1, 1), false).unwrap();
}

fn driply_top(index: &dyn VectorIndex, q: &[f32], k: usize) -> Vec<u64> {
    let collections = vec!["c".to_string()];
    let filter = Filter { collections: &collections, principals: None };
    index.search(q, &filter, k).unwrap().into_iter().map(|c| c.id.parse().unwrap()).collect()
}

fn recall_at(truth: &[Vec<u64>], found: &[Vec<u64>], k: usize) -> f64 {
    let mut hit = 0;
    for (t, f) in truth.iter().zip(found) {
        hit += t.iter().take(k).filter(|x| f.iter().take(k).any(|y| y == *x)).count();
    }
    hit as f64 / (truth.len() * k) as f64
}

struct Setting {
    metric: MetricKind,
    quantization: ScalarKind,
    connectivity: usize,
    expansion_add: usize,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let corpus_path = &args[0];
    let queries_path = &args[1];
    let dims: usize = args.get(2).filter(|a| !a.starts_with("--")).map_or(1024, |s| s.parse().unwrap());
    let grow: Option<usize> = args.iter().position(|a| a == "--grow").map(|i| args[i + 1].parse().unwrap());
    let corpus = load(corpus_path, dims);
    let queries = load(queries_path, dims);
    const K: usize = 10;
    println!("corpus: {} vectors, queries: {}, dimensions: {dims}", corpus.len(), queries.len());
    println!("usearch hardware acceleration: {}", usearch::hardware_acceleration_compiled());

    // Ground truth and exact timing, through Driply's exact index.
    let exact = ExactVectorIndex::open(Storage::Memory, "bench", dims).unwrap();
    let t = Instant::now();
    fill(&exact, &corpus);
    let exact_build = t.elapsed();
    let mut times = Vec::new();
    let mut truth = Vec::new();
    for q in &queries {
        let t = Instant::now();
        truth.push(driply_top(&exact, q, K));
        times.push(t.elapsed());
    }
    times.sort();
    println!();
    println!("| engine | settings | build | query p50 ms | query p95 ms | recall@10 |");
    println!("|---|---|---|---|---|---|");
    println!(
        "| Driply exact | brute force, f32 | {:.1} s | {} | {} | 100% (reference) |",
        exact_build.as_secs_f64(),
        ms(percentile(&times, 0.5)),
        ms(percentile(&times, 0.95))
    );

    // Driply's own USearch configuration, through Driply's code.
    let driply_usearch = UsearchVectorIndex::open(Storage::Memory, "bench", dims).unwrap();
    let t = Instant::now();
    fill(&driply_usearch, &corpus);
    let build = t.elapsed();
    let mut times = Vec::new();
    let mut found = Vec::new();
    for q in &queries {
        let t = Instant::now();
        found.push(driply_top(&driply_usearch, q, K));
        times.push(t.elapsed());
    }
    times.sort();
    println!(
        "| Driply USearch (current) | cos, f32, M=16, ef_add=128, ef_search=256 | {:.1} s | {} | {} | {:.1}% |",
        build.as_secs_f64(),
        ms(percentile(&times, 0.5)),
        ms(percentile(&times, 0.95)),
        recall_at(&truth, &found, K) * 100.0
    );
    drop(driply_usearch);

    let settings = [
        Setting { metric: MetricKind::Cos, quantization: ScalarKind::F32, connectivity: 16, expansion_add: 128 },
        Setting { metric: MetricKind::IP, quantization: ScalarKind::F32, connectivity: 16, expansion_add: 128 },
        Setting { metric: MetricKind::Cos, quantization: ScalarKind::F32, connectivity: 32, expansion_add: 256 },
        Setting { metric: MetricKind::Cos, quantization: ScalarKind::F16, connectivity: 32, expansion_add: 256 },
        Setting { metric: MetricKind::Cos, quantization: ScalarKind::I8, connectivity: 32, expansion_add: 256 },
    ];
    let mut self_rows = Vec::new();
    for s in &settings {
        let options = IndexOptions {
            dimensions: dims,
            metric: s.metric,
            quantization: s.quantization,
            connectivity: s.connectivity,
            expansion_add: s.expansion_add,
            expansion_search: 64,
            multi: false,
        };
        let index = Index::new(&options).unwrap();
        index.reserve(corpus.len()).unwrap();
        let t = Instant::now();
        for (i, v) in corpus.iter().enumerate() {
            index.add(i as u64, v).unwrap();
        }
        let build = t.elapsed();
        let memory = index.memory_usage();
        for ef in [64, 128, 256, 512] {
            index.change_expansion_search(ef);
            let mut times = Vec::new();
            let mut found = Vec::new();
            for q in &queries {
                let t = Instant::now();
                let m = index.search(q, K).unwrap();
                times.push(t.elapsed());
                found.push(m.keys);
            }
            times.sort();
            println!(
                "| USearch | {:?}, {:?}, M={}, ef_add={}, ef_search={ef}; {} MiB | {:.1} s | {} | {} | {:.1}% |",
                s.metric,
                s.quantization,
                s.connectivity,
                s.expansion_add,
                memory / (1024 * 1024),
                build.as_secs_f64(),
                ms(percentile(&times, 0.5)),
                ms(percentile(&times, 0.95)),
                recall_at(&truth, &found, K) * 100.0
            );
        }
        // Self-recall on every 20th stored vector, at the largest search expansion.
        index.change_expansion_search(512);
        let sample: Vec<usize> = (0..corpus.len()).step_by(20).collect();
        let found_self =
            sample.iter().filter(|&&i| index.search(&corpus[i], K).unwrap().keys.contains(&(i as u64))).count();
        self_rows.push(format!(
            "{:?}/{:?}/M={}: {} of {} stored vectors found themselves in their top 10",
            s.metric,
            s.quantization,
            s.connectivity,
            found_self,
            sample.len()
        ));
    }
    println!();
    for row in self_rows {
        println!("self-recall {row}");
    }

    // Near-duplicates in the corpus: for every 20th vector, is another chunk within a
    // cosine similarity of 0.98?
    let sample: Vec<usize> = (0..corpus.len()).step_by(20).collect();
    let near = sample
        .iter()
        .filter(|&&i| {
            corpus
                .iter()
                .enumerate()
                .any(|(j, v)| j != i && corpus[i].iter().zip(v).map(|(a, b)| a * b).sum::<f32>() > 0.98)
        })
        .count();
    println!("near-duplicates: {near} of {} sampled chunks have another chunk with similarity > 0.98", sample.len());

    if let Some(n) = grow {
        // Exact search time on n vectors: the corpus repeated, each copy changed a little.
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let grown = ExactVectorIndex::open(Storage::Memory, "grow", dims).unwrap();
        let acl = vec!["*".to_string()];
        for i in 0..n {
            let base = &corpus[i % corpus.len()];
            let v: Vec<f32> = base
                .iter()
                .map(|x| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    x + ((seed % 1000) as f32 / 1000.0 - 0.5) * 0.01
                })
                .collect();
            let id = i.to_string();
            let chunks = [Chunk { start: 0, end: 0, vector: v }];
            grown
                .upsert(&DocInput { collection: "c", id: &id, revision: 1, acl: &acl, text: "", chunks: &chunks })
                .unwrap();
        }
        grown.commit(Watermark::at(1, 1), false).unwrap();
        let mut times = Vec::new();
        for q in queries.iter().take(200) {
            let t = Instant::now();
            let _ = driply_top(&grown, q, K);
            times.push(t.elapsed());
        }
        times.sort();
        println!(
            "exact on {n} vectors: query p50 {} ms, p95 {} ms",
            ms(percentile(&times, 0.5)),
            ms(percentile(&times, 0.95))
        );
    }
}
