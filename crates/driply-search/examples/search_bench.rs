//! Milestone measurements for driply-search (DRIP-006): how long indexing takes, how
//! big the index is, how fast queries are, and how much memory the process uses.
//!
//! ```text
//! cargo run --release -p driply-search --all-features --example search_bench -- \
//!     --docs 100000 --dir C:\some\scratch\dir
//! ```
//!
//! The corpus is synthetic: pseudo-words drawn with a Zipf-like distribution, and
//! embeddings from `HashEmbedder` (hashed words, not a language model). That exercises
//! the machinery with realistic sizes; it says nothing about search quality on real
//! text. Recall of the approximate vector index is measured against exact search over
//! the same vectors.

use driply_core::{Db, Durability, Encryption, Options};
use driply_search::{
    put_document, Access, Document, Embedder, HashEmbedder, KeywordEngine, SearchConfig, SearchIndex, SearchRequest,
    VectorConfig, VectorEngine,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

struct Args {
    docs: usize,
    dims: usize,
    words: usize,
    queries: usize,
    dir: PathBuf,
    keyword: KeywordEngine,
    vector: Option<VectorEngine>,
    encrypted: bool,
    recall: bool,
    keep: bool,
}

fn parse() -> Args {
    let mut a = Args {
        docs: 100_000,
        dims: 384,
        words: 120,
        queries: 1000,
        dir: std::env::temp_dir().join(format!("driply-search-bench-{}", std::process::id())),
        keyword: if cfg!(feature = "tantivy") { KeywordEngine::Tantivy } else { KeywordEngine::Basic },
        vector: Some(if cfg!(feature = "usearch") { VectorEngine::Usearch } else { VectorEngine::Exact }),
        encrypted: false,
        recall: false,
        keep: false,
    };
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    let value = |i: &mut usize| -> String {
        *i += 1;
        argv.get(*i).cloned().unwrap_or_else(|| panic!("{} needs a value", argv[*i - 1]))
    };
    while i < argv.len() {
        match argv[i].as_str() {
            "--docs" => a.docs = value(&mut i).parse().expect("--docs N"),
            "--dims" => a.dims = value(&mut i).parse().expect("--dims N"),
            "--words" => a.words = value(&mut i).parse().expect("--words N"),
            "--queries" => a.queries = value(&mut i).parse().expect("--queries N"),
            "--dir" => a.dir = PathBuf::from(value(&mut i)),
            "--keyword" => {
                a.keyword = match value(&mut i).as_str() {
                    "tantivy" => KeywordEngine::Tantivy,
                    "basic" => KeywordEngine::Basic,
                    "none" => KeywordEngine::None,
                    other => panic!("--keyword tantivy|basic|none, not {other}"),
                }
            }
            "--vector" => {
                a.vector = match value(&mut i).as_str() {
                    "usearch" => Some(VectorEngine::Usearch),
                    "exact" => Some(VectorEngine::Exact),
                    "none" => None,
                    other => panic!("--vector usearch|exact|none, not {other}"),
                }
            }
            "--encrypted" => a.encrypted = true,
            "--recall" => a.recall = true,
            "--keep" => a.keep = true,
            other => panic!("unknown argument {other}"),
        }
        i += 1;
    }
    a
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// A word rank in `1..vocabulary`, low ranks far more often than high ones.
    fn zipf(&mut self, vocabulary: f64) -> u64 {
        vocabulary.powf(self.unit()) as u64
    }
}

const VOCABULARY: f64 = 200_000.0;

fn text(rng: &mut Rng, words: usize) -> String {
    let mut s = String::with_capacity(words * 7);
    for n in 0..words {
        if n > 0 {
            s.push(' ');
        }
        s.push_str(&format!("w{:x}", rng.zipf(VOCABULARY)));
    }
    s
}

fn dir_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_bytes(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

/// Memory the process holds right now (working set / resident set), in bytes.
fn memory_bytes() -> u64 {
    if cfg!(windows) {
        let out = std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {}", std::process::id()), "/FO", "CSV", "/NH"])
            .output();
        let Ok(out) = out else { return 0 };
        let line = String::from_utf8_lossy(&out.stdout).to_string();
        // "name","pid","session","n","123,456 K"
        let last = line.trim().rsplit("\",\"").next().unwrap_or("").to_string();
        let digits: String = last.chars().filter(char::is_ascii_digit).collect();
        digits.parse::<u64>().unwrap_or(0) * 1024
    } else {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        status
            .lines()
            .find(|l| l.starts_with("VmRSS:"))
            .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
            .map_or(0, |kb| kb * 1024)
    }
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let at = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[at].as_secs_f64() * 1000.0
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn time_queries(label: &str, queries: &[SearchRequest], index: &SearchIndex, db: &Db) -> String {
    let mut times = Vec::with_capacity(queries.len());
    let mut hits = 0usize;
    for q in queries {
        let started = Instant::now();
        let r = index.search(db, q, &Access::all()).expect("search");
        times.push(started.elapsed());
        hits += r.hits.len();
    }
    times.sort();
    let (p50, p95, p99) = (percentile(&times, 0.50), percentile(&times, 0.95), percentile(&times, 0.99));
    let max = times.last().map_or(0.0, |d| d.as_secs_f64() * 1000.0);
    println!(
        "  {label:<8} p50 {p50:>8.3} ms   p95 {p95:>8.3} ms   p99 {p99:>8.3} ms   max {max:>8.3} ms   ({:.1} hits/query)",
        hits as f64 / queries.len().max(1) as f64
    );
    format!("\"{label}\": {{\"p50_ms\": {p50:.3}, \"p95_ms\": {p95:.3}, \"p99_ms\": {p99:.3}, \"max_ms\": {max:.3}}}")
}

fn main() {
    let args = parse();
    let _ = std::fs::remove_dir_all(&args.dir);
    std::fs::create_dir_all(&args.dir).expect("create scratch directory");
    let db_path = args.dir.join("bench.drip");
    let index_dir = args.dir.join("index");
    let embedder = HashEmbedder::new(args.dims);
    println!(
        "driply-search benchmark: {} documents, about {} words each, {} dimensions, keyword {:?}, vector {:?}, {}",
        args.docs,
        args.words,
        args.dims,
        args.keyword,
        args.vector,
        if args.encrypted { "encrypted database (sealed index)" } else { "plaintext database" }
    );

    // ---- load the database -------------------------------------------------------
    let options = Options {
        durability: Durability::Durable,
        encryption: args.encrypted.then(|| Encryption::raw_key([0x42; 32])),
        ..Options::default()
    };
    let db = Db::open(&db_path, options).expect("open database");
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let started = Instant::now();
    let (mut chunks, mut text_bytes) = (0u64, 0u64);
    let mut done = 0;
    while done < args.docs {
        let batch = (args.docs - done).min(1000);
        db.update(|tx| {
            for n in done..done + batch {
                let mut d = Document::new(&format!("doc{n:08}"), &text(&mut rng, args.words)).with_acl(["*"]);
                if args.vector.is_some() {
                    d.chunk_and_embed(&embedder, 512, 64)?;
                }
                chunks += d.chunks.len() as u64;
                text_bytes += d.text.len() as u64;
                put_document(tx, "docs", &d, driply_core::now_ms())?;
            }
            Ok(())
        })
        .expect("load");
        done += batch;
    }
    let load = started.elapsed();
    let db_bytes = db.info().expect("info").disk_bytes;
    println!(
        "database: loaded in {:.1} s ({:.0} docs/s, embedding included), {:.1} MiB on disk, {:.1} MiB of text, {} chunks",
        load.as_secs_f64(),
        args.docs as f64 / load.as_secs_f64(),
        mib(db_bytes),
        mib(text_bytes),
        chunks
    );
    let memory_before_index = memory_bytes();

    // ---- index ---------------------------------------------------------------------
    let make_config = |keyword: KeywordEngine, vector: Option<VectorEngine>, dir: Option<PathBuf>, name: &str| {
        let mut c = SearchConfig::new(["docs"]);
        c.name = name.to_string();
        c.keyword = keyword;
        c.vector =
            vector.map(|engine| VectorConfig { engine, model: embedder.model_id().to_string(), dimensions: args.dims });
        c.dir = dir;
        c.trim_outbox = false; // keep the events so the comparison index below can replay too
        c.snapshot_min_interval = Duration::from_secs(3600);
        c
    };
    let config = make_config(args.keyword, args.vector, Some(index_dir.clone()), "bench");
    let index = SearchIndex::open(&db, config.clone()).expect("open index");
    let started = Instant::now();
    let report = index.sync(&db).expect("sync");
    let sync = started.elapsed();
    let started = Instant::now();
    index.flush(&db).expect("flush");
    let flush = started.elapsed();
    let status = index.status(&db).expect("status");
    assert!(status.lag.is_caught_up(), "index did not catch up: {status:?}");
    let keyword_bytes = status.keyword.map_or(0, |k| k.stats.disk_bytes);
    let vector_bytes = status.vector.map_or(0, |v| v.stats.disk_bytes);
    let index_bytes = dir_bytes(&index_dir);
    let memory_after_index = memory_bytes();
    println!(
        "index: {} events applied in {:.1} s ({:.0} docs/s), saving took {:.1} s, storage \"{}\"",
        report.events,
        sync.as_secs_f64(),
        args.docs as f64 / sync.as_secs_f64(),
        flush.as_secs_f64(),
        status.storage
    );
    println!(
        "index size: {:.1} MiB total ({:.0} bytes/doc): keyword {:.1} MiB, vector {:.1} MiB",
        mib(index_bytes),
        index_bytes as f64 / args.docs as f64,
        mib(keyword_bytes),
        mib(vector_bytes)
    );
    println!(
        "memory: {:.0} MiB before indexing, {:.0} MiB with the index open",
        mib(memory_before_index),
        mib(memory_after_index)
    );

    // ---- queries -------------------------------------------------------------------
    let mut qrng = Rng(0x0123_4567_89AB_CDEF);
    let mut keyword_queries = Vec::new();
    let mut vector_queries = Vec::new();
    let mut hybrid_queries = Vec::new();
    for _ in 0..args.queries {
        // Two or three words of middling frequency, and the vector of a fresh text.
        let words: Vec<String> = (0..2 + qrng.next() % 2).map(|_| format!("w{:x}", 50 + qrng.zipf(20_000.0))).collect();
        let words = words.join(" ");
        let vector = embedder.embed_one(&text(&mut qrng, 12));
        keyword_queries.push(SearchRequest::keyword(&words, 10));
        vector_queries.push(SearchRequest::vector(vector.clone(), 10));
        hybrid_queries.push(SearchRequest::hybrid(&words, vector, 10));
    }
    println!("query latency, one thread, top 10, database re-check included ({} queries each):", args.queries);
    let mut latency = Vec::new();
    if status.keyword.is_some() {
        time_queries("warm-up", &keyword_queries[..keyword_queries.len().min(50)], &index, &db);
        latency.push(time_queries("keyword", &keyword_queries, &index, &db));
    }
    if status.vector.is_some() {
        latency.push(time_queries("vector", &vector_queries, &index, &db));
    }
    if status.keyword.is_some() && status.vector.is_some() {
        latency.push(time_queries("hybrid", &hybrid_queries, &index, &db));
    }
    let memory_after_queries = memory_bytes();

    // ---- recall of the approximate index against exact search -----------------------
    let mut recall_json = String::from("null");
    if args.recall && args.vector == Some(VectorEngine::Usearch) {
        let exact = SearchIndex::open(&db, make_config(KeywordEngine::None, Some(VectorEngine::Exact), None, "exact"))
            .expect("open exact index");
        let started = Instant::now();
        exact.sync(&db).expect("sync exact");
        println!("exact vector index for comparison: built in {:.1} s", started.elapsed().as_secs_f64());
        let sample = &vector_queries[..vector_queries.len().min(200)];
        let (mut found, mut wanted) = (0usize, 0usize);
        for q in sample {
            let ids = |i: &SearchIndex| -> Vec<String> {
                i.search(&db, q, &Access::all()).expect("search").hits.into_iter().map(|h| h.document.id).collect()
            };
            let (truth, got) = (ids(&exact), ids(&index));
            wanted += truth.len();
            found += truth.iter().filter(|id| got.contains(id)).count();
        }
        let recall = found as f64 / wanted.max(1) as f64;
        println!("recall@10 of usearch against exact search: {recall:.3} ({} queries)", sample.len());
        latency.push(time_queries("exact", &vector_queries[..vector_queries.len().min(200)], &exact, &db));
        recall_json = format!("{recall:.4}");
    }

    // ---- restart and rebuild ---------------------------------------------------------
    drop(index);
    let started = Instant::now();
    let index = SearchIndex::open(&db, config).expect("reopen index");
    let reopened = index.sync(&db).expect("sync after reopen");
    let reopen = started.elapsed();
    println!(
        "restart: index reopened and checked in {:.1} s ({} events replayed, {} parts rebuilt)",
        reopen.as_secs_f64(),
        reopened.events,
        reopened.rebuilt_parts
    );
    let started = Instant::now();
    let rebuilt = index.rebuild(&db).expect("rebuild");
    let rebuild = started.elapsed();
    println!("rebuild from the records: {:.1} s ({} documents)", rebuild.as_secs_f64(), rebuilt.upserts);
    let memory_peak_seen = memory_after_index.max(memory_after_queries).max(memory_bytes());

    let json = format!(
        "{{\n  \"docs\": {}, \"words_per_doc\": {}, \"dimensions\": {}, \"chunks\": {}, \"keyword\": \"{:?}\", \"vector\": \"{:?}\", \"encrypted\": {},\n  \"storage\": \"{}\",\n  \"load_seconds\": {:.2}, \"database_bytes\": {}, \"text_bytes\": {},\n  \"index_seconds\": {:.2}, \"index_docs_per_second\": {:.0}, \"save_seconds\": {:.2},\n  \"index_bytes\": {}, \"keyword_index_bytes\": {}, \"vector_index_bytes\": {}, \"index_bytes_per_doc\": {:.0},\n  \"memory_before_index_bytes\": {}, \"memory_with_index_bytes\": {}, \"memory_highest_seen_bytes\": {},\n  \"latency\": {{{}}},\n  \"recall_at_10\": {},\n  \"reopen_seconds\": {:.2}, \"rebuild_seconds\": {:.2}\n}}\n",
        args.docs,
        args.words,
        args.dims,
        chunks,
        args.keyword,
        args.vector,
        args.encrypted,
        status.storage,
        load.as_secs_f64(),
        db_bytes,
        text_bytes,
        sync.as_secs_f64(),
        args.docs as f64 / sync.as_secs_f64(),
        flush.as_secs_f64(),
        index_bytes,
        keyword_bytes,
        vector_bytes,
        index_bytes as f64 / args.docs as f64,
        memory_before_index,
        memory_after_index,
        memory_peak_seen,
        latency.join(", "),
        recall_json,
        reopen.as_secs_f64(),
        rebuild.as_secs_f64(),
    );
    let out = args.dir.join("search-bench.json");
    std::fs::write(&out, &json).expect("write results");
    println!("results written to {}", out.display());
    drop(index);
    drop(db);
    if !args.keep {
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_dir_all(&index_dir);
    }
}
