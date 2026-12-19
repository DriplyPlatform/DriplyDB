//! driply-bench: repeatable embedded workloads (DRIP-009).
//!
//! The parent process runs every (repetition, backend) pair in a fresh child
//! process, interleaving backends within each repetition so slow drift on the
//! machine affects all of them alike. A fresh process per run means memory and
//! I/O counters belong to that run alone. Each run uses a fresh database and a
//! fixed seed; the summary shows the median and the min..max range.
//!
//! Numbers are only comparable between runs on the same machine, filesystem,
//! build profile and durability mode, all of which are recorded in the output.
//! Not linked into the runtime.

mod proc_stats;

use driply_core::{BackendKind, Compression, Db, Durability, Encryption, Options, Read, Result, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone)]
struct Config {
    backends: Vec<BackendKind>,
    records: u64,
    value_bytes: usize,
    reps: usize,
    commits: usize,
    readers: Vec<usize>,
    durability: Durability,
    seed: u64,
    max_size_gib: u64,
    cache_mib: Option<usize>,
    encrypt: bool,
    /// Compress record values of the benchmark collection with this zstd level (ADR 0014).
    compress: Option<i32>,
    /// With `compress`: train a dictionary on the first 10,000 records, then use it.
    compress_dict: bool,
    /// Values are agent-memory documents with text (a map) instead of random bytes.
    text: bool,
    /// Run the secondary-index workload instead of the storage one.
    index: bool,
    out: Option<PathBuf>,
    dir: PathBuf,
    /// Set in child processes: run one repetition on one backend.
    worker: Option<(BackendKind, usize)>,
}

const USAGE: &str = "\
usage: driply-bench [options]
  --backends A,B,..  backends to compare (default: redb,sqlite,lmdb)
  --records N        records to load per run (default 20000)
  --value-bytes N    payload size, e.g. 128 or 4096 (default 128)
  --reps N           independent repetitions per backend (default 5)
  --commits N        commits measured per batch size (default 200)
  --readers A,B,..   reader thread counts (default 1,8,32)
  --seed N           base random seed (default fixed)
  --max-size-gib N   LMDB map size in GiB (default 64)
  --cache-mib N      page cache size for redb and SQLite (default 32)
  --encrypt          encrypt values at rest with a fixed raw test key (measures the cost of ADR 0003)
  --compress         compress record values with zstd (ADR 0014), level 3
  --compress-level N the same with zstd level N (1 to 19)
  --compress-dict    with --compress: train a dictionary on the first 10,000 records and use it
  --text             values are text documents (a map with a text field of about --value-bytes),
                     which compress like prose, instead of random bytes, which do not compress
  --index            run the secondary-index workload instead: the same DriplyQL queries by scan and
                     through an index, the time to build the index, and what it adds to writes
  --nosync           acknowledge commits without fsync (NOT durable; comparison only)
  --out FILE         also write all results as JSON
  --dir DIR          where to create scratch databases (default: system temp dir)";

fn parse_args(args: &[String]) -> std::result::Result<Config, String> {
    let mut c = Config {
        backends: BackendKind::available(),
        records: 20_000,
        value_bytes: 128,
        reps: 5,
        commits: 200,
        readers: vec![1, 8, 32],
        durability: Durability::Durable,
        seed: 0xD1B5_4A32_D192_ED03,
        max_size_gib: 64,
        cache_mib: None,
        encrypt: false,
        compress: None,
        compress_dict: false,
        text: false,
        index: false,
        out: None,
        dir: std::env::temp_dir(),
        worker: None,
    };
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let mut value = || it.next().cloned().ok_or(format!("{flag} needs a value"));
        let int = |s: String| s.parse::<u64>().map_err(|_| format!("not a number: {s}"));
        match flag.as_str() {
            "--backends" => {
                c.backends = value()?
                    .split(',')
                    .map(|s| BackendKind::parse(s.trim()).map_err(|e| e.to_string()))
                    .collect::<std::result::Result<_, _>>()?
            }
            "--records" => c.records = int(value()?)?.max(1),
            "--value-bytes" => c.value_bytes = int(value()?)? as usize,
            "--reps" => c.reps = int(value()?)?.max(1) as usize,
            "--commits" => c.commits = int(value()?)?.max(1) as usize,
            "--readers" => {
                c.readers = value()?
                    .split(',')
                    .map(|s| int(s.to_string()).map(|n| n.max(1) as usize))
                    .collect::<std::result::Result<_, _>>()?
            }
            "--seed" => c.seed = int(value()?)?,
            "--max-size-gib" => c.max_size_gib = int(value()?)?.max(1),
            "--encrypt" => c.encrypt = true,
            "--compress" => c.compress = Some(c.compress.unwrap_or(3)),
            "--compress-level" => c.compress = Some(int(value()?)? as i32),
            "--compress-dict" => c.compress_dict = true,
            "--text" => c.text = true,
            "--index" => c.index = true,
            "--cache-mib" => c.cache_mib = Some(int(value()?)? as usize),
            "--nosync" => c.durability = Durability::NoSync,
            "--out" => c.out = Some(PathBuf::from(value()?)),
            "--dir" => c.dir = PathBuf::from(value()?),
            "--worker" => {
                let spec = value()?;
                let (b, r) = spec.split_once(':').ok_or("--worker takes BACKEND:REP")?;
                c.worker = Some((BackendKind::parse(b).map_err(|e| e.to_string())?, int(r.to_string())? as usize));
            }
            other => return Err(format!("unknown option {other}")),
        }
    }
    Ok(c)
}

/// xorshift64*: small, fast, and fully determined by its seed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next() as u8).collect()
    }
}

/// A vocabulary of made-up words, drawn with Zipf frequencies (rank r has weight 1/r), so text
/// built from it compresses roughly like prose: frequent short words, a long tail of rare ones.
struct Words {
    words: Vec<String>,
    cumulative: Vec<f64>,
}

impl Words {
    fn new() -> Words {
        let mut rng = Rng(0x005E_ED0F_7E47);
        const SYL: &[&str] = &[
            "ka", "ri", "to", "ne", "sa", "mo", "lu", "pe", "an", "or", "is", "et", "ul", "ba", "di", "fo", "ge", "hi",
            "jo", "vu", "we", "xa", "yo", "ze", "th", "st", "re", "in", "on", "er",
        ];
        let words: Vec<String> = (0..4000)
            .map(|i| {
                let n = 1 + (i % 4) + usize::from(i > 200) + usize::from(i > 1500);
                (0..n).map(|_| SYL[rng.below(SYL.len() as u64) as usize]).collect()
            })
            .collect();
        let mut total = 0.0;
        let cumulative = (0..words.len())
            .map(|r| {
                total += 1.0 / (r + 1) as f64;
                total
            })
            .collect();
        Words { words, cumulative }
    }

    fn word(&self, rng: &mut Rng) -> &str {
        let x = rng.unit() * self.cumulative[self.cumulative.len() - 1];
        let i = self.cumulative.partition_point(|c| *c < x).min(self.words.len() - 1);
        &self.words[i]
    }

    /// An agent-memory document whose text field is about `bytes` long.
    fn document(&self, rng: &mut Rng, bytes: usize) -> Value {
        let mut text = String::with_capacity(bytes + 16);
        while text.len() < bytes {
            let sentence = 4 + rng.below(14);
            for w in 0..sentence {
                if w > 0 {
                    text.push(' ');
                }
                text.push_str(self.word(rng));
                if rng.below(25) == 0 {
                    text.push_str(&format!(" {}", rng.below(100_000)));
                }
            }
            text.push_str(". ");
        }
        text.truncate(bytes);
        const KINDS: &[&str] = &["observation", "plan", "tool_result", "reflection", "summary"];
        Value::map([
            ("kind", Value::Str(KINDS[rng.below(KINDS.len() as u64) as usize].to_string())),
            ("agent", Value::Str(format!("agent-{}", rng.below(16)))),
            ("created_at", Value::Int(1_765_000_000_000 + rng.below(30 * 86_400_000) as i64)),
            ("importance", Value::Float(rng.unit())),
            ("tags", Value::List((0..rng.below(4)).map(|_| Value::Str(self.word(rng).to_string())).collect())),
            ("text", Value::Str(text)),
        ])
    }
}

/// The value of one benchmark record.
fn make_value(cfg: &Config, words: &Words, rng: &mut Rng) -> Value {
    if cfg.text {
        words.document(rng, cfg.value_bytes)
    } else {
        Value::Bytes(rng.bytes(cfg.value_bytes))
    }
}

/// 16-byte keys, spread across the keyspace so inserts are not sequential.
fn key(i: u64) -> String {
    format!("{:016x}", i.wrapping_mul(0x9E3779B97F4A7C15))
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

#[derive(Default)]
struct Metrics(BTreeMap<String, f64>);

impl Metrics {
    fn add(&mut self, name: &str, value: f64) {
        self.0.insert(name.to_string(), value);
    }
    fn latencies(&mut self, name: &str, unit: &str, scale: f64, mut samples: Vec<f64>) {
        samples.sort_by(f64::total_cmp);
        for (label, p) in [("p50", 0.50), ("p95", 0.95), ("p99", 0.99)] {
            self.add(&format!("{name} {label} ({unit})"), percentile(&samples, p) * scale);
        }
    }
}

const MIB: f64 = 1024.0 * 1024.0;

fn cleanup(kind: BackendKind, path: &Path) {
    let _ = std::fs::remove_file(path);
    for side in kind.sidecar_files(path) {
        let _ = std::fs::remove_file(side);
    }
}

/// Ask the operating system to drop its cached copy of a file, so the next read comes from
/// the disk. Windows only: opening a file with FILE_FLAG_NO_BUFFERING while no other handle
/// is open discards its cached pages. Returns false where this is not available.
#[cfg(windows)]
fn evict_from_os_cache(path: &Path) -> bool {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
    std::fs::OpenOptions::new().read(true).custom_flags(FILE_FLAG_NO_BUFFERING).open(path).is_ok()
}
#[cfg(not(windows))]
fn evict_from_os_cache(_path: &Path) -> bool {
    false
}

/// One repetition on one backend, in this (fresh) process.
fn run_once(cfg: &Config, kind: BackendKind, path: &Path, seed: u64, m: &mut Metrics) -> Result<()> {
    let opts = Options {
        backend: kind,
        durability: cfg.durability,
        encryption: cfg.encrypt.then(|| Encryption::raw_key([0x42; 32])),
        max_size_bytes: cfg.max_size_gib * 1024 * 1024 * 1024,
        cache_bytes: cfg.cache_mib.map_or(Options::default().cache_bytes, |m| m << 20),
        ..Options::default()
    };
    let mut rng = Rng(seed);
    let n = cfg.records;
    let base = proc_stats::sample();

    let t = Instant::now();
    let db = Db::open(path, opts.clone())?;
    m.add("open new database (ms)", t.elapsed().as_secs_f64() * 1e3);
    let words = Words::new();
    let compression = cfg.compress.map(|level| Compression { level, ..Compression::default() });
    if compression.is_some() {
        db.set_compression("bench", compression.clone())?;
    }
    let mut dict_time = 0.0;
    if let (Some(b), Some(a)) = (base, proc_stats::sample()) {
        m.add("memory: working set added by open (MiB)", a.working_set.saturating_sub(b.working_set) as f64 / MIB);
    }

    // Bulk load in batches of 1000 durable commits.
    let io0 = proc_stats::sample();
    let logical0 = db.info()?.logical_bytes;
    let t = Instant::now();
    let mut i = 0;
    while i < n {
        let end = (i + 1000).min(n);
        if cfg.compress_dict && i == 10_000 {
            if let Some(c) = &compression {
                // Train on what is there, switch to the dictionary, rewrite those records.
                let t = Instant::now();
                let dict = db.train_dictionary("bench", 10_000, 110 * 1024)?;
                db.set_compression("bench", Some(Compression { dictionary: Some(dict), ..c.clone() }))?;
                db.recompress("bench", 1000)?;
                dict_time = t.elapsed().as_secs_f64();
            }
        }
        db.update(|tx| {
            for j in i..end {
                tx.put("bench", &key(j), &make_value(cfg, &words, &mut rng))?;
            }
            Ok(())
        })?;
        i = end;
    }
    // Dictionary training and the rewrite it triggers are reported on their own.
    m.add("load, batch 1000 (records/s)", n as f64 / (t.elapsed().as_secs_f64() - dict_time).max(1e-9));
    let info = db.info()?;
    if let (Some(a), Some(b)) = (io0, proc_stats::sample()) {
        let logical = info.logical_bytes.saturating_sub(logical0).max(1) as f64;
        m.add("load: bytes written per logical byte", b.write_bytes.saturating_sub(a.write_bytes) as f64 / logical);
    }
    m.add("disk footprint (bytes/record)", info.disk_bytes as f64 / n as f64);
    m.add("disk footprint / logical bytes", info.disk_bytes as f64 / info.logical_bytes.max(1) as f64);
    m.add("logical bytes (stored, after compression) per record", info.logical_bytes as f64 / n as f64);
    if cfg.compress.is_some() {
        let s = db.read()?.compression_stats("bench")?;
        m.add("value bytes before compression per record", s.value_bytes as f64 / s.records.max(1) as f64);
        m.add("records stored compressed (%)", 100.0 * s.compressed as f64 / s.records.max(1) as f64);
        if cfg.compress_dict {
            m.add("dictionary: train + rewrite 10,000 records (s)", dict_time);
        }
    }

    drop(db);

    // Cold cache: the file is not in the OS page cache and the database's own cache is empty.
    // Not measured for LMDB: the trick does not evict a memory-mapped file (first reads
    // stayed at warm speed when tried), so the number would be misleading.
    let mut evicted = kind.as_str() != "lmdb" && evict_from_os_cache(path);
    for side in kind.sidecar_files(path) {
        if side.exists() {
            evicted &= evict_from_os_cache(&side);
        }
    }
    if evicted {
        let mut cold_rng = Rng(seed ^ 0xC01D_C01D_C01D_C01D);
        let t = Instant::now();
        let db = Db::open(path, opts.clone())?;
        m.add("cold open (ms)", t.elapsed().as_secs_f64() * 1e3);
        let cold_reads = n.min(1_000);
        let mut samples = Vec::with_capacity(cold_reads as usize);
        let t = Instant::now();
        for _ in 0..cold_reads {
            let s = Instant::now();
            let found = db.get("bench", &key(cold_rng.below(n)))?;
            samples.push(s.elapsed().as_secs_f64());
            assert!(found.is_some(), "benchmark record missing");
        }
        m.add("cold point read, uniform, first 1000 (ops/s)", cold_reads as f64 / t.elapsed().as_secs_f64());
        m.latencies("cold point read, uniform, first 1000", "µs", 1e6, samples);
        drop(db);
    }

    // Warm reopen: the file is in the OS page cache.
    let mut opens = Vec::new();
    for _ in 0..5 {
        let t = Instant::now();
        let db = Db::open(path, opts.clone())?;
        opens.push(t.elapsed().as_secs_f64());
        drop(db);
    }
    m.latencies("warm reopen", "ms", 1e3, opens);
    let db = Arc::new(Db::open(path, opts.clone())?);
    if let Some(s) = proc_stats::sample() {
        m.add("memory: working set after reopen, idle (MiB)", s.working_set as f64 / MIB);
    }

    // Point reads: one snapshot per lookup, as an application would do.
    let reads = n.clamp(1_000, 100_000);
    for (dist, skewed) in [("uniform", false), ("skewed", true)] {
        let mut samples = Vec::with_capacity(reads as usize);
        let t = Instant::now();
        for _ in 0..reads {
            let i = if skewed { (rng.unit().powi(3) * n as f64) as u64 } else { rng.below(n) };
            let s = Instant::now();
            let found = db.get("bench", &key(i.min(n - 1)))?;
            samples.push(s.elapsed().as_secs_f64());
            assert!(found.is_some(), "benchmark record missing");
        }
        m.add(&format!("point read, {dist}, 1 thread (ops/s)"), reads as f64 / t.elapsed().as_secs_f64());
        m.latencies(&format!("point read, {dist}"), "µs", 1e6, samples);
    }
    // Several reads in one snapshot: isolates lookup cost from snapshot setup.
    let mut samples = Vec::new();
    for _ in 0..(reads / 100).max(10) {
        let r = db.read()?;
        let s = Instant::now();
        for _ in 0..100 {
            r.get("bench", &key(rng.below(n)))?;
        }
        samples.push(s.elapsed().as_secs_f64() / 100.0);
    }
    m.latencies("point read inside open snapshot", "µs", 1e6, samples);

    for &threads in cfg.readers.iter().filter(|t| **t > 1) {
        let start = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let db = db.clone();
                let mut rng = Rng(seed ^ (t as u64 + 1).wrapping_mul(0xA24BAED4963EE407));
                let per_thread = (reads / threads as u64).max(1_000);
                std::thread::spawn(move || -> Result<u64> {
                    for _ in 0..per_thread {
                        db.get("bench", &key(rng.below(n)))?;
                    }
                    Ok(per_thread)
                })
            })
            .collect();
        let mut total = 0;
        for h in handles {
            total += h.join().expect("reader thread panicked")?;
        }
        m.add(
            &format!("point read, uniform, {threads} threads (ops/s total)"),
            total as f64 / start.elapsed().as_secs_f64(),
        );
    }

    let mut samples = Vec::new();
    for _ in 0..50 {
        let r = db.read()?;
        let s = Instant::now();
        let rows = r.scan("bench", Some(&key(rng.below(n))), 1000)?;
        samples.push(s.elapsed().as_secs_f64() / rows.len().max(1) as f64);
    }
    m.latencies("range scan, per record", "µs", 1e6, samples);

    // Commit latency by batch size: fresh keys, one commit per batch.
    let mut next = n;
    for batch in [1u64, 100, 1000] {
        let commits = if batch == 1000 { cfg.commits.min(20) } else { cfg.commits };
        let mut samples = Vec::with_capacity(commits);
        let io0 = proc_stats::sample();
        let logical0 = db.info()?.logical_bytes;
        let t = Instant::now();
        for _ in 0..commits {
            let s = Instant::now();
            db.update(|tx| {
                for _ in 0..batch {
                    tx.put("bench", &key(next), &make_value(cfg, &words, &mut rng))?;
                    next += 1;
                }
                Ok(())
            })?;
            samples.push(s.elapsed().as_secs_f64());
        }
        m.add(
            &format!("write, batch {batch} (records/s)"),
            (commits as u64 * batch) as f64 / t.elapsed().as_secs_f64(),
        );
        m.latencies(&format!("commit, batch {batch}"), "ms", 1e3, samples);
        if let (Some(a), Some(b)) = (io0, proc_stats::sample()) {
            let logical = db.info()?.logical_bytes.saturating_sub(logical0).max(1) as f64;
            m.add(
                &format!("batch {batch}: bytes written per logical byte"),
                b.write_bytes.saturating_sub(a.write_bytes) as f64 / logical,
            );
        }
    }

    // Agent step: checkpoint CAS + event append + record update, one commit.
    let mut samples = Vec::with_capacity(cfg.commits);
    for step in 0..cfg.commits as u64 {
        let payload =
            Value::map([("step", Value::Int(step as i64)), ("blob", Value::Bytes(rng.bytes(cfg.value_bytes)))]);
        let s = Instant::now();
        db.update(|tx| {
            tx.checkpoint("agent", step, &payload)?;
            tx.append("agent_events", &format!("step-{step}"), &payload)?;
            tx.put("agent_state", "current", &payload)?;
            Ok(())
        })?;
        samples.push(s.elapsed().as_secs_f64());
    }
    m.latencies("agent step (checkpoint+event+record)", "ms", 1e3, samples);

    if let Some(s) = proc_stats::sample() {
        m.add("memory: peak working set (MiB)", s.peak_working_set as f64 / MIB);
        m.add("memory: private bytes at end (MiB)", s.private_bytes as f64 / MIB);
    }
    Ok(())
}

fn worker(cfg: &Config, kind: BackendKind, rep: usize) -> ! {
    let path = cfg.dir.join(format!("driply-bench-{}-{}-{rep}.drip", std::process::id(), kind.as_str()));
    cleanup(kind, &path);
    let mut m = Metrics::default();
    let seed = cfg.seed ^ (rep as u64 + 1).wrapping_mul(0x9E3779B97F4A7C15);
    let result =
        if cfg.index { run_index(cfg, kind, &path, seed, &mut m) } else { run_once(cfg, kind, &path, seed, &mut m) };
    cleanup(kind, &path);
    match result {
        Ok(()) => {
            println!("{}", serde_json::to_string(&m.0).unwrap_or_default());
            std::process::exit(0)
        }
        Err(e) => {
            eprintln!("error: {} repetition {rep}: {e}", kind.as_str());
            std::process::exit(1)
        }
    }
}

fn main() {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut cfg = match parse_args(&raw) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            std::process::exit(2);
        }
    };
    if let Some((kind, rep)) = cfg.worker {
        worker(&cfg, kind, rep);
    }

    let profile = if cfg!(debug_assertions) { "debug" } else { "release" };
    let cpus = std::thread::available_parallelism().map_or(0, |n| n.get());
    let names: Vec<&str> = cfg.backends.iter().map(|b| b.as_str()).collect();
    println!(
        "DriplyBench {}  |  backends {}  |  durability {}  |  encryption at rest {}  |  compression {}  |  values {}",
        env!("CARGO_PKG_VERSION"),
        names.join(", "),
        cfg.durability.as_str(),
        if cfg.encrypt { "ON" } else { "off" },
        match (cfg.compress, cfg.compress_dict) {
            (None, _) => "off".to_string(),
            (Some(l), false) => format!("zstd level {l}"),
            (Some(l), true) => format!("zstd level {l} + dictionary"),
        },
        if cfg.text { "text documents" } else { "random bytes" }
    );
    println!(
        "{} {}  |  {cpus} logical CPUs  |  {profile} build  |  {} records x {} B values, 16 B keys  |  {} reps, one process per run",
        std::env::consts::OS,
        std::env::consts::ARCH,
        cfg.records,
        cfg.value_bytes,
        cfg.reps
    );
    println!("scratch dir: {}", cfg.dir.display());
    if profile == "debug" {
        println!("WARNING: debug build; timings are not representative. Use --release.");
    }
    if cfg.durability == Durability::NoSync {
        println!("WARNING: --nosync commits are not durable; do not compare them with durable results.");
        if cfg.backends.iter().any(|k| k.as_str() == "lmdb") {
            println!("NOTE: LMDB refuses no-sync mode (threat model T32); it is skipped in this run.");
            cfg.backends.retain(|k| k.as_str() != "lmdb");
        }
    }

    let exe = std::env::current_exe().expect("own executable path");
    // backend -> metric -> one value per repetition
    let mut results: BTreeMap<BackendKind, BTreeMap<String, Vec<f64>>> = BTreeMap::new();
    let started = Instant::now();
    for rep in 0..cfg.reps {
        for &kind in &cfg.backends {
            let out = Command::new(&exe)
                .args(&raw)
                .args(["--worker", &format!("{}:{rep}", kind.as_str())])
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .output()
                .expect("spawn benchmark worker");
            if !out.status.success() {
                eprintln!("error: {} repetition {rep} failed", kind.as_str());
                std::process::exit(1);
            }
            let line = String::from_utf8_lossy(&out.stdout);
            let metrics: BTreeMap<String, f64> = match serde_json::from_str(line.trim()) {
                Ok(m) => m,
                Err(e) => {
                    eprintln!("error: unreadable worker output ({e}): {line}");
                    std::process::exit(1);
                }
            };
            let slot = results.entry(kind).or_default();
            for (name, v) in metrics {
                slot.entry(name).or_default().push(v);
            }
            eprintln!(
                "  rep {}/{} {:<6} done ({:.0} s elapsed)",
                rep + 1,
                cfg.reps,
                kind.as_str(),
                started.elapsed().as_secs_f64()
            );
        }
    }

    let summary = |values: &[f64]| {
        let mut s = values.to_vec();
        s.sort_by(f64::total_cmp);
        (percentile(&s, 0.5), s[0], s[s.len() - 1])
    };
    let fmt = |v: f64| {
        if v >= 100_000.0 {
            format!("{v:.0}")
        } else if v >= 100.0 {
            format!("{v:.1}")
        } else {
            format!("{v:.3}")
        }
    };
    let mut names: Vec<&String> = results.values().flat_map(|m| m.keys()).collect();
    names.sort();
    names.dedup();
    print!("\n{:<50}", "metric (median, [min - max])");
    for kind in &cfg.backends {
        print!(" {:>30}", kind.as_str());
    }
    println!();
    for name in &names {
        print!("{name:<50}");
        for kind in &cfg.backends {
            match results.get(kind).and_then(|m| m.get(*name)) {
                Some(v) => {
                    let (med, lo, hi) = summary(v);
                    print!(" {:>30}", format!("{} [{} - {}]", fmt(med), fmt(lo), fmt(hi)));
                }
                None => print!(" {:>30}", "-"),
            }
        }
        println!();
    }

    if let Some(out) = &cfg.out {
        let mut per_backend = serde_json::Map::new();
        for (kind, metrics) in &results {
            let mut obj = serde_json::Map::new();
            for (name, values) in metrics {
                let (median, min, max) = summary(values);
                obj.insert(
                    name.clone(),
                    serde_json::json!({ "median": median, "min": min, "max": max, "runs": values }),
                );
            }
            per_backend.insert(kind.as_str().to_string(), serde_json::Value::Object(obj));
        }
        let doc = serde_json::json!({
            "tool": "driply-bench",
            "version": env!("CARGO_PKG_VERSION"),
            "environment": {
                "os": std::env::consts::OS, "arch": std::env::consts::ARCH, "logical_cpus": cpus,
                "build_profile": profile, "durability": cfg.durability.as_str(),
                "scratch_dir": cfg.dir.display().to_string(),
                "memory_and_io_counters": proc_stats::SOURCE,
            },
            "config": {
                "backends": cfg.backends.iter().map(|b| b.as_str()).collect::<Vec<_>>(),
                "records": cfg.records, "value_bytes": cfg.value_bytes, "key_bytes": 16,
                "repetitions": cfg.reps, "commits_per_batch_size": cfg.commits,
                "reader_threads": cfg.readers, "seed": cfg.seed, "process_per_run": true,
                "encrypted_at_rest": cfg.encrypt,
                "compression_level": cfg.compress, "compression_dictionary": cfg.compress_dict,
                "text_values": cfg.text,
            },
            "results": per_backend,
        });
        match std::fs::write(out, serde_json::to_string_pretty(&doc).unwrap_or_default()) {
            Ok(()) => println!("\nresults written to {}", out.display()),
            Err(e) => {
                eprintln!("error: cannot write {}: {e}", out.display());
                std::process::exit(1);
            }
        }
    }
}

/// The secondary-index workload (`--index`): one repetition on one backend.
///
/// Records are `{grp: i % groups, name, pad}` with 100 records per group, so an equality
/// filter on `grp` matches 100 records whatever the size of the collection. Every query
/// is timed first as a scan (no index exists yet), then again after the index is built.
/// The answers of both runs are compared, so a wrong index plan fails the benchmark.
fn run_index(cfg: &Config, kind: BackendKind, path: &Path, seed: u64, m: &mut Metrics) -> Result<()> {
    use driply_core::IndexOptions;
    use driply_ql::{run, ExecOptions, Params};

    let opts = Options {
        backend: kind,
        durability: cfg.durability,
        encryption: cfg.encrypt.then(|| Encryption::raw_key([0x42; 32])),
        max_size_bytes: cfg.max_size_gib * 1024 * 1024 * 1024,
        cache_bytes: cfg.cache_mib.map_or(Options::default().cache_bytes, |m| m << 20),
        ..Options::default()
    };
    let mut rng = Rng(seed);
    let n = cfg.records;
    let groups = (n / 100).max(1);
    let record = |i: u64, rng: &mut Rng| {
        Value::map([
            ("grp", Value::Int((i % groups) as i64)),
            ("name", Value::from(format!("name-{i}"))),
            ("pad", Value::Bytes(rng.bytes(cfg.value_bytes))),
        ])
    };
    let db = Db::open(path, opts)?;

    let t = Instant::now();
    for chunk in 0..n.div_ceil(10_000) {
        db.update(|tx| {
            for i in chunk * 10_000..((chunk + 1) * 10_000).min(n) {
                tx.put("r", &key(i), &record(i, &mut rng))?;
            }
            Ok(())
        })?;
    }
    m.add("load without index (s)", t.elapsed().as_secs_f64());
    m.add("disk size without index (MiB)", db.info()?.disk_bytes as f64 / MIB);

    // Four query shapes. `$a`/`$b` are picked per run from the same seeded sequence for
    // the scan and the index pass, so both answer exactly the same questions.
    let queries: [(&str, &str); 4] = [
        ("filter == (100 records)", "from r | filter grp == $a"),
        ("count of filter ==", "from r | filter grp == $a | count"),
        ("filter range (1% of records)", "from r | filter grp >= $a | filter grp < $b | count"),
        ("top 10 by sort desc", "from r | sort grp desc | limit 10"),
    ];
    let exec = ExecOptions { max_scan_rows: (n as usize).saturating_mul(2).max(1000), ..ExecOptions::default() };
    let span = (groups / 100).max(1);
    let pass = |label: &str, samples: usize, m: &mut Metrics| -> Result<Vec<(u64, u64, u64)>> {
        let mut answers = Vec::new();
        let mut pick = Rng(seed ^ 0xA5A5);
        let snapshot = db.read()?;
        for (name, text) in queries {
            let (mut times, mut scanned) = (Vec::with_capacity(samples), 0u64);
            for _ in 0..samples {
                let a = pick.below(groups.saturating_sub(span).max(1)) as i64;
                let params =
                    Params::from([("a".to_string(), Value::Int(a)), ("b".to_string(), Value::Int(a + span as i64))]);
                let t = Instant::now();
                let out = run(&snapshot, text, &params, &exec)?;
                times.push(t.elapsed().as_secs_f64());
                scanned = out.scanned;
                let ids: u64 = out.rows.iter().map(|r| r.id.bytes().map(u64::from).sum::<u64>()).sum();
                answers.push((out.rows.len() as u64, out.count.unwrap_or(0), ids));
            }
            m.latencies(&format!("{label}: {name}"), "ms", 1e3, times);
            m.add(&format!("{label}: {name}, records read"), scanned as f64);
        }
        Ok(answers)
    };
    let single_commits = |label: &str, start: u64, rng: &mut Rng, m: &mut Metrics| -> Result<()> {
        let mut times = Vec::with_capacity(cfg.commits);
        for i in 0..cfg.commits as u64 {
            let v = record(start + i, rng);
            let t = Instant::now();
            db.put("r", &key(start + i), &v)?;
            times.push(t.elapsed().as_secs_f64());
        }
        m.latencies(&format!("{label}: single-record commit"), "ms", 1e3, times);
        let batch: Vec<(String, Value)> =
            (0..10_000u64).map(|i| (key(start + 1_000_000 + i), record(i, rng))).collect();
        let t = Instant::now();
        db.update(|tx| {
            for (id, v) in &batch {
                tx.put("r", id, v)?;
            }
            Ok(())
        })?;
        m.add(&format!("{label}: 10,000 records in one transaction (ms)"), t.elapsed().as_secs_f64() * 1e3);
        // Take them out again so both passes query the same data.
        db.update(|tx| {
            for i in 0..cfg.commits as u64 {
                tx.delete("r", &key(start + i))?;
            }
            for (id, _) in &batch {
                tx.delete("r", id)?;
            }
            Ok(())
        })
    };

    single_commits("no index", n, &mut rng, m)?;
    // A scan of the whole collection per query: a few samples are enough.
    let by_scan = pass("scan", 15, m)?;

    let t = Instant::now();
    db.create_index("r", "by_grp", "grp", &IndexOptions { reveal_values_in_encrypted_file: cfg.encrypt })?;
    m.add("build index over existing records (s)", t.elapsed().as_secs_f64());
    m.add("disk size with index (MiB)", db.info()?.disk_bytes as f64 / MIB);
    let plan = driply_ql::explain(
        &db.read()?,
        &driply_ql::parse(queries[0].1)?,
        &Params::from([("a".to_string(), Value::Int(0))]),
        &exec,
    )?;
    if !plan.contains("access: index by_grp") {
        return Err(driply_core::Error::invalid(format!("the planner did not choose the index:\n{plan}")));
    }
    single_commits("with index", n, &mut rng, m)?;
    let by_index = pass("index", 15, m)?;
    if by_scan != by_index {
        return Err(driply_core::Error::corrupt("index and scan plans gave different answers"));
    }
    // More samples for the percentiles of the fast path; the answers were checked above.
    pass("index", 300, m)?;
    let checks = db.verify_indexes()?;
    if !checks.iter().all(|c| c.is_consistent() && c.entries == n) {
        return Err(driply_core::Error::corrupt(format!("index does not match its records: {checks:?}")));
    }
    Ok(())
}
