//! Where does a redb DriplyDB file's space go? (DRIP-014 investigation, ADR 0014.)
//!
//! Loads N records the way `driply-bench` does (1000 per durable commit, keys spread over
//! the keyspace or in order), closes the database, opens the file with redb directly and
//! prints redb's own accounting: bytes in keys and values, branch and other metadata, free
//! space inside pages, free pages, then compacts it (both modes) and prints the file size.
//!
//! cargo run --release -p driply-bench --example redb_footprint -- RECORDS VALUE_BYTES [random|sequential] [text]
//!
//! Writes a scratch database in the system temp directory and deletes it afterwards.

use driply_core::{BackendKind, Db, Durability, Options, Value};
use redb::CompactionMode;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let n: u64 = args.first().and_then(|s| s.parse().ok()).unwrap_or(1_000_000);
    let value_bytes: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(128);
    let sequential = args.get(2).map(|s| s == "sequential").unwrap_or(false);
    let text = args.get(3).map(|s| s == "text").unwrap_or(false);
    let path = std::env::temp_dir().join(format!("driply-footprint-{}.drip", std::process::id()));
    let _ = std::fs::remove_file(&path);

    let opts = Options { backend: BackendKind::Redb, durability: Durability::Durable, ..Options::default() };
    let db = Db::open(&path, opts).expect("open");
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    let key = |i: u64| {
        if sequential {
            format!("{i:016x}")
        } else {
            format!("{:016x}", i.wrapping_mul(0x9E3779B97F4A7C15))
        }
    };
    let mut i = 0;
    while i < n {
        let end = (i + 1000).min(n);
        db.update(|tx| {
            for j in i..end {
                let v = if text {
                    Value::Str(driply_bench_text(&mut rng, value_bytes))
                } else {
                    Value::Bytes((0..value_bytes).map(|_| rng.next() as u8).collect())
                };
                tx.put("bench", &key(j), &v)?;
            }
            Ok(())
        })
        .expect("load");
        i = end;
    }
    let info = db.info().expect("info");
    drop(db);

    let file = std::fs::metadata(&path).unwrap().len();
    let logical = info.logical_bytes;
    println!("records {n}, value {value_bytes} B, keys {}", if sequential { "sequential" } else { "spread" });
    println!(
        "logical bytes (keys + stored values, as quota counts) {logical} = {:.1} B/record",
        logical as f64 / n as f64
    );
    println!("file {file} B = {:.1} B/record = {:.3} x logical", file as f64 / n as f64, file as f64 / logical as f64);

    let mut rdb = redb::Database::builder().open(&path).expect("redb open");
    let report = |rdb: &redb::Database, label: &str| {
        let file = std::fs::metadata(&path).unwrap().len();
        let w = rdb.begin_write().unwrap();
        let s = w.stats().unwrap();
        w.abort().unwrap();
        let ps = s.page_size() as u64;
        let alloc = s.allocated_pages() * ps;
        println!("--- {label}");
        println!(
            "  file {file} B ({:.1} B/record, {:.3} x logical); tree height {}",
            file as f64 / n as f64,
            file as f64 / logical as f64,
            s.tree_height()
        );
        println!(
            "  allocated pages {} x {ps} B = {alloc} B; leaf pages {} branch pages {}",
            s.allocated_pages(),
            s.leaf_pages(),
            s.branch_pages()
        );
        let pct = |b: u64| 100.0 * b as f64 / file as f64;
        println!("  stored key+value bytes   {:>12} ({:5.1}% of file)", s.stored_bytes(), pct(s.stored_bytes()));
        println!("  metadata bytes           {:>12} ({:5.1}%)", s.metadata_bytes(), pct(s.metadata_bytes()));
        println!("  fragmented bytes         {:>12} ({:5.1}%)", s.fragmented_bytes(), pct(s.fragmented_bytes()));
        println!(
            "  not allocated (free)     {:>12} ({:5.1}%)",
            file.saturating_sub(alloc),
            pct(file.saturating_sub(alloc))
        );
        println!(
            "  leaf fill: stored / (leaf pages x page) = {:.1}%",
            100.0 * s.stored_bytes() as f64 / (s.leaf_pages() * ps).max(1) as f64
        );
    };
    report(&rdb, "as loaded");
    let t = std::time::Instant::now();
    while rdb.compact(CompactionMode::Balanced).expect("compact") {}
    report(&rdb, &format!("after compact(Balanced), {:.1} s", t.elapsed().as_secs_f64()));
    let t = std::time::Instant::now();
    while rdb.compact(CompactionMode::Maximum).expect("compact") {}
    report(&rdb, &format!("after compact(Maximum), {:.1} s", t.elapsed().as_secs_f64()));
    drop(rdb);
    let _ = std::fs::remove_file(&path);
}

/// Words from a small vocabulary with a skewed choice: compresses roughly like English.
fn driply_bench_text(rng: &mut Rng, bytes: usize) -> String {
    const WORDS: &[&str] = &[
        "the",
        "agent",
        "memory",
        "of",
        "and",
        "to",
        "task",
        "a",
        "in",
        "is",
        "user",
        "tool",
        "result",
        "step",
        "for",
        "that",
        "with",
        "file",
        "search",
        "on",
        "plan",
        "error",
        "it",
        "was",
        "context",
        "this",
        "call",
        "returned",
        "model",
        "database",
        "record",
        "query",
        "summary",
        "next",
        "goal",
        "observation",
    ];
    let mut s = String::with_capacity(bytes + 16);
    while s.len() < bytes {
        let r = (rng.next() >> 11) as f64 / (1u64 << 53) as f64;
        let w = WORDS[((r * r) * WORDS.len() as f64) as usize];
        if !s.is_empty() {
            s.push(' ');
        }
        s.push_str(w);
        if rng.next().is_multiple_of(9) {
            s.push_str(&format!(" {}", rng.next() % 10_000));
        }
    }
    s.truncate(bytes);
    s
}
