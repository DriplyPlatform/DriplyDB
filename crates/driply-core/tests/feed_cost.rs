//! Measurements for ADR 0011, not checks. Run by hand:
//!   cargo test -p driply-core --all-features --release --test feed_cost -- --ignored --nocapture --test-threads=1
//!
//! 1. What holding one snapshot open costs while writers go on: file size afterwards, with and
//!    without the snapshot, per backend; for LMDB also how many rounds fit in a small map.
//! 2. What the change feed costs a write: time per commit and bytes on disk, feed off and on.

use driply_core::{BackendKind, Db, Durability, Error, FeedRetention, Options, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};

struct Temp(PathBuf, BackendKind);
impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        let p = std::env::temp_dir().join(format!("driply-cost-{}-{}-{name}.drip", std::process::id(), kind.as_str()));
        let t = Temp(p, kind);
        t.clean();
        t
    }
    fn clean(&self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        self.clean();
    }
}

fn mib(b: u64) -> String {
    format!("{:.1} MiB", b as f64 / 1048576.0)
}

const RECORDS: usize = 200;
const ROUNDS: usize = 20;

fn doc(round: usize) -> Value {
    Value::map([("round", Value::Int(round as i64)), ("body", Value::Bytes(vec![round as u8; 4096]))])
}

/// Write RECORDS records, then rewrite all of them ROUNDS times, one transaction per round,
/// optionally holding a snapshot taken after the first write. Returns bytes on disk at the end
/// (while the snapshot is still held) and the rounds completed before an error.
fn churn(kind: BackendKind, hold: bool, max_size: u64) -> (u64, usize, Option<Error>) {
    let t = Temp::new(kind, if hold { "hold" } else { "free" });
    let o = Options { backend: kind, max_size_bytes: max_size, ..Options::default() };
    let db = Db::open(&t.0, o).unwrap();
    db.update(|tx| {
        for i in 0..RECORDS {
            tx.put("c", &format!("r{i}"), &doc(0))?;
        }
        Ok(())
    })
    .unwrap();
    let snap = hold.then(|| db.snapshot("held", Duration::from_secs(600)).unwrap());
    let mut done = 0;
    let mut error = None;
    for round in 1..=ROUNDS {
        let r = db.update(|tx| {
            for i in 0..RECORDS {
                tx.put("c", &format!("r{i}"), &doc(round))?;
            }
            Ok(())
        });
        match r {
            Ok(()) => done += 1,
            Err(e) => {
                error = Some(e);
                break;
            }
        }
    }
    let bytes = db.info().unwrap().disk_bytes;
    drop(snap);
    (bytes, done, error)
}

#[test]
#[ignore]
fn cost_of_holding_a_snapshot() {
    println!(
        "Rewrite {RECORDS} records of 4 KiB, {ROUNDS} times (about {} of changes):",
        mib((RECORDS * ROUNDS * 4096) as u64)
    );
    for kind in BackendKind::available() {
        let (free, ..) = churn(kind, false, 1 << 30);
        let (held, ..) = churn(kind, true, 1 << 30);
        println!(
            "  {:6} on disk afterwards: {} without a snapshot, {} with one held",
            kind.as_str(),
            mib(free),
            mib(held)
        );
    }
    if BackendKind::available().contains(&BackendKind::Lmdb) {
        let size = 24 << 20;
        let (_, free, e1) = churn(BackendKind::Lmdb, false, size);
        let (_, held, e2) = churn(BackendKind::Lmdb, true, size);
        println!(
            "  lmdb with a {} map: {free} of {ROUNDS} rounds without a snapshot ({:?}), {held} with one held ({:?})",
            mib(size),
            e1.map(|e| e.code()),
            e2.map(|e| e.code())
        );
    }
}

fn timed(kind: BackendKind, feed: bool, durability: Durability, n: usize) -> (Duration, u64) {
    let t = Temp::new(kind, if feed { "feed" } else { "nofeed" });
    let db = Db::open(&t.0, Options { backend: kind, durability, ..Options::default() }).unwrap();
    if feed {
        db.enable_change_feed(FeedRetention { keep_commits: 1_000_000, max_commits: None }).unwrap();
    }
    let start = Instant::now();
    for i in 0..n {
        db.put(
            "c",
            &format!("r{}", i % 1000),
            &Value::map([("n", Value::Int(i as i64)), ("s", Value::from("x".repeat(200)))]),
        )
        .unwrap();
    }
    let took = start.elapsed();
    (took / n as u32, db.info().unwrap().disk_bytes)
}

#[test]
#[ignore]
fn cost_of_the_feed_per_commit() {
    for kind in BackendKind::available() {
        let (dur, n) =
            if kind == BackendKind::Lmdb { (Durability::Durable, 2_000) } else { (Durability::NoSync, 20_000) };
        let (off, off_bytes) = timed(kind, false, dur, n);
        let (on, on_bytes) = timed(kind, true, dur, n);
        println!(
            "  {:6} {:7} {n} single-record commits: {:?} per commit without the feed, {:?} with it; file {} vs {} ({} bytes more per retained commit)",
            kind.as_str(),
            dur.as_str(),
            off,
            on,
            mib(off_bytes),
            mib(on_bytes),
            (on_bytes.saturating_sub(off_bytes)) / n as u64
        );
    }
    let (off, _) = timed(BackendKind::Redb, false, Durability::Durable, 300);
    let (on, _) = timed(BackendKind::Redb, true, Durability::Durable, 300);
    println!("  redb   durable 300 single-record commits: {off:?} per commit without the feed, {on:?} with it");
}
