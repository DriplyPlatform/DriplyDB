//! Deterministic fuzz-style tests for the DriplyQL parser and planner (DRIP-004, DRIP-008).
//!
//! Query text and `$parameters` come from callers who may be hostile (an agent building
//! queries from model output, say). Any text and any parameters must give a result or an
//! error: never a panic, a hang, or memory growth out of proportion to the input. Inputs
//! come from a seeded xorshift generator, so a failure names the target and input index
//! and replays exactly. This is random testing on the stable toolchain, not
//! coverage-guided fuzzing (see `fuzz/` for that).
//!
//! Generated queries are also executed against a small database holding every value
//! type, so the planner and evaluator see the odd cases the parser lets through.
//!
//! Each input runs under `catch_unwind`; a watchdog thread fails the test, naming the
//! input, if one runs longer than `PER_INPUT_LIMIT`. A counting allocator measures the
//! peak memory each input needed.

use driply_core::{Db, Error, Options, Value};
use driply_ql::{execute, explain, parse, ExecOptions, Params};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt::Debug;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct Counting;
thread_local! {
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}
#[global_allocator]
static ALLOC: Counting = Counting;
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = System.alloc(l);
        if !p.is_null() {
            note_alloc(l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l);
        let _ = LIVE.try_with(|c| c.set(c.get().saturating_sub(l.size())));
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let q = System.realloc(p, l, new);
        if !q.is_null() {
            let _ = LIVE.try_with(|c| c.set(c.get().saturating_sub(l.size())));
            note_alloc(new);
        }
        q
    }
}
fn note_alloc(n: usize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + n);
        let _ = PEAK.try_with(|p| p.set(p.get().max(live.get())));
    });
}
/// Reset the peak to the current live size; returns a baseline for `peak_since`.
fn peak_reset() -> usize {
    let live = LIVE.with(|c| c.get());
    PEAK.with(|p| p.set(live));
    live
}
fn peak_since(base: usize) -> usize {
    PEAK.with(|p| p.get()).saturating_sub(base)
}

#[derive(Clone)]
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn chance(&mut self, one_in: usize) -> bool {
        self.below(one_in) == 0
    }
    fn bytes_below(&mut self, n: usize) -> Vec<u8> {
        let len = self.below(n);
        self.bytes(len)
    }
    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }
}

const PER_INPUT_LIMIT: Duration = Duration::from_secs(5);

/// Run `count` inputs. Input `i` is `make(&mut Rng::new(seed + i), i)`, so any input can be
/// regenerated from its index. `check` must not panic, hang or exceed its memory bound.
fn fuzz<I: Debug>(
    name: &'static str,
    seed: u64,
    count: usize,
    make: impl Fn(&mut Rng, usize) -> I + Send + Sync + 'static,
    check: impl Fn(&I) + Send + Sync + 'static,
) {
    let make = Arc::new(make);
    let progress = Arc::new(AtomicUsize::new(0)); // index of the input now running
    let started = Arc::new(AtomicU64::new(0)); // ms since `t0` when it began
    let finished = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();
    let worker = {
        let (make, progress, started, finished) = (make.clone(), progress.clone(), started.clone(), finished.clone());
        std::thread::spawn(move || {
            let mut failures = Vec::new();
            for i in 0..count {
                let input = make(&mut Rng::new(seed.wrapping_add(i as u64)), i);
                progress.store(i, Ordering::SeqCst);
                started.store(t0.elapsed().as_millis() as u64, Ordering::SeqCst);
                if let Err(e) = catch_unwind(AssertUnwindSafe(|| check(&input))) {
                    let msg = e
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    let mut shown = format!("{input:?}");
                    shown.truncate(300);
                    failures.push(format!("input #{i}: {msg}\n    {shown}"));
                    if failures.len() >= 5 {
                        break;
                    }
                }
                finished.store(i + 1, Ordering::SeqCst);
            }
            failures
        })
    };
    loop {
        std::thread::sleep(Duration::from_millis(25));
        if worker.is_finished() {
            break;
        }
        let i = progress.load(Ordering::SeqCst);
        let ran_for = (t0.elapsed().as_millis() as u64).saturating_sub(started.load(Ordering::SeqCst));
        if finished.load(Ordering::SeqCst) <= i && ran_for > PER_INPUT_LIMIT.as_millis() as u64 {
            let mut shown = format!("{:?}", make(&mut Rng::new(seed.wrapping_add(i as u64)), i));
            shown.truncate(300);
            panic!(
                "{name}: input #{i} (seed {seed}) still running after {PER_INPUT_LIMIT:?}: probable hang\n    {shown}"
            );
        }
    }
    let failures = worker.join().expect("worker thread");
    assert!(failures.is_empty(), "{name}: {} failing input(s) (seed {seed}):\n{}", failures.len(), failures.join("\n"));
}

// ---------------------------------------------------------------------------
// Fixture database
// ---------------------------------------------------------------------------

const RECORDS: usize = 40;
/// The parser refuses longer text (`MAX_QUERY_BYTES` in the parser, 16 KiB).
const MAX_QUERY_BYTES: usize = 16 * 1024;

fn open_fixture(tag: &str) -> (Arc<Db>, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!("driply-ql-fuzz-{}-{tag}.drip", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Db::open(&path, Options::default()).unwrap();
    let mut r = Rng::new(7);
    db.update(|w| {
        for i in 0..RECORDS {
            let mut fields =
                vec![("n", Value::Int(r.below(10) as i64 - 3)), ("s", Value::Str(format!("s{}", r.below(6))))];
            match r.below(6) {
                0 => fields.push(("b", Value::Bool(r.chance(2)))),
                1 => fields.push(("x", Value::Null)),
                2 => fields.push(("f", Value::Float(r.below(100) as f64 / 7.0))),
                3 => fields.push(("x", Value::List(vec![Value::Int(1), Value::Str("a".into())]))),
                4 => fields.push(("x", Value::Bytes(vec![1, 2, 3]))),
                _ => fields.push(("x", Value::map([("deep", Value::Int(1))]))),
            }
            if r.chance(5) {
                fields.remove(0);
            }
            w.put("t", &format!("r{i:03}"), &Value::map(fields))?;
        }
        w.put("t", "scalar", &Value::Int(5))?;
        Ok(())
    })
    .unwrap();
    (Arc::new(db), path)
}

// ---------------------------------------------------------------------------
// Generators
// ---------------------------------------------------------------------------

const FIELDS: [&str; 10] = ["n", "s", "b", "x", "f", "id", "_version", "missing", "S", "_"];
const OPS: [&str; 8] = ["==", "!=", ">", ">=", "<", "<=", "=", "=>"];
const STRINGS: [&str; 8] =
    [r#""""#, r#""s1""#, r#""a\"b""#, r#""\\""#, r#""\n\t""#, r#""é日本""#, r#""r001""#, r#""\q""#];
const INTS: [&str; 9] =
    ["0", "1", "-1", "42", "9223372036854775807", "-9223372036854775808", "9223372036854775808", "1.5", "007"];

fn pick<'a>(r: &mut Rng, items: &[&'a str]) -> &'a str {
    items[r.below(items.len())]
}

fn param_text(r: &mut Rng) -> String {
    match r.below(9) {
        0 | 1 => pick(r, &STRINGS).into(),
        2 | 3 => pick(r, &INTS).into(),
        4 => ["true", "false", "null", "TRUE", "nil"][r.below(5)].into(),
        _ => format!("${}", ["p1", "p2", "p3", "p4", "nope", "_", "9", ""][r.below(8)]),
    }
}

fn stage_text(r: &mut Rng) -> String {
    match r.below(10) {
        0..=3 => format!("filter {} {} {}", pick(r, &FIELDS), pick(r, &OPS), param_text(r)),
        4 => {
            let n = 1 + r.below(4);
            format!("select {}", (0..n).map(|_| pick(r, &FIELDS)).collect::<Vec<_>>().join(", "))
        }
        5 | 6 => format!("sort {} {}", pick(r, &FIELDS), ["", "asc", "desc", "up"][r.below(4)]),
        7 => format!("limit {}", pick(r, &INTS)),
        8 => ["count", "search \"x\"", "as_of $p1", "search $p2"][r.below(4)].into(),
        _ => ["", "filter", "sort", "limit", "select", "nope"][r.below(6)].into(),
    }
}

fn structured_query(r: &mut Rng) -> String {
    let coll = match r.below(8) {
        0 => "missing".to_string(),
        1 => "x".repeat(60 + r.below(10)),
        2 => ["", "9t", "t-1", "é", "from"][r.below(5)].to_string(),
        _ => "t".to_string(),
    };
    let mut q = format!("from {coll}");
    let stages = if r.chance(20) { 60 + r.below(10) } else { r.below(6) };
    for _ in 0..stages {
        q.push_str([" | ", "|", " |\n", " "][if r.chance(8) { r.below(4) } else { 0 }]);
        q.push_str(&stage_text(r));
    }
    q
}

fn mutate_text(r: &mut Rng, s: &str) -> String {
    let alphabet: Vec<char> = "abc|$\"\\'()=<>!~-,. 0129\n\t\u{0}\u{e9}\u{2603}\u{1F600}".chars().collect();
    let mut chars: Vec<char> = s.chars().collect();
    for _ in 0..1 + r.below(5) {
        let i = r.below(chars.len().max(1));
        match r.below(4) {
            0 if !chars.is_empty() => chars[i] = alphabet[r.below(alphabet.len())],
            1 if !chars.is_empty() => {
                chars.remove(i);
            }
            2 if !chars.is_empty() => chars.truncate(i),
            _ => chars.insert(i.min(chars.len()), alphabet[r.below(alphabet.len())]),
        }
    }
    chars.into_iter().collect()
}

fn random_text(r: &mut Rng) -> String {
    match r.below(4) {
        0 => {
            let n = r.below(60);
            String::from_utf8_lossy(&r.bytes(n)).into_owned()
        }
        1 => {
            let n = r.below(80);
            (0..n).map(|_| char::from_u32(r.below(0x11_0000) as u32).unwrap_or('?')).collect()
        }
        _ => {
            let n = r.below(40);
            let words =
                ["from", "t", "filter", "select", "sort", "limit", "count", "|", ",", "==", "$", "\"", "\\", "1", "-"];
            (0..n).map(|_| format!("{} ", pick(r, &words))).collect()
        }
    }
}

/// Text sized at, below and above the query-length cap, and long single tokens.
fn hostile_text(r: &mut Rng) -> String {
    let cap = MAX_QUERY_BYTES;
    match r.below(7) {
        0 => format!("from t | filter s == \"{}\"", "a".repeat(cap - 24 + r.below(48))),
        1 => format!("from t{}", "x".repeat(cap + r.below(100))),
        2 => format!("from t{}", " | count".repeat(cap / 8 + r.below(3))),
        3 => format!("from t | filter n == {}", "9".repeat(cap - 22 + r.below(40))),
        4 => format!("from t | filter s == \"{}", "\\".repeat(r.below(cap))),
        5 => format!("from t | select {}", vec!["a"; cap / 3 + r.below(5)].join(",")),
        _ => format!("from t{}", "|".repeat(r.below(cap + 10))),
    }
}

fn query_text(r: &mut Rng, _i: usize) -> String {
    match r.below(10) {
        0..=3 => structured_query(r),
        4..=6 => {
            let q = structured_query(r);
            mutate_text(r, &q)
        }
        7 => random_text(r),
        8 => {
            let n = 1 + r.below(30);
            let seed = format!("from t | filter n >= $p1 | sort n desc | limit {n} | select s, n");
            mutate_text(r, &seed)
        }
        _ => hostile_text(r),
    }
}

fn random_param(r: &mut Rng) -> Value {
    match r.below(10) {
        0 => Value::Null,
        1 => Value::Bool(r.chance(2)),
        2 | 3 => Value::Int([0, 1, -1, 5, i64::MIN, i64::MAX][r.below(6)]),
        4 => Value::Float(f64::from_bits(r.next())),
        5 | 6 => Value::Str(["", "s1", "r001", "x", "é"][r.below(5)].to_string()),
        7 => Value::Str("z".repeat(r.below(20_000))),
        8 => Value::Bytes(r.bytes_below(50)),
        _ => {
            // Deeply nested list: a parameter value is never encoded, but it is cloned and checked.
            let mut v = Value::Int(1);
            for _ in 0..r.below(500) {
                v = Value::List(vec![v]);
            }
            v
        }
    }
}

type Case = (String, Vec<(String, Value)>, usize, bool);

fn make_case(r: &mut Rng, i: usize) -> Case {
    let text = query_text(r, i);
    let mut params = Vec::new();
    for k in 1..=4 {
        if !r.chance(4) {
            params.push((format!("p{k}"), random_param(r)));
        }
    }
    let max_scan = [0usize, 1, 5, 39, 40, 41, 100_000][r.below(7)];
    (text, params, max_scan, r.chance(8))
}

// ---------------------------------------------------------------------------
// Targets
// ---------------------------------------------------------------------------

#[test]
fn parser_and_planner_survive_generated_queries() {
    let (db, path) = open_fixture("plan");
    let db_for_check = db.clone();
    let parsed_ok = Arc::new(AtomicUsize::new(0));
    let ran_ok = Arc::new(AtomicUsize::new(0));
    let (ok_counter, ran_counter) = (parsed_ok.clone(), ran_ok.clone());
    fuzz("ql_parse_and_run", 0xD41B_0001, 60_000, make_case, move |(text, params, max_scan, restrict): &Case| {
        let db = &db_for_check;
        let base = peak_reset();
        let parsed = parse(text);
        let query = match parsed {
            Err(Error::InvalidInput(_)) => return,
            Err(other) => panic!("parse returned {other:?}, expected InvalidInput"),
            Ok(q) => q,
        };
        ok_counter.fetch_add(1, Ordering::Relaxed);
        let params: Params = params.iter().cloned().collect();
        let opts = ExecOptions {
            max_scan_rows: *max_scan,
            deadline: None,
            allowed_collections: restrict.then(|| vec!["other".to_string()]),
        };
        let r = db.read().unwrap();
        match execute(&r, &query, &params, &opts) {
            Ok(out) => {
                ran_counter.fetch_add(1, Ordering::Relaxed);
                assert!(out.scanned as usize <= *max_scan, "scanned {} with max_scan_rows {max_scan}", out.scanned);
                assert!(out.rows.len() <= RECORDS + 1);
                assert!(out.count.is_none() || out.rows.is_empty());
            }
            Err(Error::InvalidInput(_) | Error::QuotaExhausted(_) | Error::Unauthorized(_)) => {}
            Err(other) => panic!("unexpected error kind from execute: {other:?}"),
        }
        let _ = explain(&r, &query, &params, &opts);
        // The input is at most 16 KiB and the table is tiny, but parameters can be 20 KB strings
        // cloned a few times, and every stage clones the rows it touches.
        let peak = peak_since(base);
        assert!(peak < 24 * 1024 * 1024, "one query used {peak} bytes");
    });
    let _ = std::fs::remove_file(&path); // best effort: redb may still hold the file
                                         // The generator must reach the planner and the evaluator, or the run proves little.
    let (parsed, ran) = (parsed_ok.load(Ordering::Relaxed), ran_ok.load(Ordering::Relaxed));
    assert!(parsed > 8_000, "only {parsed} of 60000 generated queries parsed");
    assert!(ran > 3_000, "only {ran} parsed queries also executed without error");
}

#[test]
fn parser_alone_survives_random_text_at_volume() {
    fuzz(
        "ql_parse_only",
        0xD41B_0002,
        150_000,
        |r, i| {
            if r.chance(3) {
                random_text(r)
            } else {
                query_text(r, i)
            }
        },
        |text: &String| {
            let base = peak_reset();
            match parse(text) {
                Ok(q) => assert!(q.stages.len() <= 64),
                Err(Error::InvalidInput(_)) => {}
                Err(other) => panic!("parse returned {other:?}, expected InvalidInput"),
            }
            // Linear in the text: a (usize, char) pair per char, then a token per few chars (about 80x
            // at worst, for `a,a,a,...`). The 16 KiB cap on text bounds the total near 2 MB.
            let peak = peak_since(base);
            assert!(peak < 128 * text.len() + 64 * 1024, "{} bytes of text used {peak} bytes", text.len());
        },
    );
}
