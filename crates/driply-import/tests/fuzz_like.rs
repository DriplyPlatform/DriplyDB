//! Deterministic fuzz-style tests of the import readers (DRIP-018, docs/threat-model.md T34).
//!
//! A file handed to `driply import` is untrusted. Whatever its bytes, the readers must
//! return rows, rejected rows or an error: never a panic, a hang, or memory that grows
//! with the input. These tests feed the JSON Lines, JSON array and CSV readers random
//! bytes and mutated valid documents (flipped, inserted, repeated, truncated bytes, and
//! inserted quotes, brackets, separators and invalid UTF-8), and feed the SQLite reader
//! mutated copies of a real database file. Inputs come from a seeded xorshift generator,
//! so a failure names the format and input number and replays exactly.
//!
//! Each input runs under `catch_unwind`. Memory is checked with a counting allocator:
//! with a 4 KiB record limit, no input may make the reading thread hold more than
//! `MEMORY_LIMIT` at once, including inputs of 16 MiB (64 MiB in a release build) that are a single record. A
//! watchdog thread stops the test, naming the input, if one runs longer than
//! `PER_INPUT_LIMIT`. This is random testing on the stable toolchain, not
//! coverage-guided fuzzing. For the SQLite reader the memory check does not see
//! SQLite's own (C) allocations or the reader thread; only panics, hangs and crashes
//! are checked there.

use driply_import::{scan_bytes, Format, IdMode, ImportOptions};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const RECORD_LIMIT: usize = 4096;
/// Two 256 KiB read buffers would fit several times; a 64 MiB record would not.
const MEMORY_LIMIT: usize = 4 << 20;
const PER_INPUT_LIMIT: Duration = Duration::from_secs(60);

struct Counting;
thread_local! {
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}
#[global_allocator]
static ALLOC: Counting = Counting;

fn note_alloc(size: usize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + size);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live.get())));
    });
}
fn note_free(size: usize) {
    let _ = LIVE.try_with(|live| live.set(live.get().saturating_sub(size)));
}

// SAFETY: every call is forwarded unchanged to the system allocator; the counters
// are plain thread-local cells and never touch the memory being managed.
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
        note_free(l.size());
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let q = System.realloc(p, l, new);
        if !q.is_null() {
            note_free(l.size());
            note_alloc(new);
        }
        q
    }
}

/// Run `f` and return the most memory this thread held during it, beyond what it held before.
fn peak_during<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = LIVE.with(Cell::get);
    PEAK.with(|p| p.set(before));
    let out = f();
    (out, PEAK.with(Cell::get).saturating_sub(before))
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// Fails the whole test run if one input takes too long (a hang cannot be caught any other way).
struct Watchdog {
    current: Arc<Mutex<(String, Instant)>>,
    stop: Arc<AtomicU64>,
}
impl Watchdog {
    fn start() -> Watchdog {
        let current = Arc::new(Mutex::new((String::new(), Instant::now())));
        let stop = Arc::new(AtomicU64::new(0));
        let (c, s) = (current.clone(), stop.clone());
        std::thread::spawn(move || {
            while s.load(Ordering::Relaxed) == 0 {
                std::thread::sleep(Duration::from_millis(500));
                let (label, since) = c.lock().unwrap().clone();
                if !label.is_empty() && since.elapsed() > PER_INPUT_LIMIT {
                    eprintln!("input {label} ran longer than {PER_INPUT_LIMIT:?}");
                    std::process::exit(101);
                }
            }
        });
        Watchdog { current, stop }
    }
    fn begin(&self, label: String) {
        *self.current.lock().unwrap() = (label, Instant::now());
    }
}
impl Drop for Watchdog {
    fn drop(&mut self) {
        self.stop.store(1, Ordering::Relaxed);
    }
}

const TOKENS: &[&[u8]] = &[
    b"\"",
    b"\"\"",
    b"\\",
    b"\\\"",
    b",",
    b";",
    b"\n",
    b"\r\n",
    b"\r",
    b"[",
    b"]",
    b"{",
    b"}",
    b":",
    b"\xff",
    b"\xc3",
    b"\xed\xa0\x80",
    b"\xef\xbb\xbf",
    b"\0",
    b"null",
    b"true",
    b"-",
    b"1e999",
    b"9999999999999999999999",
    b"\\u0000",
    b"\\ud800",
    b"\t",
    b" ",
    b"[[[[[[[[[[[[[[[[",
    b"{\"a\":",
    b"\"id\":",
];

fn mutate(rng: &mut Rng, seed: &[u8]) -> Vec<u8> {
    let mut v = seed.to_vec();
    for _ in 0..1 + rng.below(6) {
        let at = rng.below(v.len() + 1);
        match rng.below(9) {
            0 if !v.is_empty() => {
                let i = at.min(v.len() - 1);
                v[i] ^= 1 << rng.below(8);
            }
            1 if !v.is_empty() => {
                let i = at.min(v.len() - 1);
                v[i] = rng.next() as u8;
            }
            2 => v.insert(at, rng.next() as u8),
            3 if !v.is_empty() => {
                v.remove(at.min(v.len() - 1));
            }
            4 => v.truncate(at),
            5 => {
                let token = TOKENS[rng.below(TOKENS.len())];
                v.splice(at..at, token.iter().copied());
            }
            6 if !v.is_empty() => {
                // Repeat a slice, sometimes many times (long fields, deep nesting).
                let from = rng.below(v.len());
                let len = 1 + rng.below((v.len() - from).min(40));
                let piece = v[from..from + len].to_vec();
                let times = if rng.below(4) == 0 { 200 + rng.below(2000) } else { 1 + rng.below(4) };
                let repeated: Vec<u8> = std::iter::repeat_n(piece, times).flatten().collect();
                v.splice(at..at, repeated);
            }
            7 => {
                // One long run of a single byte: an enormous field, line or nesting.
                let byte = [b'a', b'"', b'[', b',', b'\n', b' ', b'{', 0xff][rng.below(8)];
                let run = vec![byte; 1000 + rng.below(100_000)];
                v.splice(at..at, run);
            }
            _ => {
                let token = TOKENS[rng.below(TOKENS.len())];
                let end = (at + token.len()).min(v.len());
                v.splice(at..end, token.iter().copied());
            }
        }
    }
    v
}

fn random_bytes(rng: &mut Rng) -> Vec<u8> {
    let len = rng.below(3000);
    // Half the time, bytes that are mostly the characters the formats care about.
    let structural = rng.below(2) == 0;
    (0..len).map(|_| if structural { b"\"\\,\n\r[]{}:a1 .-e\xff"[rng.below(17)] } else { rng.next() as u8 }).collect()
}

fn options(id: IdMode) -> ImportOptions {
    let mut o = ImportOptions::new("in-memory", "c");
    o.max_record_bytes = RECORD_LIMIT;
    o.id = id;
    o
}

fn seeds(format: Format) -> Vec<Vec<u8>> {
    let texts: &[&str] = match format {
        Format::JsonLines => &[
            "{\"id\":\"a\",\"n\":1,\"f\":1.5,\"t\":true,\"z\":null,\"l\":[1,[2,{\"k\":\"v\"}]]}\n{\"id\":\"b\"}\n\n{\"id\":3,\"s\":\"\\u00e9\\n\\\"\"}\n",
            "1\n\"two\"\n[3]\nnull\n",
            "{\"id\":\"only\"}",
        ],
        Format::JsonArray => &[
            "[{\"id\":\"a\",\"n\":1,\"l\":[1,[2,{\"k\":\"v ]}\"}]]},\n {\"id\":\"b\",\"s\":\"\\\"\\\\\"} , {\"id\":3}]",
            "[1, \"two\", null, true, 2.5e3, [3], {}]",
            "[]",
        ],
        _ => &[
            "id,name,age,price,ok\na,\"Smith, Ann\",30,9.5,true\nb,\"two\nlines\",,10,false\r\nc,\"q\"\"uote\",-4,1e3,TRUE\n",
            "id;x\n1;2\n3;4\n",
            "id\n1\n\n2",
        ],
    };
    texts.iter().map(|t| t.as_bytes().to_vec()).collect()
}

fn check(watchdog: &Watchdog, format: Format, label: String, input: Vec<u8>, opts: &ImportOptions) -> bool {
    watchdog.begin(label.clone());
    let (outcome, peak) = peak_during(|| catch_unwind(AssertUnwindSafe(|| scan_bytes(format, input, opts))));
    let result = outcome.unwrap_or_else(|_| panic!("input {label} made the {} reader panic", format.as_str()));
    assert!(peak < MEMORY_LIMIT, "input {label} made the {} reader hold {peak} bytes", format.as_str());
    result.is_ok()
}

fn fuzz(format: Format, seed: u64) {
    let watchdog = Watchdog::start();
    let mut rng = Rng(seed);
    let seeds = seeds(format);
    let rounds = if cfg!(debug_assertions) { 4000 } else { 20_000 };
    let (mut ok, mut errors) = (0u32, 0u32);
    for i in 0..rounds {
        let pick = rng.below(seeds.len());
        let input = if i % 5 == 0 { random_bytes(&mut rng) } else { mutate(&mut rng, &seeds[pick]) };
        let mut opts = options(match rng.below(3) {
            0 => IdMode::Row,
            1 => IdMode::Default,
            _ => IdMode::Field("n".into()),
        });
        if format == Format::Csv {
            opts.csv.delimiter = Some([b',', b';', b'\t', b'a', 0xff][rng.below(5)]);
            opts.csv.header = rng.below(4) != 0;
            opts.csv.infer_rows = [0, 1, 1000][rng.below(3)];
        }
        if check(&watchdog, format, format!("{}#{i}", format.as_str()), input, &opts) {
            ok += 1;
        } else {
            errors += 1;
        }
    }
    // The mix must exercise both outcomes, or the test is not testing much.
    assert!(
        // (JSON Lines has no fatal errors: a bad line is one rejected row.)
        ok > rounds / 20 && (errors > 0 || format == Format::JsonLines),
        "{}: {ok} read to the end, {errors} stopped with an error",
        format.as_str()
    );
}

#[test]
fn json_lines_reader_survives_hostile_input() {
    fuzz(Format::JsonLines, 0x9E37_79B9_7F4A_7C15);
}

#[test]
fn json_array_reader_survives_hostile_input() {
    fuzz(Format::JsonArray, 0xD1B5_4A32_D192_ED03);
}

#[test]
fn csv_reader_survives_hostile_input() {
    fuzz(Format::Csv, 0x94D0_49BB_1331_11EB);
}

/// One enormous record, in every shape that has no natural end, must not be held in memory.
#[test]
fn enormous_single_records_do_not_use_memory_in_proportion() {
    // 16 MiB in a debug build (four times the memory limit) keeps the test quick.
    const BIG: usize = if cfg!(debug_assertions) { 16 << 20 } else { 64 << 20 };
    let watchdog = Watchdog::start();
    let build = |prefix: &[u8], fill: u8, suffix: &[u8]| {
        let mut v = Vec::with_capacity(prefix.len() + BIG + suffix.len());
        v.extend_from_slice(prefix);
        v.resize(prefix.len() + BIG, fill);
        v.extend_from_slice(suffix);
        v
    };
    let cases: Vec<(Format, &str, Vec<u8>, u64)> = vec![
        (Format::JsonLines, "one endless line", build(b"", b'x', b""), 0),
        (Format::JsonLines, "a huge string, then a good row", build(b"{\"id\":\"", b'x', b"\"}\n{\"id\":\"ok\"}\n"), 1),
        (Format::JsonLines, "deep nesting", build(b"", b'[', b"\n1\n"), 1),
        (Format::JsonArray, "a huge string element", build(b"[\"", b'x', b"\", 1]"), 1),
        (Format::JsonArray, "an unterminated string", build(b"[\"", b'x', b""), 0),
        (Format::JsonArray, "deep nesting", build(b"[", b'[', b""), 0),
        (Format::JsonArray, "a number without end", build(b"[", b'1', b"]"), 0),
        (Format::Csv, "a huge quoted field", build(b"id,v\n1,\"", b'x', b"\"\n2,ok\n"), 1),
        (Format::Csv, "a quote that never closes", build(b"id,v\n1,\"", b'x', b""), 0),
        (Format::Csv, "a huge unquoted field", build(b"id,v\n1,", b'x', b"\n2,ok\n"), 1),
        (Format::Csv, "millions of fields", build(b"id,v\n1,", b',', b"\n2,ok\n"), 1),
        (Format::Csv, "a huge header", build(b"", b'h', b"\n1\n"), 0),
    ];
    for (format, name, input, expect_accepted) in cases {
        watchdog.begin(format!("{} / {name}", format.as_str()));
        let opts = options(IdMode::Row);
        let (outcome, peak) = peak_during(|| catch_unwind(AssertUnwindSafe(|| scan_bytes(format, input, &opts))));
        let result = outcome.unwrap_or_else(|_| panic!("{name}: panic"));
        assert!(peak < MEMORY_LIMIT, "{} / {name}: held {peak} bytes for a {BIG}-byte record", format.as_str());
        match result {
            Ok((accepted, rejected)) => {
                assert_eq!(accepted, expect_accepted, "{} / {name}", format.as_str());
                assert!(rejected >= 1, "{} / {name}: the huge record must be rejected", format.as_str());
            }
            Err(e) => assert_eq!(expect_accepted, 0, "{} / {name}: {e}", format.as_str()),
        }
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_reader_survives_damaged_database_files() {
    let dir = std::env::temp_dir().join(format!("driply-import-fuzz-sqlite-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let base_path = dir.join("base.db");
    {
        let conn = rusqlite::Connection::open(&base_path).unwrap();
        let mut sql = String::from(
            "PRAGMA page_size = 1024; CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL, data BLOB);
             CREATE INDEX t_name ON t (name);",
        );
        for i in 0..400 {
            sql.push_str(&format!(
                "INSERT INTO t VALUES ({i}, 'name {i} {}', {i}.25, x'{}');",
                "pad".repeat(i % 40),
                "ab".repeat(i % 300)
            ));
        }
        conn.execute_batch(&sql).unwrap();
    }
    let base = std::fs::read(&base_path).unwrap();
    let watchdog = Watchdog::start();
    let mut rng = Rng(0xBF58_476D_1CE4_E5B9);
    let rounds = if cfg!(debug_assertions) { 300 } else { 1500 };
    let (mut whole, mut partial, mut refused) = (0u32, 0u32, 0u32);
    for i in 0..rounds {
        let mut bytes = base.clone();
        match i % 4 {
            // A few flipped bits anywhere; the first 100 bytes are the file header.
            0 => {
                for _ in 0..1 + rng.below(8) {
                    let at = if rng.below(3) == 0 { rng.below(100) } else { rng.below(bytes.len()) };
                    bytes[at] ^= 1 << rng.below(8);
                }
            }
            // A run of random bytes.
            1 => {
                let at = rng.below(bytes.len());
                let len = (1 + rng.below(2048)).min(bytes.len() - at);
                for b in &mut bytes[at..at + len] {
                    *b = rng.next() as u8;
                }
            }
            // Cut short.
            2 => bytes.truncate(rng.below(bytes.len())),
            // One page copied over another.
            _ => {
                let pages = bytes.len() / 1024;
                let (from, to) = (rng.below(pages) * 1024, rng.below(pages) * 1024);
                let page = bytes[from..from + 1024].to_vec();
                bytes[to..to + 1024].copy_from_slice(&page);
            }
        }
        let path = dir.join(format!("case-{i}.db"));
        std::fs::write(&path, &bytes).unwrap();
        let mut opts = ImportOptions::new(&path, "c");
        opts.table = Some("t".into());
        opts.max_errors = u64::MAX;
        watchdog.begin(format!("sqlite#{i}"));
        let outcome = catch_unwind(AssertUnwindSafe(|| driply_import::dry_run(None, &opts, None)));
        match outcome.unwrap_or_else(|_| panic!("sqlite input #{i} made the reader panic")) {
            Ok(report) if report.rows_read == 400 && report.rejected == 0 => whole += 1,
            Ok(_) => partial += 1,
            Err(failure) => {
                assert!(!failure.error.message().is_empty());
                refused += 1;
            }
        }
        let _ = std::fs::remove_file(&path);
    }
    drop(watchdog);
    let _ = std::fs::remove_dir_all(&dir);
    eprintln!("sqlite: {whole} read whole, {partial} read with different rows, {refused} refused with an error");
    assert!(refused > rounds / 10, "damage should often be noticed: {refused} of {rounds}");
}
