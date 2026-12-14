//! Deterministic fuzz-style tests for record, event, checkpoint and task decoding (DRIP-008).
//!
//! Stored bytes are untrusted: a damaged or hostile database file must produce errors, never
//! a panic, a hang or an unbounded allocation, whichever API reads it. These tests build a
//! small database in memory (records, a stream with consumers, a checkpoint, tasks), then
//! replace one stored value at a time (or add a stray key, or damage a catalog counter) with
//! random, mutated or well-formed-but-wrong-shaped bytes and call every read API, and the
//! write APIs that read before writing. Inputs come from a seeded xorshift generator, so a
//! failure names the target and input index and replays exactly. This is random testing on
//! the stable toolchain, not coverage-guided fuzzing (see `fuzz/` for that).
//!
//! The key-value layer is bypassed on purpose (an in-memory backend that lets the test write
//! any bytes under any key), so the encryption layer's own checks do not hide decoder bugs.
//! Each input runs under `catch_unwind`; a watchdog thread fails the test, naming the input,
//! if one runs longer than `PER_INPUT_LIMIT`.

use driply_core::{Db, Error, Options, Read, StateRead, StreamRead, TaskStatus, Value};
use driply_storage::{Backend, BackendKind, KvRead, KvWrite};
use driply_types::{encode_envelope, tag};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::Bound;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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
// In-memory backend: lets a test plant arbitrary stored bytes under any key
// ---------------------------------------------------------------------------

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Default)]
struct Mem(Arc<Mutex<Map>>);

struct MemRead(Arc<Mutex<Map>>);
struct MemWrite(Arc<Mutex<Map>>);

fn mem_scan(m: &Map, start: &[u8], end: &[u8], limit: usize, reverse: bool) -> Vec<(Vec<u8>, Vec<u8>)> {
    if start >= end {
        return Vec::new();
    }
    let range = m.range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)));
    let pair = |(k, v): (&Vec<u8>, &Vec<u8>)| (k.clone(), v.clone());
    if reverse {
        range.rev().take(limit).map(pair).collect()
    } else {
        range.take(limit).map(pair).collect()
    }
}

impl KvRead for MemRead {
    fn get(&self, key: &[u8]) -> driply_types::Result<Option<Vec<u8>>> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }
    fn scan(&self, s: &[u8], e: &[u8], limit: usize, rev: bool) -> driply_types::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(mem_scan(&self.0.lock().unwrap(), s, e, limit, rev))
    }
}
impl KvRead for MemWrite {
    fn get(&self, key: &[u8]) -> driply_types::Result<Option<Vec<u8>>> {
        MemRead(self.0.clone()).get(key)
    }
    fn scan(&self, s: &[u8], e: &[u8], limit: usize, rev: bool) -> driply_types::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        MemRead(self.0.clone()).scan(s, e, limit, rev)
    }
}
/// Writes apply at once and `commit` is a no-op: these tests restore the map themselves.
impl KvWrite for MemWrite {
    fn put(&mut self, key: &[u8], value: &[u8]) -> driply_types::Result<()> {
        self.0.lock().unwrap().insert(key.to_vec(), value.to_vec());
        Ok(())
    }
    fn delete(&mut self, key: &[u8]) -> driply_types::Result<bool> {
        Ok(self.0.lock().unwrap().remove(key).is_some())
    }
    fn commit(self: Box<Self>) -> driply_types::Result<()> {
        Ok(())
    }
}
impl Backend for Mem {
    fn kind(&self) -> BackendKind {
        BackendKind::Redb
    }
    fn read(&self) -> driply_types::Result<Box<dyn KvRead + '_>> {
        Ok(Box::new(MemRead(self.0.clone())))
    }
    fn write(&self) -> driply_types::Result<Box<dyn KvWrite + '_>> {
        Ok(Box::new(MemWrite(self.0.clone())))
    }
    fn disk_bytes(&self) -> driply_types::Result<u64> {
        Ok(0)
    }
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

const RECORD_IDS: [&str; 4] = ["a", "b", "c", "scalar"];
const TASK_IDS: [&str; 3] = ["t1", "t2", "t3"];

fn build() -> (Arc<Db>, Mem, Map) {
    let mem = Mem::default();
    let db = Db::with_backend(Box::new(mem.clone()), &Options::default()).unwrap();
    db.update(|w| {
        w.put("t", "a", &Value::map([("n", Value::Int(1)), ("l", Value::List(vec![Value::Null]))]))?;
        w.put("t", "b", &Value::map([("s", Value::Str("x".into()))]))?;
        w.put("t", "c", &Value::map([("deep", Value::map([("k", Value::Bytes(vec![1, 2]))]))]))?;
        w.put("t", "scalar", &Value::Int(9))?;
        w.put("u", "z", &Value::Bool(true))?;
        for i in 1..=4 {
            w.append("log", &format!("e{i}"), &Value::map([("i", Value::Int(i))]))?;
        }
        w.ack("log", "c1", 2)?;
        w.checkpoint("ag", 0, &Value::map([("step", Value::Int(3))]))?;
        w.task_create("t1", &Value::map([("job", Value::Str("x".into()))]))?;
        w.task_create("t2", &Value::Null)?;
        w.task_lease("t2", "w1", 1000, 10, &Value::Str("do it".into()))?;
        w.task_create("t3", &Value::Int(1))?;
        Ok(())
    })
    .unwrap();
    let pristine = mem.0.lock().unwrap().clone();
    (Arc::new(db), mem, pristine)
}

// ---------------------------------------------------------------------------
// Generators
// ---------------------------------------------------------------------------

fn random_value(r: &mut Rng, depth: usize) -> Value {
    match r.below(if depth >= 2 { 6 } else { 8 }) {
        0 => Value::Null,
        1 => Value::Bool(r.chance(2)),
        2 => Value::Int([0, 1, -1, 2, i64::MAX, i64::MIN, r.next() as i64][r.below(7)]),
        3 => Value::Float(f64::from_bits(r.next())),
        4 => Value::Str(["", "pending", "leased", "completed", "failed", "uncertain", "bogus", "é"][r.below(8)].into()),
        5 => Value::Bytes(r.bytes_below(10)),
        6 => Value::List((0..r.below(4)).map(|_| random_value(r, depth + 1)).collect()),
        _ => Value::map(
            (0..r.below(4)).map(|_| (["a", "n", "status", "x"][r.below(4)].to_string(), random_value(r, depth + 1))),
        ),
    }
}

/// A map with the fields a stored task has, each right, wrong-typed or missing.
type Maker = fn(&mut Rng) -> Value;

fn task_like(r: &mut Rng) -> Value {
    let mut m = BTreeMap::new();
    let fields: [(&str, Maker); 7] = [
        ("status", |r| {
            Value::Str(["pending", "leased", "completed", "failed", "uncertain", "weird"][r.below(6)].into())
        }),
        ("fencing", |r| Value::Int([0, 1, 5, -1, i64::MAX, i64::MIN][r.below(6)])),
        ("owner", |r| if r.chance(2) { Value::Str("w".into()) } else { Value::Null }),
        ("lease_expires_ms", |r| Value::Int([0, 10, 1010, -1, i64::MAX, i64::MIN][r.below(6)])),
        ("payload", |r| random_value(r, 1)),
        ("intent", |r| random_value(r, 1)),
        ("outcome", |r| random_value(r, 1)),
    ];
    for (name, make) in fields {
        match r.below(8) {
            0 => {}
            1 => {
                m.insert(name.to_string(), random_value(r, 1));
            }
            _ => {
                m.insert(name.to_string(), make(r));
            }
        }
    }
    Value::Map(m)
}

fn event_like(r: &mut Rng) -> Value {
    match r.below(6) {
        0 => Value::List(vec![Value::Str("e".into())]),
        1 => Value::List(vec![Value::Int(1), random_value(r, 1)]),
        2 => Value::List(vec![Value::Str("e".into()), random_value(r, 1), Value::Null]),
        3 => random_value(r, 0),
        _ => Value::List(vec![Value::Str("eX".into()), random_value(r, 1)]),
    }
}

/// Replacement bytes for a stored value of the kind named by the key's tag.
fn damaged_value(r: &mut Rng, key_tag: u8, original: &[u8]) -> Vec<u8> {
    let version = [0u64, 1, 2, 7, u64::MAX - 1, u64::MAX, r.next()][r.below(7)];
    let schema = [1u8, 1, 1, 0, 2, 255][r.below(6)];
    let body = |v: &Value| v.encode().unwrap();
    let wrap = |b: Vec<u8>| {
        let mut e = encode_envelope(version, &b);
        e[0] = 0;
        e[1] = schema;
        e
    };
    match r.below(9) {
        // Random bytes of any length: mostly shorter than an envelope.
        0 => r.bytes_below(40),
        1 => r.bytes_below(300),
        // Original bytes, damaged.
        2 | 3 => {
            let mut b = original.to_vec();
            for _ in 0..1 + r.below(3) {
                if b.is_empty() {
                    break;
                }
                let at = r.below(b.len());
                match r.below(4) {
                    0 => b[at] ^= 1 << r.below(8),
                    1 => b[at] = r.next() as u8,
                    2 => b.truncate(at),
                    _ => b.insert(at, r.next() as u8),
                }
            }
            b
        }
        // A valid envelope around random payload bytes.
        4 => wrap(r.bytes_below(60)),
        // A valid envelope around a well-formed value of the wrong shape.
        5 | 6 => match key_tag {
            tag::TASK => wrap(body(&task_like(r))),
            tag::EVENT => wrap(body(&event_like(r))),
            _ => wrap(body(&random_value(r, 0))),
        },
        // Counters and offsets: any length of big-endian bytes.
        7 => {
            let n = [0, 1, 4, 7, 8, 9, 16][r.below(7)];
            if r.chance(3) {
                vec![0xFF; n]
            } else {
                r.bytes(n)
            }
        }
        // Empty.
        _ => Vec::new(),
    }
}

#[derive(Debug, Clone)]
enum Damage {
    /// Replace the value stored under an existing key.
    Replace(Vec<u8>, Vec<u8>),
    /// Add an entry under a key shaped like a real one, or not.
    Stray(Vec<u8>, Vec<u8>),
    /// Remove an entry.
    Remove(Vec<u8>),
}

fn make_damage(r: &mut Rng, pristine: &Map) -> Vec<Damage> {
    let keys: Vec<&Vec<u8>> = pristine.keys().collect();
    let mut out = Vec::new();
    for _ in 0..1 + r.below(2) {
        match r.below(10) {
            0..=6 => {
                let k = keys[r.below(keys.len())];
                out.push(Damage::Replace(k.clone(), damaged_value(r, k[0], &pristine[k])));
            }
            7 | 8 => {
                // A key under a real tag with the workspace id, a plausible namespace id, and a tail.
                let tags = [
                    tag::RECORD,
                    tag::EVENT,
                    tag::EVENT_ID,
                    tag::STREAM_HEAD,
                    tag::CONSUMER,
                    tag::TASK,
                    tag::CHECKPOINT,
                ];
                let t = tags[r.below(tags.len())];
                let mut k = vec![t];
                if r.chance(8) {
                    k.extend(r.bytes_below(12)); // too short to be a real key
                } else {
                    k.extend_from_slice(&1u64.to_be_bytes());
                    if matches!(t, tag::RECORD | tag::EVENT | tag::EVENT_ID | tag::STREAM_HEAD | tag::CONSUMER) {
                        k.extend_from_slice(&(1 + r.below(3) as u32).to_be_bytes());
                    }
                    k.extend(r.bytes_below(14)); // may be invalid UTF-8
                }
                out.push(Damage::Stray(k, damaged_value(r, t, &[])));
            }
            _ => out.push(Damage::Remove(keys[r.below(keys.len())].clone())),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Exercise every API that decodes stored bytes
// ---------------------------------------------------------------------------

/// Reads: an error must be `Corruption`, `InvalidInput` (bad stored version, flags) or
/// `Unauthorized` (wrong workspace). Anything else, or a panic, fails.
fn read_ok(what: &str, r: Result<(), Error>) {
    match r {
        Ok(()) | Err(Error::Corruption(_) | Error::InvalidInput(_)) => {}
        Err(other) => panic!("{what} returned {other:?}"),
    }
}

fn exercise(db: &Db) {
    let tx = match db.read() {
        Ok(t) => t,
        Err(Error::Corruption(_)) => return,
        Err(other) => panic!("read returned {other:?}"),
    };
    for id in RECORD_IDS {
        read_ok("get", tx.get("t", id).map(|_| ()));
    }
    read_ok("get missing", tx.get("t", "nope").map(|_| ()));
    read_ok("scan", tx.scan("t", None, 100).map(|_| ()));
    read_ok("scan after", tx.scan("t", Some("a"), 2).map(|_| ()));
    read_ok("scan other", tx.scan("u", None, 100).map(|_| ()));
    read_ok("collections", tx.collections().map(|_| ()));
    read_ok("streams", tx.streams().map(|_| ()));
    read_ok("collection_exists", tx.collection_exists("t").map(|_| ()));
    read_ok("catalog_version", tx.catalog_version().map(|_| ()));
    read_ok("stream_head", tx.stream_head("log").map(|_| ()));
    read_ok("events", tx.events("log", 0, 100).map(|_| ()));
    read_ok("events after", tx.events("log", 2, 1).map(|_| ()));
    read_ok("consumer_offset", tx.consumer_offset("log", "c1").map(|_| ()));
    read_ok("pending", tx.pending("log", "c1", 100).map(|_| ()));
    read_ok("checkpoint_get", tx.checkpoint_get("ag").map(|_| ()));
    for id in TASK_IDS {
        read_ok("task", tx.task(id).map(|_| ()));
    }
    read_ok("info", db.info().map(|_| ()));
}

/// Writes that read stored state first. Refusing is fine (any error kind a write can give);
/// panicking, or silently wrapping a counter, is not.
fn exercise_writes(db: &Db) {
    let Ok(mut w) = db.write() else { return };
    let attempts: Vec<(&str, Result<(), Error>)> = vec![
        ("put existing", w.put("t", "a", &Value::Int(1)).map(|_| ())),
        ("put new collection", w.put("fresh", "k", &Value::Null).map(|_| ())),
        ("put_if", w.put_if("t", "b", 1, &Value::Int(2)).map(|_| ())),
        ("delete", w.delete("t", "c").map(|_| ())),
        ("append", w.append("log", "e-new", &Value::Null).map(|_| ())),
        ("append new stream", w.append("fresh_stream", "e", &Value::Null).map(|_| ())),
        ("ack", w.ack("log", "c1", 3).map(|_| ())),
        ("reset_consumer", w.reset_consumer("log", "c2", 0).map(|_| ())),
        ("trim", w.trim("log", 3, false).map(|_| ())),
        ("trim forced", w.trim("log", 99, true).map(|_| ())),
        ("checkpoint", w.checkpoint("ag", 1, &Value::Null).map(|_| ())),
        ("checkpoint new", w.checkpoint("ag2", 0, &Value::Null).map(|_| ())),
        ("task_lease", w.task_lease("t1", "w9", 500, 100, &Value::Null).map(|_| ())),
        ("task_lease expired", w.task_lease("t2", "w9", 500, 5000, &Value::Null).map(|_| ())),
        ("task_finish", w.task_finish("t2", 1, TaskStatus::Completed, &Value::Null).map(|_| ())),
        ("task_reconcile", w.task_reconcile("t3", TaskStatus::Failed, &Value::Null).map(|_| ())),
        ("task_create", w.task_create("t4", &Value::Null).map(|_| ())),
    ];
    // Commit too: it writes the used-bytes counter, which is stored data like any other.
    let committed = w.commit();
    for (what, out) in attempts {
        match out {
            Ok(()) => {}
            Err(Error::Corruption(_) | Error::InvalidInput(_) | Error::Conflict(_) | Error::QuotaExhausted(_)) => {}
            Err(other) => panic!("{what} returned {other:?}"),
        }
    }
    if let Err(e) = committed {
        assert!(matches!(e, Error::Corruption(_) | Error::InvalidInput(_)), "commit returned {e:?}");
    }
}

type Case = Vec<Damage>;

fn run_damage_test(name: &'static str, seed: u64, count: usize, writes: bool) {
    let (db, mem, pristine) = build();
    let pristine = Arc::new(pristine);
    let for_make = pristine.clone();
    fuzz(
        name,
        seed,
        count,
        move |r, _| make_damage(r, &for_make),
        move |case: &Case| {
            {
                let mut m = mem.0.lock().unwrap();
                for d in case {
                    match d {
                        Damage::Replace(k, v) | Damage::Stray(k, v) => {
                            m.insert(k.clone(), v.clone());
                        }
                        Damage::Remove(k) => {
                            m.remove(k);
                        }
                    }
                }
            }
            let base = peak_reset();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                exercise(&db);
                if writes {
                    exercise_writes(&db);
                }
            }));
            // Put the database back before reporting, so one failure cannot poison the next input.
            *mem.0.lock().unwrap() = (*pristine).clone();
            if let Err(p) = outcome {
                std::panic::resume_unwind(p);
            }
            // Values are tiny (under 300 bytes), so reading them must stay small.
            let peak = peak_since(base);
            assert!(peak < 4 * 1024 * 1024, "one input used {peak} bytes");
        },
    );
}

#[test]
fn readers_survive_damaged_stored_values() {
    run_damage_test("core_read_damaged", 0xC04E_0001, 40_000, false);
}

#[test]
fn writers_that_read_first_survive_damaged_stored_values() {
    run_damage_test("core_write_damaged", 0xC04E_0002, 25_000, true);
}

#[test]
fn damage_to_known_places_is_actually_noticed() {
    // Guards the test itself: if the exercise ignored damage, it would prove nothing.
    let (db, mem, pristine) = build();
    exercise(&db);
    let victims: Vec<Vec<u8>> = pristine
        .keys()
        .filter(|k| matches!(k[0], tag::RECORD | tag::EVENT | tag::TASK | tag::CHECKPOINT))
        .cloned()
        .collect();
    assert!(victims.len() >= 12, "fixture lost entries: {}", victims.len());
    let mut noticed = 0;
    for k in &victims {
        mem.0.lock().unwrap().insert(k.clone(), vec![0xAB; 3]);
        let tx = db.read().unwrap();
        let errs = [
            tx.get("t", "a").is_err(),
            tx.get("t", "b").is_err(),
            tx.get("t", "c").is_err(),
            tx.get("t", "scalar").is_err(),
            tx.get("u", "z").is_err(),
            tx.events("log", 0, 100).is_err(),
            tx.checkpoint_get("ag").is_err(),
            tx.task("t1").is_err(),
            tx.task("t2").is_err(),
            tx.task("t3").is_err(),
        ];
        drop(tx);
        if errs.iter().any(|e| *e) {
            noticed += 1;
        }
        *mem.0.lock().unwrap() = pristine.clone();
    }
    assert_eq!(noticed, victims.len(), "some damaged entries were read without complaint");
}
