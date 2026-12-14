//! Deterministic fuzz-style tests for the encryption layer's parsers (DRIP-008).
//!
//! The encryption header and every sealed value are read from a file an attacker may
//! have edited. Arbitrary bytes must be refused with an error: never a panic, a hang, or
//! an unbounded allocation (a header can name its own key-derivation cost). Inputs come
//! from a seeded xorshift generator, so a failure names the target and input index and
//! replays exactly. This is random testing on the stable toolchain, not coverage-guided
//! fuzzing (see `fuzz/` for that).
//!
//! Each input runs under `catch_unwind`; a watchdog thread fails the test, naming the
//! input, if one runs longer than `PER_INPUT_LIMIT`.

use driply_storage::{
    wrap_with_encryption, Backend, BackendKind, DataKey, Encryption, KdfParams, KeySource, KvRead, KvWrite, Secret,
    HEADER_KEY,
};
use driply_types::Error;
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
// Generators and targets
// ---------------------------------------------------------------------------

/// (storage key, key used to read, genuine seal, seal under test, plaintext)
type SealCase = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);

const HEADER_LEN: usize = 109; // magic 8, kdf 1, m/t/p 12, salt 16, nonce 24, wrapped key 48
const PARAMS: std::ops::Range<usize> = 9..21;

fn raw_source() -> KeySource {
    KeySource::Raw(Secret::new(vec![7u8; 32]))
}
fn pass_source() -> KeySource {
    KeySource::Passphrase(Secret::new(b"fuzz passphrase".to_vec()))
}
fn raw_header() -> Vec<u8> {
    DataKey::create(&Encryption::raw_key([7u8; 32])).unwrap().1
}
fn pass_header() -> Vec<u8> {
    DataKey::create(&Encryption::passphrase("fuzz passphrase").with_kdf(KdfParams::insecure_for_tests())).unwrap().1
}

/// Damage `b` in place: flips, overwrites, insertions, removals.
fn mutate(r: &mut Rng, b: &mut Vec<u8>, protect: Option<std::ops::Range<usize>>) {
    for _ in 0..1 + r.below(4) {
        if b.is_empty() {
            return;
        }
        let at = r.below(b.len());
        if protect.as_ref().is_some_and(|p| p.contains(&at)) {
            continue;
        }
        match r.below(5) {
            0 | 1 => b[at] ^= 1 << r.below(8),
            2 => b[at] = r.next() as u8,
            3 if protect.is_none() => {
                b.remove(at);
            }
            _ if protect.is_none() => b.insert(at, r.next() as u8),
            _ => {}
        }
    }
}

/// Anything that is not the exact original header must be refused, quickly, with an error.
fn check_header(case: &(Vec<u8>, Vec<u8>, bool)) {
    let (header, original, passphrase) = case;
    let source = if *passphrase { pass_source() } else { raw_source() };
    let started = Instant::now();
    let base = peak_reset();
    let out = DataKey::unwrap(header, &source);
    let peak = peak_since(base);
    assert!(peak < 8 * 1024 * 1024, "unwrap allocated {peak} bytes for a {} byte header", header.len());
    assert!(started.elapsed() < Duration::from_secs(2), "unwrap took {:?}", started.elapsed());
    match out {
        Ok(_) => assert_eq!(header, original, "a modified header was accepted"),
        Err(Error::Corruption(_) | Error::Unauthorized(_)) => {}
        Err(other) => panic!("unexpected error kind {other:?}"),
    }
}

#[test]
fn header_parser_refuses_random_and_damaged_headers() {
    let raw = raw_header();
    let pass = pass_header();
    fuzz(
        "unwrap_header",
        0xC0DE_0001,
        40_000,
        move |r, i| {
            let passphrase = r.chance(3);
            let original = if passphrase { pass.clone() } else { raw.clone() };
            let mut b = match r.below(6) {
                0 => r.bytes_below(300),
                1 => r.bytes(HEADER_LEN),
                // Right magic, random rest.
                2 => [original[..8].to_vec(), r.bytes(HEADER_LEN - 8)].concat(),
                // Every length around the real one, valid prefix.
                3 => original[..(i % (HEADER_LEN + 1))].to_vec(),
                4 => [original.clone(), r.bytes_below(8)].concat(),
                _ => original.clone(),
            };
            // Damage that leaves the key-derivation cost alone, so Argon2 stays cheap.
            let protect = if passphrase { Some(PARAMS) } else { None };
            if r.chance(5 / 4 + 1) {
                mutate(r, &mut b, protect);
            }
            (b, original, passphrase)
        },
        check_header,
    );
}

#[test]
fn header_naming_its_own_key_derivation_cost_is_refused_fast_and_small() {
    // Cost parameters are attacker-controlled. Values that would allocate gigabytes or run
    // for minutes must be refused before any work is done. Nothing here may actually run
    // Argon2 at those sizes: if the guard is missing, the watchdog or the memory bound fires.
    let base = pass_header();
    let u32s = [0u32, 1, 8, 7, (1 << 20) + 1, 2 << 20, 3 << 20, 4 << 20, (4 << 20) + 1, 1 << 30, u32::MAX];
    let small = [0u32, 1, 2, 3, 16, 17, 64, 65, 1000, u32::MAX];
    fuzz(
        "kdf_cost",
        0xC0DE_0002,
        3_000,
        move |r, _| {
            let mut h = base.clone();
            // Memory is drawn only from values that are refused, or small enough to be cheap.
            let memory = if r.chance(2) { u32s[r.below(u32s.len())] } else { 8 + r.below(512) as u32 };
            h[9..13].copy_from_slice(&memory.to_le_bytes());
            h[13..17].copy_from_slice(&small[r.below(small.len())].to_le_bytes());
            h[17..21].copy_from_slice(&small[r.below(small.len())].to_le_bytes());
            h
        },
        |h: &Vec<u8>| {
            let started = Instant::now();
            let base = peak_reset();
            let out = DataKey::unwrap(h, &pass_source());
            let peak = peak_since(base);
            assert!(out.is_err(), "a header with modified parameters was accepted");
            assert!(started.elapsed() < Duration::from_secs(2), "took {:?}", started.elapsed());
            assert!(peak < 64 * 1024 * 1024, "allocated {peak} bytes");
        },
    );
}

#[test]
fn value_opener_refuses_random_and_damaged_sealed_values() {
    let (dek, _) = DataKey::create(&Encryption::raw_key([7u8; 32])).unwrap();
    let dek = Arc::new(dek);
    let dek2 = dek.clone();
    fuzz(
        "open_sealed_value",
        0xC0DE_0003,
        60_000,
        move |r, i| {
            let key = r.bytes_below(40);
            let plain = r.bytes_below(200);
            let genuine = dek2.seal(&key, &plain).unwrap();
            let sealed = match r.below(6) {
                0 => r.bytes_below(120),
                // Right version byte, random rest, at every interesting length.
                1 => [vec![1u8], r.bytes(i % 90)].concat(),
                2 => genuine[..i % (genuine.len() + 1)].to_vec(),
                3 => [genuine.clone(), r.bytes_below(4)].concat(),
                4 => {
                    let mut g = genuine.clone();
                    mutate(r, &mut g, None);
                    g
                }
                _ => genuine.clone(),
            };
            // Half the time the value is read under the wrong storage key.
            let read_key = if r.chance(2) { r.bytes_below(40) } else { key.clone() };
            (key, read_key, genuine, sealed, plain)
        },
        move |(key, read_key, genuine, sealed, plain): &SealCase| {
            let base = peak_reset();
            let out = dek.open(read_key, sealed);
            assert!(peak_since(base) < 64 * 1024 + 4 * sealed.len(), "open allocated {}", peak_since(base));
            match out {
                Ok(p) => {
                    assert!(sealed == genuine && read_key == key, "a modified or moved value opened");
                    assert_eq!(&p, plain);
                }
                Err(Error::Corruption(_)) => {}
                Err(other) => panic!("expected Corruption, got {other:?}"),
            }
        },
    );
}

#[test]
fn opening_a_database_with_a_garbage_header_is_an_error() {
    let enc = Encryption::raw_key([7u8; 32]);
    let pass = pass_header();
    let raw = raw_header();
    let genuine_raw = (enc.clone(), raw.clone()).1;
    fuzz(
        "wrap_with_encryption_header",
        0xC0DE_0004,
        4_000,
        move |r, i| {
            let mut h = if r.chance(2) { raw.clone() } else { pass.clone() };
            match r.below(3) {
                0 => h = r.bytes_below(200),
                1 => h = h[..i % (h.len() + 1)].to_vec(),
                _ => mutate(r, &mut h, Some(PARAMS)),
            }
            (h, r.chance(4)) // with some data already stored beside it
        },
        move |(header, with_data): &(Vec<u8>, bool)| {
            let mem = Mem::default();
            mem.0.lock().unwrap().insert(HEADER_KEY.to_vec(), header.clone());
            if *with_data {
                mem.0.lock().unwrap().insert(vec![1, 2], vec![3]);
            }
            let genuine = *header == genuine_raw;
            match wrap_with_encryption(Box::new(mem.clone()), Some(&enc)) {
                Ok(_) => assert!(genuine, "a header that is not the genuine one was accepted"),
                Err(Error::Corruption(_) | Error::Unauthorized(_)) => {}
                Err(other) => panic!("unexpected error kind {other:?}"),
            }
            // And with no key at all it must ask for one.
            match wrap_with_encryption(Box::new(mem), None) {
                Err(Error::Unauthorized(_)) => {}
                Ok(_) => panic!("opened an encrypted database without a key"),
                Err(other) => panic!("unexpected error kind {other:?}"),
            }
        },
    );
}

#[test]
fn encrypted_backend_reads_survive_damaged_stored_values() {
    let enc = Encryption::raw_key([7u8; 32]);
    let mem = Mem::default();
    let backend = wrap_with_encryption(Box::new(mem.clone()), Some(&enc)).unwrap();
    {
        let mut w = backend.write().unwrap();
        for i in 0u8..20 {
            w.put(&[1, i], &vec![i; 1 + i as usize * 3]).unwrap();
        }
        w.commit().unwrap();
    }
    let pristine: Map = mem.0.lock().unwrap().clone();
    let backend = Arc::new(backend);
    let mem2 = mem.clone();
    // Reads share one backend, so inputs run in order on one thread and restore the map.
    fuzz(
        "encrypted_reads_damaged_values",
        0xC0DE_0005,
        8_000,
        move |r, _| {
            let keys: Vec<Vec<u8>> = pristine.keys().cloned().collect();
            let victim = keys[r.below(keys.len())].clone();
            let mut v = pristine[&victim].clone();
            if v.is_empty() || r.chance(5) {
                v = r.bytes_below(120);
            } else {
                mutate(r, &mut v, None);
            }
            (victim, v)
        },
        move |(victim, damaged): &(Vec<u8>, Vec<u8>)| {
            let original = mem2.0.lock().unwrap().insert(victim.clone(), damaged.clone());
            let r = backend.read().unwrap();
            let get = catch_unwind(AssertUnwindSafe(|| r.get(victim)));
            let scan = catch_unwind(AssertUnwindSafe(|| r.scan(&[0u8], &[0xFFu8], 100, false)));
            let rev = catch_unwind(AssertUnwindSafe(|| r.scan(&[0u8], &[0xFFu8], 3, true)));
            mem2.0.lock().unwrap().insert(victim.clone(), original.unwrap());
            for out in [get.map(|x| x.map(|_| ())), scan.map(|x| x.map(|_| ())), rev.map(|x| x.map(|_| ()))] {
                match out.expect("a read panicked on a damaged stored value") {
                    Ok(()) | Err(Error::Corruption(_)) => {}
                    Err(other) => panic!("unexpected error kind {other:?}"),
                }
            }
        },
    );
}
