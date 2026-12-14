//! Deterministic fuzz-style tests for the value decoder and the envelope (DRIP-008).
//!
//! Stored bytes are untrusted: a damaged or hostile file must produce an error, never a
//! panic, a hang or an unbounded allocation. Inputs come from a seeded xorshift generator,
//! so a failure names the target and the input index and replays exactly. This is random
//! testing on the stable toolchain, not coverage-guided fuzzing (see `fuzz/` for that).
//!
//! Each input runs under `catch_unwind`. A watchdog thread fails the test, naming the
//! input, if one input runs longer than `PER_INPUT_LIMIT` (a hang cannot be caught any
//! other way). A counting allocator measures the peak memory each input needed.

use driply_types::{
    decode_envelope, encode_envelope, prefix_end, validate_id, validate_name, Error, Value, MAX_VALUE_DEPTH,
};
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
    fn bytes_below_nz(&mut self, n: usize) -> Vec<u8> {
        let len = 1 + self.below(n);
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
// Generators
// ---------------------------------------------------------------------------

fn random_value(r: &mut Rng, depth: usize) -> Value {
    let kinds = if depth >= 4 { 6 } else { 8 };
    match r.below(kinds) {
        0 => Value::Null,
        1 => Value::Bool(r.chance(2)),
        2 => Value::Int(r.next() as i64),
        3 => Value::Float(f64::from_bits(r.next())),
        4 => Value::Str((0..r.below(12)).map(|_| char::from_u32(r.below(0x3000) as u32).unwrap_or('x')).collect()),
        5 => Value::Bytes(r.bytes_below(20)),
        6 => Value::List((0..r.below(5)).map(|_| random_value(r, depth + 1)).collect()),
        _ => Value::Map((0..r.below(5)).map(|i| (format!("k{i}{}", r.below(9)), random_value(r, depth + 1))).collect()),
    }
}

/// Bytes shaped like the decoder's input, then damaged in a few ways.
fn make_bytes(r: &mut Rng, _i: usize) -> Vec<u8> {
    match r.below(8) {
        // Fully random, short and long.
        0 => {
            let n = r.below(48);
            r.bytes(n)
        }
        1 => {
            let n = r.below(4096);
            r.bytes(n)
        }
        // A valid encoding with a few bytes flipped, inserted or removed.
        2..=4 => {
            let mut b = random_value(r, 0).encode().unwrap();
            for _ in 0..1 + r.below(4) {
                if b.is_empty() {
                    break;
                }
                let at = r.below(b.len());
                match r.below(4) {
                    0 => b[at] ^= 1 << r.below(8),
                    1 => b[at] = r.next() as u8,
                    2 => {
                        b.remove(at);
                    }
                    _ => b.insert(at, r.next() as u8),
                }
            }
            b
        }
        // A valid encoding cut short, or with trailing garbage.
        5 => {
            let mut b = random_value(r, 0).encode().unwrap();
            if r.chance(2) {
                b.truncate(r.below(b.len() + 1));
            } else {
                b.extend(r.bytes_below_nz(8));
            }
            b
        }
        // Length prefixes that promise far more than the input holds, at every nesting level.
        6 => hostile_lengths(r),
        // Nesting around and beyond the depth limit.
        _ => deep_nesting(r),
    }
}

fn hostile_lengths(r: &mut Rng) -> Vec<u8> {
    // Many nested lists, each claiming as many elements as there are bytes left.
    if r.chance(3) {
        let (levels, pad) = (1 + r.below(MAX_VALUE_DEPTH), 1000 + r.below(60_000));
        let mut b = Vec::new();
        for _ in 0..levels {
            b.push(7);
            b.extend_from_slice(&(pad as u32).to_le_bytes());
        }
        b.extend(std::iter::repeat_n(0u8, pad));
        return b;
    }
    let huge = [u32::MAX, u32::MAX - 1, 0x8000_0000, 0x0100_0000, 65_536, 1_000_000, 0];
    let mut b = Vec::new();
    for _ in 0..1 + r.below(70) {
        b.push(if r.chance(3) { 7 } else { [5u8, 6, 7, 8][r.below(4)] });
        b.extend_from_slice(&huge[r.below(huge.len())].to_le_bytes());
        if r.chance(4) {
            b.extend(r.bytes_below(16));
        }
    }
    if r.chance(2) {
        let n = r.below(20_000);
        b.extend(std::iter::repeat_n(0u8, n));
    }
    b
}

fn deep_nesting(r: &mut Rng) -> Vec<u8> {
    let depth = [MAX_VALUE_DEPTH - 1, MAX_VALUE_DEPTH, MAX_VALUE_DEPTH + 1, 200, 5000, 20_000][r.below(6)];
    let list = r.chance(2);
    let mut b = Vec::new();
    for _ in 0..depth {
        if list {
            b.push(7);
            b.extend_from_slice(&1u32.to_le_bytes());
        } else {
            b.push(8);
            b.extend_from_slice(&1u32.to_le_bytes());
            b.extend_from_slice(&1u32.to_le_bytes());
            b.push(b'k');
        }
    }
    b.push(0);
    b
}

// ---------------------------------------------------------------------------
// Targets
// ---------------------------------------------------------------------------

/// Decoding may only succeed or return `Corruption`; success must re-encode stably.
/// Memory must stay within a fixed multiple of the input.
fn check_decode(bytes: &[u8]) {
    let base = peak_reset();
    let out = Value::decode(bytes);
    let peak = peak_since(base);
    // Linear in the input: each byte can become one decoded value (32 bytes), and a growing
    // Vec briefly holds old and new buffers. Before the pre-allocation cap this was 100x worse.
    let bound = 128 * bytes.len() + 1024 * 1024; // 1 MiB: 64 levels x 256 reserved slots
    assert!(peak <= bound, "decoding {} bytes allocated up to {peak} bytes (bound {bound})", bytes.len());
    match out {
        Ok(v) => {
            let enc = v.encode().expect("a decoded value must encode");
            let again = Value::decode(&enc).expect("re-encoded bytes must decode");
            assert_eq!(again.encode().unwrap(), enc, "encoding is not stable");
        }
        Err(Error::Corruption(_)) => {}
        Err(other) => panic!("decode returned {other:?}, expected Corruption"),
    }
}

#[test]
fn value_decode_survives_random_and_structured_bytes() {
    fuzz("value_decode", 0xD1A0_0001, 30_000, make_bytes, |b: &Vec<u8>| check_decode(b));
}

#[test]
fn envelope_decode_survives_random_bytes() {
    fuzz(
        "decode_envelope",
        0xD1A0_0002,
        40_000,
        |r, _| {
            let mut b = if r.chance(2) { encode_envelope(r.next(), &r.bytes_below(30)) } else { r.bytes_below(24) };
            if !b.is_empty() && r.chance(2) {
                let at = r.below(b.len().min(12));
                b[at] = r.next() as u8;
            }
            b
        },
        |b: &Vec<u8>| match decode_envelope(b) {
            Ok((_, payload)) => assert_eq!(payload, &b[10..]),
            Err(Error::Corruption(_)) => {}
            Err(other) => panic!("expected Corruption, got {other:?}"),
        },
    );
}

#[test]
fn id_and_name_validation_and_prefix_end_survive_random_text() {
    fuzz(
        "validate_and_prefix_end",
        0xD1A0_0003,
        40_000,
        |r, _| {
            let n = if r.chance(20) { 500 + r.below(100) } else { r.below(40) };
            let s: String = (0..n)
                .map(|_| match r.below(5) {
                    0 => char::from_u32(r.below(0x110000) as u32).unwrap_or('?'),
                    1 => char::from(r.below(32) as u8),
                    2 => ['_', '-', 'é', '日', '\u{0}', '\u{7f}', '\u{85}'][r.below(7)],
                    _ => char::from(b'a' + r.below(26) as u8),
                })
                .collect();
            let prefix = match r.below(3) {
                0 => r.bytes_below(8),
                1 => vec![0xFF; r.below(8)],
                _ => [r.bytes_below(4), vec![0xFF; r.below(4)]].concat(),
            };
            (s, prefix)
        },
        |(s, prefix): &(String, Vec<u8>)| {
            let _ = validate_id("id", s);
            let _ = validate_name("name", s);
            let end = prefix_end(prefix);
            // Every key that starts with the prefix sorts below the bound, unless the prefix is
            // all 0xFF (documented: no successor exists).
            if prefix.iter().any(|b| *b != 0xFF) {
                assert!(end.as_slice() > prefix.as_slice());
                let mut longer = prefix.clone();
                longer.extend_from_slice(&[0xFF; 4]);
                assert!(longer < end, "{longer:?} must sort below {end:?}");
            }
        },
    );
}
