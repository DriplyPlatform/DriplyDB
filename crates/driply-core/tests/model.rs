//! Random operation sequences checked against a plain in-memory model (DRIP-008).
//!
//! The model is a few `BTreeMap`s and `Vec`s: too simple to share a bug with the
//! database. Every operation's result, and after every few operations the complete
//! contents, must match it, on every backend, with and without encryption, including
//! across reopening the file and after transactions that fail half way.
//!
//! Sequences come from a fixed list of seeds, so a failure names the seed and the step
//! and can be replayed exactly. This is random testing with a deterministic generator,
//! not coverage-guided fuzzing. It uses `NoSync` commits for speed: durability is
//! tested elsewhere (process-kill tests), not here.

use driply_core::{BackendKind, Db, Durability, Encryption, Error, Options, Read, StreamRead, Value};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Small key spaces on purpose: operations must collide to be interesting.
const COLLECTIONS: [&str; 2] = ["alpha", "beta"];
const IDS: [&str; 10] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
const STREAMS: [&str; 2] = ["log", "audit"];
const EVENT_IDS: [&str; 8] = ["e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8"];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

#[derive(Default)]
struct Model {
    records: BTreeMap<(String, String), (u64, Value)>,
    streams: HashMap<String, Vec<(String, Value)>>, // seq = index + 1
}

impl Model {
    fn put(&mut self, c: &str, id: &str, v: &Value) -> u64 {
        let key = (c.to_string(), id.to_string());
        let version = self.records.get(&key).map_or(0, |r| r.0) + 1;
        self.records.insert(key, (version, v.clone()));
        version
    }
    fn version(&self, c: &str, id: &str) -> u64 {
        self.records.get(&(c.to_string(), id.to_string())).map_or(0, |r| r.0)
    }
    fn scan(&self, c: &str, after: Option<&str>, limit: usize) -> Vec<(String, u64, Value)> {
        self.records
            .iter()
            .filter(|((col, id), _)| col == c && after.is_none_or(|a| id.as_str() > a))
            .take(limit)
            .map(|((_, id), (ver, v))| (id.clone(), *ver, v.clone()))
            .collect()
    }
    fn append(&mut self, s: &str, id: &str, v: &Value) -> (u64, bool) {
        let list = self.streams.entry(s.to_string()).or_default();
        if let Some(i) = list.iter().position(|(e, _)| e == id) {
            return (i as u64 + 1, true);
        }
        list.push((id.to_string(), v.clone()));
        (list.len() as u64, false)
    }
    fn events(&self, s: &str, after: u64, limit: usize) -> Vec<(u64, String, Value)> {
        self.streams.get(s).map_or(Vec::new(), |l| {
            l.iter()
                .enumerate()
                .map(|(i, (e, v))| (i as u64 + 1, e.clone(), v.clone()))
                .filter(|(seq, _, _)| *seq > after)
                .take(limit)
                .collect()
        })
    }
    fn head(&self, s: &str) -> u64 {
        self.streams.get(s).map_or(0, |l| l.len() as u64)
    }
}

struct Temp(PathBuf, BackendKind);
impl Temp {
    fn new(kind: BackendKind, tag: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-model-{}-{}-{tag}-{}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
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

fn value(rng: &mut Rng) -> Value {
    match rng.below(4) {
        0 => Value::Int(rng.next() as i64),
        1 => Value::from(format!("text-{}", rng.next() % 1000)),
        2 => Value::Bool(rng.below(2) == 0),
        _ => Value::Bytes((0..rng.below(40)).map(|_| rng.next() as u8).collect()),
    }
}

/// Everything the database holds must equal the model.
fn check_all(db: &Db, m: &Model, ctx: &str) {
    let r = db.read().unwrap();
    for c in COLLECTIONS {
        let got: Vec<_> = r.scan(c, None, 10_000).unwrap().into_iter().map(|x| (x.id, x.version, x.value)).collect();
        assert_eq!(got, m.scan(c, None, 10_000), "{ctx}: full scan of {c}");
    }
    for s in STREAMS {
        assert_eq!(r.stream_head(s).unwrap(), m.head(s), "{ctx}: head of {s}");
        let got: Vec<_> = r.events(s, 0, 10_000).unwrap().into_iter().map(|e| (e.seq, e.event_id, e.payload)).collect();
        assert_eq!(got, m.events(s, 0, 10_000), "{ctx}: all events of {s}");
    }
}

fn run(kind: BackendKind, encrypted: bool, seed: u64, steps: usize) {
    let t = Temp::new(kind, &format!("s{seed}{}", if encrypted { "e" } else { "p" }));
    let options = Options {
        backend: kind,
        durability: Durability::NoSync,
        max_size_bytes: 256 * 1024 * 1024,
        encryption: encrypted.then(|| Encryption::raw_key([5; 32])),
        ..Options::default()
    };
    let mut db = Db::open(&t.0, options.clone()).unwrap();
    let mut m = Model::default();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut tally = [0usize; 10];

    for step in 0..steps {
        let ctx = format!("{} encrypted={encrypted} seed={seed} step={step}", kind.as_str());
        let (c, id) = (rng.pick(&COLLECTIONS), rng.pick(&IDS));
        let op = rng.below(100);
        match op {
            0..=24 => {
                tally[0] += 1;
                let v = value(&mut rng);
                assert_eq!(db.put(c, id, &v).unwrap(), m.put(c, id, &v), "{ctx}: put {c}/{id}");
            }
            25..=34 => {
                tally[1] += 1;
                // Half the time the right expected version, half the time a wrong one.
                let right = m.version(c, id);
                let expected = if rng.below(2) == 0 { right } else { right + 1 + rng.below(2) as u64 };
                let v = value(&mut rng);
                let got = db.update(|t| t.put_if(c, id, expected, &v));
                if expected == right {
                    assert_eq!(got.unwrap(), m.put(c, id, &v), "{ctx}: put_if {c}/{id}");
                } else {
                    assert_eq!(got.unwrap_err().code(), "conflict", "{ctx}: put_if with a wrong version");
                }
            }
            35..=44 => {
                tally[2] += 1;
                let existed = m.records.remove(&(c.to_string(), id.to_string())).is_some();
                assert_eq!(db.delete(c, id).unwrap(), existed, "{ctx}: delete {c}/{id}");
            }
            45..=54 => {
                tally[3] += 1;
                let got = db.get(c, id).unwrap().map(|r| (r.version, r.value));
                let want = m.records.get(&(c.to_string(), id.to_string())).cloned();
                assert_eq!(got, want, "{ctx}: get {c}/{id}");
            }
            55..=62 => {
                tally[4] += 1;
                let after = (rng.below(3) > 0).then(|| rng.pick(&IDS));
                let limit = 1 + rng.below(6);
                let got: Vec<_> = db
                    .read()
                    .unwrap()
                    .scan(c, after, limit)
                    .unwrap()
                    .into_iter()
                    .map(|x| (x.id, x.version, x.value))
                    .collect();
                assert_eq!(got, m.scan(c, after, limit), "{ctx}: scan {c} after {after:?} limit {limit}");
            }
            63..=74 => {
                tally[5] += 1;
                let (s, e) = (rng.pick(&STREAMS), rng.pick(&EVENT_IDS));
                let v = value(&mut rng);
                let got = db.append(s, e, &v).unwrap();
                let want = m.append(s, e, &v);
                assert_eq!((got.seq, got.duplicate), want, "{ctx}: append {s}/{e}");
            }
            75..=82 => {
                tally[6] += 1;
                let s = rng.pick(&STREAMS);
                let after = rng.below(6) as u64;
                let limit = 1 + rng.below(5);
                let got: Vec<_> = db
                    .read()
                    .unwrap()
                    .events(s, after, limit)
                    .unwrap()
                    .into_iter()
                    .map(|e| (e.seq, e.event_id, e.payload))
                    .collect();
                assert_eq!(got, m.events(s, after, limit), "{ctx}: events {s} after {after} limit {limit}");
                assert_eq!(db.read().unwrap().stream_head(s).unwrap(), m.head(s), "{ctx}: head {s}");
            }
            83..=91 => {
                tally[7] += 1;
                // A transaction that writes and then fails must leave nothing behind,
                // not even names it created.
                let before_catalog = db.info().unwrap().catalog_version;
                let fresh = format!("ghost{}", rng.below(5));
                let outcome: Result<(), Error> = db.update(|t| {
                    t.put(&fresh, "x", &Value::Int(1))?;
                    t.put(c, id, &Value::Int(-1))?;
                    t.append("ghost-stream", "g", &Value::Int(1))?;
                    Err(Error::invalid("deliberate failure"))
                });
                assert_eq!(outcome.unwrap_err().code(), "invalid_input", "{ctx}");
                assert_eq!(db.info().unwrap().catalog_version, before_catalog, "{ctx}: failed txn changed the catalog");
                assert!(db.get(&fresh, "x").unwrap().is_none(), "{ctx}: failed txn left a record");
            }
            92..=95 => {
                tally[8] += 1;
                // Close and reopen the file: everything must still be there.
                drop(db);
                db = Db::open(&t.0, Options { create: false, ..options.clone() }).unwrap();
                check_all(&db, &m, &format!("{ctx} after reopen"));
            }
            _ => {
                tally[9] += 1;
                check_all(&db, &m, &ctx);
            }
        }
    }
    check_all(&db, &m, &format!("{} encrypted={encrypted} seed={seed} final", kind.as_str()));
    // A run that never exercised an operation proves nothing about it.
    assert!(tally.iter().all(|&n| n > 0), "some operation never ran: {tally:?}");
}

const SEEDS: [u64; 6] = [1, 2, 3, 0xC0FFEE, 0xDEAD_BEEF, 20_261_213];

#[test]
fn random_operations_match_the_model_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in SEEDS {
            run(kind, false, seed, 400);
        }
    }
}

#[test]
fn random_operations_match_the_model_with_encryption_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in SEEDS {
            run(kind, true, seed, 400);
        }
    }
}
