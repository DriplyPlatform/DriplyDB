//! Secondary indexes against a plain in-memory model (DRIP-003, ADR 0006).
//!
//! Random sequences of record writes and deletes, transactions that are abandoned,
//! index declarations, builds in small steps, drops in small steps and reopening the
//! file, on every backend, with and without encryption. After every few steps:
//!
//! * the index list and each index's state equal the model's;
//! * `verify_index` finds every index consistent, with one entry per record once ready;
//! * a ready index read from start to end lists the records in the order written
//!   down in this file (not taken from the encoder), and random ranges return exactly
//!   the records the comparison selects in the model;
//! * the feature flags (bit 0 indexes, bit 4 statistics) are set exactly while an index exists;
//! * compound indexes (ADR 0015) are ordered by their value tuples, prefix ranges select
//!   what the model selects, and every index's counters equal what its entries hold.
//!
//! Sequences come from fixed seeds, so a failure replays exactly.

use driply_core::{
    meta_key, BackendKind, Db, DropProgress, Durability, Encryption, Error, IndexKind, IndexOp, IndexOptions,
    IndexRange, IndexRead, IndexState, Options, Read, Value, INDEX_VALUE_PREFIX_BYTES,
};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

const COLLECTIONS: [&str; 2] = ["alpha", "beta"];
const IDS: [&str; 12] = ["a", "a0", "ab", "b", "c", "d", "e", "é", "日本", "z", "Z", "m 1"];
const INDEX_NAMES: [&str; 3] = ["i1", "i2", "i3"];
const FIELDS: [&str; 4] = ["a", "b", "value", "zz"];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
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

struct Temp(PathBuf, BackendKind);
impl Temp {
    fn new(kind: BackendKind, tag: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-index-{}-{}-{tag}-{}.drip",
            std::process::id(),
            kind.as_str(),
            N.fetch_add(1, AtomicOrdering::SeqCst)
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

fn fast(kind: BackendKind) -> Durability {
    if kind.as_str() == "lmdb" {
        Durability::Durable
    } else {
        Durability::NoSync
    }
}

fn options(kind: BackendKind, encrypted: bool) -> Options {
    Options {
        backend: kind,
        durability: fast(kind),
        encryption: encrypted.then(|| Encryption::raw_key([7; 32])),
        ..Options::default()
    }
}

fn accept(encrypted: bool) -> IndexOptions {
    IndexOptions { reveal_values_in_encrypted_file: encrypted }
}

fn strings() -> Vec<String> {
    let cut = INDEX_VALUE_PREFIX_BYTES;
    vec![
        String::new(),
        "a".into(),
        "a\0".into(),
        "a\0b".into(),
        "B".into(),
        "é".into(),
        "日本".into(),
        "x".repeat(cut),
        "x".repeat(cut + 1),
        "x".repeat(cut) + "b",
        "x".repeat(cut + 6) + "z",
        "x".repeat(cut - 1) + "y",
    ]
}

/// A field's value, or `None` for "the record has no such field".
fn field_value(rng: &mut Rng) -> Option<Value> {
    Some(match rng.below(16) {
        0 | 1 => return None,
        2 => Value::Null,
        3 | 4 => Value::Bool(rng.below(2) == 0),
        5..=7 => Value::Int(rng.below(7) as i64 - 3),
        8 => Value::Int(rng.next() as i64),
        9 => Value::Float([0.0, -0.0, 1.5, -2.0, f64::INFINITY, f64::NEG_INFINITY][rng.below(6)]),
        10..=12 => {
            let s = strings();
            Value::Str(s[rng.below(s.len())].clone())
        }
        13 => Value::Bytes((0..rng.below(70)).map(|_| (rng.next() % 3) as u8).collect()),
        14 => Value::List((0..rng.below(3)).map(|i| Value::Int(i as i64)).collect()),
        _ => Value::map([("k", Value::Int(rng.below(3) as i64))]),
    })
}

fn record(rng: &mut Rng) -> Value {
    if rng.below(8) == 0 {
        return field_value(rng).unwrap_or(Value::Null); // a record that is not a map
    }
    let mut m = BTreeMap::new();
    for f in ["a", "b", "value"] {
        if let Some(v) = field_value(rng) {
            m.insert(f.to_string(), v);
        }
    }
    Value::Map(m)
}

/// What an index on `field` sees in a record. Restated here, not imported.
fn seen<'v>(record: &'v Value, field: &str) -> Option<&'v Value> {
    match record {
        Value::Map(m) => m.get(field),
        other if field == "value" => Some(other),
        _ => None,
    }
}

fn rank(v: Option<&Value>) -> u8 {
    match v {
        None => 0,
        Some(Value::Null) => 1,
        Some(Value::Bool(_)) => 2,
        Some(Value::Int(_)) => 3,
        Some(Value::Float(_)) => 4,
        Some(Value::Str(_)) => 5,
        Some(Value::Bytes(_)) => 6,
        Some(Value::List(_)) => 7,
        Some(Value::Map(_)) => 8,
    }
}

/// The first bytes an index keeps of a string, and whether it was longer.
fn kept(bytes: &[u8]) -> (&[u8], bool) {
    let n = bytes.len().min(INDEX_VALUE_PREFIX_BYTES);
    (&bytes[..n], bytes.len() > n)
}

/// Index order: the order `sort` uses, with long strings compared by their kept part.
fn index_order(a: Option<&Value>, b: Option<&Value>) -> Ordering {
    match (a, b) {
        (Some(Value::Bool(x)), Some(Value::Bool(y))) => x.cmp(y),
        (Some(Value::Int(x)), Some(Value::Int(y))) => x.cmp(y),
        (Some(Value::Float(x)), Some(Value::Float(y))) => x.total_cmp(y),
        (Some(Value::Str(x)), Some(Value::Str(y))) => kept(x.as_bytes()).cmp(&kept(y.as_bytes())),
        (Some(Value::Bytes(x)), Some(Value::Bytes(y))) => kept(x).cmp(&kept(y)),
        _ => rank(a).cmp(&rank(b)),
    }
}

#[derive(Debug, Clone, PartialEq)]
struct MIndex {
    fields: Vec<String>,
    state: IndexState,
}

#[derive(Default)]
struct Model {
    records: BTreeMap<(String, String), Value>,
    indexes: BTreeMap<(String, String), MIndex>,
}

impl Model {
    fn of(&self, coll: &str) -> Vec<(&str, &Value)> {
        self.records.iter().filter(|((c, _), _)| c == coll).map(|((_, id), v)| (id.as_str(), v)).collect()
    }
}

fn all_entries(db: &Db, coll: &str, name: &str, range: &IndexRange, page: usize) -> Vec<String> {
    let r = db.read().unwrap();
    let h = r.open_index(coll, name).unwrap().expect("index exists");
    let (mut ids, mut after): (Vec<String>, Option<Vec<u8>>) = (Vec::new(), None);
    loop {
        let p = r.index_entries(&h, range, after.as_deref(), page, false).unwrap();
        let short = p.len() < page;
        after = p.last().map(|e| e.key.clone());
        ids.extend(p.into_iter().map(|e| e.id));
        if short {
            return ids;
        }
    }
}

/// A random value an index range can be built for.
fn comparable(rng: &mut Rng) -> Value {
    match rng.below(4) {
        0 => Value::Null,
        1 => Value::Bool(rng.below(2) == 0),
        2 => Value::Int(rng.below(7) as i64 - 3),
        _ => {
            let s = strings();
            Value::Str(s[rng.below(s.len())].clone())
        }
    }
}

/// `field <op> rhs` under DriplyQL's rules, restated here.
fn holds(op: IndexOp, rhs: &Value, v: Option<&Value>) -> bool {
    let ord = match (v, rhs) {
        (Some(Value::Null), Value::Null) => return op == IndexOp::Eq,
        (Some(_), Value::Null) => return op == IndexOp::Ne,
        (Some(Value::Bool(a)), Value::Bool(b)) => a.cmp(b),
        (Some(Value::Int(a)), Value::Int(b)) => a.cmp(b),
        (Some(Value::Str(a)), Value::Str(b)) => a.cmp(b),
        _ => return false,
    };
    match op {
        IndexOp::Eq => ord == Ordering::Equal,
        IndexOp::Ne => ord != Ordering::Equal,
        IndexOp::Gt => ord == Ordering::Greater,
        IndexOp::Ge => ord != Ordering::Less,
        IndexOp::Lt => ord == Ordering::Less,
        IndexOp::Le => ord != Ordering::Greater,
    }
}

fn kind_of(v: Option<&Value>) -> usize {
    rank(v) as usize
}

fn check(db: &Db, m: &Model, rng: &mut Rng, ctx: &str) {
    let r = db.read().unwrap();
    let flags = r.kv().get(&meta_key("feature_flags")).unwrap().unwrap();
    // Every index this build declares keeps statistics, so bits 0 and 4 go together.
    assert_eq!(flags[7], if m.indexes.is_empty() { 0 } else { 0x11 }, "{ctx}: feature flags");
    for coll in COLLECTIONS {
        let got: Vec<(String, Value)> =
            r.scan(coll, None, 10_000).unwrap().into_iter().map(|x| (x.id, x.value)).collect();
        let want: Vec<(String, Value)> = m.of(coll).into_iter().map(|(id, v)| (id.to_string(), v.clone())).collect();
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{ctx}: records of {coll}");
        let listed: Vec<(String, Vec<String>, IndexState)> =
            r.indexes(coll).unwrap().into_iter().map(|i| (i.name, i.fields, i.state)).collect();
        let expected: Vec<(String, Vec<String>, IndexState)> = m
            .indexes
            .iter()
            .filter(|((c, _), _)| c == coll)
            .map(|((_, n), i)| (n.clone(), i.fields.clone(), i.state))
            .collect();
        assert_eq!(listed, expected, "{ctx}: indexes of {coll}");
    }
    for ((coll, name), ix) in &m.indexes {
        let v = r.verify_index(coll, name).unwrap();
        assert!(v.is_consistent(), "{ctx}: {coll}.{name} is inconsistent: {v:?}");
        if ix.state != IndexState::Ready {
            continue;
        }
        let records = m.of(coll);
        assert_eq!((v.records, v.entries), (records.len() as u64, records.len() as u64), "{ctx}: {coll}.{name}");
        let n = ix.fields.len();
        let tuple = |id: &str| -> Vec<Option<&Value>> {
            let rec = records.iter().find(|(i, _)| *i == id).expect("entry has a record").1;
            ix.fields.iter().map(|f| seen(rec, f)).collect()
        };

        // The counters, worked out from the model.
        let h = r.open_index(coll, name).unwrap().unwrap();
        let counters = r.index_stats(&h).unwrap().counters.expect("indexes declared now keep counters");
        assert_eq!(counters.entries, records.len() as u64, "{ctx}: {coll}.{name} counted entries");
        for (pos, f) in ix.fields.iter().enumerate() {
            let mut kinds = [0u64; 9];
            for (_, rec) in &records {
                kinds[kind_of(seen(rec, f))] += 1;
            }
            assert_eq!(counters.kinds[pos], kinds, "{ctx}: {coll}.{name} kinds of {f}");
            let only_ints = kinds.iter().enumerate().all(|(k, &c)| c == 0 || k <= IndexKind::Int as usize && k != 2);
            assert_eq!(r.field_holds_only(&h, pos, IndexKind::Int).unwrap(), Some(only_ints), "{ctx}: {f} ints only");
        }

        // Whole index, in order, with a small page so paging is exercised.
        let ids = all_entries(db, coll, name, &IndexRange::all(), 1 + rng.below(4));
        let mut sorted: Vec<&str> = records.iter().map(|(id, _)| *id).collect();
        sorted.sort_by(|a, b| {
            let (ta, tb) = (tuple(a), tuple(b));
            ta.iter()
                .zip(&tb)
                .map(|(x, y)| index_order(*x, *y))
                .find(|o| o.is_ne())
                .unwrap_or(Ordering::Equal)
                .then_with(|| a.cmp(b))
        });
        assert_eq!(ids, sorted, "{ctx}: order of {coll}.{name} on {:?}", ix.fields);

        // Random ranges against the model: equality on some leading fields, then a
        // comparison on the next one (or nothing).
        for _ in 0..4 {
            let k = rng.below(n);
            let equal: Vec<Value> = (0..k).map(|_| comparable(rng)).collect();
            let rhs = comparable(rng);
            let op = [IndexOp::Eq, IndexOp::Ne, IndexOp::Gt, IndexOp::Ge, IndexOp::Lt, IndexOp::Le][rng.below(6)];
            let (range, next) = if k > 0 && rng.below(3) == 0 {
                (IndexRange::equal_prefix(&equal, n), None)
            } else {
                let Some(r) = IndexRange::for_filter(op, &rhs) else { continue };
                (IndexRange::prefixed(&equal, &r, n), Some((op, &rhs)))
            };
            let range = range.expect("comparable values always make a range");
            let mut got = all_entries(db, coll, name, &range, 3);
            got.sort();
            let want: Vec<&str> = records
                .iter()
                .filter(|(id, _)| {
                    let t = tuple(id);
                    equal.iter().enumerate().all(|(i, e)| holds(IndexOp::Eq, e, t[i]))
                        && next.is_none_or(|(op, rhs)| holds(op, rhs, t[k]))
                })
                .map(|(id, _)| *id)
                .collect();
            if range.is_exact() {
                assert_eq!(got, want, "{ctx}: {coll}.{name} {equal:?} then {next:?}");
            } else {
                assert!(
                    want.iter().all(|id| got.iter().any(|g| g == id)),
                    "{ctx}: {coll}.{name} {equal:?} then {next:?} lost rows"
                );
            }
        }
    }
}

fn run(kind: BackendKind, encrypted: bool, seed: u64, steps: usize) {
    let t = Temp::new(kind, &format!("s{seed}{}", if encrypted { "e" } else { "p" }));
    let opts = options(kind, encrypted);
    let mut db = Db::open(&t.0, opts.clone()).unwrap();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut m = Model::default();
    for coll in COLLECTIONS {
        db.put(coll, "seed", &Value::Null).unwrap();
        db.delete(coll, "seed").unwrap();
    }
    for step in 0..steps {
        let ctx = format!("{} encrypted={encrypted} seed={seed} step={step}", kind.as_str());
        let coll = rng.pick(&COLLECTIONS);
        let name = rng.pick(&INDEX_NAMES);
        let key = (coll.to_string(), name.to_string());
        match rng.below(40) {
            0..=19 => {
                let (id, v) = (rng.pick(&IDS), record(&mut rng));
                db.put(coll, id, &v).unwrap_or_else(|e| panic!("{ctx}: put: {e}"));
                m.records.insert((coll.to_string(), id.to_string()), v);
            }
            20..=24 => {
                let id = rng.pick(&IDS);
                let existed = db.delete(coll, id).unwrap();
                assert_eq!(existed, m.records.remove(&(coll.to_string(), id.to_string())).is_some(), "{ctx}: delete");
            }
            25..=27 => {
                // Several changes, then the transaction is abandoned: nothing may remain.
                let mut tx = db.write().unwrap();
                for _ in 0..1 + rng.below(4) {
                    let id = rng.pick(&IDS);
                    if rng.below(3) == 0 {
                        tx.delete(coll, id).unwrap();
                    } else {
                        tx.put(coll, id, &record(&mut rng)).unwrap();
                    }
                }
                if rng.below(2) == 0 {
                    let _ = tx.create_compound_index(coll, name, &[rng.pick(&FIELDS), "b"], &accept(encrypted));
                    let _ = tx.build_index(coll, name, 2);
                } else {
                    let _ = tx.drop_index(coll, name, 2);
                }
                drop(tx);
            }
            28..=31 => {
                // One field, or a compound index of two or three distinct fields.
                let mut fields: Vec<&str> = Vec::new();
                for _ in 0..[1, 1, 2, 3][rng.below(4)] {
                    let f = rng.pick(&FIELDS);
                    if !fields.contains(&f) {
                        fields.push(f);
                    }
                }
                let taken = m.indexes.iter().any(|((c, n), i)| c == coll && (n == name || i.fields == fields));
                // Either complete at once, or declared only and built later in steps.
                let whole = rng.below(2) == 0;
                let res = match (whole, fields.len()) {
                    (true, 1) => db.create_index(coll, name, fields[0], &accept(encrypted)),
                    (true, _) => db.create_compound_index(coll, name, &fields, &accept(encrypted)),
                    (false, 1) => db.update(|tx| tx.create_index(coll, name, fields[0], &accept(encrypted))),
                    (false, _) => db.update(|tx| tx.create_compound_index(coll, name, &fields, &accept(encrypted))),
                };
                match res {
                    Ok(()) => {
                        assert!(!taken, "{ctx}: a duplicate index was accepted");
                        let state = if whole { IndexState::Ready } else { IndexState::Building };
                        m.indexes.insert(key, MIndex { fields: fields.iter().map(|f| f.to_string()).collect(), state });
                    }
                    Err(Error::Conflict(_)) => assert!(taken, "{ctx}: unexpected conflict"),
                    Err(e) => panic!("{ctx}: create index: {e}"),
                }
            }
            32..=34 => {
                let res = db.update(|tx| tx.build_index(coll, name, 1 + rng.below(3)));
                match (m.indexes.get_mut(&key), res) {
                    (None, Err(Error::InvalidInput(_))) => {}
                    (Some(ix), Err(Error::Conflict(_))) => assert_eq!(ix.state, IndexState::Dropping, "{ctx}"),
                    (Some(ix), Ok(done)) => {
                        assert_ne!(ix.state, IndexState::Dropping, "{ctx}: built an index that is being dropped");
                        assert!(done || ix.state == IndexState::Building, "{ctx}: a ready index went back to building");
                        if done {
                            ix.state = IndexState::Ready;
                        }
                    }
                    (have, res) => panic!("{ctx}: build_index gave {res:?} for {have:?}"),
                }
            }
            35..=36 => {
                let res = db.update(|tx| tx.drop_index(coll, name, 1 + rng.below(3))).unwrap();
                match (m.indexes.get_mut(&key), res) {
                    (None, DropProgress::NotFound) => {}
                    (Some(ix), DropProgress::InProgress) => ix.state = IndexState::Dropping,
                    (Some(_), DropProgress::Done) => {
                        m.indexes.remove(&key);
                    }
                    (have, res) => panic!("{ctx}: drop_index gave {res:?} for {have:?}"),
                }
            }
            37 => {
                let existed = db.drop_index(coll, name).unwrap();
                assert_eq!(existed, m.indexes.remove(&key).is_some(), "{ctx}: drop");
            }
            38 => {
                // Finish a build that was left part-way, as after a crash.
                if let Some(ix) = m.indexes.get_mut(&key).filter(|i| i.state == IndexState::Building) {
                    db.build_index(coll, name).unwrap();
                    ix.state = IndexState::Ready;
                }
            }
            _ => {
                drop(db);
                db = Db::open(&t.0, opts.clone()).unwrap_or_else(|e| panic!("{ctx}: reopen: {e}"));
            }
        }
        if step % 5 == 4 || step + 1 == steps {
            check(&db, &m, &mut rng, &ctx);
        }
    }
    // Indexes are charged to the logical size, and dropping them gives all of it back.
    let with = db.info().unwrap().logical_bytes;
    let had_entries = m.indexes.iter().any(|((c, _), i)| i.state == IndexState::Ready && !m.of(c).is_empty());
    for (coll, name) in m.indexes.keys() {
        assert!(db.drop_index(coll, name).unwrap());
    }
    let without = db.info().unwrap().logical_bytes;
    let plain = Temp::new(kind, "ref");
    let reference = Db::open(&plain.0, options(kind, false)).unwrap();
    for ((coll, id), v) in &m.records {
        reference.put(coll, id, v).unwrap();
    }
    assert_eq!(without, reference.info().unwrap().logical_bytes, "{} seed={seed}: size after dropping", kind.as_str());
    assert!(with > without || !had_entries, "{} seed={seed}: index entries were not charged", kind.as_str());
    m.indexes.clear();
    check(&db, &m, &mut rng, "after dropping every index");
}

const SEEDS: [u64; 5] = [1, 2, 3, 0xC0FFEE, 20_261_215];

#[test]
fn indexes_match_the_model_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in SEEDS {
            run(kind, false, seed, 300);
        }
    }
}

#[test]
fn indexes_match_the_model_with_encryption_on_every_backend() {
    for kind in BackendKind::available() {
        for seed in SEEDS {
            run(kind, true, seed, 300);
        }
    }
}

// ---------------------------------------------------------------------------
// Specific behaviour
// ---------------------------------------------------------------------------

#[test]
fn a_build_interrupted_part_way_continues_after_reopening() {
    for kind in BackendKind::available() {
        let t = Temp::new(kind, "resume");
        let db = Db::open(&t.0, options(kind, false)).unwrap();
        db.update(|tx| {
            for i in 0..500 {
                tx.put("people", &format!("p{i:04}"), &Value::map([("age", Value::Int(i % 50))]))?;
            }
            Ok(())
        })
        .unwrap();
        db.update(|tx| tx.create_index("people", "by_age", "age", &IndexOptions::default())).unwrap();
        // Three batches of 100, each committed, then the process "dies".
        for _ in 0..3 {
            assert!(!db.update(|tx| tx.build_index("people", "by_age", 100)).unwrap());
        }
        // A fourth batch that never commits.
        let mut tx = db.write().unwrap();
        tx.build_index("people", "by_age", 100).unwrap();
        drop(tx);
        drop(db);

        let db = Db::open(&t.0, options(kind, false)).unwrap();
        assert_eq!(db.indexes("people").unwrap()[0].state, IndexState::Building, "{kind:?}");
        let part = db.verify_indexes().unwrap().remove(0);
        assert!(part.is_consistent(), "{part:?}");
        assert_eq!((part.records, part.entries), (300, 300), "{kind:?}: exactly the committed batches");
        // Writes meanwhile, on both sides of the point the build has reached.
        db.put("people", "p0001", &Value::map([("age", Value::Int(99))])).unwrap();
        db.put("people", "p0450", &Value::map([("age", Value::Int(98))])).unwrap();
        db.delete("people", "p0460").unwrap();
        db.put("people", "p9999", &Value::Null).unwrap();
        db.build_index("people", "by_age").unwrap();
        assert_eq!(db.indexes("people").unwrap()[0].state, IndexState::Ready);
        let done = db.verify_indexes().unwrap().remove(0);
        assert!(done.is_consistent(), "{done:?}");
        assert_eq!((done.records, done.entries), (500, 500), "{kind:?}");
        let r = db.read().unwrap();
        let h = r.open_index("people", "by_age").unwrap().unwrap();
        let ids = |v: i64| -> Vec<String> {
            let range = IndexRange::for_filter(IndexOp::Eq, &Value::Int(v)).unwrap();
            r.index_entries(&h, &range, None, 100, false).unwrap().into_iter().map(|e| e.id).collect()
        };
        assert_eq!(ids(99), ["p0001"]);
        assert_eq!(ids(98), ["p0450"]);
        assert_eq!(ids(10).len(), 9, "p0460 was deleted");
    }
}

#[test]
fn verify_reports_a_missing_and_a_stale_entry() {
    for kind in BackendKind::available() {
        let t = Temp::new(kind, "damage");
        let db = Db::open(&t.0, options(kind, false)).unwrap();
        for (id, n) in [("a", 1), ("b", 2), ("c", 3)] {
            db.put("r", id, &Value::map([("n", Value::Int(n))])).unwrap();
        }
        db.create_index("r", "by_n", "n", &IndexOptions::default()).unwrap();
        assert!(db.verify_indexes().unwrap()[0].is_consistent());
        drop(db);
        // Damage the index underneath the database: remove one entry, add one for a
        // record that does not exist.
        let raw = driply_storage::open_backend(kind, &t.0, driply_storage::BackendOptions::default()).unwrap();
        let mut w = raw.write().unwrap();
        let entries = w.scan(&[0x11], &[0x12], 10, false).unwrap();
        assert_eq!(entries.len(), 3);
        w.delete(&entries[0].0).unwrap();
        let mut ghost = entries[2].0.clone();
        ghost.extend_from_slice(b"-ghost");
        w.put(&ghost, &[]).unwrap();
        w.commit().unwrap();
        drop(raw);
        let db = Db::open(&t.0, options(kind, false)).unwrap();
        let v = db.verify_indexes().unwrap().remove(0);
        assert!(!v.is_consistent());
        assert_eq!((v.records, v.entries, v.missing, v.stale), (3, 3, 1, 1), "{kind:?}: {v:?}");
        assert_eq!(v.examples.len(), 2);
    }
}

#[test]
fn an_encrypted_database_refuses_an_index_unless_the_leak_is_accepted() {
    for kind in BackendKind::available() {
        let t = Temp::new(kind, "enc");
        let db = Db::open(&t.0, options(kind, true)).unwrap();
        db.put(
            "people",
            "p1",
            &Value::map([("city", Value::from("Zanzibar-in-the-clear")), ("note", Value::from("kept-secret-note"))]),
        )
        .unwrap();
        let refused = db.create_index("people", "by_city", "city", &IndexOptions::default()).unwrap_err();
        assert_eq!(refused.code(), "invalid_input");
        assert!(refused.message().contains("encrypted"), "{refused}");
        assert!(db.indexes("people").unwrap().is_empty(), "a refused index must leave nothing behind");
        let holds = |needle: &[u8]| -> bool {
            let mut bytes = std::fs::read(&t.0).unwrap();
            for side in kind.sidecar_files(&t.0) {
                bytes.extend(std::fs::read(side).unwrap_or_default());
            }
            bytes.windows(needle.len()).any(|w| w == needle)
        };
        drop(db);
        assert!(!holds(b"Zanzibar-in-the-clear") && !holds(b"kept-secret-note"), "{kind:?}: values must be encrypted");

        let db = Db::open(&t.0, options(kind, true)).unwrap();
        db.create_index("people", "by_city", "city", &accept(true)).unwrap();
        assert!(db.verify_indexes().unwrap()[0].is_consistent());
        drop(db);
        // The documented cost (threat model T34): the indexed value is now readable in
        // the file. Fields without an index stay encrypted.
        assert!(holds(b"Zanzibar-in-the-clear"), "{kind:?}: this limit is documented; if it changed, update T34");
        assert!(!holds(b"kept-secret-note"), "{kind:?}");
    }
}

#[test]
fn backups_keep_indexes_but_a_plaintext_index_is_not_carried_into_an_encrypted_copy() {
    for kind in BackendKind::available() {
        let (src, same, enc) = (Temp::new(kind, "bsrc"), Temp::new(kind, "bsame"), Temp::new(kind, "benc"));
        let db = Db::open(&src.0, options(kind, false)).unwrap();
        for i in 0..20 {
            db.put("r", &format!("k{i}"), &Value::map([("n", Value::Int(i % 4))])).unwrap();
        }
        db.create_index("r", "by_n", "n", &IndexOptions::default()).unwrap();
        db.backup(&same.0).unwrap();
        let copy = Db::open(&same.0, options(kind, false)).unwrap();
        let v = copy.verify_indexes().unwrap().remove(0);
        assert!(v.is_consistent() && v.entries == 20 && v.state == IndexState::Ready, "{v:?}");
        // The copy keeps maintaining its index.
        copy.put("r", "new", &Value::map([("n", Value::Int(1))])).unwrap();
        assert_eq!(copy.verify_indexes().unwrap()[0].entries, 21);

        let refused = db.backup_with(&enc.0, Some(Encryption::raw_key([9; 32]))).unwrap_err();
        assert_eq!(refused.code(), "invalid_input");
        assert!(!enc.0.exists(), "{kind:?}: a refused backup must not leave a file");
        assert!(db.drop_index("r", "by_n").unwrap());
        db.backup_with(&enc.0, Some(Encryption::raw_key([9; 32]))).unwrap();
    }
}

#[test]
fn index_declarations_are_validated() {
    let t = Temp::new(BackendKind::Redb, "validate");
    let db = Db::open(&t.0, options(BackendKind::Redb, false)).unwrap();
    let o = IndexOptions::default();
    for field in ["id", "_version", "", "a\nb"] {
        assert_eq!(db.create_index("r", "ix", field, &o).unwrap_err().code(), "invalid_input", "{field:?}");
    }
    assert_eq!(db.create_index("r", "bad name", "n", &o).unwrap_err().code(), "invalid_input");
    assert_eq!(db.create_index("bad-coll", "ix", "n", &o).unwrap_err().code(), "invalid_input");
    db.create_index("r", "ix", "n", &o).unwrap();
    assert_eq!(db.create_index("r", "ix", "other", &o).unwrap_err().code(), "conflict");
    assert_eq!(db.create_index("r", "other", "n", &o).unwrap_err().code(), "conflict");
    assert_eq!(db.build_index("r", "nope").unwrap_err().code(), "invalid_input");
    assert!(!db.drop_index("r", "nope").unwrap());
    assert!(!db.drop_index("nope", "ix").unwrap());
    for i in 0..driply_core::MAX_INDEXES_PER_COLLECTION - 1 {
        db.create_index("r", &format!("x{i}"), &format!("f{i}"), &o).unwrap();
    }
    assert_eq!(db.create_index("r", "one_too_many", "zz", &o).unwrap_err().code(), "quota_exhausted");
    // Creating or dropping an index changes the catalog version, which plans depend on.
    let before = db.info().unwrap().catalog_version;
    assert!(db.drop_index("r", "ix").unwrap());
    assert!(db.info().unwrap().catalog_version > before);
    assert_eq!(db.info().unwrap().format_version, 1, "indexes do not change the format version");
}

#[test]
fn a_write_refused_by_the_quota_changes_neither_record_nor_index() {
    for kind in BackendKind::available() {
        let t = Temp::new(kind, "quota");
        let opts = Options { quota_bytes: Some(600), ..options(kind, false) };
        let db = Db::open(&t.0, opts).unwrap();
        db.create_index("r", "by_s", "s", &IndexOptions::default()).unwrap();
        let mut stored = 0;
        let mut refused = 0;
        for i in 0..40 {
            match db.put("r", &format!("k{i:02}"), &Value::map([("s", Value::from(format!("value-{i:02}")))])) {
                Ok(_) => stored += 1,
                Err(Error::QuotaExhausted(_)) => refused += 1,
                Err(e) => panic!("{e}"),
            }
        }
        assert!(stored > 3 && refused > 3, "{kind:?}: {stored} stored, {refused} refused");
        let v = db.verify_indexes().unwrap().remove(0);
        assert!(v.is_consistent(), "{v:?}");
        assert_eq!((v.records, v.entries), (stored, stored), "{kind:?}");
        assert!(db.info().unwrap().logical_bytes <= 600);
        // Deleting frees the record and its entry, so the same record fits again.
        assert!(db.delete("r", "k00").unwrap());
        db.put("r", "k99", &Value::map([("s", Value::from("value-99"))])).unwrap();
        assert!(db.verify_indexes().unwrap()[0].is_consistent());
    }
}
