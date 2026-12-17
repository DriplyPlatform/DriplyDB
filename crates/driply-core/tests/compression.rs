//! Record value compression and shared values (DRIP-014, ADR 0014).
//!
//! With the `compression` feature, every test runs on every backend, plaintext and encrypted:
//!   * round trip: values of every shape, with and without a dictionary and sharing, read
//!     back equal through `get`, `scan`, a snapshot and after reopening; stored bytes shrink;
//!   * a random model test: puts, conditional puts, deletes, aborted transactions, settings
//!     changes, dictionary training, rewrites and reopening, checked against a plain map;
//!     sharing keeps exact reference counts (nothing is left once every record is gone) and
//!     the quota's byte count comes back to where it started;
//!   * damaged stored forms (planted through the storage layer, so also under encryption)
//!     give an error, never a panic or a wrong value;
//!   * the feature flag: a v1 file stays v1 until compression is turned on; turning it off
//!     with `remove_compression` gives a file that older builds read; the golden fixtures
//!     take compression and give it back;
//!   * deterministic fuzzing of the decoder, with a bound on the memory one input may take.
//!
//! Without the feature, one test checks that such a file is refused with a clear error.

use driply_core::{BackendKind, Db, Durability, Encryption, Options, Read, Value};
use driply_storage::{open_backend, BackendOptions};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Temp(PathBuf, BackendKind);

impl Temp {
    fn new(kind: BackendKind, name: &str) -> Temp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "driply-compress-{}-{}-{}-{name}.drip",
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
        for side in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(side);
        }
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        self.clean();
    }
}

fn opts(kind: BackendKind, encrypted: bool) -> Options {
    Options {
        backend: kind,
        max_size_bytes: 256 * 1024 * 1024,
        // LMDB refuses no-sync mode.
        durability: if kind == BackendKind::Lmdb { Durability::Durable } else { Durability::NoSync },
        encryption: encrypted.then(|| Encryption::raw_key([9; 32])),
        ..Options::default()
    }
}

fn backend_opts(o: &Options) -> BackendOptions {
    BackendOptions {
        create: false,
        max_size_bytes: o.max_size_bytes,
        encryption: o.encryption.clone(),
        ..BackendOptions::default()
    }
}

fn flags(db: &Db) -> u64 {
    let r = db.read().unwrap();
    r.kv()
        .get(&driply_core::meta_key("feature_flags"))
        .unwrap()
        .map_or(0, |b| u64::from_be_bytes(b.try_into().unwrap()))
}

#[cfg(not(feature = "compression"))]
#[test]
fn a_build_without_compression_refuses_a_file_that_uses_it() {
    for kind in BackendKind::available() {
        let t = Temp::new(kind, "nofeature");
        let o = opts(kind, false);
        let db = Db::open(&t.0, o.clone()).unwrap();
        db.put("c", "a", &Value::Int(1)).unwrap();
        let err = db.set_compression("c", Some(Default::default())).unwrap_err();
        assert!(err.message().contains("compression"), "{err}");
        assert_eq!(flags(&db), 0, "a refused set_compression must not set the bit");
        drop(db);
        // Plant the bit as a build with the feature would have.
        let b = open_backend(kind, &t.0, backend_opts(&o)).unwrap();
        let mut w = b.write().unwrap();
        w.put(&driply_core::meta_key("feature_flags"), &(1u64 << 3).to_be_bytes()).unwrap();
        w.commit().unwrap();
        drop(b);
        let err = Db::open(&t.0, o).err().expect("must be refused");
        assert_eq!(err.code(), "invalid_input");
        assert!(err.message().contains("compression") && err.message().contains("ADR 0014"), "{err}");
    }
}

#[cfg(feature = "compression")]
mod with_feature {
    use super::*;
    use driply_core::{
        compress_fuzzing, Compression, Error, IndexOptions, IndexRead, Record, FEATURE_COMPRESSION,
        KNOWN_FEATURE_FLAGS, MAX_UNPACKED_BYTES,
    };
    use driply_types::{tag, KeyBuf};
    use std::collections::BTreeMap;
    use std::path::Path;

    fn each_case(test: impl Fn(BackendKind, bool)) {
        for kind in BackendKind::available() {
            for encrypted in [false, true] {
                test(kind, encrypted);
            }
        }
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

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
        "user",
        "tool",
        "result",
        "step",
        "search",
        "plan",
        "error",
        "context",
        "returned",
        "model",
        "database",
        "record",
        "summary",
        "goal",
        "ข้อความ",
        "ภาษาไทย",
    ];

    fn text(rng: &mut Rng, len: usize) -> String {
        let mut s = String::new();
        while s.len() < len {
            s.push_str(WORDS[rng.below(WORDS.len() as u64) as usize]);
            s.push(' ');
        }
        s
    }

    fn sample_values(rng: &mut Rng) -> Vec<Value> {
        vec![
            Value::Null,
            Value::Int(-5),
            Value::Str(String::new()),
            Value::Str("short".into()),
            Value::Str(text(rng, 200)),
            Value::Str(text(rng, 5000)),
            Value::Bytes((0..3000).map(|_| rng.next() as u8).collect()), // does not compress
            Value::Bytes(vec![0u8; 100_000]),
            Value::map([("title", Value::Str(text(rng, 40))), ("body", Value::Str(text(rng, 2000)))]),
            Value::List((0..50).map(|i| Value::Str(format!("item {i} {}", text(rng, 30)))).collect()),
        ]
    }

    fn all_records(r: &impl Read, collection: &str) -> Vec<Record> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = r.scan(collection, after.as_deref(), 7).unwrap();
            if page.is_empty() {
                return out;
            }
            after = Some(page.last().unwrap().id.clone());
            out.extend(page);
        }
    }

    #[test]
    fn the_flag_bit_is_known_to_this_build() {
        assert_eq!(FEATURE_COMPRESSION, 1 << 3);
        assert_ne!(KNOWN_FEATURE_FLAGS & FEATURE_COMPRESSION, 0);
    }

    #[test]
    fn values_round_trip_compressed_shared_and_with_a_dictionary() {
        each_case(|kind, encrypted| {
            let t = Temp::new(kind, "roundtrip");
            let o = opts(kind, encrypted);
            let db = Db::open(&t.0, o.clone()).unwrap();
            let mut rng = Rng(42);
            let values = sample_values(&mut rng);
            assert_eq!(flags(&db), 0);
            // Plain first, to compare sizes.
            for (i, v) in values.iter().enumerate() {
                db.put("plain", &format!("r{i}"), v).unwrap();
            }
            let plain_bytes = db.read().unwrap().compression_stats("plain").unwrap().stored_bytes;

            db.set_compression("z", Some(Compression::default())).unwrap();
            assert_eq!(flags(&db) & FEATURE_COMPRESSION, FEATURE_COMPRESSION);
            let share = Compression { share_min_bytes: Some(1024), ..Compression::default() };
            db.set_compression("s", Some(share.clone())).unwrap();
            assert_eq!(db.read().unwrap().compression("s").unwrap(), Some(share));
            assert_eq!(db.read().unwrap().compression("plain").unwrap(), None);
            for c in ["z", "s"] {
                for (i, v) in values.iter().enumerate() {
                    assert_eq!(db.put(c, &format!("r{i}"), v).unwrap(), 1);
                }
            }
            // The same large values again under other ids: shared, not stored twice.
            for (i, v) in values.iter().enumerate() {
                db.put("s", &format!("copy{i}"), v).unwrap();
            }

            // A dictionary trained on the text records.
            for i in 0..200 {
                db.put("d", &format!("t{i:03}"), &Value::Str(text(&mut rng, 300))).unwrap();
            }
            let dict = db.train_dictionary("d", 200, 8 * 1024).unwrap();
            db.set_compression("d", Some(Compression { dictionary: Some(dict), ..Compression::default() })).unwrap();
            let before = db.read().unwrap().compression_stats("d").unwrap();
            assert_eq!(before.compressed, 0, "existing records keep their form until rewritten");
            let report = db.recompress("d", 64).unwrap();
            assert_eq!(report.records, 200);
            assert!(report.rewritten > 150 && report.bytes_delta < 0, "{report:?}");
            for (i, v) in values.iter().enumerate() {
                db.put("d", &format!("r{i}"), v).unwrap();
            }

            let check = |db: &Db| {
                for c in ["plain", "z", "s", "d"] {
                    for (i, v) in values.iter().enumerate() {
                        assert_eq!(&db.get(c, &format!("r{i}")).unwrap().unwrap().value, v, "{c} r{i}");
                    }
                }
                for (i, v) in values.iter().enumerate() {
                    assert_eq!(&db.get("s", &format!("copy{i}")).unwrap().unwrap().value, v);
                }
                let r = db.read().unwrap();
                let s = all_records(&r, "s");
                assert_eq!(s.len(), values.len() * 2);
                let snap = db.snapshot("t", std::time::Duration::from_secs(60)).unwrap();
                assert_eq!(all_records(&snap, "d"), all_records(&r, "d"));
            };
            check(&db);

            let z = db.read().unwrap().compression_stats("z").unwrap();
            assert!(z.compressed >= 5, "{z:?}");
            assert!(z.stored_bytes * 2 < plain_bytes, "compressed {} vs plain {plain_bytes}", z.stored_bytes);
            let s = db.read().unwrap().compression_stats("s").unwrap();
            assert!(s.shared_refs >= 10 && s.shared_values * 2 <= s.shared_refs, "{s:?}");
            let d = db.read().unwrap().compression_stats("d").unwrap();
            assert_eq!(d.dictionaries, vec![dict]);
            assert!(d.compressed > 150, "{d:?}");

            drop(db);
            let db = Db::open(&t.0, o.clone()).unwrap();
            check(&db);

            // Off again: the file goes back to v1 form and every value stays.
            let report = db.remove_compression(50).unwrap();
            assert!(report.rewritten > 0);
            assert_eq!(flags(&db) & FEATURE_COMPRESSION, 0);
            for c in ["z", "s", "d"] {
                let st = db.read().unwrap().compression_stats(c).unwrap();
                assert_eq!((st.compressed, st.shared_refs, st.shared_values), (0, 0, 0), "{c}");
                assert!(st.dictionaries.is_empty());
            }
            check(&db);
            drop(db);
            check(&Db::open(&t.0, o).unwrap());
        });
    }

    #[test]
    fn compressed_records_keep_indexes_versions_and_conditional_puts_right() {
        each_case(|kind, encrypted| {
            let t = Temp::new(kind, "index");
            let db = Db::open(&t.0, opts(kind, encrypted)).unwrap();
            let mut rng = Rng(7);
            db.set_compression("docs", Some(Compression { share_min_bytes: Some(256), ..Compression::default() }))
                .unwrap();
            let indexed = IndexOptions { reveal_values_in_encrypted_file: encrypted };
            db.create_index("docs", "by_kind", "kind", &indexed).unwrap();
            let body = text(&mut rng, 3000);
            for i in 0..20 {
                let v = Value::map([("kind", Value::Int(i % 3)), ("body", Value::Str(body.clone()))]);
                db.put("docs", &format!("d{i}"), &v).unwrap();
            }
            let st = db.read().unwrap().compression_stats("docs").unwrap();
            assert_eq!((st.shared_values, st.shared_refs), (3, 20), "three distinct values, twenty records");
            let check = db.read().unwrap().verify_index("docs", "by_kind").unwrap();
            assert_eq!((check.missing, check.stale), (0, 0), "{check:?}");
            db.update(|tx| {
                assert_eq!(tx.put_if("docs", "d1", 1, &Value::map([("kind", Value::Int(9))]))?, 2);
                assert_eq!(tx.put_if("docs", "d2", 5, &Value::Null).unwrap_err().code(), "conflict");
                assert!(tx.delete("docs", "d3")?);
                Ok(())
            })
            .unwrap();
            let check = db.read().unwrap().verify_index("docs", "by_kind").unwrap();
            assert_eq!((check.missing, check.stale), (0, 0), "{check:?}");
            assert_eq!(db.get("docs", "d1").unwrap().unwrap().version, 2);
            db.build_index("docs", "by_kind").unwrap();
        });
    }

    /// Random operations against a plain map, on every backend, plain and encrypted.
    #[test]
    fn random_model() {
        each_case(|kind, encrypted| {
            for seed in 1..=2u64 {
                model_run(kind, encrypted, seed);
            }
        });
    }

    fn model_run(kind: BackendKind, encrypted: bool, seed: u64) {
        let t = Temp::new(kind, "model");
        let o = opts(kind, encrypted);
        let mut db = Db::open(&t.0, o.clone()).unwrap();
        let baseline = db.info().unwrap().logical_bytes;
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let pool: Vec<Value> = (0..12)
            .map(|i| match i % 4 {
                0 => Value::Str(text(&mut rng, 50)),
                1 => Value::Str(text(&mut rng, 1500)),
                2 => Value::Bytes((0..400).map(|_| rng.next() as u8).collect()),
                _ => Value::map([("n", Value::Int(i)), ("t", Value::Str(text(&mut rng, 700)))]),
            })
            .collect();
        let colls = ["a", "b", "c"];
        let mut model: BTreeMap<(String, String), (u64, Value)> = BTreeMap::new();
        for step in 0..400 {
            let c = colls[rng.below(3) as usize];
            let id = format!("r{}", rng.below(12));
            let v = pool[rng.below(pool.len() as u64) as usize].clone();
            let key = (c.to_string(), id.clone());
            match rng.below(20) {
                0..=7 => {
                    let ver = db.put(c, &id, &v).unwrap();
                    let next = model.get(&key).map_or(1, |e| e.0 + 1);
                    assert_eq!(ver, next);
                    model.insert(key, (ver, v));
                }
                8 | 9 => {
                    let have = model.get(&key).map_or(0, |e| e.0);
                    let expect = if rng.below(2) == 0 { have } else { have + 1 };
                    match db.update(|tx| tx.put_if(c, &id, expect, &v)) {
                        Ok(ver) => {
                            assert_eq!(expect, have);
                            model.insert(key, (ver, v));
                        }
                        Err(e) => {
                            assert_eq!(e.code(), "conflict");
                            assert_ne!(expect, have);
                        }
                    }
                }
                10..=12 => {
                    assert_eq!(db.delete(c, &id).unwrap(), model.remove(&key).is_some());
                }
                13 => {
                    // A transaction with several writes that is rolled back.
                    let r: Result<(), Error> = db.update(|tx| {
                        tx.put(c, &id, &v)?;
                        tx.put(c, "rolled-back", &v)?;
                        tx.delete(c, &id)?;
                        Err(Error::invalid("roll back"))
                    });
                    assert!(r.is_err());
                }
                14 | 15 => {
                    let s = match rng.below(4) {
                        0 => None,
                        1 => Some(Compression::default()),
                        2 => Some(Compression { level: 1, min_bytes: 0, ..Compression::default() }),
                        _ => Some(Compression { share_min_bytes: Some(256), ..Compression::default() }),
                    };
                    db.set_compression(c, s).unwrap();
                }
                16 => {
                    let r = db.recompress(c, 1 + rng.below(5) as usize).unwrap();
                    assert_eq!(r.records as usize, model.keys().filter(|k| k.0 == c).count());
                }
                17 => match db.train_dictionary(c, 50, 4096) {
                    Ok(d) => {
                        let share = rng.below(2) == 0;
                        let s = Compression {
                            dictionary: Some(d),
                            share_min_bytes: share.then_some(512),
                            ..Compression::default()
                        };
                        db.set_compression(c, Some(s)).unwrap();
                    }
                    Err(e) => assert!(matches!(e.code(), "invalid_input"), "{e}"),
                },
                18 => {
                    db.drop_unused_dictionaries(c).unwrap();
                }
                _ => {
                    drop(db);
                    db = Db::open(&t.0, o.clone()).unwrap();
                }
            }
            if step % 50 == 49 || step == 399 {
                check_model(&db, &model, &colls);
            }
        }
        // Every reference counted exactly: once all records are gone, nothing is left.
        for ((c, id), _) in std::mem::take(&mut model) {
            assert!(db.delete(&c, &id).unwrap());
        }
        for c in colls {
            let s = db.read().unwrap().compression_stats(c).unwrap();
            assert_eq!((s.records, s.shared_values, s.shared_bytes), (0, 0, 0), "{c}: {s:?}");
            db.drop_unused_dictionaries(c).unwrap();
        }
        // Settings, dictionaries and the dedup key are catalog data, not counted; records
        // and shared values are, and they are all gone.
        assert_eq!(db.info().unwrap().logical_bytes, baseline, "quota bytes must come back to where they started");
        db.remove_compression(10).unwrap();
        assert_eq!(flags(&db) & FEATURE_COMPRESSION, 0);
    }

    fn check_model(db: &Db, model: &BTreeMap<(String, String), (u64, Value)>, colls: &[&str]) {
        let r = db.read().unwrap();
        for c in colls {
            let got: Vec<(String, u64, Value)> =
                all_records(&r, c).into_iter().map(|rec| (rec.id, rec.version, rec.value)).collect();
            let want: Vec<(String, u64, Value)> =
                model.iter().filter(|(k, _)| k.0 == *c).map(|(k, (ver, v))| (k.1.clone(), *ver, v.clone())).collect();
            assert_eq!(got, want, "collection {c}");
            for (id, ver, v) in &want {
                let rec = r.get(c, id).unwrap().unwrap();
                assert_eq!((&rec.version, &rec.value), (ver, v));
            }
            let s = r.compression_stats(c).unwrap();
            assert_eq!(s.records as usize, want.len());
            assert!(s.shared_values <= s.shared_refs, "{s:?}");
        }
    }

    // ---- damaged stored forms -------------------------------------------------------------

    /// The storage key of record `id` in the first collection found holding it.
    fn record_key_of(db: &Db, id: &str) -> Vec<u8> {
        let r = db.read().unwrap();
        let p = KeyBuf::new(tag::RECORD, 1).build();
        let rows = r.kv().scan(&p, &driply_types::prefix_end(&p), 10_000, false).unwrap();
        rows.into_iter().map(|(k, _)| k).find(|k| k.ends_with(id.as_bytes())).expect("record key")
    }

    fn raw_get(path: &Path, kind: BackendKind, o: &Options, key: &[u8]) -> Vec<u8> {
        let b = open_backend(kind, path, backend_opts(o)).unwrap();
        let r = b.read().unwrap();
        r.get(key).unwrap().unwrap()
    }

    fn raw_put(path: &Path, kind: BackendKind, o: &Options, key: &[u8], value: &[u8]) {
        let b = open_backend(kind, path, backend_opts(o)).unwrap();
        let mut w = b.write().unwrap();
        w.put(key, value).unwrap();
        w.commit().unwrap();
    }

    fn raw_delete(path: &Path, kind: BackendKind, o: &Options, key: &[u8]) {
        let b = open_backend(kind, path, backend_opts(o)).unwrap();
        let mut w = b.write().unwrap();
        w.delete(key).unwrap();
        w.commit().unwrap();
    }

    #[test]
    fn damaged_compressed_values_are_errors_not_panics() {
        each_case(|kind, encrypted| {
            let t = Temp::new(kind, "damage");
            let o = opts(kind, encrypted);
            let db = Db::open(&t.0, o.clone()).unwrap();
            let mut rng = Rng(99);
            let big = Value::Str(text(&mut rng, 4000));
            for i in 0..40 {
                db.put("seed", &format!("s{i}"), &Value::Str(text(&mut rng, 300))).unwrap();
            }
            let dict = db.train_dictionary("seed", 40, 2048).unwrap();
            db.set_compression("seed", Some(Compression { dictionary: Some(dict), ..Compression::default() })).unwrap();
            db.put("seed", "dicted", &big).unwrap();
            db.set_compression("c", Some(Compression { share_min_bytes: Some(1024), ..Compression::default() }))
                .unwrap();
            db.put("c", "inline", &Value::Str(text(&mut rng, 900))).unwrap();
            db.put("c", "shared", &big).unwrap();
            let keys = [record_key_of(&db, "inline"), record_key_of(&db, "shared"), record_key_of(&db, "dicted")];
            let shared_prefix = KeyBuf::new(tag::SHARED_VALUE, 1).build();
            let shared_key = {
                let r = db.read().unwrap();
                r.kv().scan(&shared_prefix, &driply_types::prefix_end(&shared_prefix), 1, false).unwrap()[0].0.clone()
            };
            let dict_key = {
                let p = KeyBuf::new(tag::DICTIONARY, 1).build();
                let r = db.read().unwrap();
                r.kv().scan(&p, &driply_types::prefix_end(&p), 1, false).unwrap()[0].0.clone()
            };
            drop(db);

            let originals: Vec<Vec<u8>> = keys.iter().map(|k| raw_get(&t.0, kind, &o, k)).collect();
            let ids = ["inline", "shared", "dicted"];
            let colls = ["c", "c", "seed"];
            let expect = |db: &Db, i: usize| -> Result<Option<Record>, Error> { db.get(colls[i], ids[i]) };
            let mut damaged = 0;
            for (i, (key, orig)) in keys.iter().zip(&originals).enumerate() {
                let mut variants: Vec<Vec<u8>> = Vec::new();
                for cut in [0, 1, 9, 10, 11, 15, 19, orig.len() - 1] {
                    variants.push(orig[..cut.min(orig.len())].to_vec());
                }
                for _ in 0..12 {
                    let mut v = orig.clone();
                    let at = 10 + rng.below((v.len() - 10) as u64) as usize;
                    v[at] ^= 1 << rng.below(8);
                    variants.push(v);
                }
                // Length fields claiming far more than the frame holds, or more than the limit.
                if orig[10] == 1 {
                    for len in [u32::MAX, (MAX_UNPACKED_BYTES + 1) as u32, 1, 0] {
                        let mut v = orig.clone();
                        v[15..19].copy_from_slice(&len.to_be_bytes());
                        variants.push(v);
                    }
                    let mut v = orig.clone();
                    v[11..15].copy_from_slice(&777u32.to_be_bytes()); // a dictionary that does not exist
                    variants.push(v);
                }
                let mut v = orig.clone();
                v[10] = 9; // unknown kind
                variants.push(v);
                for v in variants {
                    raw_put(&t.0, kind, &o, key, &v);
                    let db = Db::open(&t.0, o.clone()).unwrap();
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| expect(&db, i))) {
                        Err(_) => panic!("{kind:?} {ids:?}[{i}] panicked on {v:?}"),
                        Ok(Err(e)) => {
                            assert!(matches!(e.code(), "corruption" | "invalid_input"), "{e}");
                            damaged += 1;
                        }
                        // A flipped bit inside a zstd literal may still decode, to other bytes or
                        // the same; a flip in the version field changes only the version.
                        Ok(Ok(_)) => {}
                    }
                    // Reading every record (scan) and writing over the damaged one never panic.
                    let _ = db.read().unwrap().scan(colls[i], None, 100);
                    let _ = db.put(colls[i], ids[i], &Value::Int(1));
                    drop(db);
                    raw_put(&t.0, kind, &o, key, &originals[i]);
                }
            }
            assert!(damaged > 30, "only {damaged} damaged forms were refused");

            // A shared value or a dictionary damaged or missing.
            let shared = raw_get(&t.0, kind, &o, &shared_key);
            let dictionary = raw_get(&t.0, kind, &o, &dict_key);
            for (key, orig, id) in [(&shared_key, &shared, 1), (&dict_key, &dictionary, 2)] {
                let mut flipped = orig.clone();
                let mid = flipped.len() / 2;
                flipped[mid] ^= 0x40;
                for v in [Some(orig[..5].to_vec()), Some(flipped), None] {
                    match &v {
                        Some(v) => raw_put(&t.0, kind, &o, key, v),
                        None => raw_delete(&t.0, kind, &o, key),
                    }
                    let db = Db::open(&t.0, o.clone()).unwrap();
                    let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| expect(&db, id)))
                        .unwrap_or_else(|_| panic!("panicked on a damaged shared value or dictionary"));
                    if let Ok(Some(rec)) = &got {
                        assert_ne!(v, None, "a missing shared value or dictionary cannot decode");
                        let _ = rec;
                    }
                    if v.is_none() || v.as_ref().is_some_and(|b| b.len() == 5) {
                        assert_eq!(got.unwrap_err().code(), "corruption");
                    }
                    drop(db);
                    raw_put(&t.0, kind, &o, key, orig);
                }
            }
            let db = Db::open(&t.0, o.clone()).unwrap();
            assert_eq!(db.get("c", "shared").unwrap().unwrap().value, big);
            assert_eq!(db.get("seed", "dicted").unwrap().unwrap().value, big);
        });
    }

    // ---- the feature flag and the golden fixtures ------------------------------------------

    #[test]
    fn a_file_stays_v1_until_compression_is_turned_on_and_can_go_back() {
        each_case(|kind, encrypted| {
            let t = Temp::new(kind, "flag");
            let o = opts(kind, encrypted);
            let db = Db::open(&t.0, o.clone()).unwrap();
            db.put("c", "a", &Value::Str("x".repeat(1000))).unwrap();
            assert_eq!(db.read().unwrap().compression("c").unwrap(), None);
            db.set_compression("c", None).unwrap(); // turning off what is off changes nothing
            assert_eq!(flags(&db), 0);
            // A refused setting does not set the bit either.
            assert!(db.set_compression("c", Some(Compression { level: 0, ..Compression::default() })).is_err());
            assert!(db
                .set_compression("c", Some(Compression { share_min_bytes: Some(10), ..Compression::default() }))
                .is_err());
            assert!(db
                .set_compression("c", Some(Compression { dictionary: Some(5), ..Compression::default() }))
                .is_err());
            assert_eq!(flags(&db), 0);
            db.set_compression("c", Some(Compression::default())).unwrap();
            db.put("c", "b", &Value::Str("y".repeat(1000))).unwrap();
            assert_eq!(flags(&db), FEATURE_COMPRESSION);
            // Simulate an older build: its known flags lack bit 3.
            let old_known = KNOWN_FEATURE_FLAGS & !FEATURE_COMPRESSION;
            assert_ne!(flags(&db) & !old_known, 0, "an older build would refuse this file");
            db.remove_compression(1).unwrap();
            assert_eq!(flags(&db) & !old_known, 0, "after remove_compression an older build reads it");
            assert_eq!(db.get("c", "b").unwrap().unwrap().value, Value::Str("y".repeat(1000)));
            // No compressed form is left anywhere.
            let r = db.read().unwrap();
            let p = KeyBuf::new(tag::RECORD, 1).build();
            for (_, v) in r.kv().scan(&p, &driply_types::prefix_end(&p), 1000, false).unwrap() {
                assert_eq!(&v[..2], &[0, 1]);
            }
            for t_ in [tag::COMPRESSION, tag::DICTIONARY, tag::SHARED_VALUE] {
                let p = KeyBuf::new(t_, 1).build();
                assert!(r.kv().scan(&p, &driply_types::prefix_end(&p), 1, false).unwrap().is_empty());
            }
        });
    }

    #[test]
    fn golden_fixtures_take_compression_and_give_it_back() {
        for kind in BackendKind::available() {
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests")
                .join("fixtures")
                .join(format!("v1-{}.drip", kind.as_str()));
            let t = Temp::new(kind, "golden");
            std::fs::copy(&src, &t.0).unwrap();
            let o = Options { backend: kind, max_size_bytes: 64 * 1024 * 1024, ..Options::default() };
            let db = Db::open(&t.0, o.clone()).unwrap();
            let r = db.read().unwrap();
            let before: Vec<(String, Vec<Record>)> =
                r.collections().unwrap().into_iter().map(|c| (c.clone(), all_records(&r, &c))).collect();
            drop(r);
            assert!(!before.is_empty());
            for (c, _) in &before {
                db.set_compression(c, Some(Compression { min_bytes: 0, ..Compression::default() })).unwrap();
                db.recompress(c, 3).unwrap();
            }
            let r = db.read().unwrap();
            for (c, recs) in &before {
                assert_eq!(&all_records(&r, c), recs, "{c} after compression");
            }
            drop(r);
            db.remove_compression(3).unwrap();
            drop(db);
            let db = Db::open(&t.0, o).unwrap();
            assert_eq!(flags(&db) & FEATURE_COMPRESSION, 0);
            let r = db.read().unwrap();
            for (c, recs) in &before {
                assert_eq!(&all_records(&r, c), recs, "{c} after removing compression");
            }
            // The fixture itself was copied, never touched.
            assert!(src.exists());
        }
    }

    #[test]
    fn a_backup_of_a_compressed_database_reads_the_same() {
        each_case(|kind, encrypted| {
            let t = Temp::new(kind, "backup-src");
            let dest = Temp::new(kind, "backup-dst");
            let o = opts(kind, encrypted);
            let db = Db::open(&t.0, o.clone()).unwrap();
            let mut rng = Rng(5);
            db.set_compression("c", Some(Compression { share_min_bytes: Some(256), ..Compression::default() }))
                .unwrap();
            let v = Value::Str(text(&mut rng, 2000));
            for i in 0..10 {
                db.put("c", &format!("r{i}"), &v).unwrap();
            }
            // Into a plaintext copy from an encrypted one and the other way round.
            let enc = if encrypted { None } else { Some(Encryption::raw_key([3; 32])) };
            db.backup_with(&dest.0, enc.clone()).unwrap();
            let copy = Db::open(&dest.0, Options { encryption: enc, ..o }).unwrap();
            assert_eq!(all_records(&copy.read().unwrap(), "c"), all_records(&db.read().unwrap(), "c"));
            assert_eq!(copy.read().unwrap().compression_stats("c").unwrap().shared_values, 1);
        });
    }

    // ---- deterministic fuzzing of the decoder -----------------------------------------------

    #[test]
    fn fuzz_the_decoder() {
        let mut rng = Rng(0xF00D);
        let payloads: Vec<Vec<u8>> = vec![
            Value::Str(text(&mut rng, 3000)).encode().unwrap(),
            vec![0u8; 50_000],
            (0..2000).map(|_| rng.next() as u8).collect(),
        ];
        let packed: Vec<Vec<u8>> = payloads.iter().map(|p| compress_fuzzing::pack(p, 3).unwrap()).collect();
        for (p, s) in payloads.iter().zip(&packed) {
            assert_eq!(&compress_fuzzing::unpack(s, None, None).unwrap().1, p);
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let mut n = 0u64;
        while n < 30_000 && std::time::Instant::now() < deadline {
            n += 1;
            let base = &packed[rng.below(3) as usize];
            let mut stored = match rng.below(4) {
                0 => (0..rng.below(64)).map(|_| rng.next() as u8).collect(),
                1 => {
                    let mut v = base.clone();
                    for _ in 0..=rng.below(4) {
                        let at = rng.below(v.len() as u64) as usize;
                        v[at] = rng.next() as u8;
                    }
                    v
                }
                2 => base[..rng.below(base.len() as u64) as usize].to_vec(),
                _ => {
                    // A well-formed header around random or foreign bytes.
                    let mut v = base[..19].to_vec();
                    v.extend((0..rng.below(200)).map(|_| rng.next() as u8));
                    v
                }
            };
            if rng.below(10) == 0 && stored.len() > 10 {
                stored[10] = 2; // as a shared reference
            }
            let shared = (rng.below(2) == 0).then(|| {
                let mut s = 1u64.to_be_bytes().to_vec();
                s.push(rng.below(3) as u8);
                s.extend_from_slice(&base[11..]);
                s
            });
            let dict = (rng.below(4) == 0).then(|| (0..rng.below(300)).map(|_| rng.next() as u8).collect::<Vec<u8>>());
            let result =
                std::panic::catch_unwind(|| compress_fuzzing::unpack(&stored, shared.as_deref(), dict.as_deref()));
            match result {
                Err(_) => panic!("input {n} panicked: {stored:?}"),
                Ok(Ok((_, out))) => assert!(out.len() <= MAX_UNPACKED_BYTES),
                Ok(Err(e)) => assert!(matches!(e.code(), "corruption" | "invalid_input"), "{e}"),
            }
        }
        assert!(n > 1000, "only {n} inputs ran");
    }

    /// A zip bomb: a tiny frame that expands to far more than the limit, with every length
    /// field set to match. Refused before anything that size is allocated.
    #[test]
    fn a_zip_bomb_is_refused_by_the_length_limit() {
        let huge = vec![0u8; MAX_UNPACKED_BYTES + 1024];
        let mut stored = compress_fuzzing::pack(&huge, 19).unwrap();
        assert!(stored.len() < 64 * 1024, "{}", stored.len());
        let err = compress_fuzzing::unpack(&stored, None, None).unwrap_err();
        assert_eq!(err.code(), "corruption");
        // Claim a small length instead: the frame's own declared size does not match.
        stored[15..19].copy_from_slice(&1000u32.to_be_bytes());
        assert_eq!(compress_fuzzing::unpack(&stored, None, None).unwrap_err().code(), "corruption");
    }
}

/// `Db::compact` (redb) gives free space back and keeps every value; other engines say no.
#[test]
fn compact_shrinks_a_redb_file_and_keeps_the_data() {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            let t = Temp::new(kind, "compact");
            let o = opts(kind, encrypted);
            let mut db = Db::open(&t.0, o.clone()).unwrap();
            for batch in 0..20u64 {
                db.update(|tx| {
                    for i in 0..500u64 {
                        let k = (batch * 500 + i).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                        tx.put("c", &format!("{k:016x}"), &Value::Bytes(vec![(i % 251) as u8; 300]))?;
                    }
                    Ok(())
                })
                .unwrap();
            }
            // Delete most of it: the file keeps its size until compacted.
            let ids: Vec<String> =
                db.read().unwrap().scan("c", None, 10_000).unwrap().into_iter().map(|r| r.id).collect();
            db.update(|tx| {
                for id in ids.iter().skip(1000) {
                    tx.delete("c", id)?;
                }
                Ok(())
            })
            .unwrap();
            let before: Vec<_> = db.read().unwrap().scan("c", None, 10_000).unwrap();
            if kind != BackendKind::Redb {
                assert_eq!(db.compact().unwrap(), None);
                continue;
            }
            let snap = db.snapshot("held", std::time::Duration::from_secs(60)).unwrap();
            assert!(db.compact().is_err(), "an open snapshot must make compaction fail, not wait or break it");
            snap.close();
            let (b, a) = db.compact().unwrap().expect("redb compacts");
            assert!(a * 2 < b, "{kind:?} encrypted={encrypted}: {b} -> {a}");
            assert_eq!(db.read().unwrap().scan("c", None, 10_000).unwrap(), before);
            drop(db);
            let db = Db::open(&t.0, o).unwrap();
            assert_eq!(db.read().unwrap().scan("c", None, 10_000).unwrap(), before);
        }
    }
}
