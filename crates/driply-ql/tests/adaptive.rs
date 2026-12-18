//! Compound indexes, cost-based plans, the access-path cache, `as_of`, and adaptive
//! recommendations with apply and rollback (DRIP-004, DRIP-015, ADR 0015).

use driply_core::{
    BackendKind, Db, Durability, Encryption, Error, FeedRead, FeedRetention, IndexOptions, IndexRead, Options, Value,
};
use driply_ql::adaptive::{
    self, apply, apply_checked, journal, rollback, tuned_cache_bytes, ApplyOptions, GateOptions, RecommendOptions,
    Recommendation, Workload,
};
use driply_ql::{
    execute_ctx, explain, explain_ctx, parse, position_text, run, AsOfAnswer, ExecOptions, Output, Params, PlanCache,
    QueryContext,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct Temp(PathBuf, BackendKind);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
}

fn open(kind: BackendKind, encrypted: bool) -> (Db, Temp) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "driply-adaptive-{}-{}-{}.drip",
        std::process::id(),
        kind.as_str(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let t = Temp(path, kind);
    let _ = std::fs::remove_file(&t.0);
    let durability = if kind.as_str() == "lmdb" { Durability::Durable } else { Durability::NoSync };
    let options = Options {
        backend: kind,
        durability,
        encryption: encrypted.then(|| Encryption::raw_key([3; 32])),
        ..Options::default()
    };
    (Db::open(&t.0, options).unwrap(), t)
}

fn db() -> (Db, Temp) {
    open(BackendKind::Redb, false)
}

const CITIES: [&str; 5] = ["oslo", "lima", "pune", "rome", "kiev"];

/// 400 people: city (5 values), age 20..=59, tag (100 values), kind (2 values).
fn people(db: &Db) {
    db.update(|tx| {
        for i in 0..400i64 {
            let v = Value::map([
                ("city", Value::from(CITIES[(i % 5) as usize])),
                ("age", Value::Int(20 + (i * 7) % 40)),
                ("tag", Value::from(format!("t{}", i % 100))),
                ("kind", Value::from(if i % 2 == 0 { "a" } else { "b" })),
            ]);
            tx.put("people", &format!("p{i:03}"), &v)?;
        }
        Ok(())
    })
    .unwrap();
}

fn ids(out: &Output) -> Vec<String> {
    out.rows.iter().map(|r| r.id.clone()).collect()
}

fn p() -> Params {
    Params::new()
}

fn plan_of(db: &Db, q: &str) -> String {
    explain(&db.read().unwrap(), &parse(q).unwrap(), &p(), &ExecOptions::default()).unwrap()
}

#[test]
fn a_compound_index_serves_equality_then_range_and_sort_on_every_backend() {
    for kind in BackendKind::available() {
        for encrypted in [false, true] {
            let (plain, _t1) = open(kind, encrypted);
            let (indexed, _t2) = open(kind, encrypted);
            people(&plain);
            people(&indexed);
            let reveal = IndexOptions { reveal_values_in_encrypted_file: encrypted };
            indexed.create_compound_index("people", "by_city_age", &["city", "age"], &reveal).unwrap();
            let ctx = format!("{} encrypted={encrypted}", kind.as_str());
            for (q, scanned, how) in [
                (r#"from people | filter city == "lima" | filter age >= 50"#, 20, "collect matching ids"),
                (r#"from people | filter age < 25 | filter city == "rome""#, 10, "collect matching ids"),
                (r#"from people | filter city == "pune" | filter age == 29"#, 10, "in id order"),
                (r#"from people | filter city == "oslo" | sort age desc | limit 3"#, 3, "index order (desc)"),
                (r#"from people | filter city == "oslo" | sort age | limit 4"#, 4, "index order (asc)"),
                (r#"from people | filter city == "kiev" | filter age > 30 | count"#, 0, "no record is read"),
                (r#"from people | filter city == "kiev" | count"#, 0, "no record is read"),
            ] {
                let (a, b) = (
                    run(&plain.read().unwrap(), q, &p(), &ExecOptions::default()).unwrap(),
                    run(&indexed.read().unwrap(), q, &p(), &ExecOptions::default()).unwrap(),
                );
                assert_eq!((&a.rows, a.count), (&b.rows, b.count), "{ctx}: {q}");
                let plan = plan_of(&indexed, q);
                assert!(plan.contains("access: index by_city_age on fields city, age"), "{ctx}: {q}\n{plan}");
                assert!(plan.contains(how), "{ctx}: {q}\n{plan}");
                assert_eq!(b.scanned, scanned, "{ctx}: {q}: records read through the index\n{plan}");
            }
            // The second field alone cannot use the index: its entries are ordered by city first.
            let plan = plan_of(&indexed, "from people | filter age == 30");
            assert!(plan.contains("access: ordered scan"), "{ctx}\n{plan}");
            // Every index stays consistent with its records, counters included.
            assert!(indexed.verify_indexes().unwrap().iter().all(|c| c.is_consistent()), "{ctx}");
        }
    }
}

#[test]
fn the_planner_picks_the_more_selective_index_and_says_why() {
    let (db, _t) = db();
    people(&db);
    db.create_index("people", "by_kind", "kind", &Default::default()).unwrap();
    db.create_index("people", "by_tag", "tag", &Default::default()).unwrap();
    // Without statistics the first equality filter used to win (ADR 0006); now the
    // estimates decide, in either order of the filters.
    for q in [
        r#"from people | filter kind == "a" | filter tag == "t8""#,
        r#"from people | filter tag == "t8" | filter kind == "a""#,
    ] {
        let plan = plan_of(&db, q);
        assert!(plan.contains("access: index by_tag"), "{plan}");
        assert!(plan.contains("index by_kind filter read for kind == \"a\": counted 200 entries"), "{plan}");
        assert!(plan.contains("index by_tag filter read for tag == \"t8\": counted 4 entries"), "{plan}");
        assert!(plan.contains("chosen: index by_tag, the lowest estimated cost"), "{plan}");
        let out = run(&db.read().unwrap(), q, &p(), &ExecOptions::default()).unwrap();
        assert_eq!((out.scanned, out.access.as_str()), (4, "index by_tag"));
    }
    // An index that selects nearly everything loses to the scan.
    let plan = plan_of(&db, r#"from people | filter kind != null"#);
    assert!(plan.contains("chosen: the ordered scan"), "{plan}");
    assert!(plan.contains("ordered scan by id: 400 records (counted)"), "{plan}");
}

#[test]
fn a_type_check_on_a_later_field_uses_the_counters() {
    let (plain, _t1) = db();
    let (indexed, _t2) = db();
    for db in [&plain, &indexed] {
        people(db);
        // One record of Lima holds its age as a string: the scan must report it.
        db.put("people", "p001", &Value::map([("city", Value::from("lima")), ("age", Value::from("old"))])).unwrap();
    }
    indexed.create_compound_index("people", "by_city_age", &["city", "age"], &Default::default()).unwrap();
    let q = r#"from people | filter city == "lima" | filter age > 30"#;
    let plan = plan_of(&indexed, q);
    assert!(plan.contains("note: index by_city_age not used for `age > 30`"), "{plan}");
    // The city filter alone is still safe to read through the index.
    assert!(plan.contains("access: index by_city_age"), "{plan}");
    let (a, b) = (
        run(&plain.read().unwrap(), q, &p(), &ExecOptions::default()).unwrap_err(),
        run(&indexed.read().unwrap(), q, &p(), &ExecOptions::default()).unwrap_err(),
    );
    assert_eq!(a, b);
    // The counters are per field, not per value prefix: Rome holds only integers, but
    // the range on age is still left to the records (safe, only slower).
    let rome = r#"from people | filter city == "rome" | filter age > 30"#;
    let plan = plan_of(&indexed, rome);
    assert!(plan.contains("note: index by_city_age not used for `age > 30`"), "{plan}");
    assert_eq!(
        run(&plain.read().unwrap(), rome, &p(), &ExecOptions::default()).unwrap().rows,
        run(&indexed.read().unwrap(), rome, &p(), &ExecOptions::default()).unwrap().rows
    );
    // Fixing the record fixes the counters in the same transaction.
    indexed.put("people", "p001", &Value::map([("city", Value::from("lima")), ("age", Value::Int(1))])).unwrap();
    let plan = plan_of(&indexed, rome);
    assert!(plan.contains("index range from: filter age > 30") && !plan.contains("note:"), "{plan}");
    assert!(!plan_of(&indexed, q).contains("note:"));
}

#[test]
fn large_ranges_are_estimated_from_the_analysis() {
    let (db, _t) = db();
    db.update(|tx| {
        for i in 0..3000i64 {
            tx.put("r", &format!("k{i:05}"), &Value::map([("n", Value::Int(i))]))?;
        }
        Ok(())
    })
    .unwrap();
    db.create_index("r", "by_n", "n", &Default::default()).unwrap();
    let stats = db.read().unwrap().index_stats(&db.read().unwrap().open_index("r", "by_n").unwrap().unwrap()).unwrap();
    let analysis = stats.analysis.expect("building analyses the index");
    assert_eq!((analysis.entries, analysis.distinct.clone()), (3000, vec![3000]));
    assert_eq!(analysis.bounds.len(), driply_core::ANALYSIS_BOUNDS);
    for (q, lo, hi, chosen) in [
        ("from r | filter n >= 100", 2600.0, 3000.0, "the ordered scan"),
        ("from r | filter n >= 1000", 1600.0, 2400.0, "index by_n"),
        ("from r | filter n >= 2000 | filter n < 2500", 300.0, 800.0, "index by_n"),
        ("from r | filter n < 100", 100.0, 100.0, "index by_n"),
    ] {
        let plan = plan_of(&db, q);
        let line = plan.lines().find(|l| l.contains("index by_n filter read")).unwrap_or_else(|| panic!("{plan}"));
        let entries: f64 = line.split(" entries").next().unwrap().rsplit(' ').next().unwrap().parse().unwrap();
        assert!((lo..=hi).contains(&entries), "{q}: estimate {entries} outside {lo}..{hi}\n{plan}");
        assert!(plan.contains(&format!("chosen: {chosen}")), "{q}\n{plan}");
    }
    // The analysis remembers how many changes it saw; the counters keep counting.
    db.put("r", "k00000", &Value::map([("n", Value::Int(-1))])).unwrap();
    let r = db.read().unwrap();
    let stats = r.index_stats(&r.open_index("r", "by_n").unwrap().unwrap()).unwrap();
    let (c, a) = (stats.counters.unwrap(), stats.analysis.unwrap());
    assert_eq!((c.entries, c.changes - a.changes_at), (3000, 2), "an update removes one entry and adds one");
}

#[test]
fn the_plan_cache_remembers_access_paths_until_indexes_or_sizes_change() {
    let (db, _t) = db();
    people(&db);
    db.create_index("people", "by_tag", "tag", &Default::default()).unwrap();
    let cache = PlanCache::new(16);
    let q = "from people | filter tag == $t | filter kind == $k";
    let with = |t: &str, k: &str| Params::from([("t".into(), Value::from(t)), ("k".into(), Value::from(k))]);
    let opts = ExecOptions::default();
    let first = cache.run(&db.read().unwrap(), q, &with("t1", "b"), &opts).unwrap();
    assert!(!first.plan_cached && first.access == "index by_tag");
    // Other values, same types: the remembered path is reused, the range follows the values.
    let second = cache.run(&db.read().unwrap(), q, &with("t2", "a"), &opts).unwrap();
    assert!(second.plan_cached && second.access == "index by_tag");
    assert_eq!(ids(&second), ["p002", "p102", "p202", "p302"]);
    assert_eq!(cache.path_hits(), (1, 1));
    // A parameter of another type is another entry.
    let null_kind = Params::from([("t".into(), Value::from("t2")), ("k".into(), Value::Null)]);
    assert!(cache.run(&db.read().unwrap(), q, &null_kind, &opts).unwrap().rows.is_empty());
    assert_eq!(cache.paths(), 2);
    // A new index on a field the query uses: chosen again.
    db.create_index("people", "by_kind", "kind", &Default::default()).unwrap();
    let third = cache.run(&db.read().unwrap(), q, &with("t3", "b"), &opts).unwrap();
    assert!(!third.plan_cached);
    assert!(cache.run(&db.read().unwrap(), q, &with("t3", "b"), &opts).unwrap().plan_cached);
    // The collection grows by more than a quarter: chosen again.
    db.update(|tx| {
        for i in 400..600 {
            tx.put(
                "people",
                &format!("p{i:03}"),
                &Value::map([("tag", Value::from("t3")), ("kind", Value::from("b"))]),
            )?;
        }
        Ok(())
    })
    .unwrap();
    let fourth = cache.run(&db.read().unwrap(), q, &with("t3", "b"), &opts).unwrap();
    assert!(!fourth.plan_cached);
    assert_eq!(fourth.rows.len(), 204);
    // A dropped index: never used from the cache.
    db.drop_index("people", "by_tag").unwrap();
    db.drop_index("people", "by_kind").unwrap();
    let fifth = cache.run(&db.read().unwrap(), q, &with("t3", "b"), &opts).unwrap();
    assert_eq!((fifth.access.as_str(), fifth.rows.len()), ("scan", 204));
    cache.clear_paths();
    assert_eq!(cache.paths(), 0);
}

#[test]
fn as_of_reads_the_past_where_it_still_exists_and_refuses_otherwise() {
    let (db, _t) = db();
    people(&db);
    let q = |pos: &str| format!(r#"from people | as_of "{pos}" | filter city == "oslo" | count"#);
    let opts = ExecOptions::default();
    let count = |out: Output| out.count.unwrap();
    // Without a change feed there is no position to speak of.
    let err = run(&db.read().unwrap(), &q(&"0".repeat(64)), &p(), &opts).unwrap_err();
    assert!(err.to_string().contains("needs the change feed"), "{err}");

    let p1 = db.enable_change_feed(FeedRetention::default()).unwrap();
    let t1 = position_text(&p1);
    let out = run(&db.read().unwrap(), &q(&t1), &p(), &opts).unwrap();
    assert_eq!((out.as_of.clone(), count(out)), (Some(AsOfAnswer::Current), 80));

    // Another collection changes: this one is still as it was.
    db.put("other", "x", &Value::Int(1)).unwrap();
    db.put("other", "y", &Value::Int(2)).unwrap();
    let out = run(&db.read().unwrap(), &q(&t1), &p(), &opts).unwrap();
    assert_eq!(out.as_of, Some(AsOfAnswer::Unchanged { commits: 2 }));

    // A snapshot kept at a position answers for it after later changes.
    let snap = db.snapshot("as_of test", Duration::from_secs(60)).unwrap();
    let t2 = position_text(&snap.feed_head().unwrap());
    db.delete("people", "p000").unwrap();
    let err = run(&db.read().unwrap(), &q(&t2), &p(), &opts).unwrap_err();
    assert!(err.to_string().contains("changed after this position (record \"p000\""), "{err}");
    let ctx = QueryContext { snapshots: std::slice::from_ref(&snap), ..Default::default() };
    let query = parse(&q(&t2)).unwrap();
    let out = execute_ctx(&db.read().unwrap(), &query, &p(), &opts, &ctx).unwrap();
    assert!(matches!(out.as_of, Some(AsOfAnswer::Snapshot { .. })));
    assert_eq!(count(out), 80, "the snapshot still holds p000");
    assert_eq!(
        count(run(&db.read().unwrap(), r#"from people | filter city == "oslo" | count"#, &p(), &opts).unwrap()),
        79
    );
    let plan = explain_ctx(&db.read().unwrap(), &query, &p(), &opts, &ctx).unwrap();
    assert!(plan.contains("as_of: read from snapshot"), "{plan}");

    // Not first, malformed, or inside a write transaction: refused.
    let bad = run(&db.read().unwrap(), &format!(r#"from people | count | as_of "{t1}""#), &p(), &opts);
    assert_eq!(bad.unwrap_err().code(), "invalid_input");
    let bad = run(&db.read().unwrap(), r#"from people | as_of "zz""#, &p(), &opts);
    assert_eq!(bad.unwrap_err().code(), "invalid_input");
    let bad = run(&db.read().unwrap(), r#"from people | as_of 5"#, &p(), &opts);
    assert_eq!(bad.unwrap_err().code(), "invalid_input");
    let tx = db.write().unwrap();
    let err = run(&tx, &q(&t1), &p(), &opts).unwrap_err();
    assert!(err.to_string().contains("write transaction"), "{err}");
    // A position of another history.
    drop(tx);
    let mut other = p1;
    other.token ^= 1;
    let err = run(&db.read().unwrap(), &q(&position_text(&other)), &p(), &opts).unwrap_err();
    assert!(err.to_string().contains("not in this database's history"), "{err}");
}

/// Run the two shapes a slow application would run, `n` times each.
fn workload_of(db: &Db, n: usize, w: &Workload) {
    let ctx = QueryContext { workload: Some(w), ..Default::default() };
    let q1 = parse("from people | filter city == $c | filter age >= $a").unwrap();
    let q2 = parse("from people | filter kind == $k | sort age desc | limit 3").unwrap();
    for i in 0..n {
        let r = db.read().unwrap();
        let c = Params::from([("c".into(), Value::from(CITIES[i % 5])), ("a".into(), Value::Int(55))]);
        execute_ctx(&r, &q1, &c, &ExecOptions::default(), &ctx).unwrap();
        let k = Params::from([("k".into(), Value::from("a"))]);
        execute_ctx(&r, &q2, &k, &ExecOptions::default(), &ctx).unwrap();
    }
}

#[test]
fn recommendations_change_nothing_until_applied_and_roll_back() {
    let (db, _t) = db();
    people(&db);
    let w = Workload::new();
    workload_of(&db, 25, &w);
    let shapes = w.shapes();
    assert_eq!(shapes.len(), 2);
    assert!(shapes.iter().all(|s| s.runs == 25 && s.scans == 25 && s.p99_micros() >= s.p50_micros()));
    assert_eq!(shapes[0].scanned, 25 * 400);
    // No value is kept: only field names (threat model T84).
    assert!(shapes.iter().any(|s| s.shape == "from people | filter city == ? | filter age >= ?"));
    assert!(shapes.iter().all(|s| !s.shape.contains("oslo") && !s.shape.contains("55")));

    let opts = RecommendOptions { memory_budget_bytes: Some(1 << 30), ..Default::default() };
    let recs = w.recommend(&db, &opts).unwrap();
    let fields: Vec<Vec<String>> = recs
        .iter()
        .filter_map(|r| match r {
            Recommendation::CreateIndex { fields, .. } => Some(fields.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(fields, [vec!["city".to_string(), "age".into()], vec!["kind".into(), "age".into()]], "{recs:#?}");
    assert!(
        recs.iter().all(|r| !matches!(r, Recommendation::SetCacheBytes { .. })),
        "a small file needs no bigger cache"
    );
    // Recommending changed nothing.
    assert!(db.indexes("people").unwrap().is_empty());
    assert!(journal(&db).unwrap().is_empty());

    // Apply the first: the index exists, is built, and the shape now reads through it.
    let applied = apply(&db, &recs[0], &ApplyOptions::default()).unwrap();
    assert_eq!(applied.id, 1);
    let ix = db.indexes("people").unwrap();
    assert_eq!((ix.len(), ix[0].fields.clone()), (1, vec!["city".to_string(), "age".into()]));
    let w2 = Workload::new();
    workload_of(&db, 5, &w2);
    let s = w2.shapes().into_iter().find(|s| s.shape.contains("city")).unwrap();
    assert_eq!((s.index_reads, s.scanned), (5, 5 * 10));
    // The recommendation for it is gone; the other is still offered.
    assert_eq!(w.recommend(&db, &opts).unwrap().len(), 1);

    // Roll back: the index is gone and the journal says so. Twice is refused.
    let back = rollback(&db, applied.id).unwrap();
    assert!(back.rolled_back_at_ms.is_some());
    assert!(db.indexes("people").unwrap().is_empty());
    assert_eq!(rollback(&db, applied.id).unwrap_err().code(), "invalid_input");
    assert_eq!(rollback(&db, 99).unwrap_err().code(), "invalid_input");
    assert_eq!(journal(&db).unwrap().len(), 1);
    // The journal survives a reopen.
    let path = _t.0.clone();
    drop(db);
    let db = Db::open(&path, Options { durability: Durability::NoSync, ..Options::default() }).unwrap();
    assert_eq!(journal(&db).unwrap()[0].rolled_back_at_ms, back.rolled_back_at_ms);
}

#[test]
fn a_cache_size_is_recorded_for_the_next_open_and_rolled_back() {
    let (db, _t) = db();
    // About 1 MB of data, so the file outgrows a small cache.
    db.update(|tx| {
        for i in 0..2000 {
            tx.put("blobs", &format!("b{i:04}"), &Value::map([("data", Value::from("x".repeat(512)))]))?;
        }
        Ok(())
    })
    .unwrap();
    let w = Workload::new();
    let ctx = QueryContext { workload: Some(&w), ..Default::default() };
    let q = parse("from blobs | count").unwrap();
    for _ in 0..20 {
        execute_ctx(&db.read().unwrap(), &q, &p(), &ExecOptions::default(), &ctx).unwrap();
    }
    let opts =
        RecommendOptions { current_cache_bytes: 64 * 1024, memory_budget_bytes: Some(1 << 30), ..Default::default() };
    let recs = w.recommend(&db, &opts).unwrap();
    let rec = recs.iter().find(|r| matches!(r, Recommendation::SetCacheBytes { .. })).expect("a cache recommendation");
    let Recommendation::SetCacheBytes { from, to, .. } = rec else { unreachable!() };
    assert_eq!(*from, 64 * 1024);
    assert!(*to >= 32 << 20 && to.is_power_of_two(), "{to}");
    // A budget caps it.
    let capped = RecommendOptions { memory_budget_bytes: Some(8 << 20), ..opts.clone() };
    let small = w.recommend(&db, &capped).unwrap();
    assert!(small.iter().any(|r| matches!(r, Recommendation::SetCacheBytes { to, .. } if *to == 8 << 20)));

    assert_eq!(tuned_cache_bytes(&db).unwrap(), None);
    let applied = apply(&db, rec, &ApplyOptions::default()).unwrap();
    assert_eq!(tuned_cache_bytes(&db).unwrap(), Some(*to));
    // It cannot be checked in place: it needs a reopen.
    assert_eq!(
        apply_checked(&db, rec, &ApplyOptions::default(), &GateOptions::default(), |_| Ok(Workload::new()))
            .unwrap_err()
            .code(),
        "invalid_input"
    );
    rollback(&db, applied.id).unwrap();
    assert_eq!(tuned_cache_bytes(&db).unwrap(), None);
}

#[test]
fn the_gate_keeps_a_change_that_helps_and_rolls_back_one_that_regresses() {
    let (db, _t) = db();
    people(&db);
    let w = Workload::new();
    workload_of(&db, 25, &w);
    let recs = w.recommend(&db, &RecommendOptions::default()).unwrap();
    let replay = |db: &Db| {
        let w = Workload::new();
        workload_of(db, 20, &w);
        Ok(w)
    };
    // A real replay: the index makes the shape no slower (generous limits: a shared machine).
    let gate = GateOptions { max_p99_ratio: 3.0, slack_micros: 5_000, ..Default::default() };
    let kept = apply_checked(&db, &recs[0], &ApplyOptions::default(), &gate, replay).unwrap();
    assert!(kept.kept, "{:?}", kept.verdict);
    assert_eq!(kept.verdict.compared_shapes, 2);
    assert!(kept.extra_bytes > 0, "index entries take room");
    assert_eq!(db.indexes("people").unwrap().len(), 1);

    // A change that adds more bytes than allowed: rejected and rolled back.
    let tight = GateOptions { max_extra_bytes: Some(1), ..gate.clone() };
    let outcome = apply_checked(&db, &recs[1], &ApplyOptions::default(), &tight, replay).unwrap();
    assert!(!outcome.kept);
    assert!(outcome.verdict.reasons.iter().any(|r| r.contains("bytes")), "{:?}", outcome.verdict);
    assert_eq!(db.indexes("people").unwrap().len(), 1, "the rejected index was rolled back");

    // A replay that gets slower after the change (here because the collection grew
    // fifty-fold in between): rejected on p99, and rolled back.
    let mut round = 0;
    let slower = |db: &Db| {
        round += 1;
        if round == 2 {
            db.update(|tx| {
                for i in 0..20_000 {
                    tx.put("people", &format!("z{i:05}"), &Value::map([("kind", Value::from("b"))]))?;
                }
                Ok(())
            })?;
        }
        let w = Workload::new();
        let ctx = QueryContext { workload: Some(&w), ..Default::default() };
        let q = parse(r#"from people | filter tag != "none" | count"#).unwrap();
        for _ in 0..10 {
            execute_ctx(&db.read()?, &q, &p(), &ExecOptions::default(), &ctx)?;
        }
        Ok(w)
    };
    let outcome = apply_checked(&db, &recs[1], &ApplyOptions::default(), &GateOptions::default(), slower).unwrap();
    assert!(!outcome.kept);
    assert!(outcome.verdict.reasons.iter().any(|r| r.contains("p99")), "{:?}", outcome.verdict);
    assert_eq!(db.indexes("people").unwrap().len(), 1);
    let j = journal(&db).unwrap();
    assert_eq!(j.len(), 3);
    assert!(j[0].rolled_back_at_ms.is_none() && j[1].rolled_back_at_ms.is_some() && j[2].rolled_back_at_ms.is_some());
}
#[test]
fn applying_an_index_on_an_encrypted_database_needs_consent() {
    let (db, _t) = open(BackendKind::Redb, true);
    people(&db);
    let w = Workload::new();
    workload_of(&db, 25, &w);
    let recs = w.recommend(&db, &RecommendOptions::default()).unwrap();
    assert!(
        matches!(&recs[0], Recommendation::CreateIndex { reveals_values: true, reason, .. } if reason.contains("T34"))
    );
    let err = apply(&db, &recs[0], &ApplyOptions::default()).unwrap_err();
    assert_eq!(err.code(), "invalid_input");
    assert!(db.indexes("people").unwrap().is_empty() && journal(&db).unwrap().is_empty(), "nothing half-applied");
    apply(&db, &recs[0], &ApplyOptions { reveal_values_in_encrypted_file: true }).unwrap();
    assert_eq!(db.indexes("people").unwrap().len(), 1);
}

#[test]
fn a_workload_stays_bounded() {
    let (db, _t) = db();
    people(&db);
    let w = Workload::new();
    let ctx = QueryContext { workload: Some(&w), ..Default::default() };
    for i in 0..adaptive::MAX_SHAPES + 10 {
        let q = parse(&format!("from people | filter f{i} == 1 | count")).unwrap();
        execute_ctx(&db.read().unwrap(), &q, &p(), &ExecOptions::default(), &ctx).unwrap();
    }
    assert_eq!((w.shapes().len(), w.dropped()), (adaptive::MAX_SHAPES, 10));
    // Errors are counted too.
    let w = Workload::new();
    let ctx = QueryContext { workload: Some(&w), ..Default::default() };
    let q = parse("from people | filter age == \"x\"").unwrap();
    assert!(matches!(
        execute_ctx(&db.read().unwrap(), &q, &p(), &ExecOptions::default(), &ctx),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(w.shapes()[0].errors, 1);
    w.reset();
    assert!(w.shapes().is_empty());
}
