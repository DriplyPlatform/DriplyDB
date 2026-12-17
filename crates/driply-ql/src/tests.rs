use super::*;
use driply_core::{Db, Options};

struct Temp(std::path::PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn db(name: &str) -> (Db, Temp) {
    let p = std::env::temp_dir().join(format!("driply-ql-{}-{name}.drip", std::process::id()));
    let _ = std::fs::remove_file(&p);
    (Db::open(&p, Options::default()).unwrap(), Temp(p))
}

fn lit(v: impl Into<Value>) -> Param {
    Param::Literal(v.into())
}

fn ids(out: &Output) -> Vec<&str> {
    out.rows.iter().map(|r| r.id.as_str()).collect()
}

fn people(db: &Db) {
    let rows: [(&str, Value); 6] = [
        ("p1", Value::map([("name", "ann".into()), ("age", 30.into()), ("active", true.into())])),
        ("p2", Value::map([("name", "bob".into()), ("age", 25.into()), ("active", false.into())])),
        ("p3", Value::map([("name", "cy".into()), ("age", 30.into()), ("active", true.into())])),
        ("p4", Value::map([("name", "di".into()), ("age", Value::Null), ("active", true.into())])),
        ("p5", Value::map([("name", "ed".into()), ("active", false.into())])),
        ("p6", Value::map([("name", "flo".into()), ("age", 41.into()), ("note", "x".into())])),
    ];
    db.update(|tx| {
        for (id, v) in &rows {
            tx.put("people", id, v)?;
        }
        Ok(())
    })
    .unwrap();
}

fn q(db: &Db, text: &str) -> Result<Output> {
    run(&db.read().unwrap(), text, &Params::new(), &ExecOptions::default())
}

#[test]
fn golden_ast() {
    let query = parse(
        r#"from people | filter age >= 21 | filter name != $who | select name, age | sort age desc | limit 10 | count"#,
    )
    .unwrap();
    assert_eq!(
        query,
        Query {
            collection: "people".into(),
            stages: vec![
                Stage::Filter(Expr { field: "age".into(), op: Cmp::Ge, rhs: lit(21) }),
                Stage::Filter(Expr { field: "name".into(), op: Cmp::Ne, rhs: Param::Named("who".into()) }),
                Stage::Select(vec!["name".into(), "age".into()]),
                Stage::Sort { field: "age".into(), descending: true },
                Stage::Limit(10),
                Stage::Count,
            ],
        }
    );
    assert_eq!(parse("from t").unwrap(), Query { collection: "t".into(), stages: vec![] });
    assert_eq!(
        parse(r#"from t|filter s=="a \"q\" \\ \n"|filter n<-5|filter b==true|filter z==null|sort n asc"#)
            .unwrap()
            .stages,
        vec![
            Stage::Filter(Expr { field: "s".into(), op: Cmp::Eq, rhs: lit("a \"q\" \\ \n") }),
            Stage::Filter(Expr { field: "n".into(), op: Cmp::Lt, rhs: lit(-5) }),
            Stage::Filter(Expr { field: "b".into(), op: Cmp::Eq, rhs: lit(true) }),
            Stage::Filter(Expr { field: "z".into(), op: Cmp::Eq, rhs: Param::Literal(Value::Null) }),
            Stage::Sort { field: "n".into(), descending: false },
        ]
    );
    assert_eq!(
        parse(r#"from t | search "x" | as_of $t"#).unwrap().stages,
        vec![Stage::Search(lit("x")), Stage::AsOf(Param::Named("t".into()))]
    );
}

#[test]
fn syntax_errors_are_invalid_input() {
    for bad in [
        "",
        "bad",
        "from",
        "from 9lives",
        "from t |",
        "from t | nope",
        "from t filter a == 1",
        "from t | filter a = 1",
        "from t | filter a == ",
        "from t | filter a == 1.5",
        "from t | filter a == 99999999999999999999",
        "from t | filter == 1",
        "from t | limit -1",
        "from t | limit x",
        "from t | select",
        "from t | select a,",
        "from t | filter s == \"unterminated",
        "from t | filter s == \"bad \\q escape\"",
        "from t | filter a == $",
        "from t | filter a == 1 extra",
        "from t; drop table t",
        "from t | filter a == 'single'",
    ] {
        assert!(matches!(parse(bad), Err(Error::InvalidInput(_))), "accepted: {bad:?}");
    }
}

#[test]
fn parser_never_panics_on_arbitrary_input() {
    let alphabet: Vec<char> =
        "from filter select sort limit count t a | , == != > < >= <= $ \" \\ 1 -9 é\n\t!=".chars().collect();
    let mut x: u64 = 0x2545F4914F6CDD1D;
    for _ in 0..50_000 {
        let mut s = String::new();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        for i in 0..(x % 24) {
            let j = (x >> (i % 50)) as usize % alphabet.len();
            s.push(alphabet[j]);
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        }
        let _ = parse(&s);
    }
    assert!(parse(&"x".repeat(parser::MAX_QUERY_BYTES + 1)).is_err());
    assert!(parse(&format!("from t{}", " | count".repeat(100))).is_err());
}

#[test]
fn filters_distinguish_missing_from_null() {
    let (db, _t) = db("null");
    people(&db);
    // p4 has age null, p5 has no age at all.
    assert_eq!(ids(&q(&db, "from people | filter age == null").unwrap()), vec!["p4"]);
    assert_eq!(ids(&q(&db, "from people | filter age != null").unwrap()), vec!["p1", "p2", "p3", "p6"]);
    assert_eq!(ids(&q(&db, "from people | filter age == 30").unwrap()), vec!["p1", "p3"]);
    // != matches null but never a missing field.
    assert_eq!(ids(&q(&db, "from people | filter age != 30").unwrap()), vec!["p2", "p4", "p6"]);
    assert_eq!(ids(&q(&db, "from people | filter age > 25").unwrap()), vec!["p1", "p3", "p6"]);
    assert_eq!(ids(&q(&db, "from people | filter age <= 25").unwrap()), vec!["p2"]);
    assert_eq!(ids(&q(&db, "from people | filter active == true | filter age >= 30").unwrap()), vec!["p1", "p3"]);
    assert_eq!(ids(&q(&db, r#"from people | filter name < "c""#).unwrap()), vec!["p1", "p2"]);
    assert_eq!(ids(&q(&db, "from people | filter nosuch == 1").unwrap()), Vec::<&str>::new());
    assert_eq!(ids(&q(&db, "from nosuch").unwrap()), Vec::<&str>::new());
}

#[test]
fn incompatible_comparisons_are_rejected() {
    let (db, _t) = db("types");
    people(&db);
    for bad in [
        r#"from people | filter age == "30""#,
        "from people | filter name == 5",
        "from people | filter active == 1",
        "from people | filter age > null",
        "from people | filter active > true",
        "from people | filter id == 5",
        r#"from people | filter _version == "1""#,
    ] {
        assert!(matches!(q(&db, bad), Err(Error::InvalidInput(_))), "accepted: {bad}");
    }
    // Floats are never silently compared with integers.
    db.put("m", "f", &Value::map([("x", Value::Float(1.0))])).unwrap();
    assert!(matches!(q(&db, "from m | filter x == 1"), Err(Error::InvalidInput(_))));
}

#[test]
fn sort_select_limit_and_count() {
    let (db, _t) = db("pipeline");
    people(&db);
    // Missing sorts before null, which sorts before integers; ties break on id.
    assert_eq!(ids(&q(&db, "from people | sort age").unwrap()), vec!["p5", "p4", "p2", "p1", "p3", "p6"]);
    assert_eq!(ids(&q(&db, "from people | sort age desc").unwrap()), vec!["p6", "p1", "p3", "p2", "p4", "p5"]);
    assert_eq!(ids(&q(&db, "from people | sort age desc | limit 2").unwrap()), vec!["p6", "p1"]);
    assert_eq!(ids(&q(&db, "from people | sort name desc | limit 1").unwrap()), vec!["p6"]);
    // Stage order matters: limit before sort takes the first two by id.
    assert_eq!(ids(&q(&db, "from people | limit 2 | sort age").unwrap()), vec!["p2", "p1"]);

    let out = q(&db, "from people | filter id == \"p6\" | select name, nosuch").unwrap();
    assert_eq!(out.rows[0].fields, BTreeMap::from([("name".to_string(), Value::from("flo"))]));
    assert_eq!((out.rows[0].version, out.scanned), (1, 1));
    // A field removed by select is missing for later stages.
    assert_eq!(q(&db, "from people | select name | filter age == 30").unwrap().rows.len(), 0);

    assert_eq!(q(&db, "from people | count").unwrap().count, Some(6));
    assert_eq!(q(&db, "from people | filter active == true | count").unwrap().count, Some(3));
    assert_eq!(q(&db, "from people | sort age | limit 4 | count").unwrap().count, Some(4));
    assert_eq!(q(&db, "from people | limit 0").unwrap().rows.len(), 0);
    assert!(matches!(q(&db, "from people | count | limit 1"), Err(Error::InvalidInput(_))));
    assert!(matches!(q(&db, r#"from people | search "x""#), Err(Error::InvalidInput(_))));
    assert!(matches!(q(&db, "from people | as_of 5"), Err(Error::InvalidInput(_))));
}

#[test]
fn parameters_are_bound_as_values() {
    let (db, _t) = db("params");
    people(&db);
    db.put("people", "evil", &Value::map([("name", r#"x" | count"#.into())])).unwrap();
    let r = db.read().unwrap();
    let opts = ExecOptions::default();
    let query = parse("from people | filter name == $name").unwrap();
    let with = |v: Value| execute(&r, &query, &Params::from([("name".to_string(), v)]), &opts);
    assert_eq!(ids(&with("bob".into()).unwrap()), vec!["p2"]);
    // Query syntax inside a parameter is just text.
    assert_eq!(ids(&with(r#"x" | count"#.into()).unwrap()), vec!["evil"]);
    assert!(matches!(execute(&r, &query, &Params::new(), &opts), Err(Error::InvalidInput(_))));
    assert!(matches!(with(Value::Float(1.0)), Err(Error::InvalidInput(_))));
    assert!(matches!(with(Value::Int(3)), Err(Error::InvalidInput(_))));
}

#[test]
fn scans_are_bounded_and_limits_push_down() {
    let (db, _t) = db("bounds");
    db.update(|tx| {
        for i in 0..2500i64 {
            tx.put("big", &format!("k{i:05}"), &Value::map([("n", Value::Int(i)), ("even", Value::Bool(i % 2 == 0))]))?;
        }
        Ok(())
    })
    .unwrap();
    let r = db.read().unwrap();
    let small = ExecOptions { max_scan_rows: 100, ..Default::default() };
    let none = Params::new();
    assert!(matches!(run(&r, "from big | count", &none, &small), Err(Error::QuotaExhausted(_))));
    assert!(matches!(run(&r, "from big | sort n | limit 5", &none, &small), Err(Error::QuotaExhausted(_))));
    // A limit directly after the filters stops the scan early.
    let out = run(&r, "from big | filter even == true | limit 5", &none, &small).unwrap();
    assert_eq!((out.rows.len(), out.scanned), (5, 9));
    // Point lookups never scan.
    let out = run(&r, r#"from big | filter id == "k02400" | filter n > 0"#, &none, &small).unwrap();
    assert_eq!((ids(&out), out.scanned), (vec!["k02400"], 1));
    assert_eq!(run(&r, r#"from big | filter id == "nope""#, &none, &small).unwrap().rows.len(), 0);
    // Exactly at the bound is allowed.
    let exact = ExecOptions { max_scan_rows: 2500, ..Default::default() };
    assert_eq!(run(&r, "from big | filter n >= 2000 | count", &none, &exact).unwrap().count, Some(500));
    assert_eq!(run(&r, "from big | sort n desc | limit 1", &none, &exact).unwrap().rows[0].id, "k02499");

    let past = ExecOptions { deadline: Some(Instant::now()), ..Default::default() };
    assert!(matches!(run(&r, "from big | count", &none, &past), Err(Error::Cancelled(_))));
    let locked = ExecOptions { allowed_collections: Some(vec!["other".into()]), ..Default::default() };
    assert!(matches!(run(&r, "from big | count", &none, &locked), Err(Error::Unauthorized(_))));
}

#[test]
fn explain_reports_the_real_plan() {
    let (db, _t) = db("explain");
    people(&db);
    let r = db.read().unwrap();
    let opts = ExecOptions::default();
    let text = |s: &str| explain(&r, &parse(s).unwrap(), &Params::new(), &opts).unwrap();
    let point = text(r#"from people | filter id == "p1" | select name"#);
    assert!(point.contains("point lookup id == \"p1\""), "{point}");
    assert!(point.contains("at most 1 record reads"), "{point}");
    let scan = text("from people | filter age > 20 | limit 3 | sort age desc");
    assert!(scan.contains("ordered scan by id, bounded at 100000"), "{scan}");
    assert!(scan.contains("while reading: filter age > 20"), "{scan}");
    assert!(scan.contains("stop reading after 3"), "{scan}");
    assert!(scan.contains("then: sort age desc"), "{scan}");
    assert!(text("from nosuch | count").contains("at most 0 record reads"));
}

/// Differential test: random pipelines against an independent model written on
/// plain Rust structs.
#[test]
fn random_pipelines_match_a_reference_model() {
    #[derive(Clone)]
    struct Item {
        id: String,
        n: Option<Option<i64>>, // None = missing, Some(None) = null
        tag: &'static str,
    }
    let mut x: u64 = 7;
    let mut rnd = move |m: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % m
    };
    let tags = ["red", "green", "blue"];
    let items: Vec<Item> = (0..300)
        .map(|i| Item {
            id: format!("i{i:04}"),
            n: match rnd(10) {
                0 => None,
                1 => Some(None),
                _ => Some(Some(rnd(20) as i64 - 5)),
            },
            tag: tags[rnd(3) as usize],
        })
        .collect();
    // The same data twice: plain, and with an index on each field, so every pipeline is
    // answered by a scan and by whatever index plan the planner picks.
    let (db, _t) = db("differential");
    let (indexed, _t2) = db_named("differential-ix");
    indexed.create_index("items", "by_n", "n", &Default::default()).unwrap();
    for db in [&db, &indexed] {
        db.update(|tx| {
            for it in &items {
                let mut m = BTreeMap::from([("tag".to_string(), Value::from(it.tag))]);
                match it.n {
                    None => {}
                    Some(None) => drop(m.insert("n".into(), Value::Null)),
                    Some(Some(n)) => drop(m.insert("n".into(), Value::Int(n))),
                }
                tx.put("items", &it.id, &Value::Map(m))?;
            }
            Ok(())
        })
        .unwrap();
    }
    // Declared after the data, so this one is built over existing records.
    indexed.create_index("items", "by_tag", "tag", &Default::default()).unwrap();
    let ri = indexed.read().unwrap();
    let mut index_plans = 0;
    let r = db.read().unwrap();
    let ops = [("==", Cmp::Eq), ("!=", Cmp::Ne), (">", Cmp::Gt), (">=", Cmp::Ge), ("<", Cmp::Lt), ("<=", Cmp::Le)];

    for _ in 0..400 {
        let mut text = String::from("from items");
        let mut expect = items.clone();
        if rnd(3) > 0 {
            let (sym, op) = ops[rnd(6) as usize];
            let k = rnd(20) as i64 - 5;
            text += &format!(" | filter n {sym} {k}");
            expect.retain(|it| match it.n {
                None => false,
                Some(None) => op == Cmp::Ne,
                Some(Some(n)) => match op {
                    Cmp::Eq => n == k,
                    Cmp::Ne => n != k,
                    Cmp::Gt => n > k,
                    Cmp::Ge => n >= k,
                    Cmp::Lt => n < k,
                    Cmp::Le => n <= k,
                },
            });
        }
        if rnd(2) == 0 {
            let tag = tags[rnd(3) as usize];
            text += &format!(" | filter tag == \"{tag}\"");
            expect.retain(|it| it.tag == tag);
        }
        if rnd(3) > 0 {
            let desc = rnd(2) == 0;
            text += if desc { " | sort n desc" } else { " | sort n" };
            let key = |it: &Item| match it.n {
                None => (0, 0),
                Some(None) => (1, 0),
                Some(Some(n)) => (2, n),
            };
            expect.sort_by(|a, b| {
                let o = key(a).cmp(&key(b));
                (if desc { o.reverse() } else { o }).then(a.id.cmp(&b.id))
            });
        }
        if rnd(2) == 0 {
            let n = rnd(40) as usize;
            text += &format!(" | limit {n}");
            expect.truncate(n);
        }
        let counting = rnd(4) == 0;
        if counting {
            text += " | count";
        }
        let plan = explain(&ri, &parse(&text).unwrap(), &Params::new(), &ExecOptions::default()).unwrap();
        index_plans += usize::from(plan.contains("access: index "));
        for (which, tx) in [("scan", &r), ("indexed", &ri)] {
            let out = run(tx, &text, &Params::new(), &ExecOptions::default()).unwrap();
            if counting {
                assert_eq!(out.count, Some(expect.len() as u64), "{which}: {text}\n{plan}");
            } else {
                let want: Vec<&str> = expect.iter().map(|it| it.id.as_str()).collect();
                assert_eq!(ids(&out), want, "{which}: {text}\n{plan}");
            }
        }
    }
    assert!(index_plans > 150, "only {index_plans} of 400 pipelines used an index");
}

/// Deterministic hostile-input check of the parser: it must return an error or a
/// query for any text, never panic or hang. Not coverage-guided fuzzing.
#[test]
fn parser_never_panics_on_mutated_or_random_text() {
    let seeds = [
        "from people | filter age >= $min | filter active == true | sort age desc | limit 10 | select name, age",
        r#"from notes | filter id == "n1" | count"#,
        "from t | filter x != null | sort x | limit 3",
        "from people",
    ];
    for seed in seeds {
        assert!(parser::parse(seed).is_ok(), "seed must be valid DriplyQL or the test proves nothing: {seed}");
    }
    let alphabet: Vec<char> = "abc|$\"\\'()=<>!~-,. 0129\n\t\u{e9}\u{2603}".chars().collect();
    let mut state = 0x5EED_0002u64;
    let mut next = move || {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state.wrapping_mul(0x2545F4914F6CDD1D)
    };
    let (mut ok, mut err) = (0, 0);
    for round in 0..100_000u32 {
        let mut chars: Vec<char> = if round % 5 == 0 {
            (0..(next() % 40)).map(|_| alphabet[(next() % alphabet.len() as u64) as usize]).collect()
        } else {
            seeds[(next() % seeds.len() as u64) as usize].chars().collect()
        };
        if round % 5 != 0 {
            for _ in 0..1 + next() % 4 {
                let n = chars.len().max(1) as u64;
                let i = (next() % n) as usize;
                match next() % 3 {
                    0 if !chars.is_empty() => chars[i] = alphabet[(next() % alphabet.len() as u64) as usize],
                    1 if !chars.is_empty() => {
                        chars.remove(i);
                    }
                    _ => chars.insert(i.min(chars.len()), alphabet[(next() % alphabet.len() as u64) as usize]),
                }
            }
        }
        let text: String = chars.into_iter().collect();
        match parser::parse(&text) {
            Ok(_) => ok += 1,
            Err(e) => {
                err += 1;
                assert_eq!(e.code(), "invalid_input", "parse errors must be invalid_input: {text:?}");
            }
        }
    }
    assert!(ok > 500 && err > 500, "mutations should reach both outcomes: {ok} ok, {err} err");
}

fn db_named(name: &str) -> (Db, Temp) {
    db(name)
}

fn indexed_people(name: &str) -> (Db, Temp) {
    let (db, t) = db(name);
    people(&db);
    db.create_index("people", "by_age", "age", &Default::default()).unwrap();
    db.create_index("people", "by_name", "name", &Default::default()).unwrap();
    (db, t)
}

#[test]
fn explain_shows_which_index_is_used_and_how() {
    let (db, _t) = indexed_people("explain-ix");
    let r = db.read().unwrap();
    let opts = ExecOptions::default();
    let text = |s: &str| explain(&r, &parse(s).unwrap(), &Params::new(), &opts).unwrap();

    let eq = text("from people | filter age == 30 | select name");
    assert!(eq.contains("access: index by_age on field age"), "{eq}");
    assert!(eq.contains("index range from: filter age == 30"), "{eq}");
    assert!(eq.contains("which the index lists in id order"), "{eq}");

    let range = text("from people | filter age >= 26 | filter age < 41 | limit 5");
    assert!(range.contains("index range from: filter age >= 26"), "{range}");
    assert!(range.contains("index range from: filter age < 41"), "{range}");
    assert!(range.contains("collect matching ids from the index"), "{range}");
    assert!(range.contains("stop reading after 5"), "{range}");

    let count = text("from people | filter age > 26 | count");
    assert!(count.contains("count index entries; no record is read"), "{count}");
    assert!(count.contains("at most 0 record reads"), "{count}");

    let top = text("from people | sort age desc | limit 2");
    assert!(top.contains("access: index by_age"), "{top}");
    assert!(top.contains("index range: the whole index"), "{top}");
    assert!(top.contains("read records in index order (desc), stop after 2"), "{top}");

    // Equality is preferred over a range on another field.
    let both = text(r#"from people | filter age > 20 | filter name == "ann""#);
    assert!(both.contains("access: index by_name"), "{both}");

    // No index helps: `!=` a value, a sort without a limit, an unindexed field, and a
    // filter behind a stage that is not a filter.
    for q in [
        "from people | filter age != 30",
        "from people | sort age",
        "from people | filter active == true",
        "from people | limit 100 | filter age == 30",
    ] {
        assert!(text(q).contains("access: ordered scan by id"), "{q}\n{}", text(q));
    }
    // A point lookup still wins.
    assert!(text(r#"from people | filter id == "p1" | filter age == 30"#).contains("point lookup"));
}

#[test]
fn index_plans_read_fewer_records_and_give_the_scan_answer() {
    let (plain, _t1) = db("ix-plain");
    people(&plain);
    let (indexed, _t2) = indexed_people("ix-indexed");
    let (rp, ri) = (plain.read().unwrap(), indexed.read().unwrap());
    let opts = ExecOptions::default();
    for (q, scanned) in [
        ("from people | filter age == 30", 2),
        ("from people | filter age == 30 | limit 1", 1),
        ("from people | filter age >= 30 | filter age <= 41", 3),
        ("from people | filter age > 25 | count", 0),
        ("from people | filter age == null", 1),
        ("from people | filter age != null | count", 0),
        ("from people | filter age != null | filter active == true", 4),
        ("from people | sort age | limit 2", 2),
        ("from people | sort age desc | limit 3", 3),
        ("from people | filter age > 25 | sort age desc | limit 1", 1),
        (r#"from people | filter name >= "cy" | sort name | limit 2"#, 2),
        ("from people | filter age == 77", 0),
    ] {
        let (a, b) = (run(&rp, q, &Params::new(), &opts).unwrap(), run(&ri, q, &Params::new(), &opts).unwrap());
        assert_eq!((&a.rows, a.count), (&b.rows, b.count), "{q}");
        assert!(a.scanned == 6 || q.ends_with("== 30 | limit 1"), "{q}: the scan reads every record");
        assert_eq!(b.scanned, scanned, "{q}: records read through the index");
    }
}

#[test]
fn sorted_index_reads_break_ties_by_id_and_order_long_strings_exactly() {
    let long = |tail: &str| format!("{}{tail}", "x".repeat(driply_core::INDEX_VALUE_PREFIX_BYTES));
    let rows: Vec<(&str, Value)> = vec![
        ("a", Value::from(long("b"))),
        ("b", Value::from(long("a"))),
        ("c", Value::from(long(""))),
        ("d", Value::from(long("b"))),
        ("e", Value::from("x")),
        ("f", Value::Null),
        ("g", Value::Int(3)),
        ("h", Value::Float(1.5)),
        ("i", Value::List(vec![])),
        ("j", Value::from(long("a"))),
    ];
    let (plain, _t1) = db("ix-ties-plain");
    let (indexed, _t2) = db("ix-ties");
    for db in [&plain, &indexed] {
        for (id, v) in &rows {
            db.put("t", id, &Value::map([("s", v.clone())])).unwrap();
        }
        db.put("t", "k", &Value::map([("other", Value::Int(1))])).unwrap();
    }
    indexed.create_index("t", "by_s", "s", &Default::default()).unwrap();
    let (rp, ri) = (plain.read().unwrap(), indexed.read().unwrap());
    let opts = ExecOptions::default();
    for dir in ["asc", "desc"] {
        for n in 0..=12 {
            let q = format!("from t | sort s {dir} | limit {n}");
            let (a, b) = (run(&rp, &q, &Params::new(), &opts).unwrap(), run(&ri, &q, &Params::new(), &opts).unwrap());
            assert_eq!(ids(&a), ids(&b), "{q}");
        }
    }
    let desc = run(&ri, "from t | sort s desc | limit 6", &Params::new(), &opts).unwrap();
    assert_eq!(ids(&desc), ["i", "a", "d", "b", "j", "c"], "lists, then long strings by full value and id");
    // Mixed types under a typed filter: the scan reports the type error, so the index is
    // not used and the query fails the same way.
    let q = parse(r#"from t | filter s == "x""#).unwrap();
    let plan = explain(&ri, &q, &Params::new(), &opts).unwrap();
    assert!(plan.contains("access: ordered scan by id") && plan.contains("note: index by_s not used"), "{plan}");
    assert_eq!(
        execute(&ri, &q, &Params::new(), &opts).unwrap_err(),
        execute(&rp, &q, &Params::new(), &opts).unwrap_err()
    );
    // A compared string longer than the indexed prefix: rows are re-checked.
    let (plain, _t3) = db("ix-long-plain");
    let (indexed, _t4) = db("ix-long");
    for db in [&plain, &indexed] {
        for (id, v) in rows.iter().filter(|(_, v)| matches!(v, Value::Str(_))) {
            db.put("t", id, &Value::map([("s", v.clone())])).unwrap();
        }
    }
    indexed.create_index("t", "by_s", "s", &Default::default()).unwrap();
    let (rp, ri) = (plain.read().unwrap(), indexed.read().unwrap());
    let mut index_used = 0;
    for op in ["==", ">", ">=", "<", "<="] {
        for tail in ["", "a", "b", "c"] {
            for end in ["", " | count", " | limit 1"] {
                let q = format!("from t | filter s {op} $v{end}");
                let params = Params::from([("v".to_string(), Value::from(long(tail)))]);
                let (a, b) = (run(&rp, &q, &params, &opts).unwrap(), run(&ri, &q, &params, &opts).unwrap());
                assert_eq!((ids(&a), a.count), (ids(&b), b.count), "{q} with tail {tail:?}");
                let plan = explain(&ri, &parse(&q).unwrap(), &params, &opts).unwrap();
                // When the range holds (nearly) every record, or `limit 1` lets the scan
                // stop at once, the scan is the cheaper plan and the planner says so.
                let scan_cheaper = plan.contains("chosen: the ordered scan");
                assert!(plan.contains("access: index by_s") || scan_cheaper, "{plan}");
                index_used += usize::from(!scan_cheaper);
                // Only the string of exactly the kept length is not cut.
                assert!(tail.is_empty() || !plan.contains("no record is read"), "a cut value was counted: {plan}");
            }
        }
    }
    assert!(index_used >= 20, "long-string ranges should still use the index where it is cheaper: {index_used}");
}

#[test]
fn an_index_never_fails_where_the_scan_succeeds_and_respects_the_bound() {
    let (db, _t) = db("ix-bound");
    db.update(|tx| {
        for i in 0..50 {
            tx.put("r", &format!("k{i:02}"), &Value::map([("n", Value::Int(i % 5))]))?;
        }
        Ok(())
    })
    .unwrap();
    let scan_of = |q: &str, max: usize| {
        let r = db.read().unwrap();
        run(&r, q, &Params::new(), &ExecOptions { max_scan_rows: max, ..Default::default() })
    };
    let before: Vec<_> = [("from r | filter n > 0 | limit 1", 2), ("from r | filter n == 4 | limit 1", 5)]
        .into_iter()
        .map(|(q, max)| (q, max, scan_of(q, max).unwrap()))
        .collect();
    db.create_index("r", "by_n", "n", &Default::default()).unwrap();
    // The scan stops after two records. The index range holds 40 entries, more than the
    // bound, so the executor goes back to the scan instead of failing.
    for (q, max, want) in &before {
        assert_eq!(&scan_of(q, *max).unwrap().rows, &want.rows, "{q}");
    }
    // An index answers within a bound the scan would pass.
    assert_eq!(scan_of("from r | filter n == 3", 10).unwrap().rows.len(), 10);
    assert_eq!(scan_of("from r | filter n == 3 | count", 10).unwrap().count, Some(10));
    assert_eq!(ids(&scan_of("from r | sort n desc | limit 2", 3).unwrap()), ["k04", "k09"]);
    // Past the bound either way: the same error as without an index.
    let err = scan_of("from r | filter n >= 1", 20).unwrap_err();
    assert!(matches!(err, Error::QuotaExhausted(_)), "{err}");
    // A deadline in the past cancels an index read too.
    let r = db.read().unwrap();
    let late =
        ExecOptions { deadline: Some(Instant::now() - std::time::Duration::from_millis(1)), ..Default::default() };
    assert!(matches!(run(&r, "from r | filter n == 3", &Params::new(), &late), Err(Error::Cancelled(_))));
}

#[test]
fn an_index_is_used_only_once_built_and_sees_uncommitted_writes() {
    let (db, _t) = db("ix-building");
    people(&db);
    db.update(|tx| tx.create_index("people", "by_age", "age", &Default::default())).unwrap();
    let q = parse("from people | filter age == 30").unwrap();
    let opts = ExecOptions::default();
    let plan = |db: &Db| explain(&db.read().unwrap(), &q, &Params::new(), &opts).unwrap();
    assert!(plan(&db).contains("ordered scan by id"), "an index still building must not be used");
    assert_eq!(execute(&db.read().unwrap(), &q, &Params::new(), &opts).unwrap().rows.len(), 2);
    db.build_index("people", "by_age").unwrap();
    assert!(plan(&db).contains("access: index by_age"));

    // Inside a write transaction the index already reflects that transaction's writes.
    let mut tx = db.write().unwrap();
    tx.put("people", "p7", &Value::map([("age", 30.into())])).unwrap();
    tx.delete("people", "p1").unwrap();
    tx.put("people", "p3", &Value::map([("age", 31.into())])).unwrap();
    let out = execute(&tx, &q, &Params::new(), &opts).unwrap();
    assert_eq!((ids(&out), out.scanned), (vec!["p7"], 1));
    drop(tx);
    let out = execute(&db.read().unwrap(), &q, &Params::new(), &opts).unwrap();
    assert_eq!(ids(&out), ["p1", "p3"], "the abandoned transaction left no trace in the index");

    // Dropped: back to the scan, same answer.
    assert!(db.drop_index("people", "by_age").unwrap());
    assert!(plan(&db).contains("ordered scan by id"));
}

#[test]
fn the_plan_cache_parses_each_text_once_and_stays_bounded() {
    let (db, _t) = indexed_people("plan-cache");
    let cache = PlanCache::new(2);
    let r = db.read().unwrap();
    let opts = ExecOptions::default();
    let q = "from people | filter age == $age";
    let with = |age: i64| Params::from([("age".to_string(), Value::Int(age))]);
    let first = cache.parse(q).unwrap();
    assert!(Arc::ptr_eq(&first, &cache.parse(q).unwrap()), "the second request must reuse the parsed query");
    // One cached query, different parameters each run.
    assert_eq!(ids(&cache.run(&r, q, &with(30), &opts).unwrap()), ["p1", "p3"]);
    assert_eq!(ids(&cache.run(&r, q, &with(41), &opts).unwrap()), ["p6"]);
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.run(&r, "from", &Params::new(), &opts).unwrap_err().code(), "invalid_input");
    assert_eq!(cache.len(), 1, "text that does not parse is not kept");
    // A cached query follows index changes, because the access path is chosen per run.
    drop(r);
    db.drop_index("people", "by_age").unwrap();
    let r = db.read().unwrap();
    let out = cache.run(&r, q, &with(30), &opts).unwrap();
    assert_eq!((ids(&out), out.scanned), (vec!["p1", "p3"], 6));
    cache.parse("from people").unwrap();
    cache.parse("from people | count").unwrap();
    assert!(cache.len() <= 2, "the cache never holds more than its capacity");
    assert!(!cache.is_empty());
}

/// A stand-in search index: a record matches when its `name` or `note` contains the
/// word; the score is how many of the two do. Like a real index it can be behind: ids
/// listed in `stale` are returned even if they no longer match, and checked here.
struct WordIndex {
    stale: Vec<&'static str>,
    lag: IndexLag,
}

impl SearchSource for WordIndex {
    fn search(&self, tx: &dyn Read, collection: &str, text: &str, limit: usize) -> Result<SearchOutput> {
        let mut hits = Vec::new();
        for rec in tx.scan(collection, None, 1000)? {
            let has = |f: &str| rec.value.get(f).and_then(Value::as_str).is_some_and(|s| s.contains(text));
            let score = f64::from(u8::from(has("name")) + u8::from(has("note")));
            if score > 0.0 {
                hits.push(SearchHit { id: rec.id.clone(), score });
            }
        }
        for id in &self.stale {
            // What a stale index would offer; a real source drops it after its check,
            // this one passes it on so the executor's own read is exercised.
            hits.push(SearchHit { id: id.to_string(), score: 0.5 });
        }
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.id.cmp(&b.id)));
        hits.truncate(limit);
        Ok(SearchOutput { hits, lag: self.lag })
    }
    fn describe(&self) -> String {
        "index words (test)".into()
    }
}

fn qs(db: &Db, source: &WordIndex, text: &str, params: &Params, opts: &ExecOptions) -> Result<Output> {
    run_with(&db.read().unwrap(), text, params, opts, Some(source))
}

#[test]
fn search_stage_ranks_rechecks_and_composes() {
    let (db, _t) = db("search");
    people(&db);
    db.update(|tx| tx.put("people", "p7", &Value::map([("name", "nox".into()), ("note", "x".into())]))).unwrap();
    let index = WordIndex { stale: vec!["gone"], lag: IndexLag { events_behind: 3, rebuilding: false } };
    let none = Params::new();
    let opts = ExecOptions::default();
    let run = |text: &str| qs(&db, &index, text, &none, &opts);

    // Best first, ties by id; the score is in `_score`; the stale id is dropped because
    // the record does not exist in the query's snapshot.
    let out = run(r#"from people | search "x""#).unwrap();
    assert_eq!(ids(&out), ["p7", "p6"]);
    assert_eq!(out.rows[0].fields["_score"], Value::Float(2.0));
    assert_eq!(out.index_lag, Some(IndexLag { events_behind: 3, rebuilding: false }));
    assert_eq!(out.scanned, 2);
    // Later stages work on the matches, in order.
    assert_eq!(ids(&run(r#"from people | search "x" | limit 1"#).unwrap()), ["p7"]);
    assert_eq!(ids(&run(r#"from people | search "x" | sort name"#).unwrap()), ["p6", "p7"]);
    assert_eq!(ids(&run(r#"from people | search "x" | filter age > 40"#).unwrap()), ["p6"]);
    assert_eq!(run(r#"from people | search "o" | count"#).unwrap().count, Some(3));
    let selected = run(r#"from people | search "x" | select _score"#).unwrap();
    assert!(selected.rows.iter().all(|r| r.fields.keys().eq(["_score"])));
    // A parameter works like a literal; anything but a string is refused.
    let p: Params = [("q".to_string(), Value::from("x"))].into();
    assert_eq!(ids(&qs(&db, &index, "from people | search $q", &p, &opts).unwrap()), ["p7", "p6"]);
    let p: Params = [("q".to_string(), Value::Int(1))].into();
    assert!(matches!(qs(&db, &index, "from people | search $q", &p, &opts), Err(Error::InvalidInput(_))));
    // Only first, and not twice.
    assert!(matches!(run(r#"from people | limit 1 | search "x""#), Err(Error::InvalidInput(_))));
    assert!(matches!(run(r#"from people | search "x" | search "y""#), Err(Error::InvalidInput(_))));
    // Without a search index the stage is refused, as before.
    assert!(matches!(q(&db, r#"from people | search "x""#), Err(Error::InvalidInput(_))));
    // Bounds and permissions apply as to any other read.
    let small = ExecOptions { max_scan_rows: 5, ..Default::default() };
    assert!(matches!(qs(&db, &index, r#"from people | search "x""#, &none, &small), Err(Error::QuotaExhausted(_))));
    assert_eq!(ids(&qs(&db, &index, r#"from people | search "x" | limit 5"#, &none, &small).unwrap()), ["p7", "p6"]);
    let locked = ExecOptions { allowed_collections: Some(vec!["other".into()]), ..Default::default() };
    assert!(matches!(qs(&db, &index, r#"from people | search "x""#, &none, &locked), Err(Error::Unauthorized(_))));
    assert_eq!(ids(&run(r#"from people | search "x" | limit 0"#).unwrap()), Vec::<&str>::new());
}

#[test]
fn explain_describes_the_search_stage() {
    let (db, _t) = db("search-explain");
    people(&db);
    let index = WordIndex { stale: vec![], lag: IndexLag::default() };
    let r = db.read().unwrap();
    let query = parse(r#"from people | search $q | limit 7 | select name"#).unwrap();
    let p: Params = [("q".to_string(), Value::from("ann"))].into();
    let text = explain_with(&r, &query, &p, &ExecOptions::default(), Some(&index)).unwrap();
    assert!(text.contains(r#"access: search index words (test) for "ann""#), "{text}");
    assert!(text.contains("the best 7 matches"), "{text}");
    assert!(text.contains("read again in this snapshot"), "{text}");
    assert!(text.contains("then: limit 7") && text.contains("then: select name"), "{text}");
    assert!(text.contains("at most 7 record reads"), "{text}");
    let default_top = parse(r#"from people | search "ann" | filter age > 1"#).unwrap();
    let text = explain_with(&r, &default_top, &Params::new(), &ExecOptions::default(), Some(&index)).unwrap();
    assert!(text.contains(&format!("the best {DEFAULT_SEARCH_TOP} matches")), "{text}");
    assert!(matches!(explain(&r, &query, &p, &ExecOptions::default()), Err(Error::InvalidInput(_))));
}
