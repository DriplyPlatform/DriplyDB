//! DriplyQL against SQLite (DRIP-004, DRIP-008).
//!
//! Random pipelines are run twice: through DriplyQL on every backend, and as SQL on
//! an in-memory SQLite table holding the same records. The translation is written
//! independently of the executor (one CTE per stage, an explicit `ord` column carrying
//! row order), so a mistake in filtering, sorting, tie-breaking, `limit` placement,
//! `select`, `count`, the leading-filter pushdown or the point-lookup shortcut shows
//! up as a disagreement.
//!
//! Deliberately outside this test, covered by unit tests: explicit `null` values, type
//! errors (SQL would not refuse them), floats, nested values, parameters of the wrong
//! type, and scan limits. Field types are kept consistent so every query is valid.
//! Strings include quotes, backslashes, newlines, accents and CJK, rendered into query
//! text by code that does not share the tokenizer's logic.

use driply_core::{BackendKind, Db, Durability, Encryption, IndexOptions, Options, Value};
use driply_ql::{run, ExecOptions, Params, PlanCache};
use rusqlite::{params_from_iter, types::Value as Sql, Connection};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const IDS: [&str; 12] = ["a", "b", "c", "d", "e", "é", "日本", "z", "Z", "m1", "m10", "m2"];
const STRINGS: [&str; 10] = ["a", "B", "", "é", "日本", "a\"b", "back\\slash", "line\nbreak", "z", "Zed"];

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
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo + 1) as u64) as i64
    }
}

#[derive(Clone, Debug)]
struct Rec {
    ver: i64,
    n: Option<i64>,
    s: Option<String>,
    b: Option<bool>,
}

#[derive(Clone, Debug)]
enum Rhs {
    Int(i64),
    Str(String),
    Bool(bool),
}

#[derive(Clone, Debug)]
enum St {
    Filter { field: &'static str, op: &'static str, rhs: Rhs },
    Sort { field: &'static str, desc: bool },
    Limit(u64),
    Select(Vec<&'static str>),
    Count,
}

const FIELDS: [&str; 5] = ["n", "s", "b", "id", "_version"];

fn column(field: &str) -> &'static str {
    match field {
        "n" => "n",
        "s" => "s",
        "b" => "b",
        "id" => "id",
        "_version" => "ver",
        _ => unreachable!(),
    }
}

fn random_rhs(rng: &mut Rng, field: &str) -> Rhs {
    match field {
        "n" => Rhs::Int(rng.range(-3, 4)),
        "_version" => Rhs::Int(rng.range(0, 4)),
        "b" => Rhs::Bool(rng.below(2) == 0),
        "s" => Rhs::Str(STRINGS[rng.below(STRINGS.len())].to_string()),
        _ => Rhs::Str(if rng.below(6) == 0 { "nope".into() } else { IDS[rng.below(IDS.len())].to_string() }),
    }
}

fn random_pipeline(rng: &mut Rng) -> Vec<St> {
    let mut stages = Vec::new();
    for _ in 0..rng.below(5) {
        stages.push(match rng.below(10) {
            0..=4 => {
                let field = FIELDS[rng.below(FIELDS.len())];
                let ops: &[&str] = if field == "b" { &["==", "!="] } else { &["==", "!=", ">", ">=", "<", "<="] };
                St::Filter { field, op: ops[rng.below(ops.len())], rhs: random_rhs(rng, field) }
            }
            5..=6 => St::Sort { field: FIELDS[rng.below(FIELDS.len())], desc: rng.below(2) == 0 },
            7 => St::Limit(rng.below(8) as u64),
            _ => {
                let pool = ["n", "s", "b", "id", "nothing"];
                let mut chosen: Vec<&'static str> = Vec::new();
                for _ in 0..1 + rng.below(3) {
                    let f = pool[rng.below(pool.len())];
                    if !chosen.contains(&f) {
                        chosen.push(f);
                    }
                }
                St::Select(chosen)
            }
        });
    }
    if rng.below(6) == 0 {
        stages.push(St::Count);
    }
    stages
}

fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// DriplyQL text, plus the parameters it needs. Half the values go in as `$parameters`.
fn to_driplyql(stages: &[St], rng: &mut Rng) -> (String, Params) {
    let mut text = String::from("from r");
    let mut params = Params::new();
    for st in stages {
        text.push_str(" | ");
        match st {
            St::Filter { field, op, rhs } => {
                let value = match rhs {
                    Rhs::Int(i) => Value::Int(*i),
                    Rhs::Str(s) => Value::from(s.as_str()),
                    Rhs::Bool(b) => Value::Bool(*b),
                };
                let rendered = if rng.below(2) == 0 {
                    let name = format!("p{}", params.len());
                    params.insert(name.clone(), value);
                    format!("${name}")
                } else {
                    match rhs {
                        Rhs::Int(i) => i.to_string(),
                        Rhs::Str(s) => quote(s),
                        Rhs::Bool(b) => b.to_string(),
                    }
                };
                text.push_str(&format!("filter {field} {op} {rendered}"));
            }
            St::Sort { field, desc } => {
                let dir = if *desc {
                    " desc"
                } else if rng.below(2) == 0 {
                    " asc"
                } else {
                    ""
                };
                text.push_str(&format!("sort {field}{dir}"));
            }
            St::Limit(n) => text.push_str(&format!("limit {n}")),
            St::Select(fields) => text.push_str(&format!("select {}", fields.join(", "))),
            St::Count => text.push_str("count"),
        }
    }
    (text, params)
}

/// The same pipeline as SQL: one CTE per stage; `ord` carries the row order forward.
fn to_sql(stages: &[St]) -> (String, Vec<Sql>) {
    let mut ctes = vec!["t0 AS (SELECT id, ver, n, s, b, ROW_NUMBER() OVER (ORDER BY id) AS ord FROM r)".to_string()];
    let mut binds: Vec<Sql> = Vec::new();
    let mut count = false;
    for (i, st) in stages.iter().enumerate() {
        let (prev, this) = (format!("t{i}"), format!("t{}", i + 1));
        let body = match st {
            St::Filter { field, op, rhs } => {
                binds.push(match rhs {
                    Rhs::Int(v) => Sql::Integer(*v),
                    Rhs::Str(s) => Sql::Text(s.clone()),
                    Rhs::Bool(b) => Sql::Integer(i64::from(*b)),
                });
                let sql_op = if *op == "==" { "=" } else { op };
                format!("SELECT * FROM {prev} WHERE {} {sql_op} ?", column(field))
            }
            St::Sort { field, desc } => format!(
                "SELECT id, ver, n, s, b, ROW_NUMBER() OVER (ORDER BY {} {}, id) AS ord FROM {prev}",
                column(field),
                if *desc { "DESC" } else { "ASC" }
            ),
            St::Limit(n) => format!("SELECT * FROM {prev} ORDER BY ord LIMIT {n}"),
            St::Select(keep) => {
                let col = |f: &str| if keep.contains(&f) { f.to_string() } else { format!("NULL AS {f}") };
                format!("SELECT id, ver, {}, {}, {}, ord FROM {prev}", col("n"), col("s"), col("b"))
            }
            St::Count => {
                count = true;
                continue;
            }
        };
        ctes.push(format!("{this} AS ({body})"));
    }
    let last = format!("t{}", ctes.len() - 1);
    let tail = if count {
        format!("SELECT COUNT(*) FROM {last}")
    } else {
        format!("SELECT id, ver, n, s, b FROM {last} ORDER BY ord")
    };
    (format!("WITH {} {tail}", ctes.join(", ")), binds)
}

#[derive(Debug, PartialEq)]
enum Answer {
    Count(u64),
    Rows(Vec<(String, u64, BTreeMap<String, Value>)>),
}

fn sqlite_answer(conn: &Connection, stages: &[St]) -> Answer {
    let (sql, binds) = to_sql(stages);
    let mut stmt = conn.prepare(&sql).unwrap_or_else(|e| panic!("bad SQL {sql}: {e}"));
    if matches!(stages.last(), Some(St::Count)) {
        let n: i64 = stmt.query_row(params_from_iter(binds), |r| r.get(0)).unwrap();
        return Answer::Count(n as u64);
    }
    let rows = stmt
        .query_map(params_from_iter(binds), |r| {
            let mut fields = BTreeMap::new();
            if let Some(n) = r.get::<_, Option<i64>>(2)? {
                fields.insert("n".to_string(), Value::Int(n));
            }
            if let Some(s) = r.get::<_, Option<String>>(3)? {
                fields.insert("s".to_string(), Value::from(s));
            }
            if let Some(b) = r.get::<_, Option<i64>>(4)? {
                fields.insert("b".to_string(), Value::Bool(b != 0));
            }
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64, fields))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    Answer::Rows(rows)
}

struct Temp(PathBuf, BackendKind);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
}

fn scenario(seed: u64, queries: usize) -> usize {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    // Build a data set with updates and deletes, so versions vary and records go away.
    let mut model: BTreeMap<&str, Rec> = BTreeMap::new();
    let mut writes: Vec<(&str, Option<Rec>)> = Vec::new();
    for _ in 0..20 + rng.below(40) {
        let id = IDS[rng.below(IDS.len())];
        if rng.below(6) == 0 {
            model.remove(id);
            writes.push((id, None));
        } else {
            let ver = model.get(id).map_or(0, |r| r.ver) + 1;
            let rec = Rec {
                ver,
                n: (rng.below(5) > 0).then(|| rng.range(-3, 4)),
                s: (rng.below(5) > 0).then(|| STRINGS[rng.below(STRINGS.len())].to_string()),
                b: (rng.below(3) > 0).then(|| rng.below(2) == 0),
            };
            model.insert(id, rec.clone());
            writes.push((id, Some(rec)));
        }
    }
    // The oracle holds only the final state.
    let conn = Connection::open_in_memory().unwrap();
    conn.execute("CREATE TABLE r (id TEXT PRIMARY KEY, ver INTEGER, n INTEGER, s TEXT, b INTEGER)", []).unwrap();
    for (id, r) in &model {
        conn.execute(
            "INSERT INTO r VALUES (?, ?, ?, ?, ?)",
            rusqlite::params![id, r.ver, r.n, r.s, r.b.map(i64::from)],
        )
        .unwrap();
    }

    // One query list for every backend, so they are also compared with each other.
    let cases: Vec<(Vec<St>, String, Params)> = (0..queries)
        .map(|_| {
            let stages = random_pipeline(&mut rng);
            let (text, params) = to_driplyql(&stages, &mut rng);
            (stages, text, params)
        })
        .collect();
    let (mut nonempty, mut counted, mut sorted, mut limited) = (0, 0, 0, 0);
    let mut index_plans = 0;

    // Every backend three times: without indexes; with an index on each field; and
    // with compound indexes next to single ones (encrypted for some seeds) so the planner has
    // real choices, each query also run twice through a plan cache. Odd seeds declare
    // the indexes before the writes (kept up to date by them), even seeds after (built
    // over the finished data).
    let mut compound_plans = 0;
    for (kind, mode) in BackendKind::available().into_iter().flat_map(|k| [(k, 0), (k, 1), (k, 2)]) {
        let indexed = mode > 0;
        // Encryption is slow in debug builds; three of the eight seeds run it.
        let encrypted = mode == 2 && seed.is_multiple_of(3);
        let declare = |db: &Db| {
            let reveal = IndexOptions { reveal_values_in_encrypted_file: encrypted };
            for field in ["n", "s", "b"] {
                db.create_index("r", &format!("by_{field}"), field, &reveal).unwrap();
            }
            if mode == 2 {
                for fields in [&["n", "s"][..], &["b", "n"], &["s", "b", "n"]] {
                    db.create_compound_index("r", &format!("by_{}", fields.join("_")), fields, &reveal).unwrap();
                }
            }
        };
        static N: AtomicUsize = AtomicUsize::new(0);
        let temp = Temp(
            std::env::temp_dir().join(format!(
                "driply-diff-{}-{}-{seed}-{}.drip",
                std::process::id(),
                kind.as_str(),
                N.fetch_add(1, Ordering::SeqCst)
            )),
            kind,
        );
        let _ = std::fs::remove_file(&temp.0);
        let options = Options {
            backend: kind,
            durability: fast(kind),
            encryption: encrypted.then(|| Encryption::raw_key([9; 32])),
            ..Options::default()
        };
        let db = Db::open(&temp.0, options).unwrap();
        if indexed && seed % 2 == 1 {
            declare(&db);
        }
        for (id, rec) in &writes {
            match rec {
                None => {
                    db.delete("r", id).unwrap();
                }
                Some(r) => {
                    let mut f: Vec<(&str, Value)> = Vec::new();
                    if let Some(n) = r.n {
                        f.push(("n", Value::Int(n)));
                    }
                    if let Some(s) = &r.s {
                        f.push(("s", Value::from(s.as_str())));
                    }
                    if let Some(b) = r.b {
                        f.push(("b", Value::Bool(b)));
                    }
                    db.put("r", id, &Value::map(f)).unwrap();
                }
            }
        }
        if indexed && seed.is_multiple_of(2) {
            declare(&db);
        }
        if indexed {
            for check in db.verify_indexes().unwrap() {
                assert!(check.is_consistent() && check.entries == model.len() as u64, "seed {seed}: {check:?}");
            }
        }
        let snapshot = db.read().unwrap();
        let cache = PlanCache::new(64);
        for (stages, text, params) in &cases {
            let ctx = format!("{} mode={mode} seed={seed} query: {text} params: {params:?}", kind.as_str());
            if indexed {
                let plan =
                    driply_ql::explain(&snapshot, &driply_ql::parse(text).unwrap(), params, &ExecOptions::default())
                        .unwrap();
                index_plans += usize::from(plan.contains("access: index "));
                compound_plans += usize::from(plan.contains("access: index ") && plan.contains(" on fields "));
            }
            let out = run(&snapshot, text, params, &ExecOptions::default()).unwrap_or_else(|e| panic!("{ctx}: {e}"));
            let answer = |out: driply_ql::Output| match out.count {
                Some(n) => Answer::Count(n),
                None => Answer::Rows(out.rows.into_iter().map(|r| (r.id, r.version, r.fields)).collect()),
            };
            let got = answer(out);
            let want = sqlite_answer(&conn, stages);
            assert_eq!(got, want, "{ctx}");
            if mode == 2 {
                // The second run reuses the remembered access path.
                for _ in 0..2 {
                    let out = cache.run(&snapshot, text, params, &ExecOptions::default()).unwrap();
                    assert_eq!(answer(out), want, "{ctx} (through the plan cache)");
                }
            }
            if kind == BackendKind::available()[0] && !indexed {
                match &want {
                    Answer::Count(n) => counted += usize::from(*n > 0),
                    Answer::Rows(r) => nonempty += usize::from(!r.is_empty()),
                }
                sorted += usize::from(stages.iter().any(|s| matches!(s, St::Sort { .. })));
                limited += usize::from(stages.iter().any(|s| matches!(s, St::Limit(_))));
            }
        }
    }
    // A comparison of empty answers proves nothing.
    assert!(nonempty * 3 > queries, "seed {seed}: only {nonempty} of {queries} queries returned rows");
    assert!(counted > 0 && sorted > 10 && limited > 10, "seed {seed}: weak coverage {counted} {sorted} {limited}");
    assert!(
        index_plans * 10 > queries,
        "seed {seed}: only {index_plans} index plans over all backends for {queries} queries"
    );
    compound_plans
}

#[test]
fn driplyql_agrees_with_sqlite_on_random_pipelines() {
    let mut compound = 0;
    for seed in [1, 2, 3, 4, 5, 6, 0xFACE, 20_261_213] {
        compound += scenario(seed, 250);
    }
    // The compound indexes must really be chosen sometimes, or they were not compared.
    assert!(compound > 20, "only {compound} queries used a compound index");
    eprintln!("{compound} queries used a compound index");
}

/// Fast commits for tests. LMDB refuses `NoSync` (threat model T32), so it runs durable.
fn fast(kind: BackendKind) -> Durability {
    if kind.as_str() == "lmdb" {
        Durability::Durable
    } else {
        Durability::NoSync
    }
}
