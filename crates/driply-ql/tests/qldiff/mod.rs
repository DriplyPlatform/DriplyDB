//! Backend-differential check of DriplyQL execution, driven by a byte string.
//!
//! Shared, unchanged, by `tests/backend_differential.rs` (seeded random bytes, runs in
//! `cargo test`) and by `fuzz/fuzz_targets/ql_differential.rs` (coverage-guided bytes).
//!
//! The bytes decode into a data set (puts and deletes over a few transactions, values of
//! every type, odd record IDs, sometimes more than one 1000-record scan page), a list of
//! DriplyQL queries with `$parameters` and execution options, and a choice of running the
//! queries in a read snapshot or inside a still-open write transaction. The same writes
//! and queries are run on redb and on SQLite, each in its own temporary file, and the
//! traces must be identical: write results, rows, `count`, `scanned`, and error versus
//! no error (with the same error).
//!
//! Each backend also runs the input on a database with an index on most fields and four
//! compound indexes (so the cost-based planner has real choices), and an eighth of the
//! inputs on an encrypted copy of that: every answer must equal the one without indexes.
//!
//! Three more checks need no second backend:
//! * the stored data (full and paged scans, point reads) must equal an in-memory model
//!   of the writes, so both backends cannot silently agree on wrong data;
//! * metamorphic: a query must give the same rows as the same query behind a leading
//!   `limit 9223372036854775807`, which turns off filter pushdown, the point-lookup
//!   shortcut, early stop and count-while-reading. This catches planner mistakes,
//!   which both backends would share;
//! * nothing may panic.
//!
//! Decoding never fails: past the end of the input every byte reads as zero.

// The fuzz target ignores the statistics, so some fields are unused there.
#![allow(dead_code)]

use driply_core::{BackendKind, Db, Durability, Options, Read, Value, WriteTxn, MAX_SCAN_LIMIT};
use driply_ql::{run, ExecOptions, Output, Params};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::mem::ManuallyDrop;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

const COLLECTIONS: [&str; 2] = ["r", "q"];

/// Valid record IDs: prefixes of each other, case, multi-byte UTF-8, the largest code
/// point, a space, and one ID of the maximum length.
fn ids() -> Vec<String> {
    let mut v: Vec<String> =
        ["a", "a0", "ab", "b", "c", "m1", "m10", "m2", "Z", "z", "é", "日本", "a b", "~", "\u{10FFFF}", "\u{FFFD}"]
            .iter()
            .map(|s| s.to_string())
            .collect();
    v.push("x".repeat(driply_types::MAX_ID_LEN));
    v
}

const STRINGS: [&str; 14] =
    ["", "a", "B", "é", "日本", "a\"b", "back\\slash", "line\nbreak", "tab\tx", "z", "Zed", "\u{10FFFF}", "a0", "m10"];
/// Field names a record may hold. `id`, `_version` and `value` collide with the
/// pseudo-fields and with the name a non-map record's value is exposed under.
const FIELDS: [&str; 9] = ["n", "s", "b", "f", "v", "value", "id", "_version", "x"];
const QUERY_FIELDS: [&str; 10] = ["n", "s", "b", "f", "v", "value", "id", "_version", "x", "nothing"];
const FLOATS: [f64; 9] = [0.0, -0.0, 1.5, -2.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MIN_POSITIVE, 3.0];
const SCAN_BOUNDS: [usize; 10] = [100_000, 0, 1, 2, 3, 5, 10, 999, 1000, 1001];
const HUGE: &str = "9223372036854775807";

/// Raw query fragments for token-soup queries: valid and invalid pieces alike.
const TOKENS: [&str; 46] = [
    "from",
    "r",
    "q",
    "|",
    "filter",
    "select",
    "sort",
    "limit",
    "count",
    "search",
    "as_of",
    "n",
    "s",
    "b",
    "id",
    "_version",
    "value",
    "==",
    "!=",
    ">",
    ">=",
    "<",
    "<=",
    "$p0",
    "$p1",
    "$zz",
    "0",
    "1",
    "-1",
    "\"a\"",
    "\"\"",
    "true",
    "false",
    "null",
    "asc",
    "desc",
    ",",
    HUGE,
    "9223372036854775808",
    "\"日本\"",
    "\"open",
    "\\",
    "@",
    "1.5",
    "=",
    "$",
];

struct Src<'a> {
    data: &'a [u8],
    pos: usize,
    /// Off-type field values and non-map records. Rare unless set, because one record
    /// with an off-type field makes most queries on that field a type error.
    messy: bool,
}

impl Src<'_> {
    fn byte(&mut self) -> u8 {
        let b = self.data.get(self.pos).copied().unwrap_or(0);
        self.pos += 1;
        b
    }
    fn below(&mut self, n: usize) -> usize {
        self.byte() as usize % n
    }
    fn flag(&mut self) -> bool {
        self.byte() & 1 == 1
    }
    fn pick<'s>(&mut self, items: &'s [&'s str]) -> &'s str {
        items[self.below(items.len())]
    }
    fn int(&mut self) -> i64 {
        if self.below(4) < 3 {
            self.below(9) as i64 - 4
        } else {
            let mut b = [0u8; 8];
            for x in &mut b {
                *x = self.byte();
            }
            i64::from_le_bytes(b)
        }
    }
    fn value(&mut self, depth: u32) -> Value {
        match self.below(if depth >= 2 { 6 } else { 8 }) {
            0 => Value::Null,
            1 => Value::Bool(self.flag()),
            2 => Value::Int(self.int()),
            3 => Value::Float(FLOATS[self.below(FLOATS.len())]),
            4 => Value::from(self.pick(&STRINGS)),
            5 => Value::Bytes((0..self.below(4)).map(|_| self.byte()).collect()),
            6 => Value::List((0..self.below(3)).map(|_| self.value(depth + 1)).collect()),
            _ => {
                let mut m = BTreeMap::new();
                for _ in 0..self.below(3) {
                    m.insert(self.pick(&FIELDS).to_string(), self.value(depth + 1));
                }
                Value::Map(m)
            }
        }
    }
    /// The field's usual type or null, so queries often succeed; anything when messy.
    /// `v` holds anything, `f` floats (which filters can never compare with).
    fn field_value(&mut self, field: &str) -> Value {
        let roll = self.below(16);
        match (roll, field) {
            (0..=3, _) if self.messy => self.value(0),
            (4, _) => Value::Null,
            (_, "n" | "x") => Value::Int(self.int()),
            (_, "s" | "id" | "value") => Value::from(self.pick(&STRINGS)),
            (_, "b") => Value::Bool(self.flag()),
            (_, "_version") => Value::Int(self.below(4) as i64),
            (_, "f") => Value::Float(FLOATS[self.below(FLOATS.len())]),
            _ => self.value(0),
        }
    }
    fn record(&mut self) -> Value {
        if self.messy && self.below(6) == 0 {
            return self.value(0);
        }
        let mut m = BTreeMap::new();
        for _ in 0..self.below(5) {
            let f = self.pick(&FIELDS);
            m.insert(f.to_string(), self.field_value(f));
        }
        Value::Map(m)
    }
}

/// A string literal in DriplyQL syntax, written without the tokenizer's code.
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

fn literal(v: &Value) -> Option<String> {
    match v {
        Value::Null => Some("null".into()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Int(i) => Some(i.to_string()),
        Value::Str(s) => Some(quote(s)),
        _ => None,
    }
}

#[derive(Debug, Clone)]
enum Write {
    Put(String, String, Value),
    Delete(String, String),
}

struct Query {
    text: String,
    /// The same query behind a leading huge `limit`, for structured queries.
    unoptimized: Option<String>,
    params: Params,
    opts: ExecOptions,
}

struct Case {
    bulk: usize,
    /// Transactions of writes; the last one is left open when `open_last` is set.
    txns: Vec<Vec<Write>>,
    open_last: bool,
    queries: Vec<Query>,
    page: usize,
}

/// The writes come from the first half of the input and the queries from the second,
/// so a long data set cannot starve the queries of bytes.
fn decode(data: &[u8], allow_bulk: bool) -> Case {
    let mid = data.len().div_ceil(2);
    let mut s = Src { data: &data[..mid], pos: 0, messy: false };
    let ids = ids();
    let header = s.byte();
    s.messy = header % 4 == 1;
    // Rare, and slow: enough records that a scan needs more than one 1000-record page.
    let bulk = if allow_bulk && header == 0xFF { 990 + s.below(30) } else { 0 };
    let open_last = s.below(4) == 0;
    let page = 1 + s.below(7);
    let mut txns = Vec::new();
    for _ in 0..1 + s.below(3) {
        let mut ops = Vec::new();
        for _ in 0..s.below(14) {
            let coll = if s.below(8) == 0 { "q" } else { "r" }.to_string();
            let id = ids[s.below(ids.len())].clone();
            ops.push(if s.below(6) == 0 { Write::Delete(coll, id) } else { Write::Put(coll, id, s.record()) });
        }
        txns.push(ops);
    }
    let mut s = Src { data: &data[mid..], pos: 0, messy: s.messy };
    let mut queries = Vec::new();
    for _ in 0..1 + s.below(8) {
        queries.push(if s.below(10) == 9 { raw_query(&mut s) } else { structured_query(&mut s, &ids) });
    }
    Case { bulk, txns, open_last, queries, page }
}

fn options(s: &mut Src) -> ExecOptions {
    // Zero bytes (an exhausted input) pick the plain choice everywhere.
    let max_scan_rows = if s.below(6) == 5 { SCAN_BOUNDS[s.below(SCAN_BOUNDS.len())] } else { 100_000 };
    let allowed_collections = match s.below(12) {
        10 => Some(vec!["r".to_string()]),
        11 => Some(vec![]),
        _ => None,
    };
    ExecOptions { max_scan_rows, deadline: None, allowed_collections }
}

fn raw_query(s: &mut Src) -> Query {
    let mut text = if s.flag() { String::from("from r |") } else { String::new() };
    for _ in 0..s.below(16) {
        text.push(' ');
        text.push_str(s.pick(&TOKENS));
    }
    let mut params = Params::new();
    for name in ["p0", "p1"] {
        if s.flag() {
            params.insert(name.to_string(), s.value(0));
        }
    }
    Query { text, unoptimized: None, params, opts: options(s) }
}

fn structured_query(s: &mut Src, ids: &[String]) -> Query {
    let coll = match s.below(20) {
        18 => "q",
        19 => "nope",
        _ => "r",
    };
    let mut params = Params::new();
    let mut stages: Vec<String> = Vec::new();
    for _ in 0..s.below(6) {
        let stage = match s.below(40) {
            0..=17 => {
                // Mostly the well-typed fields.
                let field =
                    if s.flag() { s.pick(&["n", "s", "b", "id", "_version", "x"]) } else { s.pick(&QUERY_FIELDS) };
                // Ordering a bool or null is an error: keep it the exception.
                let op = if field == "b" && s.below(4) > 0 {
                    s.pick(&["==", "!="])
                } else {
                    s.pick(&["==", "!=", ">", ">=", "<", "<="])
                };
                let value = match (s.below(12), field) {
                    // Point lookups: an `id ==` filter with an ID that may be stored.
                    (0..=5, "id") => Value::from(ids[s.below(ids.len())].as_str()),
                    (11, _) => s.value(0),
                    _ => s.field_value(field),
                };
                let rhs = match (s.below(3), literal(&value)) {
                    (0, Some(text)) => text,
                    (1, _) if s.below(8) == 0 => "$unbound".to_string(),
                    _ => {
                        let name = format!("p{}", params.len());
                        params.insert(name.clone(), value);
                        format!("${name}")
                    }
                };
                format!("filter {field} {op} {rhs}")
            }
            18..=24 => {
                let dir = ["", " asc", " desc"][s.below(3)];
                format!("sort {}{dir}", s.pick(&QUERY_FIELDS))
            }
            25..=31 => {
                let n = match s.below(8) {
                    0 => HUGE.to_string(),
                    1 => "0".to_string(),
                    _ => s.below(6).to_string(),
                };
                format!("limit {n}")
            }
            32..=36 => {
                let mut fields: Vec<&str> = Vec::new();
                for _ in 0..1 + s.below(3) {
                    fields.push(s.pick(&QUERY_FIELDS));
                }
                format!("select {}", fields.join(", "))
            }
            37 => "count".to_string(),
            38 => "search $p0".to_string(),
            _ => "as_of 1".to_string(),
        };
        stages.push(stage);
    }
    if s.below(5) == 0 {
        stages.push("count".to_string());
    }
    let tail: String = stages.iter().map(|st| format!(" | {st}")).collect();
    Query {
        text: format!("from {coll}{tail}"),
        unoptimized: Some(format!("from {coll} | limit {HUGE}{tail}")),
        params,
        opts: options(s),
    }
}

/// Model of committed-or-visible data: (collection, id) -> (version, encoded value).
type Model = BTreeMap<(String, String), (u64, Value)>;

struct Temp(PathBuf, BackendKind);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for s in self.1.sidecar_files(&self.0) {
            let _ = std::fs::remove_file(s);
        }
    }
}

/// What one input exercised, for the in-tree test's success guard.
#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub queries: usize,
    /// Queries that succeeded with at least one row or a non-zero count.
    pub nonempty: usize,
    pub empty: usize,
    pub errors: usize,
    /// Successful queries whose rows were also compared with the unoptimized form.
    pub metamorphic: usize,
    /// Queries on a database with indexes that the planner answered through an index.
    pub index_plans: usize,
    pub in_write_txn: bool,
    pub bulk: bool,
}

/// Fields with an index in the databases opened "with indexes": every field a query
/// can name except the pseudo-fields, which cannot be indexed.
const INDEXED: &[(&str, &[&str])] = &[("r", &["n", "s", "b", "f", "v", "value", "x"]), ("q", &["n", "s"])];
const COMPOUND: &[(&str, &[&str])] =
    &[("r", &["n", "s"]), ("r", &["s", "b", "n"]), ("r", &["b", "x"]), ("q", &["s", "n"])];

/// One query's answer without `scanned`, which an index is meant to change.
struct Loose {
    text: String,
    /// With the input's execution options.
    bounded: String,
    /// The bounded run failed because it passed `max_scan_rows`.
    over_bound: bool,
    /// With default options, where the data sets here never reach the bound.
    unbounded: String,
}

/// Rows and count only. `Debug` rather than `==` so NaN fields compare equal to themselves.
fn show_rows(out: &Output) -> String {
    let mut s = format!("count={:?} rows:", out.count);
    for r in &out.rows {
        let _ = write!(s, " [{:?} v{} {:?}]", r.id, r.version, r.fields);
    }
    s
}

fn show_output(out: &Output) -> String {
    format!("scanned={} {}", out.scanned, show_rows(out))
}

fn encoded(v: &Value) -> Vec<u8> {
    v.encode().expect("generated values encode")
}

/// Stored data must equal the model: full scans, paged scans, and point reads.
fn check_data<T: Read + ?Sized>(tx: &T, model: &Model, ids: &[String], page: usize, ctx: &str) {
    for coll in COLLECTIONS {
        let want: Vec<(&str, u64, Vec<u8>)> = model
            .iter()
            .filter(|((c, _), _)| c == coll)
            .map(|((_, id), (ver, v))| (id.as_str(), *ver, encoded(v)))
            .collect();
        let all = tx.scan(coll, None, MAX_SCAN_LIMIT).unwrap_or_else(|e| panic!("{ctx}: scan {coll}: {e}"));
        let got: Vec<(&str, u64, Vec<u8>)> =
            all.iter().map(|r| (r.id.as_str(), r.version, encoded(&r.value))).collect();
        assert!(got == want, "{ctx}: full scan of {coll} differs from the model\n got: {got:?}\nwant: {want:?}");
        let mut paged = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let p = tx.scan(coll, after.as_deref(), page).unwrap_or_else(|e| panic!("{ctx}: paged scan {coll}: {e}"));
            assert!(p.len() <= page, "{ctx}: scan returned {} rows for limit {page}", p.len());
            let Some(last) = p.last() else { break };
            after = Some(last.id.clone());
            let short = p.len() < page;
            paged.extend(p.into_iter().map(|r| (r.id, r.version)));
            if short {
                break;
            }
        }
        let want_ids: Vec<(String, u64)> = want.iter().map(|(id, v, _)| (id.to_string(), *v)).collect();
        assert!(paged == want_ids, "{ctx}: paged scan (page {page}) of {coll} differs from the model");
        for id in ids {
            let got = tx.get(coll, id).unwrap_or_else(|e| panic!("{ctx}: get {coll}/{id}: {e}"));
            let want = model.get(&(coll.to_string(), id.clone()));
            let same = match (&got, want) {
                (None, None) => true,
                (Some(r), Some((ver, v))) => r.version == *ver && encoded(&r.value) == encoded(v),
                _ => false,
            };
            assert!(same, "{ctx}: get {coll}/{id:?} = {got:?}, model has {want:?}");
        }
    }
}

/// `metamorphic`: also compare with the unoptimized form. That checks the planner,
/// which all backends share, so it runs on the first backend only.
#[allow(clippy::too_many_arguments)]
fn run_queries<T: Read + ?Sized>(
    tx: &T,
    case: &Case,
    ctx: &str,
    metamorphic: bool,
    indexed: bool,
    trace: &mut Vec<String>,
    loose: &mut Vec<Loose>,
    stats: &mut Stats,
) {
    for q in &case.queries {
        let res = run(tx, &q.text, &q.params, &q.opts);
        let answer = |r: &driply_core::Result<Output>| match r {
            Ok(out) => format!("ok {}", show_rows(out)),
            Err(e) => format!("err {e:?}"),
        };
        loose.push(Loose {
            text: q.text.clone(),
            bounded: answer(&res),
            over_bound: matches!(&res, Err(driply_core::Error::QuotaExhausted(_))),
            unbounded: answer(&run(tx, &q.text, &q.params, &ExecOptions::default())),
        });
        if indexed {
            let plan = driply_ql::parse(&q.text).and_then(|p| driply_ql::explain(tx, &p, &q.params, &q.opts));
            stats.index_plans += usize::from(plan.is_ok_and(|p| p.contains("access: index ")));
        }
        stats.queries += 1;
        match &res {
            Ok(out) if out.count.is_some_and(|n| n > 0) || !out.rows.is_empty() => stats.nonempty += 1,
            Ok(_) => stats.empty += 1,
            Err(_) => stats.errors += 1,
        }
        trace.push(match &res {
            Ok(out) => format!("{} => ok {}", q.text, show_output(out)),
            Err(e) => format!("{} => err {e:?}", q.text),
        });
        let Some(unopt) = q.unoptimized.as_ref().filter(|_| metamorphic) else { continue };
        let plain = ExecOptions::default();
        let base = run(tx, &q.text, &q.params, &plain);
        let wide = run(tx, unopt, &q.params, &plain);
        let qctx = format!("{ctx}\nquery: {}\nparams: {:?}", q.text, q.params);
        match (&base, &wide) {
            (Ok(a), Ok(b)) => {
                let (a, b) = (show_rows(a), show_rows(b));
                assert!(a == b, "{qctx}\nplanned and unoptimized answers differ\n planned: {a}\n   plain: {b}");
                stats.metamorphic += 1;
            }
            // The planned form evaluates a subset of the unoptimized form's comparisons,
            // so it can only fail where the unoptimized form fails too.
            (Err(e), Ok(_)) => panic!("{qctx}\nplanned form failed but the unoptimized form succeeded: {e:?}"),
            _ => {}
        }
    }
}

static N: AtomicUsize = AtomicUsize::new(0);

/// One database per backend per thread, kept open across inputs: creating files for
/// every input made the fuzzer run at about ten inputs a second. Each input starts by
/// deleting every record, which leaves the same visible state as a new file except
/// that collections `r` and `q` already exist in the catalog.
struct Open {
    db: Db,
    _temp: Temp,
}

/// Per backend: 0 without indexes, 1 with indexes, 2 with indexes and encrypted.
type Pool = Vec<((BackendKind, u8), Rc<Open>)>;

thread_local! {
    // Never dropped by the thread-local destructor: at process exit on Windows/ASan that
    // runs after the allocator is gone and aborts. `close_databases` drops them instead.
    static OPEN: ManuallyDrop<RefCell<Pool>> =
        const { ManuallyDrop::new(RefCell::new(Vec::new())) };
}

/// Close this thread's databases and delete their files. The fuzz target never calls
/// it (libFuzzer exits the process instead), so it leaves two files in the temp folder.
pub fn close_databases() {
    OPEN.with(|open| open.borrow_mut().clear());
}

fn database(kind: BackendKind, variant: u8) -> Rc<Open> {
    let (indexed, encrypted) = (variant > 0, variant == 2);
    OPEN.with(|open| {
        if let Some((_, o)) = open.borrow().iter().find(|(k, _)| *k == (kind, variant)) {
            return o.clone();
        }
        let temp = Temp(
            std::env::temp_dir().join(format!(
                "driply-qldiff-{}-{}-{}.drip",
                std::process::id(),
                N.fetch_add(1, Ordering::SeqCst),
                kind.as_str()
            )),
            kind,
        );
        // A file left by an earlier crashed run with the same name would be reopened.
        drop(Temp(temp.0.clone(), kind));
        let options = Options {
            backend: kind,
            durability: fast(kind),
            encryption: encrypted.then(|| driply_core::Encryption::raw_key([5; 32])),
            ..Options::default()
        };
        let db = Db::open(&temp.0, options).unwrap_or_else(|e| panic!("open {}: {e}", kind.as_str()));
        if indexed {
            let reveal = driply_core::IndexOptions { reveal_values_in_encrypted_file: encrypted };
            for (coll, fields) in INDEXED {
                for field in *fields {
                    db.create_index(coll, &format!("by_{field}"), field, &reveal)
                        .unwrap_or_else(|e| panic!("create index on {coll}.{field}: {e}"));
                }
            }
            // Compound indexes next to the single ones, so the cost-based planner chooses.
            for (coll, fields) in COMPOUND {
                db.create_compound_index(coll, &format!("by_{}", fields.join("_")), fields, &reveal)
                    .unwrap_or_else(|e| panic!("create index on {coll}.{fields:?}: {e}"));
            }
        }
        let o = Rc::new(Open { db, _temp: temp });
        open.borrow_mut().push(((kind, variant), o.clone()));
        o
    })
}

/// Delete every record left by the previous input, inside the input's first write
/// transaction (a separate commit would cost several milliseconds under ASan).
fn empty_collections(tx: &mut WriteTxn<'_>, ctx: &str) {
    for coll in COLLECTIONS {
        for r in tx.scan(coll, None, MAX_SCAN_LIMIT).unwrap_or_else(|e| panic!("{ctx}: reset scan: {e}")) {
            tx.delete(coll, &r.id).unwrap_or_else(|e| panic!("{ctx}: reset delete: {e}"));
        }
    }
}

/// Run the writes and queries on one backend; return its trace.
fn run_on(
    kind: BackendKind,
    case: &Case,
    ids: &[String],
    ctx: &str,
    metamorphic: bool,
    variant: u8,
    stats: &mut Stats,
) -> (Vec<String>, Vec<Loose>) {
    let indexed = variant > 0;
    let what = ["", " with indexes", " with indexes, encrypted"][usize::from(variant)];
    let ctx = format!("{ctx}\nbackend: {}{what}", kind.as_str());
    let open = database(kind, variant);
    let db = &open.db;
    let mut trace = Vec::new();
    let mut loose = Vec::new();
    let mut model = Model::new();
    let mut fresh = true;
    if case.bulk > 0 {
        let mut tx = db.write().unwrap_or_else(|e| panic!("{ctx}: begin bulk: {e}"));
        empty_collections(&mut tx, &ctx);
        fresh = false;
        for i in 0..case.bulk {
            let id = format!("k{i:04}");
            let v = Value::map([("n", Value::Int(i as i64 % 7)), ("s", Value::from(STRINGS[i % STRINGS.len()]))]);
            tx.put("r", &id, &v).unwrap_or_else(|e| panic!("{ctx}: bulk put: {e}"));
            model.insert(("r".into(), id), (1, v));
        }
        tx.commit().unwrap_or_else(|e| panic!("{ctx}: bulk commit: {e}"));
    }
    let last = case.txns.len() - 1;
    for (t, ops) in case.txns.iter().enumerate() {
        let mut tx = db.write().unwrap_or_else(|e| panic!("{ctx}: begin write: {e}"));
        if std::mem::take(&mut fresh) {
            empty_collections(&mut tx, &ctx);
        }
        for op in ops {
            match op {
                Write::Put(c, id, v) => {
                    let r = tx.put(c, id, v);
                    trace.push(format!("put {c}/{id:?} => {r:?}"));
                    if let Ok(ver) = r {
                        model.insert((c.clone(), id.clone()), (ver, v.clone()));
                    }
                }
                Write::Delete(c, id) => {
                    let r = tx.delete(c, id);
                    trace.push(format!("delete {c}/{id:?} => {r:?}"));
                    model.remove(&(c.clone(), id.clone()));
                }
            }
        }
        if t == last && case.open_last {
            // Queries see the transaction's own uncommitted writes.
            stats.in_write_txn = true;
            check_data(&tx, &model, ids, case.page, &ctx);
            run_queries(&tx, case, &ctx, metamorphic, indexed, &mut trace, &mut loose, stats);
            return (trace, loose);
        }
        tx.commit().unwrap_or_else(|e| panic!("{ctx}: commit: {e}"));
    }
    let snap = db.read().unwrap_or_else(|e| panic!("{ctx}: begin read: {e}"));
    check_data(&snap, &model, ids, case.page, &ctx);
    run_queries(&snap, case, &ctx, metamorphic, indexed, &mut trace, &mut loose, stats);
    (trace, loose)
}

fn describe(case: &Case) -> String {
    let mut s = format!("bulk={} open_last={} page={}\n", case.bulk, case.open_last, case.page);
    for (i, ops) in case.txns.iter().enumerate() {
        let _ = writeln!(s, "txn {i}: {ops:?}");
    }
    for q in &case.queries {
        let _ = writeln!(s, "query: {} params: {:?} opts: {:?}", q.text, q.params, q.opts);
    }
    s
}

/// Decode `data`, run it on every backend in `kinds`, and panic on any difference.
/// Statistics are those of the first backend.
///
/// `allow_bulk`: a 0xFF first byte adds 990 to 1019 records so scans cross a page.
/// Under ASan on Windows such an input takes seconds, and libFuzzer keeps them for
/// their coverage until they dominate the run, so the fuzz target turns it off and
/// the in-tree test covers it with fixed inputs.
pub fn check(data: &[u8], kinds: &[BackendKind], allow_bulk: bool) -> Stats {
    let case = decode(data, allow_bulk);
    let ids = ids();
    let ctx = describe(&case);
    let mut stats = Stats { bulk: case.bulk > 0, ..Stats::default() };
    let mut first: Option<(BackendKind, Vec<String>)> = None;
    let mut index_plans = 0;
    for &kind in kinds {
        let mut s = Stats::default();
        let (trace, loose) = run_on(kind, &case, &ids, &ctx, first.is_none(), 0, &mut s);
        // The same input on a database with indexes: the writes must give the same
        // results and every query the same answer as without indexes.
        let mut si = Stats::default();
        let (itrace, iloose) = run_on(kind, &case, &ids, &ctx, first.is_none(), 1, &mut si);
        if first.is_none() {
            index_plans = si.index_plans;
        }
        same_with_indexes(&ctx, kind, (&trace, &loose), (&itrace, &iloose));
        // An eighth of the inputs also run on an encrypted database with the same indexes
        // (encryption is slow in debug builds).
        if data.len().is_multiple_of(8) {
            let mut se = Stats::default();
            let (etrace, eloose) = run_on(kind, &case, &ids, &ctx, false, 2, &mut se);
            same_with_indexes(&ctx, kind, (&trace, &loose), (&etrace, &eloose));
        }
        match &first {
            None => {
                stats = Stats { bulk: stats.bulk, ..s };
                first = Some((kind, trace));
            }
            Some((k0, t0)) => {
                assert_eq!(t0.len(), trace.len(), "{ctx}\ntrace lengths differ");
                for (a, b) in t0.iter().zip(&trace) {
                    assert!(a == b, "{ctx}\nbackends disagree\n{:>6}: {a}\n{:>6}: {b}", k0.as_str(), kind.as_str());
                }
            }
        }
    }
    stats.index_plans = index_plans;
    stats
}

/// The same input on a database with indexes: the writes must give the same results and
/// every query the same answer as without indexes.
fn same_with_indexes(ctx: &str, kind: BackendKind, plain: (&[String], &[Loose]), indexed: (&[String], &[Loose])) {
    let ((trace, loose), (itrace, iloose)) = (plain, indexed);
    let writes = |t: &[String]| -> Vec<String> {
        t.iter().filter(|l| l.starts_with("put ") || l.starts_with("delete ")).cloned().collect()
    };
    assert!(writes(trace) == writes(itrace), "{ctx}\n{}: writes differ with indexes", kind.as_str());
    assert_eq!(loose.len(), iloose.len(), "{ctx}\nquery counts differ with indexes");
    for (plain, with) in loose.iter().zip(iloose) {
        let qctx = format!("{ctx}\nbackend: {}\nquery: {}", kind.as_str(), plain.text);
        assert!(
            plain.unbounded == with.unbounded,
            "{qctx}\nindexes change the answer\n without: {}\n    with: {}",
            plain.unbounded,
            with.unbounded
        );
        // With the input's own `max_scan_rows`, an index may answer a query whose scan
        // would pass the bound. That is the only difference allowed, and the answer
        // must then be the unbounded one. An index never fails where the scan succeeds.
        let rescued = plain.over_bound && !with.over_bound && with.bounded == with.unbounded;
        assert!(
            plain.bounded == with.bounded || rescued,
            "{qctx}\nindexes change the bounded answer\n without: {}\n    with: {}",
            plain.bounded,
            with.bounded
        );
    }
}

/// Fast commits for tests. LMDB refuses `NoSync` (threat model T32), so it runs durable.
fn fast(kind: BackendKind) -> Durability {
    if kind.as_str() == "lmdb" {
        Durability::Durable
    } else {
        Durability::NoSync
    }
}
