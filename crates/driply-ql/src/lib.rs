//! driply-ql: DriplyQL, a typed, deterministic pipeline query language (DRIP-004).
//!
//! ```text
//! query      = "from" ident { "|" stage } ;
//! stage      = "filter" expr | "select" ident { "," ident }
//!            | "sort" ident [ "asc" | "desc" ] | "limit" integer
//!            | "count" | "search" parameter | "as_of" parameter ;
//! expr       = ident comparator parameter ;
//! comparator = "==" | "!=" | ">" | ">=" | "<" | "<=" ;
//! parameter  = literal | "$" ident ;
//! ```
//!
//! Semantics worth knowing:
//! * Stages run in the order written.
//! * `id` and `_version` are pseudo-fields naming the record ID and version.
//! * A *missing* field never satisfies a filter, whatever the comparator.
//!   An explicit `null` equals only `null`.
//! * Comparing a field with a parameter of a different type is an error, not
//!   `false`. Integers are never silently compared with floats.
//! * Row order is only defined after `sort`; ties break on record ID.
//! * User input goes in `$parameters`, which are bound as values and never
//!   spliced into query text.
//! * `search parameter` must be the first stage. It needs a search index, given to
//!   [`execute_with`] as a [`SearchSource`] (`driply-search` provides one); without
//!   one it is refused. It yields the best matches in relevance order with their
//!   score in the field `_score`: as many as a `limit` directly after it asks for,
//!   otherwise [`DEFAULT_SEARCH_TOP`]. Later stages work on those rows only. Every
//!   match is read again from the query's own snapshot and dropped if it was deleted,
//!   changed since it was indexed, or is not readable by the caller.
//! * `as_of` parses but is a gated extension, refused at planning.

#![forbid(unsafe_code)]

mod parser;

pub use parser::parse;

use driply_core::{
    IndexEntry, IndexInfo, IndexKind, IndexOp, IndexRange, IndexRead, IndexState, NameCache, Read, Record,
};
use driply_storage::KvRead;
use driply_types::{Error, Result, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl Cmp {
    fn symbol(&self) -> &'static str {
        match self {
            Cmp::Eq => "==",
            Cmp::Ne => "!=",
            Cmp::Gt => ">",
            Cmp::Ge => ">=",
            Cmp::Lt => "<",
            Cmp::Le => "<=",
        }
    }
    fn is_ordering(&self) -> bool {
        !matches!(self, Cmp::Eq | Cmp::Ne)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Param {
    Literal(Value),
    Named(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Expr {
    pub field: String,
    pub op: Cmp,
    pub rhs: Param,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Stage {
    Filter(Expr),
    Select(Vec<String>),
    Sort { field: String, descending: bool },
    Limit(u64),
    Count,
    Search(Param),
    AsOf(Param),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub collection: String,
    pub stages: Vec<Stage>,
}

/// Named parameter values for `$name` placeholders.
pub type Params = BTreeMap<String, Value>;

#[derive(Debug, Clone)]
pub struct ExecOptions {
    /// Most records a query may read. Exceeding it is `QuotaExhausted`, never a
    /// silently partial answer.
    pub max_scan_rows: usize,
    /// Abort with `Cancelled` once this instant passes.
    pub deadline: Option<Instant>,
    /// When set, queries may only read these collections; others are `Unauthorized`.
    pub allowed_collections: Option<Vec<String>>,
}

impl Default for ExecOptions {
    fn default() -> Self {
        ExecOptions { max_scan_rows: 100_000, deadline: None, allowed_collections: None }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub id: String,
    pub version: u64,
    pub fields: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Output {
    pub rows: Vec<Row>,
    /// Set when the query ends in `count`; `rows` is then empty.
    pub count: Option<u64>,
    /// Records read from storage to answer the query.
    pub scanned: u64,
    /// For a `search` query: how far the search index was behind the database. Its
    /// matches are always re-checked, so lag means missing results, never wrong ones.
    pub index_lag: Option<IndexLag>,
}

// ---------------------------------------------------------------------------
// Search
// ---------------------------------------------------------------------------

/// Matches a `search` stage asks for when no `limit` follows it directly.
pub const DEFAULT_SEARCH_TOP: u64 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IndexLag {
    /// Committed changes the index has not applied yet.
    pub events_behind: u64,
    /// The index is being refilled from the database: results are incomplete.
    pub rebuilding: bool,
}

/// One match from a search index.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    /// Record ID in the searched collection.
    pub id: String,
    /// Higher is better; only comparable within one answer.
    pub score: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchOutput {
    /// Best first.
    pub hits: Vec<SearchHit>,
    pub lag: IndexLag,
}

/// A search index the `search` stage can use. `driply-search` implements it (cargo
/// feature `ql`). DriplyQL itself has no search engine and no dependency on one.
pub trait SearchSource {
    /// The best `limit` records of `collection` for `text`, each checked against `tx`
    /// (the query's own transaction): it exists, has not changed since it was indexed,
    /// and the caller may read it. `text` is a plain list of words, not a query language.
    fn search(&self, tx: &dyn Read, collection: &str, text: &str, limit: usize) -> Result<SearchOutput>;
    /// One line for `explain`: which index and engines.
    fn describe(&self) -> String;
}

/// Hands the query's transaction, whatever its type, to a [`SearchSource`].
struct TxView<'a, T: ?Sized>(&'a T);

impl<T: Read + ?Sized> Read for TxView<'_, T> {
    fn kv(&self) -> &dyn KvRead {
        self.0.kv()
    }
    fn workspace(&self) -> u64 {
        self.0.workspace()
    }
    fn name_cache(&self) -> Option<&NameCache> {
        self.0.name_cache()
    }
}

// ---------------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
struct Predicate {
    field: String,
    op: Cmp,
    rhs: Value,
}

#[derive(Debug, Clone, PartialEq)]
enum Op {
    Filter(Predicate),
    Select(Vec<String>),
    Sort { field: String, descending: bool },
    Limit(u64),
    Count,
}

#[derive(Debug, Clone, PartialEq)]
enum Access {
    /// `filter id == "..."` first: one key lookup, no scan.
    Point(String),
    Scan,
    /// Read through a secondary index instead of scanning the collection.
    Index(IndexPlan),
    /// The best `top` matches of a search index, in relevance order.
    Search {
        text: String,
        top: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
struct IndexPlan {
    name: String,
    field: String,
    /// The part of the index the covered filters select.
    range: IndexRange,
    /// Positions in `pushed` of the filters the range stands for.
    covered: Vec<usize>,
    /// `sort field | limit n` right after the filters: read in index order
    /// (descending when the flag is set) and stop after `n` matches.
    ordered: Option<(bool, u64)>,
}

impl IndexPlan {
    /// The answer to `count` is the number of index entries: no record is read.
    fn counts_entries(&self, plan: &Plan) -> bool {
        plan.count_while_reading && self.covered.len() == plan.pushed.len() && self.range.is_exact()
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Plan {
    collection: String,
    access: Access,
    /// Leading filters, evaluated while reading so non-matching rows are never kept.
    pushed: Vec<Predicate>,
    /// Stop reading after this many matches (a `limit` directly after the filters).
    stop_after: Option<u64>,
    /// Count matches while reading instead of materializing them.
    count_while_reading: bool,
    /// Remaining stages, applied in memory in order.
    rest: Vec<Op>,
    /// Why an index that looked usable was not used, for `explain`.
    notes: Vec<String>,
}

fn bind(param: &Param, params: &Params) -> Result<Value> {
    let v = match param {
        Param::Literal(v) => v.clone(),
        Param::Named(name) => {
            params.get(name).cloned().ok_or_else(|| Error::invalid(format!("parameter ${name} is not bound")))?
        }
    };
    match v {
        Value::Null | Value::Bool(_) | Value::Int(_) | Value::Str(_) => Ok(v),
        other => Err(Error::invalid(format!(
            "parameters must be string, integer, boolean or null, not {}",
            other.type_name()
        ))),
    }
}

fn plan(query: &Query, params: &Params, opts: &ExecOptions) -> Result<Plan> {
    if let Some(allowed) = &opts.allowed_collections {
        if !allowed.iter().any(|c| c == &query.collection) {
            return Err(Error::Unauthorized(format!(
                "collection {:?} is not readable in this context",
                query.collection
            )));
        }
    }
    let mut ops = Vec::with_capacity(query.stages.len());
    let mut search: Option<String> = None;
    for (i, stage) in query.stages.iter().enumerate() {
        if let Stage::Search(param) = stage {
            if i != 0 {
                return Err(Error::invalid(format!("`search` must be the first stage, not stage {}", i + 1)));
            }
            match bind(param, params)? {
                Value::Str(text) => search = Some(text),
                other => {
                    return Err(Error::invalid(format!("`search` takes a string, not {}", other.type_name())));
                }
            }
            continue;
        }
        if matches!(ops.last(), Some(Op::Count)) {
            return Err(Error::invalid(format!("stage {} follows `count`, which must be last", i + 1)));
        }
        ops.push(match stage {
            Stage::Filter(e) => {
                let rhs = bind(&e.rhs, params)?;
                if e.op.is_ordering() && matches!(rhs, Value::Null | Value::Bool(_)) {
                    return Err(Error::invalid(format!(
                        "`{}` cannot order by a {} value; use == or !=",
                        e.op.symbol(),
                        rhs.type_name()
                    )));
                }
                let pseudo_type = match e.field.as_str() {
                    "id" => Some("string"),
                    "_version" => Some("int"),
                    _ => None,
                };
                if let Some(want) = pseudo_type {
                    if rhs.type_name() != want {
                        return Err(Error::invalid(format!(
                            "`{}` is a {want}; it cannot be compared with a {} value",
                            e.field,
                            rhs.type_name()
                        )));
                    }
                }
                Op::Filter(Predicate { field: e.field.clone(), op: e.op, rhs })
            }
            Stage::Select(fields) => Op::Select(fields.clone()),
            Stage::Sort { field, descending } => Op::Sort { field: field.clone(), descending: *descending },
            Stage::Limit(n) => Op::Limit(*n),
            Stage::Count => Op::Count,
            Stage::Search(_) => unreachable!("handled above"),
            Stage::AsOf(_) => {
                return Err(Error::invalid("`as_of` is a gated extension and is not enabled in this build"))
            }
        });
    }
    if let Some(text) = search {
        // Every later stage works on the matches, in the order written.
        let top = match ops.first() {
            Some(Op::Limit(n)) => *n,
            _ => DEFAULT_SEARCH_TOP,
        };
        return Ok(Plan {
            collection: query.collection.clone(),
            access: Access::Search { text, top },
            pushed: Vec::new(),
            stop_after: None,
            count_while_reading: false,
            rest: ops,
            notes: Vec::new(),
        });
    }
    let split = ops.iter().position(|op| !matches!(op, Op::Filter(_))).unwrap_or(ops.len());
    let rest = ops.split_off(split);
    let pushed: Vec<Predicate> = ops
        .into_iter()
        .map(|op| match op {
            Op::Filter(p) => p,
            _ => unreachable!("only filters precede the split"),
        })
        .collect();
    let access = pushed
        .iter()
        .find_map(|p| match (&p.field[..], p.op, &p.rhs) {
            ("id", Cmp::Eq, Value::Str(id)) => Some(Access::Point(id.clone())),
            _ => None,
        })
        .unwrap_or(Access::Scan);
    let stop_after = match rest.first() {
        Some(Op::Limit(n)) => Some(*n),
        _ => None,
    };
    let count_while_reading = matches!(rest.first(), Some(Op::Count));
    Ok(Plan {
        collection: query.collection.clone(),
        access,
        pushed,
        stop_after,
        count_while_reading,
        rest,
        notes: Vec::new(),
    })
}

/// Replace a scan by an index read where the answer is certain to be the same.
///
/// The scan is the definition of the result, including its errors: a filter that
/// meets a field of another type fails the query. An index read skips records, so
/// it is only chosen when no skipped record could have failed a filter:
/// * the filter turned into an index range must come after nothing but filters that
///   cannot fail (on `id` or `_version`, against `null`, or on an indexed field);
/// * a filter on an indexed field cannot fail when the index shows that the field
///   holds only values of the compared type, null, or nothing. That is checked here
///   with two bounded reads, so the choice is made per execution.
///
/// Choice when several indexes qualify: a sorted read of the sort field's own range,
/// then the first equality filter, then the first range filter, then a sorted read
/// of the whole index for `sort | limit`. There are no statistics.
fn choose_index<T: Read + ?Sized>(tx: &T, plan: &mut Plan) -> Result<()> {
    if plan.access != Access::Scan || plan.stop_after == Some(0) {
        return Ok(());
    }
    let ready: Vec<IndexInfo> =
        tx.indexes(&plan.collection)?.into_iter().filter(|i| i.state == IndexState::Ready).collect();
    if ready.is_empty() {
        return Ok(());
    }
    struct Candidate {
        name: String,
        field: String,
        range: IndexRange,
        covered: Vec<usize>,
    }
    let mut candidates: Vec<Candidate> = Vec::new();
    let mut all_safe = true;
    for (i, p) in plan.pushed.iter().enumerate() {
        if matches!(p.field.as_str(), "id" | "_version") {
            continue; // type-checked when the query was planned
        }
        let index = ready.iter().find(|x| x.field == p.field);
        if !matches!(p.rhs, Value::Null) {
            // Can fail on a record holding another type, unless an index rules that out.
            let clean = match index {
                None => false,
                Some(ix) => match tx.open_index(&plan.collection, &ix.name)? {
                    Some(h) => tx.index_holds_only(&h, IndexKind::of(Some(&p.rhs)))?,
                    None => false,
                },
            };
            if !clean {
                if let Some(ix) = index {
                    plan.notes.push(format!(
                        "index {} not used for `{} {} {}`: some record holds a {} of another type, which the scan must report",
                        ix.name,
                        p.field,
                        p.op.symbol(),
                        show(&p.rhs),
                        p.field
                    ));
                }
                all_safe = false;
                break;
            }
        }
        let Some(ix) = index else { continue };
        let op = match p.op {
            Cmp::Eq => IndexOp::Eq,
            Cmp::Ne => IndexOp::Ne,
            Cmp::Gt => IndexOp::Gt,
            Cmp::Ge => IndexOp::Ge,
            Cmp::Lt => IndexOp::Lt,
            Cmp::Le => IndexOp::Le,
        };
        let Some(range) = IndexRange::for_filter(op, &p.rhs) else { continue };
        match candidates.iter_mut().find(|c| c.name == ix.name) {
            Some(c) => {
                c.range = c.range.intersect(&range);
                c.covered.push(i);
            }
            None => {
                candidates.push(Candidate { name: ix.name.clone(), field: ix.field.clone(), range, covered: vec![i] })
            }
        }
    }
    // `sort f | limit n` directly after the filters can stop early in index order, but
    // only if no filter can fail on a record the early stop never reads.
    let sorted = match (plan.rest.first(), plan.rest.get(1)) {
        (Some(Op::Sort { field, descending }), Some(Op::Limit(n))) if all_safe => {
            ready.iter().find(|x| &x.field == field).map(|ix| (ix, *descending, *n))
        }
        _ => None,
    };
    let chosen = if let Some(pos) = sorted.and_then(|(ix, ..)| candidates.iter().position(|c| c.name == ix.name)) {
        let c = candidates.swap_remove(pos);
        let (_, descending, n) = sorted.expect("checked above");
        Some(IndexPlan {
            name: c.name,
            field: c.field,
            range: c.range,
            covered: c.covered,
            ordered: Some((descending, n)),
        })
    } else if let Some(pos) =
        candidates.iter().position(|c| c.range.is_single_value()).or(if candidates.is_empty() { None } else { Some(0) })
    {
        let c = candidates.swap_remove(pos);
        Some(IndexPlan { name: c.name, field: c.field, range: c.range, covered: c.covered, ordered: None })
    } else {
        sorted.map(|(ix, descending, n)| IndexPlan {
            name: ix.name.clone(),
            field: ix.field.clone(),
            range: IndexRange::all(),
            covered: Vec::new(),
            ordered: Some((descending, n)),
        })
    };
    if let Some(ip) = chosen {
        plan.access = Access::Index(ip);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Evaluation
// ---------------------------------------------------------------------------

fn to_row(rec: Record) -> Row {
    let fields = match rec.value {
        Value::Map(m) => m,
        other => BTreeMap::from([("value".to_string(), other)]),
    };
    Row { id: rec.id, version: rec.version, fields }
}

/// Field lookup. `None` means missing, which is distinct from `Some(Null)`.
fn field(row: &Row, name: &str) -> Option<Value> {
    match name {
        "id" => Some(Value::Str(row.id.clone())),
        "_version" => Some(Value::Int(row.version as i64)),
        _ => row.fields.get(name).cloned(),
    }
}

fn holds(op: Cmp, ord: Ordering) -> bool {
    match op {
        Cmp::Eq => ord == Ordering::Equal,
        Cmp::Ne => ord != Ordering::Equal,
        Cmp::Gt => ord == Ordering::Greater,
        Cmp::Ge => ord != Ordering::Less,
        Cmp::Lt => ord == Ordering::Less,
        Cmp::Le => ord != Ordering::Greater,
    }
}

fn matches(row: &Row, p: &Predicate) -> Result<bool> {
    let Some(lhs) = field(row, &p.field) else {
        return Ok(false);
    };
    Ok(match (&lhs, &p.rhs) {
        (Value::Null, Value::Null) => p.op == Cmp::Eq,
        (Value::Null, _) | (_, Value::Null) => p.op == Cmp::Ne,
        (Value::Bool(a), Value::Bool(b)) => holds(p.op, a.cmp(b)),
        (Value::Int(a), Value::Int(b)) => holds(p.op, a.cmp(b)),
        (Value::Str(a), Value::Str(b)) => holds(p.op, a.as_str().cmp(b.as_str())),
        (a, b) => {
            return Err(Error::invalid(format!(
                "incompatible comparison in record {:?}: field `{}` is {} but the query compares it with {}",
                row.id,
                p.field,
                a.type_name(),
                b.type_name()
            )))
        }
    })
}

/// Total order used by `sort`: missing, null, bool, int, float, string, bytes,
/// then lists and maps (unordered among themselves).
fn sort_cmp(a: &Option<Value>, b: &Option<Value>) -> Ordering {
    fn rank(v: &Option<Value>) -> u8 {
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
    match (a, b) {
        (Some(Value::Bool(x)), Some(Value::Bool(y))) => x.cmp(y),
        (Some(Value::Int(x)), Some(Value::Int(y))) => x.cmp(y),
        (Some(Value::Float(x)), Some(Value::Float(y))) => x.total_cmp(y),
        (Some(Value::Str(x)), Some(Value::Str(y))) => x.cmp(y),
        (Some(Value::Bytes(x)), Some(Value::Bytes(y))) => x.cmp(y),
        _ => rank(a).cmp(&rank(b)),
    }
}

fn check_deadline(opts: &ExecOptions) -> Result<()> {
    match opts.deadline {
        Some(d) if Instant::now() >= d => Err(Error::Cancelled("query deadline exceeded".into())),
        _ => Ok(()),
    }
}

/// Rows kept so far, and how much was read to find them.
struct Collector<'p> {
    plan: &'p Plan,
    rows: Vec<Row>,
    matched: u64,
    scanned: u64,
}

impl Collector<'_> {
    /// Apply the leading filters to one record that was read.
    fn accept(&mut self, row: Row) -> Result<()> {
        self.scanned += 1;
        for p in &self.plan.pushed {
            if !matches(&row, p)? {
                return Ok(());
            }
        }
        self.matched += 1;
        if !self.plan.count_while_reading {
            self.rows.push(row);
        }
        Ok(())
    }
}

fn sort_rows(rows: Vec<Row>, by: &str, descending: bool) -> Vec<Row> {
    let mut keyed: Vec<(Option<Value>, Row)> = rows.into_iter().map(|r| (field(&r, by), r)).collect();
    keyed.sort_by(|(ka, ra), (kb, rb)| {
        let primary = sort_cmp(ka, kb);
        let primary = if descending { primary.reverse() } else { primary };
        primary.then_with(|| ra.id.cmp(&rb.id))
    });
    keyed.into_iter().map(|(_, r)| r).collect()
}

fn read_scan<'p, T: Read + ?Sized>(tx: &T, plan: &'p Plan, opts: &ExecOptions) -> Result<Collector<'p>> {
    let mut c = Collector { plan, rows: Vec::new(), matched: 0, scanned: 0 };
    if plan.stop_after == Some(0) {
        return Ok(c);
    }
    let mut after: Option<String> = None;
    loop {
        check_deadline(opts)?;
        // Ask for one row beyond the bound so "exactly at the bound" still succeeds.
        let room = (opts.max_scan_rows as u64 + 1).saturating_sub(c.scanned);
        let page = tx.scan(&plan.collection, after.as_deref(), room.min(1000) as usize)?;
        let Some(last) = page.last() else { break };
        after = Some(last.id.clone());
        let full_page = page.len() == 1000;
        for rec in page {
            if c.scanned + 1 > opts.max_scan_rows as u64 {
                return Err(Error::QuotaExhausted(format!(
                    "query would read more than {} records; narrow it, add a leading `limit`, or raise max_scan_rows",
                    opts.max_scan_rows
                )));
            }
            c.accept(to_row(rec))?;
            if plan.stop_after.is_some_and(|n| c.matched >= n) {
                return Ok(c);
            }
        }
        if !full_page {
            break;
        }
    }
    Ok(c)
}

/// Read through an index. `None` means the read would pass `max_scan_rows` index
/// entries: the caller then runs the scan, which gives the answer or the error the
/// query has without an index.
fn read_index<'p, T: Read + ?Sized>(
    tx: &T,
    plan: &'p Plan,
    ip: &IndexPlan,
    opts: &ExecOptions,
) -> Result<Option<Collector<'p>>> {
    let Some(index) = tx.open_index(&plan.collection, &ip.name)? else { return Ok(None) };
    let max = opts.max_scan_rows as u64;
    let mut c = Collector { plan, rows: Vec::new(), matched: 0, scanned: 0 };
    let mut entries = 0u64;
    // One page of index entries, counted against the bound.
    let mut page = |range: &IndexRange, after: Option<&[u8]>, want: u64| -> Result<Option<Vec<IndexEntry>>> {
        check_deadline(opts)?;
        let room = (max + 1).saturating_sub(entries).min(want);
        let got = tx.index_entries(&index, range, after, room as usize, false)?;
        entries += got.len() as u64;
        Ok((entries <= max).then_some(got))
    };
    let fetch = |id: &str| -> Result<Row> {
        match tx.get(&plan.collection, id)? {
            Some(rec) => Ok(to_row(rec)),
            None => Err(Error::corrupt(format!(
                "index {} of {} points at record {id:?}, which does not exist; check the index with verify",
                ip.name, plan.collection
            ))),
        }
    };

    if ip.counts_entries(plan) {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let Some(p) = page(&ip.range, after.as_deref(), 1000)? else { return Ok(None) };
            c.matched += p.len() as u64;
            match p.last() {
                Some(last) if p.len() == 1000 => after = Some(last.key.clone()),
                _ => return Ok(Some(c)),
            }
        }
    }

    if let Some((descending, n)) = ip.ordered {
        // Walk the distinct values in sort order. Inside one value the entries are in id
        // order, which is the tie-break `sort` uses in both directions.
        let mut range = ip.range.clone();
        while c.matched < n {
            check_deadline(opts)?;
            let peek = tx.index_entries(&index, &range, None, 1, descending)?;
            let Some(first) = peek.first() else { break };
            let value_key = first.value_key().to_vec();
            let group = range.only_value(&value_key);
            // Long strings share an entry prefix: those rows are ordered here instead.
            let mut unordered: Option<Vec<Row>> = first.is_truncated().then(Vec::new);
            let mut after: Option<Vec<u8>> = None;
            'group: loop {
                // Ask for no more entries than rows still wanted, so a small `limit` stays
                // inside a small read bound.
                let want = if unordered.is_some() { 256 } else { (n - c.matched).min(256) };
                let Some(p) = page(&group, after.as_deref(), want)? else { return Ok(None) };
                for e in &p {
                    let row = fetch(&e.id)?;
                    match &mut unordered {
                        Some(rows) => rows.push(row),
                        None => {
                            c.accept(row)?;
                            if c.matched >= n {
                                break 'group;
                            }
                        }
                    }
                }
                match p.last() {
                    Some(last) if p.len() as u64 == want => after = Some(last.key.clone()),
                    _ => break,
                }
            }
            for row in sort_rows(unordered.unwrap_or_default(), &ip.field, descending) {
                if c.matched >= n {
                    break;
                }
                c.accept(row)?;
            }
            range = if descending { range.below_value(&value_key) } else { range.above_value(&value_key) };
        }
        return Ok(Some(c));
    }

    // Filter only. The scan returns rows in id order, so this must too. Entries of one
    // value already are; a range of values is collected and put in id order first.
    let mut after: Option<Vec<u8>> = None;
    let mut ids: Vec<String> = Vec::new();
    loop {
        // With a `limit` on one value, ask for no more entries than rows still wanted.
        let want = match plan.stop_after {
            Some(n) if ip.range.is_single_value() => n.saturating_sub(c.matched).clamp(1, 1000),
            _ => 1000,
        };
        let Some(p) = page(&ip.range, after.as_deref(), want)? else { return Ok(None) };
        let more = p.len() as u64 == want;
        after = p.last().map(|e| e.key.clone());
        if ip.range.is_single_value() {
            for e in &p {
                c.accept(fetch(&e.id)?)?;
                if plan.stop_after.is_some_and(|n| c.matched >= n) {
                    return Ok(Some(c));
                }
            }
        } else {
            ids.extend(p.into_iter().map(|e| e.id));
        }
        if !more {
            break;
        }
    }
    ids.sort();
    for (i, id) in ids.iter().enumerate() {
        if i % 1000 == 0 {
            check_deadline(opts)?;
        }
        c.accept(fetch(id)?)?;
        if plan.stop_after.is_some_and(|n| c.matched >= n) {
            break;
        }
    }
    Ok(Some(c))
}

/// Execute a parsed query against a read or write transaction.
pub fn execute<T: Read + ?Sized>(tx: &T, query: &Query, params: &Params, opts: &ExecOptions) -> Result<Output> {
    execute_with(tx, query, params, opts, None)
}

fn no_search_index() -> Error {
    Error::invalid("`search` needs a search index; this query was run without one (see execute_with)")
}

/// Read the matches of a `search` stage. Each is read from `tx`; the source has already
/// checked it against the same transaction.
fn read_search<'p, T: Read + ?Sized>(
    tx: &T,
    plan: &'p Plan,
    text: &str,
    top: u64,
    opts: &ExecOptions,
    source: Option<&dyn SearchSource>,
) -> Result<(Collector<'p>, IndexLag)> {
    let source = source.ok_or_else(no_search_index)?;
    if top > opts.max_scan_rows as u64 {
        return Err(Error::QuotaExhausted(format!(
            "`search` would read {top} records, more than max_scan_rows ({}); lower the limit after it",
            opts.max_scan_rows
        )));
    }
    let mut c = Collector { plan, rows: Vec::new(), matched: 0, scanned: 0 };
    if top == 0 {
        return Ok((c, IndexLag::default()));
    }
    let found = source.search(&TxView(tx), &plan.collection, text, top as usize)?;
    for hit in found.hits.into_iter().take(top as usize) {
        check_deadline(opts)?;
        // The source checked this record in the same snapshot; a record missing here
        // would mean a source that does not keep that promise, so it is left out.
        let Some(rec) = tx.get(&plan.collection, &hit.id)? else { continue };
        let mut row = to_row(rec);
        row.fields.insert("_score".to_string(), Value::Float(hit.score));
        c.accept(row)?;
    }
    Ok((c, found.lag))
}

/// Like [`execute`], with a search index for the `search` stage.
pub fn execute_with<T: Read + ?Sized>(
    tx: &T,
    query: &Query,
    params: &Params,
    opts: &ExecOptions,
    search: Option<&dyn SearchSource>,
) -> Result<Output> {
    let mut plan = plan(query, params, opts)?;
    check_deadline(opts)?;
    choose_index(tx, &mut plan)?;
    let plan = &plan;

    let mut index_lag = None;
    let read = match &plan.access {
        Access::Search { text, top } => {
            let (c, lag) = read_search(tx, plan, text, *top, opts, search)?;
            index_lag = Some(lag);
            c
        }
        Access::Point(id) => {
            let mut c = Collector { plan, rows: Vec::new(), matched: 0, scanned: 0 };
            // An ID that could never be stored simply matches nothing.
            if driply_types::validate_id("record id", id).is_ok() {
                if let Some(rec) = tx.get(&plan.collection, id)? {
                    c.accept(to_row(rec))?;
                }
            }
            c
        }
        Access::Scan => read_scan(tx, plan, opts)?,
        Access::Index(ip) => match read_index(tx, plan, ip, opts)? {
            Some(c) => c,
            None => read_scan(tx, plan, opts)?,
        },
    };
    let Collector { mut rows, matched, scanned, .. } = read;

    let mut count = None;
    for op in &plan.rest {
        check_deadline(opts)?;
        match op {
            Op::Filter(p) => {
                let mut kept = Vec::with_capacity(rows.len());
                for row in rows {
                    if matches(&row, p)? {
                        kept.push(row);
                    }
                }
                rows = kept;
            }
            Op::Select(fields) => {
                for row in &mut rows {
                    row.fields.retain(|k, _| fields.iter().any(|f| f == k));
                }
            }
            Op::Sort { field: f, descending } => rows = sort_rows(rows, f, *descending),
            Op::Limit(n) => rows.truncate(usize::try_from(*n).unwrap_or(usize::MAX)),
            Op::Count => {
                count = Some(if plan.count_while_reading { matched } else { rows.len() as u64 });
                rows.clear();
            }
        }
    }
    Ok(Output { rows, count, scanned, index_lag })
}

/// Parse and execute in one step.
pub fn run<T: Read + ?Sized>(tx: &T, text: &str, params: &Params, opts: &ExecOptions) -> Result<Output> {
    execute(tx, &parse(text)?, params, opts)
}

/// Like [`run`], with a search index for the `search` stage.
pub fn run_with<T: Read + ?Sized>(
    tx: &T,
    text: &str,
    params: &Params,
    opts: &ExecOptions,
    search: Option<&dyn SearchSource>,
) -> Result<Output> {
    execute_with(tx, &parse(text)?, params, opts, search)
}

/// Remembers parsed queries by their text, so a query run many times is tokenized and
/// parsed once. Parameters are bound, and the access path (scan, point lookup or
/// index) is chosen, on every run: that choice depends on the parameter values and on
/// what the indexes hold at that moment, so it is not cached.
///
/// Holds at most `capacity` queries; when full it is emptied and starts again.
pub struct PlanCache {
    parsed: Mutex<HashMap<String, Arc<Query>>>,
    capacity: usize,
}

impl PlanCache {
    pub fn new(capacity: usize) -> PlanCache {
        PlanCache { parsed: Mutex::new(HashMap::new()), capacity: capacity.max(1) }
    }

    /// The parsed form of `text`, from the cache when it was parsed before. Text that
    /// does not parse is not remembered.
    pub fn parse(&self, text: &str) -> Result<Arc<Query>> {
        if let Some(q) = self.parsed.lock().ok().and_then(|m| m.get(text).cloned()) {
            return Ok(q);
        }
        let query = Arc::new(parse(text)?);
        if let Ok(mut m) = self.parsed.lock() {
            if m.len() >= self.capacity {
                m.clear();
            }
            m.insert(text.to_string(), query.clone());
        }
        Ok(query)
    }

    pub fn run<T: Read + ?Sized>(&self, tx: &T, text: &str, params: &Params, opts: &ExecOptions) -> Result<Output> {
        execute(tx, &*self.parse(text)?, params, opts)
    }

    /// Like [`PlanCache::run`], with a search index for the `search` stage.
    pub fn run_with<T: Read + ?Sized>(
        &self,
        tx: &T,
        text: &str,
        params: &Params,
        opts: &ExecOptions,
        search: Option<&dyn SearchSource>,
    ) -> Result<Output> {
        execute_with(tx, &*self.parse(text)?, params, opts, search)
    }

    pub fn len(&self) -> usize {
        self.parsed.lock().map(|m| m.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for PlanCache {
    fn default() -> Self {
        PlanCache::new(256)
    }
}

fn show(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Str(s) => format!("{s:?}"),
        other => other.type_name().into(),
    }
}

/// Describe how a query would run, without running it. The output is the actual
/// plan the executor uses plus a worst-case read bound.
pub fn explain<T: Read + ?Sized>(tx: &T, query: &Query, params: &Params, opts: &ExecOptions) -> Result<String> {
    explain_with(tx, query, params, opts, None)
}

/// Like [`explain`], with the search index the query would run with.
pub fn explain_with<T: Read + ?Sized>(
    tx: &T,
    query: &Query,
    params: &Params,
    opts: &ExecOptions,
    search: Option<&dyn SearchSource>,
) -> Result<String> {
    let mut plan = plan(query, params, opts)?;
    choose_index(tx, &mut plan)?;
    let exists = tx.collection_exists(&plan.collection)?;
    let mut out = String::new();
    let _ =
        writeln!(out, "source: {}{}", plan.collection, if exists { "" } else { " (no such collection: empty result)" });
    let _ = writeln!(out, "catalog version: {}", tx.catalog_version()?);
    let worst = match &plan.access {
        Access::Search { text, top } => {
            let source = search.ok_or_else(no_search_index)?;
            let _ = writeln!(out, "access: search {} for {text:?}", source.describe());
            let _ = writeln!(out, "  the best {top} matches, best first (ties by id), each with its score in _score");
            let _ = writeln!(
                out,
                "  each match is read again in this snapshot and dropped if it was deleted, changed since it was indexed, or is not readable by the caller"
            );
            if *top > opts.max_scan_rows as u64 {
                let _ = writeln!(out, "  refused: {top} is more than max_scan_rows ({})", opts.max_scan_rows);
            }
            *top
        }
        Access::Point(id) => {
            let _ = writeln!(out, "access: point lookup id == {id:?}");
            1
        }
        Access::Scan => {
            let _ = writeln!(out, "access: ordered scan by id, bounded at {} records", opts.max_scan_rows);
            opts.max_scan_rows as u64
        }
        Access::Index(ip) => {
            let _ = writeln!(
                out,
                "access: index {} on field {}, bounded at {} index entries",
                ip.name, ip.field, opts.max_scan_rows
            );
            for &i in &ip.covered {
                let p = &plan.pushed[i];
                let _ = writeln!(out, "  index range from: filter {} {} {}", p.field, p.op.symbol(), show(&p.rhs));
            }
            if ip.covered.is_empty() {
                let _ = writeln!(out, "  index range: the whole index");
            }
            let _ = if ip.counts_entries(&plan) {
                writeln!(out, "  count index entries; no record is read")
            } else if let Some((descending, n)) = ip.ordered {
                writeln!(
                    out,
                    "  read records in index order ({}), stop after {n} matching records",
                    if descending { "desc" } else { "asc" }
                )
            } else if ip.range.is_single_value() {
                writeln!(out, "  read the matching records, which the index lists in id order")
            } else {
                writeln!(out, "  collect matching ids from the index, then read those records in id order")
            };
            let _ = writeln!(out, "  if the bound is passed, run the ordered scan by id instead");
            if ip.counts_entries(&plan) {
                0
            } else {
                opts.max_scan_rows as u64
            }
        }
    };
    for note in &plan.notes {
        let _ = writeln!(out, "note: {note}");
    }
    for p in &plan.pushed {
        let _ = writeln!(out, "  while reading: filter {} {} {}", p.field, p.op.symbol(), show(&p.rhs));
    }
    if let Some(n) = plan.stop_after {
        let _ = writeln!(out, "  stop reading after {n} matching records");
    }
    if plan.count_while_reading {
        let _ = writeln!(out, "  count matches without materializing rows");
    }
    for op in &plan.rest {
        let _ = match op {
            Op::Filter(p) => writeln!(out, "then: filter {} {} {}", p.field, p.op.symbol(), show(&p.rhs)),
            Op::Select(f) => writeln!(out, "then: select {}", f.join(", ")),
            Op::Sort { field, descending } => {
                writeln!(out, "then: sort {field} {} (ties by id)", if *descending { "desc" } else { "asc" })
            }
            Op::Limit(n) => writeln!(out, "then: limit {n}"),
            Op::Count => writeln!(out, "then: count"),
        };
    }
    let bounded = if !exists { 0 } else { worst };
    let _ = writeln!(out, "estimated cost: at most {bounded} record reads");
    Ok(out)
}

#[cfg(test)]
mod tests;
