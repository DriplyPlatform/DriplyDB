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
//! * `as_of $position` must be the first stage (ADR 0015). It runs the rest of the query
//!   on the database as it was at a change-feed position (see [`position_text`]). That
//!   works when the position is the newest commit, when a [`Snapshot`] taken at that
//!   position is passed in [`QueryContext::snapshots`], or when the change feed shows
//!   that no record of the collection changed since. Otherwise it is refused: the feed
//!   keeps which records changed, not their old values (ADR 0011).
//! * The access path (scan, point lookup, index) is chosen by estimated cost from index
//!   statistics, but only among plans whose answer is certain to equal the scan's
//!   (ADR 0006, ADR 0015). [`explain`] shows the candidates, their estimates and why
//!   one was chosen.

#![forbid(unsafe_code)]

pub mod adaptive;
mod asof;
mod parser;
mod planner;

pub use asof::{parse_position, position_text, AsOfAnswer};
pub use parser::parse;

use driply_core::{IndexEntry, IndexRange, IndexRead, NameCache, Read, Record, Snapshot};
use driply_storage::KvRead;
use driply_types::{Error, Result, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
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
    /// How the records were read, in a few words: `scan`, `point`, `search`,
    /// `index NAME`, `index NAME (count)`, `index NAME (sorted)`, or `scan (index NAME
    /// passed the bound)`.
    pub access: String,
    /// The access path came from a [`PlanCache`] instead of being chosen again.
    pub plan_cached: bool,
    /// For an `as_of` query: how the past state was reached.
    pub as_of: Option<AsOfAnswer>,
}

/// What a query may use besides its transaction. All optional.
#[derive(Clone, Copy, Default)]
pub struct QueryContext<'a> {
    /// The search index for a `search` stage.
    pub search: Option<&'a dyn SearchSource>,
    /// Snapshots an `as_of` stage may read from: one whose change-feed head is the
    /// asked position answers the query.
    pub snapshots: &'a [Snapshot],
    /// Where to record the query's shape, latency and reads (DRIP-015).
    pub workload: Option<&'a adaptive::Workload>,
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

/// `sort field | limit n` right after the filters, read in index order.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Ordered {
    /// Position of the sort field in the index. Every field before it is fixed by an
    /// equality filter.
    pos: usize,
    descending: bool,
    n: u64,
}

#[derive(Debug, Clone, PartialEq)]
struct IndexPlan {
    name: String,
    fields: Vec<String>,
    /// The part of the index the covered filters select.
    range: IndexRange,
    /// Positions in `pushed` of the filters the range stands for.
    covered: Vec<usize>,
    /// Read in index order (descending when the flag is set) and stop after `n` matches.
    ordered: Option<Ordered>,
    /// Estimated entries in `range` (NaN: not estimated, the path came from the cache).
    estimate: f64,
    /// `estimate` is an exact count, not an estimate.
    counted: bool,
    /// Estimated cost in record reads.
    cost: f64,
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
    /// The `as_of` position, if the query has one.
    as_of: Option<driply_core::FeedPosition>,
    /// The candidates the planner weighed and the outcome, for `explain`.
    choice: Vec<String>,
    /// The access path came from the plan cache.
    cached: bool,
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
    let mut as_of = None;
    for (i, stage) in query.stages.iter().enumerate() {
        if let Stage::AsOf(param) = stage {
            if i != 0 {
                return Err(Error::invalid(format!("`as_of` must be the first stage, not stage {}", i + 1)));
            }
            match bind(param, params)? {
                Value::Str(text) => as_of = Some(parse_position(&text)?),
                other => {
                    return Err(Error::invalid(format!(
                        "`as_of` takes a change-feed position (a string), not {}",
                        other.type_name()
                    )))
                }
            }
            continue;
        }
        if let Stage::Search(param) = stage {
            let first = if as_of.is_some() { 1 } else { 0 };
            if i != first {
                return Err(Error::invalid(format!(
                    "`search` must be the first stage (after `as_of`, if any), not stage {}",
                    i + 1
                )));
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
            Stage::Search(_) | Stage::AsOf(_) => unreachable!("handled above"),
        });
    }
    let base = Plan {
        collection: query.collection.clone(),
        access: Access::Scan,
        pushed: Vec::new(),
        stop_after: None,
        count_while_reading: false,
        rest: Vec::new(),
        notes: Vec::new(),
        as_of,
        choice: Vec::new(),
        cached: false,
    };
    if let Some(text) = search {
        // Every later stage works on the matches, in the order written.
        let top = match ops.first() {
            Some(Op::Limit(n)) => *n,
            _ => DEFAULT_SEARCH_TOP,
        };
        return Ok(Plan { access: Access::Search { text, top }, rest: ops, ..base });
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
    Ok(Plan { access, pushed, stop_after, count_while_reading, rest, ..base })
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

    if let Some(Ordered { pos, descending, n }) = ip.ordered {
        // Walk the distinct values of the sort field in sort order (the fields before it
        // are fixed). Inside one value of the index's last field the entries are in id
        // order, which is the tie-break `sort` uses in both directions. When fields follow
        // the sort field, a group is ordered by them instead, so its ids are sorted here.
        let ids_in_order = pos + 1 == ip.fields.len();
        let mut range = ip.range.clone();
        while c.matched < n {
            check_deadline(opts)?;
            let peek = tx.index_entries(&index, &range, None, 1, descending)?;
            let Some(first) = peek.first() else { break };
            let group_key = first.group_key(pos + 1).to_vec();
            let group = range.only_value(&group_key);
            // Long strings share an entry prefix: those rows are ordered here instead.
            let truncated = first.is_truncated_at(pos);
            let streaming = ids_in_order && !truncated;
            let mut collected: Vec<String> = Vec::new();
            let mut after: Option<Vec<u8>> = None;
            'group: loop {
                // Ask for no more entries than rows still wanted, so a small `limit` stays
                // inside a small read bound.
                let want = if streaming { (n - c.matched).min(256) } else { 256 };
                let Some(p) = page(&group, after.as_deref(), want)? else { return Ok(None) };
                for e in &p {
                    if streaming {
                        c.accept(fetch(&e.id)?)?;
                        if c.matched >= n {
                            break 'group;
                        }
                    } else {
                        collected.push(e.id.clone());
                    }
                }
                match p.last() {
                    Some(last) if p.len() as u64 == want => after = Some(last.key.clone()),
                    _ => break,
                }
            }
            if truncated {
                let mut rows = Vec::with_capacity(collected.len());
                for id in &collected {
                    rows.push(fetch(id)?);
                }
                for row in sort_rows(rows, &ip.fields[pos], descending) {
                    if c.matched >= n {
                        break;
                    }
                    c.accept(row)?;
                }
            } else {
                collected.sort();
                for id in &collected {
                    if c.matched >= n {
                        break;
                    }
                    c.accept(fetch(id)?)?;
                }
            }
            range = if descending { range.below_value(&group_key) } else { range.above_value(&group_key) };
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
    execute_ctx(tx, query, params, opts, &QueryContext::default())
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
    execute_ctx(tx, query, params, opts, &QueryContext { search, ..Default::default() })
}

/// Like [`execute`], with everything a query may use besides its transaction: a search
/// index, snapshots for `as_of`, and a workload recorder.
pub fn execute_ctx<T: Read + ?Sized>(
    tx: &T,
    query: &Query,
    params: &Params,
    opts: &ExecOptions,
    ctx: &QueryContext<'_>,
) -> Result<Output> {
    run_query(tx, query, params, opts, ctx, None)
}

fn run_query<T: Read + ?Sized>(
    tx: &T,
    query: &Query,
    params: &Params,
    opts: &ExecOptions,
    ctx: &QueryContext<'_>,
    cache: Option<(&PlanCache, String)>,
) -> Result<Output> {
    let started = Instant::now();
    let result = (|| {
        let plan = plan(query, params, opts)?;
        check_deadline(opts)?;
        match plan.as_of {
            None => run_plan(tx, plan, opts, ctx, cache.as_ref(), None),
            Some(position) => match asof::resolve(tx, &position, &plan.collection, ctx.snapshots, opts)? {
                (None, answer) => run_plan(tx, plan, opts, ctx, cache.as_ref(), Some(answer)),
                (Some(snapshot), answer) => run_plan(snapshot, plan, opts, ctx, cache.as_ref(), Some(answer)),
            },
        }
    })();
    if let Some(w) = ctx.workload {
        w.record(query, &result, started.elapsed());
    }
    result
}

fn run_plan<T: Read + ?Sized>(
    tx: &T,
    mut plan: Plan,
    opts: &ExecOptions,
    ctx: &QueryContext<'_>,
    cache: Option<&(&PlanCache, String)>,
    as_of: Option<AsOfAnswer>,
) -> Result<Output> {
    planner::choose(tx, &mut plan, opts, cache)?;
    let plan = &plan;

    let mut index_lag = None;
    let mut access = String::new();
    let read = match &plan.access {
        Access::Search { text, top } => {
            let (c, lag) = read_search(tx, plan, text, *top, opts, ctx.search)?;
            index_lag = Some(lag);
            access.push_str("search");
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
            access.push_str("point");
            c
        }
        Access::Scan => {
            access.push_str("scan");
            read_scan(tx, plan, opts)?
        }
        Access::Index(ip) => match read_index(tx, plan, ip, opts)? {
            Some(c) => {
                access = format!("index {}", ip.name);
                if ip.counts_entries(plan) {
                    access.push_str(" (count)");
                } else if ip.ordered.is_some() {
                    access.push_str(" (sorted)");
                }
                c
            }
            None => {
                access = format!("scan (index {} passed the bound)", ip.name);
                read_scan(tx, plan, opts)?
            }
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
    Ok(Output { rows, count, scanned, index_lag, access, plan_cached: plan.cached, as_of })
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
/// parsed once, and remembers the access path chosen for each text and parameter types
/// (ADR 0015).
///
/// A remembered path is reused only while the ready indexes of the collection are the
/// same (names and fields), no index was analysed again, and the number of records
/// differs by at most a quarter from when it was chosen; otherwise it is chosen again.
/// Reusing a path skips the cost estimates, never the checks that make an index read
/// give the scan's answer: those run on every execution, with the parameter values of
/// that execution.
///
/// Holds at most `capacity` queries and as many paths; when full it is emptied and
/// starts again.
pub struct PlanCache {
    parsed: Mutex<HashMap<String, Arc<Query>>>,
    paths: Mutex<HashMap<String, planner::CachedPath>>,
    capacity: usize,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl PlanCache {
    pub fn new(capacity: usize) -> PlanCache {
        PlanCache {
            parsed: Mutex::new(HashMap::new()),
            paths: Mutex::new(HashMap::new()),
            capacity: capacity.max(1),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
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
        self.run_ctx(tx, text, params, opts, &QueryContext::default())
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
        self.run_ctx(tx, text, params, opts, &QueryContext { search, ..Default::default() })
    }

    /// Like [`PlanCache::run`], with a [`QueryContext`].
    pub fn run_ctx<T: Read + ?Sized>(
        &self,
        tx: &T,
        text: &str,
        params: &Params,
        opts: &ExecOptions,
        ctx: &QueryContext<'_>,
    ) -> Result<Output> {
        let query = self.parse(text)?;
        run_query(tx, &query, params, opts, ctx, Some((self, planner::cache_key(text, params))))
    }

    /// Queries remembered.
    pub fn len(&self) -> usize {
        self.parsed.lock().map(|m| m.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Access paths remembered.
    pub fn paths(&self) -> usize {
        self.paths.lock().map(|m| m.len()).unwrap_or(0)
    }

    /// How often a remembered path was reused, and how often one had to be chosen.
    pub fn path_hits(&self) -> (u64, u64) {
        (self.hits.load(AtomicOrdering::Relaxed), self.misses.load(AtomicOrdering::Relaxed))
    }

    /// Forget every access path (parsed queries stay).
    pub fn clear_paths(&self) {
        if let Ok(mut m) = self.paths.lock() {
            m.clear();
        }
    }

    fn path(&self, key: &str) -> Option<planner::CachedPath> {
        self.paths.lock().ok().and_then(|m| m.get(key).cloned())
    }

    fn remember_path(&self, key: &str, path: planner::CachedPath) {
        if let Ok(mut m) = self.paths.lock() {
            if m.len() >= self.capacity && !m.contains_key(key) {
                m.clear();
            }
            m.insert(key.to_string(), path);
        }
    }

    fn count(&self, hit: bool) {
        let counter = if hit { &self.hits } else { &self.misses };
        counter.fetch_add(1, AtomicOrdering::Relaxed);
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

/// Describe how a query would run, without running it: the plan the executor uses, the
/// candidates the planner weighed with their estimates, and a worst-case read bound.
pub fn explain<T: Read + ?Sized>(tx: &T, query: &Query, params: &Params, opts: &ExecOptions) -> Result<String> {
    explain_ctx(tx, query, params, opts, &QueryContext::default())
}

/// Like [`explain`], with the search index the query would run with.
pub fn explain_with<T: Read + ?Sized>(
    tx: &T,
    query: &Query,
    params: &Params,
    opts: &ExecOptions,
    search: Option<&dyn SearchSource>,
) -> Result<String> {
    explain_ctx(tx, query, params, opts, &QueryContext { search, ..Default::default() })
}

/// Like [`explain`], with a [`QueryContext`] (search index, snapshots for `as_of`).
pub fn explain_ctx<T: Read + ?Sized>(
    tx: &T,
    query: &Query,
    params: &Params,
    opts: &ExecOptions,
    ctx: &QueryContext<'_>,
) -> Result<String> {
    let plan = plan(query, params, opts)?;
    match plan.as_of {
        None => explain_plan(tx, plan, opts, ctx, None),
        Some(position) => match asof::resolve(tx, &position, &plan.collection, ctx.snapshots, opts)? {
            (None, answer) => explain_plan(tx, plan, opts, ctx, Some(answer)),
            (Some(snapshot), answer) => explain_plan(snapshot, plan, opts, ctx, Some(answer)),
        },
    }
}

fn explain_plan<T: Read + ?Sized>(
    tx: &T,
    mut plan: Plan,
    opts: &ExecOptions,
    ctx: &QueryContext<'_>,
    as_of: Option<AsOfAnswer>,
) -> Result<String> {
    planner::choose(tx, &mut plan, opts, None)?;
    let exists = tx.collection_exists(&plan.collection)?;
    let mut out = String::new();
    let _ =
        writeln!(out, "source: {}{}", plan.collection, if exists { "" } else { " (no such collection: empty result)" });
    if let Some(answer) = &as_of {
        let _ = writeln!(out, "as_of: {}", answer.describe());
    }
    let _ = writeln!(out, "catalog version: {}", tx.catalog_version()?);
    let worst = match &plan.access {
        Access::Search { text, top } => {
            let source = ctx.search.ok_or_else(no_search_index)?;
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
            let on = if ip.fields.len() == 1 {
                format!("field {}", ip.fields[0])
            } else {
                format!("fields {}", ip.fields.join(", "))
            };
            let _ = writeln!(out, "access: index {} on {on}, bounded at {} index entries", ip.name, opts.max_scan_rows);
            for &i in &ip.covered {
                let p = &plan.pushed[i];
                let _ = writeln!(out, "  index range from: filter {} {} {}", p.field, p.op.symbol(), show(&p.rhs));
            }
            if ip.covered.is_empty() {
                let _ = writeln!(out, "  index range: the whole index");
            }
            let _ = if ip.counts_entries(&plan) {
                writeln!(out, "  count index entries; no record is read")
            } else if let Some(o) = ip.ordered {
                writeln!(
                    out,
                    "  read records in index order ({}), stop after {} matching records",
                    if o.descending { "desc" } else { "asc" },
                    o.n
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
    for line in &plan.choice {
        let _ = writeln!(out, "plan choice: {line}");
    }
    let bounded = if !exists { 0 } else { worst };
    let _ = writeln!(out, "estimated cost: at most {bounded} record reads");
    Ok(out)
}

#[cfg(test)]
mod tests;
