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
//! * `search` and `as_of` parse but are gated extensions, refused at planning.

#![forbid(unsafe_code)]

mod parser;

pub use parser::parse;

use driply_core::{Read, Record};
use driply_types::{Error, Result, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;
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
    for (i, stage) in query.stages.iter().enumerate() {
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
            Stage::Search(_) => {
                return Err(Error::invalid("`search` is a gated extension and is not enabled in this build"))
            }
            Stage::AsOf(_) => {
                return Err(Error::invalid("`as_of` is a gated extension and is not enabled in this build"))
            }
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
    Ok(Plan { collection: query.collection.clone(), access, pushed, stop_after, count_while_reading, rest })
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

/// Execute a parsed query against a read or write transaction.
pub fn execute<T: Read + ?Sized>(tx: &T, query: &Query, params: &Params, opts: &ExecOptions) -> Result<Output> {
    let plan = plan(query, params, opts)?;
    check_deadline(opts)?;
    let mut rows: Vec<Row> = Vec::new();
    let (mut scanned, mut matched) = (0u64, 0u64);

    let mut accept = |row: Row, rows: &mut Vec<Row>| -> Result<bool> {
        for p in &plan.pushed {
            if !matches(&row, p)? {
                return Ok(false);
            }
        }
        matched += 1;
        if !plan.count_while_reading {
            rows.push(row);
        }
        Ok(plan.stop_after.is_some_and(|n| matched >= n))
    };

    match &plan.access {
        Access::Point(id) => {
            // An ID that could never be stored simply matches nothing.
            if driply_types::validate_id("record id", id).is_ok() {
                if let Some(rec) = tx.get(&plan.collection, id)? {
                    scanned = 1;
                    accept(to_row(rec), &mut rows)?;
                }
            }
        }
        Access::Scan if plan.stop_after == Some(0) => {}
        Access::Scan => {
            let mut after: Option<String> = None;
            'scan: loop {
                check_deadline(opts)?;
                // Ask for one row beyond the bound so "exactly at the bound" still succeeds.
                let room = (opts.max_scan_rows as u64 + 1).saturating_sub(scanned);
                let page = tx.scan(&plan.collection, after.as_deref(), room.min(1000) as usize)?;
                let Some(last) = page.last() else { break };
                after = Some(last.id.clone());
                let full_page = page.len() == 1000;
                for rec in page {
                    scanned += 1;
                    if scanned > opts.max_scan_rows as u64 {
                        return Err(Error::QuotaExhausted(format!(
                            "query would read more than {} records; narrow it, add a leading `limit`, or raise max_scan_rows",
                            opts.max_scan_rows
                        )));
                    }
                    if accept(to_row(rec), &mut rows)? {
                        break 'scan;
                    }
                }
                if !full_page {
                    break;
                }
            }
        }
    }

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
            Op::Sort { field: f, descending } => {
                let mut keyed: Vec<(Option<Value>, Row)> = rows.into_iter().map(|r| (field(&r, f), r)).collect();
                keyed.sort_by(|(ka, ra), (kb, rb)| {
                    let primary = sort_cmp(ka, kb);
                    let primary = if *descending { primary.reverse() } else { primary };
                    primary.then_with(|| ra.id.cmp(&rb.id))
                });
                rows = keyed.into_iter().map(|(_, r)| r).collect();
            }
            Op::Limit(n) => rows.truncate(usize::try_from(*n).unwrap_or(usize::MAX)),
            Op::Count => {
                count = Some(if plan.count_while_reading { matched } else { rows.len() as u64 });
                rows.clear();
            }
        }
    }
    Ok(Output { rows, count, scanned })
}

/// Parse and execute in one step.
pub fn run<T: Read + ?Sized>(tx: &T, text: &str, params: &Params, opts: &ExecOptions) -> Result<Output> {
    execute(tx, &parse(text)?, params, opts)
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
    let plan = plan(query, params, opts)?;
    let exists = tx.collection_exists(&plan.collection)?;
    let mut out = String::new();
    let _ =
        writeln!(out, "source: {}{}", plan.collection, if exists { "" } else { " (no such collection: empty result)" });
    let _ = writeln!(out, "catalog version: {}", tx.catalog_version()?);
    let worst = match &plan.access {
        Access::Point(id) => {
            let _ = writeln!(out, "access: point lookup id == {id:?}");
            1
        }
        Access::Scan => {
            let _ = writeln!(out, "access: ordered scan by id, bounded at {} records", opts.max_scan_rows);
            opts.max_scan_rows as u64
        }
    };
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
