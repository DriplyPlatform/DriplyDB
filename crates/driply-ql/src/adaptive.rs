//! Adaptive optimization (DRIP-015, ADR 0015).
//!
//! Three parts, none of which changes the database or its settings on its own:
//!
//! 1. [`Workload`] collects bounded local statistics about the queries that ran through
//!    it ([`crate::QueryContext::workload`]): per query *shape* (the query text with every
//!    value replaced by `?`), how often it ran, its latencies, how many records it read
//!    and returned, and whether it was answered by the scan or an index. Nothing leaves
//!    the process, and no value is kept, only field names.
//! 2. [`Workload::recommend`] turns them into [`Recommendation`]s: indexes (single or
//!    compound) for shapes that keep scanning many records for few results, and a page
//!    cache size (`Options::cache_bytes`) when the database file is larger than the cache.
//! 3. [`apply`] carries out one recommendation the caller chose, records it in a journal
//!    stored in the database (agent checkpoint [`TUNING_AGENT`]), and [`rollback`] undoes
//!    it. [`apply_checked`] does it with an acceptance gate: replay a workload before and
//!    after, and roll back when p99 latency, errors or the extra bytes regress.
//!
//! A cache size cannot change while the database is open. Applying one records it;
//! the caller reads it with [`tuned_cache_bytes`] when it next opens the database.

use crate::{Output, Query, Stage};
use driply_core::{Db, IndexOptions, IndexRead, StateRead, Value, MAX_INDEXES_PER_COLLECTION, MAX_INDEX_FIELDS};
use driply_types::{validate_name, Error, Result};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

/// Most query shapes a [`Workload`] keeps; past it, new shapes are counted as dropped.
pub const MAX_SHAPES: usize = 512;
/// Latencies kept per shape (the most recent ones) for percentiles.
pub const LATENCY_SAMPLES: usize = 256;
/// The agent name under which the tuning journal is stored (an agent checkpoint).
pub const TUNING_AGENT: &str = "driply.tuning";

/// What one query shape did.
#[derive(Debug, Clone, PartialEq)]
pub struct ShapeStats {
    /// The query with values replaced by `?`, e.g. `from people | filter age >= ? | limit ?`.
    pub shape: String,
    pub collection: String,
    pub runs: u64,
    pub errors: u64,
    /// Sum of latencies of successful runs.
    pub total_micros: u64,
    pub max_micros: u64,
    /// Records read, over all successful runs.
    pub scanned: u64,
    /// Rows returned (or counted), over all successful runs.
    pub returned: u64,
    /// Successful runs answered by the ordered scan, and by an index.
    pub scans: u64,
    pub index_reads: u64,
    latencies: VecDeque<u64>,
    /// Leading equality filters, other leading filters, and a `sort f | limit` after them.
    equal: Vec<String>,
    ranged: Vec<String>,
    sort: Option<String>,
}

impl ShapeStats {
    fn ok_runs(&self) -> u64 {
        self.runs - self.errors
    }

    /// The `q`-quantile (0..=1) of the recent latencies, in microseconds.
    pub fn quantile_micros(&self, q: f64) -> u64 {
        if self.latencies.is_empty() {
            return 0;
        }
        let mut v: Vec<u64> = self.latencies.iter().copied().collect();
        v.sort_unstable();
        let i = ((v.len() as f64 - 1.0) * q.clamp(0.0, 1.0)).round() as usize;
        v[i]
    }

    pub fn p50_micros(&self) -> u64 {
        self.quantile_micros(0.5)
    }

    pub fn p99_micros(&self) -> u64 {
        self.quantile_micros(0.99)
    }

    /// Records read per successful run.
    pub fn scanned_per_run(&self) -> f64 {
        self.scanned as f64 / self.ok_runs().max(1) as f64
    }
}

/// Bounded statistics of the queries run with it. Thread-safe; share one per database.
#[derive(Default)]
pub struct Workload {
    shapes: Mutex<BTreeMap<String, ShapeStats>>,
    dropped: Mutex<u64>,
}

/// The shape of a query: its text with every value replaced by `?`.
pub fn shape_of(query: &Query) -> String {
    let mut s = format!("from {}", query.collection);
    for stage in &query.stages {
        s.push_str(" | ");
        match stage {
            Stage::Filter(e) => s.push_str(&format!("filter {} {} ?", e.field, e.op.symbol())),
            Stage::Select(fields) => s.push_str(&format!("select {}", fields.join(", "))),
            Stage::Sort { field, descending } => {
                s.push_str(&format!("sort {field}{}", if *descending { " desc" } else { "" }))
            }
            Stage::Limit(_) => s.push_str("limit ?"),
            Stage::Count => s.push_str("count"),
            Stage::Search(_) => s.push_str("search ?"),
            Stage::AsOf(_) => s.push_str("as_of ?"),
        }
    }
    s
}

/// The fields an index for this query would cover: leading equality filters, other
/// leading filters, and `sort f | limit` right after them.
fn fields_of(query: &Query) -> (Vec<String>, Vec<String>, Option<String>) {
    let (mut equal, mut ranged) = (Vec::new(), Vec::new());
    let mut stages = query.stages.iter().skip_while(|s| matches!(s, Stage::AsOf(_))).peekable();
    while let Some(Stage::Filter(e)) = stages.peek() {
        if !matches!(e.field.as_str(), "id" | "_version") {
            let list = if e.op == crate::Cmp::Eq { &mut equal } else { &mut ranged };
            if !list.contains(&e.field) {
                list.push(e.field.clone());
            }
        }
        stages.next();
    }
    let sort = match (stages.next(), stages.next()) {
        (Some(Stage::Sort { field, .. }), Some(Stage::Limit(_))) => Some(field.clone()),
        _ => None,
    };
    (equal, ranged, sort)
}

impl Workload {
    pub fn new() -> Workload {
        Workload::default()
    }

    pub(crate) fn record(&self, query: &Query, result: &Result<Output>, elapsed: Duration) {
        let shape = shape_of(query);
        let Ok(mut shapes) = self.shapes.lock() else { return };
        if !shapes.contains_key(&shape) && shapes.len() >= MAX_SHAPES {
            drop(shapes);
            if let Ok(mut d) = self.dropped.lock() {
                *d += 1;
            }
            return;
        }
        let s = shapes.entry(shape.clone()).or_insert_with(|| {
            let (equal, ranged, sort) = fields_of(query);
            ShapeStats {
                shape,
                collection: query.collection.clone(),
                runs: 0,
                errors: 0,
                total_micros: 0,
                max_micros: 0,
                scanned: 0,
                returned: 0,
                scans: 0,
                index_reads: 0,
                latencies: VecDeque::new(),
                equal,
                ranged,
                sort,
            }
        });
        s.runs += 1;
        match result {
            Err(_) => s.errors += 1,
            Ok(out) => {
                let micros = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
                s.total_micros = s.total_micros.saturating_add(micros);
                s.max_micros = s.max_micros.max(micros);
                if s.latencies.len() == LATENCY_SAMPLES {
                    s.latencies.pop_front();
                }
                s.latencies.push_back(micros);
                s.scanned += out.scanned;
                s.returned += out.count.unwrap_or(out.rows.len() as u64);
                if out.access.starts_with("scan") {
                    s.scans += 1;
                } else if out.access.starts_with("index") {
                    s.index_reads += 1;
                }
            }
        }
    }

    /// Every shape seen, most records read first.
    pub fn shapes(&self) -> Vec<ShapeStats> {
        let mut v: Vec<ShapeStats> = self.shapes.lock().map(|m| m.values().cloned().collect()).unwrap_or_default();
        v.sort_by(|a, b| b.scanned.cmp(&a.scanned).then_with(|| a.shape.cmp(&b.shape)));
        v
    }

    /// Queries not recorded because [`MAX_SHAPES`] shapes were already kept.
    pub fn dropped(&self) -> u64 {
        self.dropped.lock().map(|d| *d).unwrap_or(0)
    }

    pub fn reset(&self) {
        if let Ok(mut m) = self.shapes.lock() {
            m.clear();
        }
        if let Ok(mut d) = self.dropped.lock() {
            *d = 0;
        }
    }

    /// Recommendations from what was recorded, for `db`. Reads the database's index list
    /// and size; changes nothing.
    pub fn recommend(&self, db: &Db, opts: &RecommendOptions) -> Result<Vec<Recommendation>> {
        let info = db.info()?;
        let mut out = Vec::new();

        // Indexes: shapes that mostly scan, and read many records per row they return.
        // (collection, fields) -> (scanning runs, records read, shapes)
        type Wanted = BTreeMap<(String, Vec<String>), (u64, u64, Vec<String>)>;
        let mut wanted: Wanted = BTreeMap::new();
        for s in self.shapes() {
            let ok = s.ok_runs();
            if ok < opts.min_runs || s.scans * 2 < ok {
                continue;
            }
            let returned = s.returned as f64 / ok as f64;
            if s.scanned_per_run() < opts.min_reads_per_row * (returned + 1.0) {
                continue;
            }
            let mut fields = s.equal.clone();
            match &s.sort {
                Some(f) if !fields.contains(f) => fields.push(f.clone()),
                Some(_) => {}
                None => {
                    if let Some(f) = s.ranged.iter().find(|f| !fields.contains(f)) {
                        fields.push(f.clone());
                    }
                }
            }
            fields.truncate(MAX_INDEX_FIELDS);
            if fields.is_empty() {
                continue;
            }
            let e = wanted.entry((s.collection.clone(), fields)).or_default();
            e.0 += ok;
            e.1 += s.scanned;
            e.2.push(s.shape.clone());
        }
        let mut index_recs = Vec::new();
        for ((collection, fields), (runs, scanned, shapes)) in wanted {
            let existing = db.indexes(&collection)?;
            // An index whose leading fields are these already serves the same queries.
            if existing.iter().any(|i| i.fields.len() >= fields.len() && i.fields[..fields.len()] == fields[..]) {
                continue;
            }
            if existing.len() >= MAX_INDEXES_PER_COLLECTION {
                continue;
            }
            let name = index_name(&fields, &existing.iter().map(|i| i.name.clone()).collect::<Vec<_>>());
            let reveals_values = info.encrypted;
            index_recs.push((
                scanned,
                Recommendation::CreateIndex {
                    reason: format!(
                        "{} queries of {} shape(s) read {:.0} records each on average, mostly by scanning{}",
                        runs,
                        shapes.len(),
                        scanned as f64 / runs.max(1) as f64,
                        if reveals_values {
                            "; the database is encrypted, and the index would store these fields' values \
                             unencrypted (threat model T34): applying needs reveal_values_in_encrypted_file"
                        } else {
                            ""
                        }
                    ),
                    collection,
                    name,
                    fields,
                    shapes,
                    runs,
                    records_read: scanned,
                    reveals_values,
                },
            ));
        }
        index_recs.sort_by_key(|r| std::cmp::Reverse(r.0));
        out.extend(index_recs.into_iter().map(|(_, r)| r));

        // Cache: about the size of the file, within the memory budget.
        let total_runs: u64 = self.shapes().iter().map(ShapeStats::ok_runs).sum();
        if total_runs >= opts.min_runs && info.backend != "lmdb" {
            let budget = opts.memory_budget_bytes.unwrap_or(DEFAULT_CACHE_CEILING);
            let want = (info.disk_bytes + info.disk_bytes / 8).max(MIN_CACHE).next_power_of_two().min(budget);
            let want = usize::try_from(want).unwrap_or(usize::MAX);
            if want > opts.current_cache_bytes {
                out.push(Recommendation::SetCacheBytes {
                    from: opts.current_cache_bytes,
                    to: want,
                    reason: format!(
                        "the file is {} bytes and the page cache {} bytes, so reads that miss it go to disk; at 10M \
                         records a 1 GiB redb cache cut the p50 of a read in an open snapshot from 81.5 to 13.6 µs \
                         (docs/bench/10m-128b*.txt). Capped at {}{}",
                        info.disk_bytes,
                        opts.current_cache_bytes,
                        budget,
                        if opts.memory_budget_bytes.is_none() {
                            " (no memory budget was given; set RecommendOptions::memory_budget_bytes)"
                        } else {
                            " (the memory budget)"
                        }
                    ),
                });
            }
        }
        Ok(out)
    }
}

const MIN_CACHE: u64 = 32 * 1024 * 1024;
/// Largest cache recommended when the caller gives no memory budget.
pub const DEFAULT_CACHE_CEILING: u64 = 256 * 1024 * 1024;

fn index_name(fields: &[String], taken: &[String]) -> String {
    let mut base: String = format!("auto_{}", fields.join("_"))
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .take(48)
        .collect();
    if validate_name("index", &base).is_err() {
        base = "auto_index".into();
    }
    let mut name = base.clone();
    let mut n = 2;
    while taken.contains(&name) {
        name = format!("{base}_{n}");
        n += 1;
    }
    name
}

/// Thresholds for [`Workload::recommend`].
#[derive(Debug, Clone)]
pub struct RecommendOptions {
    /// A shape must have run successfully at least this often to count.
    pub min_runs: u64,
    /// Recommend an index when a shape reads more than this many records per row it
    /// returns (plus one).
    pub min_reads_per_row: f64,
    /// The `Options::cache_bytes` the database is open with.
    pub current_cache_bytes: usize,
    /// Most memory the page cache may take. Without it, at most [`DEFAULT_CACHE_CEILING`].
    pub memory_budget_bytes: Option<u64>,
}

impl Default for RecommendOptions {
    fn default() -> Self {
        RecommendOptions {
            min_runs: 20,
            min_reads_per_row: 10.0,
            current_cache_bytes: driply_core::Options::default().cache_bytes,
            memory_budget_bytes: None,
        }
    }
}

/// A change the caller may apply. Nothing happens until [`apply`] is called with it.
#[derive(Debug, Clone, PartialEq)]
pub enum Recommendation {
    CreateIndex {
        collection: String,
        name: String,
        fields: Vec<String>,
        /// The shapes it would serve, and how much they ran and read.
        shapes: Vec<String>,
        runs: u64,
        records_read: u64,
        /// The database is encrypted: the index would store these fields' values where
        /// encryption does not reach (ADR 0006, T34).
        reveals_values: bool,
        reason: String,
    },
    SetCacheBytes {
        from: usize,
        to: usize,
        reason: String,
    },
}

impl Recommendation {
    pub fn describe(&self) -> String {
        match self {
            Recommendation::CreateIndex { collection, name, fields, reason, .. } => {
                format!("create index {name} on {collection} ({}): {reason}", fields.join(", "))
            }
            Recommendation::SetCacheBytes { from, to, reason } => format!("set cache_bytes {from} -> {to}: {reason}"),
        }
    }
}

/// Consent the caller gives when applying.
#[derive(Debug, Clone, Default)]
pub struct ApplyOptions {
    /// Required to apply an index recommendation on an encrypted database (see
    /// [`IndexOptions::reveal_values_in_encrypted_file`]).
    pub reveal_values_in_encrypted_file: bool,
}

/// One entry of the tuning journal.
#[derive(Debug, Clone, PartialEq)]
pub struct AppliedChange {
    pub id: u64,
    pub change: Recommendation,
    pub applied_at_ms: u64,
    pub rolled_back_at_ms: Option<u64>,
}

fn encode_change(c: &AppliedChange) -> Value {
    let mut m = BTreeMap::from([
        ("id".to_string(), Value::Int(c.id as i64)),
        ("applied_at_ms".to_string(), Value::Int(c.applied_at_ms as i64)),
        ("rolled_back_at_ms".to_string(), c.rolled_back_at_ms.map_or(Value::Null, |t| Value::Int(t as i64))),
    ]);
    match &c.change {
        Recommendation::CreateIndex { collection, name, fields, reason, .. } => {
            m.insert("kind".into(), Value::from("index"));
            m.insert("collection".into(), Value::from(collection.as_str()));
            m.insert("name".into(), Value::from(name.as_str()));
            m.insert("fields".into(), Value::List(fields.iter().map(|f| Value::from(f.as_str())).collect()));
            m.insert("reason".into(), Value::from(reason.as_str()));
        }
        Recommendation::SetCacheBytes { from, to, reason } => {
            m.insert("kind".into(), Value::from("cache"));
            m.insert("from".into(), Value::Int(*from as i64));
            m.insert("to".into(), Value::Int(*to as i64));
            m.insert("reason".into(), Value::from(reason.as_str()));
        }
    }
    Value::Map(m)
}

fn decode_change(v: &Value) -> Result<AppliedChange> {
    let bad = || Error::corrupt("malformed tuning journal entry");
    let int = |k: &str| v.get(k).and_then(Value::as_int).map(|i| i as u64).ok_or_else(bad);
    let text = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_string).ok_or_else(bad);
    let change = match v.get("kind").and_then(Value::as_str) {
        Some("index") => Recommendation::CreateIndex {
            collection: text("collection")?,
            name: text("name")?,
            fields: match v.get("fields") {
                Some(Value::List(l)) => {
                    l.iter().map(|f| f.as_str().map(str::to_string).ok_or_else(bad)).collect::<Result<_>>()?
                }
                _ => return Err(bad()),
            },
            shapes: Vec::new(),
            runs: 0,
            records_read: 0,
            reveals_values: false,
            reason: text("reason")?,
        },
        Some("cache") => Recommendation::SetCacheBytes {
            from: int("from")? as usize,
            to: int("to")? as usize,
            reason: text("reason")?,
        },
        _ => return Err(bad()),
    };
    Ok(AppliedChange {
        id: int("id")?,
        change,
        applied_at_ms: int("applied_at_ms")?,
        rolled_back_at_ms: v.get("rolled_back_at_ms").and_then(Value::as_int).map(|t| t as u64),
    })
}

fn load_journal<T: driply_core::Read + ?Sized>(r: &T) -> Result<(u64, Vec<AppliedChange>)> {
    match r.checkpoint_get(TUNING_AGENT)? {
        None => Ok((0, Vec::new())),
        Some(cp) => match &cp.payload {
            Value::List(items) => Ok((cp.version, items.iter().map(decode_change).collect::<Result<_>>()?)),
            _ => Err(Error::corrupt("malformed tuning journal")),
        },
    }
}

fn store_journal(tx: &mut driply_core::WriteTxn<'_>, version: u64, entries: &[AppliedChange]) -> Result<()> {
    tx.checkpoint(TUNING_AGENT, version, &Value::List(entries.iter().map(encode_change).collect()))?;
    Ok(())
}

/// The tuning journal: every change applied, oldest first.
pub fn journal(db: &Db) -> Result<Vec<AppliedChange>> {
    Ok(load_journal(&db.read()?)?.1)
}

/// The cache size the last applied (and not rolled back) cache change asks for. Pass it
/// as `Options::cache_bytes` when opening the database; `None` when there is none.
pub fn tuned_cache_bytes(db: &Db) -> Result<Option<usize>> {
    Ok(journal(db)?.iter().rev().find_map(|c| match (&c.change, c.rolled_back_at_ms) {
        (Recommendation::SetCacheBytes { to, .. }, None) => Some(*to),
        _ => None,
    }))
}

/// Apply one recommendation and record it in the journal.
///
/// An index is declared in the same transaction as its journal entry, then built in
/// batches ([`Db::build_index`]); if the process stops during the build, the index stays
/// `building` and [`rollback`] still finds it. A cache size is only recorded (see
/// [`tuned_cache_bytes`]).
pub fn apply(db: &Db, rec: &Recommendation, opts: &ApplyOptions) -> Result<AppliedChange> {
    let now = driply_core::now_ms();
    let applied = db.update(|tx| {
        let (version, mut entries) = load_journal(tx)?;
        let id = entries.iter().map(|e| e.id).max().unwrap_or(0) + 1;
        if let Recommendation::CreateIndex { collection, name, fields, .. } = rec {
            let fields: Vec<&str> = fields.iter().map(String::as_str).collect();
            tx.create_compound_index(
                collection,
                name,
                &fields,
                &IndexOptions { reveal_values_in_encrypted_file: opts.reveal_values_in_encrypted_file },
            )?;
        }
        let applied = AppliedChange { id, change: rec.clone(), applied_at_ms: now, rolled_back_at_ms: None };
        entries.push(applied.clone());
        store_journal(tx, version, &entries)?;
        Ok(applied)
    })?;
    if let Recommendation::CreateIndex { collection, name, .. } = rec {
        db.build_index(collection, name)?;
    }
    Ok(applied)
}

/// Undo an applied change: drop the index it created (if it is still the same index), or
/// go back to the previous cache size. Recorded in the journal. Rolling back twice is
/// `InvalidInput`.
pub fn rollback(db: &Db, id: u64) -> Result<AppliedChange> {
    let entry = journal(db)?
        .into_iter()
        .find(|e| e.id == id)
        .ok_or_else(|| Error::invalid(format!("the tuning journal has no change {id}")))?;
    if entry.rolled_back_at_ms.is_some() {
        return Err(Error::invalid(format!("change {id} was already rolled back")));
    }
    if let Recommendation::CreateIndex { collection, name, fields, .. } = &entry.change {
        let same = db.read()?.indexes(collection)?.into_iter().any(|i| &i.name == name && &i.fields == fields);
        if same {
            db.drop_index(collection, name)?;
        }
    }
    let now = driply_core::now_ms();
    db.update(|tx| {
        let (version, mut entries) = load_journal(tx)?;
        let e = entries.iter_mut().find(|e| e.id == id).ok_or_else(|| Error::conflict("the journal changed"))?;
        e.rolled_back_at_ms = Some(now);
        let done = e.clone();
        store_journal(tx, version, &entries)?;
        Ok(done)
    })
}

/// Limits for [`compare`] and [`apply_checked`].
#[derive(Debug, Clone)]
pub struct GateOptions {
    /// Reject when a shape's p99 after is above `before * max_p99_ratio + slack_micros`.
    pub max_p99_ratio: f64,
    pub slack_micros: u64,
    /// Shapes with fewer successful runs on either side are not compared.
    pub min_runs: u64,
    /// Reject when applying adds more than this many logical bytes (index entries are
    /// write amplification paid on every later write).
    pub max_extra_bytes: Option<u64>,
}

impl Default for GateOptions {
    fn default() -> Self {
        GateOptions { max_p99_ratio: 1.10, slack_micros: 200, min_runs: 5, max_extra_bytes: None }
    }
}

/// Outcome of comparing two replays of a workload.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    pub accepted: bool,
    pub reasons: Vec<String>,
    pub compared_shapes: usize,
}

/// Compare a workload replayed before and after a change: p99 latency and errors per
/// shape.
pub fn compare(before: &Workload, after: &Workload, gate: &GateOptions) -> Verdict {
    let before: BTreeMap<String, ShapeStats> = before.shapes().into_iter().map(|s| (s.shape.clone(), s)).collect();
    let mut reasons = Vec::new();
    let mut compared = 0;
    for a in after.shapes() {
        let Some(b) = before.get(&a.shape) else { continue };
        if a.errors > b.errors {
            reasons.push(format!("{}: {} errors after, {} before", a.shape, a.errors, b.errors));
        }
        if a.ok_runs() < gate.min_runs || b.ok_runs() < gate.min_runs {
            continue;
        }
        compared += 1;
        let limit = b.p99_micros() as f64 * gate.max_p99_ratio + gate.slack_micros as f64;
        if a.p99_micros() as f64 > limit {
            reasons.push(format!("{}: p99 {} µs after, {} µs before", a.shape, a.p99_micros(), b.p99_micros()));
        }
    }
    Verdict { accepted: reasons.is_empty(), reasons, compared_shapes: compared }
}

/// What [`apply_checked`] did.
#[derive(Debug, Clone, PartialEq)]
pub struct CheckedOutcome {
    pub applied: AppliedChange,
    pub verdict: Verdict,
    /// Logical bytes the change added (index entries).
    pub extra_bytes: i64,
    /// False when the gate rejected the change and it was rolled back.
    pub kept: bool,
}

/// Apply an index recommendation with an acceptance gate (DRIP-015): run `replay` (which
/// must run a representative workload through the [`Workload`] it returns) before and
/// after, and roll the change back if the gate rejects it. A cache recommendation cannot
/// be checked this way (it needs a reopen): it is refused here; apply it, reopen, replay,
/// and [`rollback`] if [`compare`] rejects it.
pub fn apply_checked(
    db: &Db,
    rec: &Recommendation,
    opts: &ApplyOptions,
    gate: &GateOptions,
    mut replay: impl FnMut(&Db) -> Result<Workload>,
) -> Result<CheckedOutcome> {
    if matches!(rec, Recommendation::SetCacheBytes { .. }) {
        return Err(Error::invalid(
            "a cache size takes effect only after reopening; apply it, reopen, replay and compare instead",
        ));
    }
    let before = replay(db)?;
    let bytes_before = db.info()?.logical_bytes;
    let applied = apply(db, rec, opts)?;
    let extra_bytes = db.info()?.logical_bytes as i64 - bytes_before as i64;
    let after = replay(db)?;
    let mut verdict = compare(&before, &after, gate);
    if let Some(max) = gate.max_extra_bytes {
        if extra_bytes > max as i64 {
            verdict.accepted = false;
            verdict.reasons.push(format!("adds {extra_bytes} bytes, more than the {max} allowed"));
        }
    }
    let kept = verdict.accepted;
    if !kept {
        rollback(db, applied.id)?;
    }
    Ok(CheckedOutcome { applied, verdict, extra_bytes, kept })
}
