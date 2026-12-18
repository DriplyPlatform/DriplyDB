//! Choosing how to read: the ordered scan, or an index (ADR 0006, ADR 0015).
//!
//! The scan defines the answer, including its errors. So first the planner works out
//! which leading filters an index read may skip records for (the same rules as
//! ADR 0006, extended to every field of a compound index through its counters). Only
//! then does cost come in: among the index plans that are certain to give the scan's
//! answer, and the scan itself, the cheapest estimate wins.
//!
//! Costs are in record reads, the unit of `Output::scanned` and of `explain`'s bound:
//! reading a record costs 1 whether it is found by the scan or by id, an index entry
//! costs [`ENTRY_COST`], and putting collected ids in order costs [`SORT_COST`] each.
//! Entry counts come from a bounded "dive" into the index (exact when the range holds
//! at most [`DIVE`] entries), otherwise from the last analysis, otherwise from a fixed
//! guess. Collection size comes from the exact counters of any ready index.

use crate::{Access, Cmp, ExecOptions, IndexPlan, Op, Ordered, Params, Plan, PlanCache, Predicate};
use driply_core::{IndexInfo, IndexKind, IndexOp, IndexRange, IndexRead, IndexState, IndexStats, Read};
use driply_types::{Result, Value};
use std::collections::BTreeMap;

/// Entries read from an index to count a candidate range exactly.
pub(crate) const DIVE: usize = 256;
pub(crate) const ENTRY_COST: f64 = 0.1;
pub(crate) const FETCH_COST: f64 = 1.0;
pub(crate) const SCAN_COST: f64 = 1.0;
pub(crate) const SORT_COST: f64 = 0.01;
/// Share of an index a range is guessed to hold when nothing better is known.
const GUESS_RANGE: f64 = 0.25;
/// A remembered path stays valid while the record count stays within this factor.
const DRIFT: f64 = 1.25;

/// A remembered access path (see [`PlanCache`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CachedPath {
    /// Ready indexes when chosen: name, fields, and the analysis it relied on.
    indexes: Vec<(String, Vec<String>, Option<u64>)>,
    /// Records when chosen (`None`: unknown, no index keeps counters).
    records: Option<u64>,
    /// `None`: the scan. Otherwise the index and whether it was a sorted read.
    choice: Option<(String, bool)>,
}

/// Key of a remembered path: the query text and the type of each parameter (the
/// values change from run to run, the kinds of range they make do not).
pub(crate) fn cache_key(text: &str, params: &Params) -> String {
    let mut key = text.to_string();
    for (name, v) in params {
        key.push('\u{0}');
        key.push_str(name);
        key.push('=');
        key.push_str(v.type_name());
    }
    key
}

struct ReadyIndex {
    info: IndexInfo,
    handle: driply_core::IndexHandle,
    stats: IndexStats,
}

/// What the usable filters say about one field.
#[derive(Default)]
struct Bounds {
    /// The first `==` filter on the field: its position and value.
    eq: Option<(usize, Value)>,
    /// All the field's filters that make a range, intersected, and their positions.
    range: Option<IndexRange>,
    covered: Vec<usize>,
}

fn index_op(op: Cmp) -> IndexOp {
    match op {
        Cmp::Eq => IndexOp::Eq,
        Cmp::Ne => IndexOp::Ne,
        Cmp::Gt => IndexOp::Gt,
        Cmp::Ge => IndexOp::Ge,
        Cmp::Lt => IndexOp::Lt,
        Cmp::Le => IndexOp::Le,
    }
}

fn describe(p: &Predicate) -> String {
    format!("{} {} {}", p.field, p.op.symbol(), crate::show(&p.rhs))
}

/// Pick the access path for `plan` (which starts as a scan or a point lookup).
pub(crate) fn choose<T: Read + ?Sized>(
    tx: &T,
    plan: &mut Plan,
    opts: &ExecOptions,
    cache: Option<&(&PlanCache, String)>,
) -> Result<()> {
    if plan.access != Access::Scan || plan.stop_after == Some(0) {
        return Ok(());
    }
    // Only indexes on a field the leading filters or the sort use can matter.
    let used = |f: &String| {
        plan.pushed.iter().any(|p| &p.field == f)
            || matches!(plan.rest.first(), Some(Op::Sort { field, .. }) if field == f)
    };
    let mut ready = Vec::new();
    for handle in tx.index_handles(&plan.collection)? {
        if handle.info.state != IndexState::Ready || !handle.info.fields.iter().any(used) {
            continue;
        }
        let stats = tx.index_stats(&handle)?;
        ready.push(ReadyIndex { info: handle.info.clone(), handle, stats });
    }
    if ready.is_empty() {
        return Ok(());
    }
    let records = ready.iter().filter_map(|r| r.stats.counters.as_ref().map(|c| c.entries)).max();
    let fingerprint: Vec<(String, Vec<String>, Option<u64>)> = ready
        .iter()
        .map(|r| (r.info.name.clone(), r.info.fields.clone(), r.stats.analysis.as_ref().map(|a| a.changes_at)))
        .collect();

    // A remembered path, if it still fits.
    let remembered = cache.and_then(|(c, key)| c.path(key)).filter(|p| {
        p.indexes == fingerprint
            && match (p.records, records) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    (b as f64) <= (a as f64) * DRIFT + 16.0 && (a as f64) <= (b as f64) * DRIFT + 16.0
                }
                _ => false,
            }
    });
    if let Some(path) = &remembered {
        if path.choice.is_none() {
            plan.cached = true;
            plan.choice.push("the ordered scan, remembered by the plan cache".into());
            if let Some((c, _)) = cache {
                c.count(true);
            }
            return Ok(());
        }
    }

    // Which leading filters may an index read skip records for?
    let mut safe = plan.pushed.len();
    for (i, p) in plan.pushed.iter().enumerate() {
        if matches!(p.field.as_str(), "id" | "_version") || matches!(p.rhs, Value::Null) {
            continue; // cannot fail: type-checked when planned, or compared with null
        }
        let kind = IndexKind::of(Some(&p.rhs));
        let mut proof = None;
        for r in &ready {
            if let Some(pos) = r.info.fields.iter().position(|f| f == &p.field) {
                // The counters, already read, answer for any field; without them the
                // index can still answer for its first field with two bounded reads.
                let answer = match &r.stats.counters {
                    Some(c) => Some(c.holds_only(pos, kind)),
                    None => tx.field_holds_only(&r.handle, pos, kind)?,
                };
                if let Some(answer) = answer {
                    proof = Some((answer, &r.info.name));
                    if answer {
                        break;
                    }
                }
            }
        }
        match proof {
            Some((true, _)) => {}
            Some((false, name)) => {
                plan.notes.push(format!(
                    "index {name} not used for `{}`: some record holds a {} of another type, which the scan must report",
                    describe(p),
                    p.field
                ));
                safe = i;
                break;
            }
            None => {
                if let Some(r) = ready.iter().find(|r| r.info.fields.contains(&p.field)) {
                    plan.notes.push(format!(
                        "index {} not used for `{}`: it keeps no statistics, so it cannot show that {} holds only {} values; analyse it",
                        r.info.name,
                        describe(p),
                        p.field,
                        p.rhs.type_name()
                    ));
                }
                safe = i;
                break;
            }
        }
    }
    let all_safe = safe == plan.pushed.len();

    let mut bounds: BTreeMap<&str, Bounds> = BTreeMap::new();
    for (i, p) in plan.pushed[..safe].iter().enumerate() {
        if matches!(p.field.as_str(), "id" | "_version") {
            continue;
        }
        let b = bounds.entry(p.field.as_str()).or_default();
        if p.op == Cmp::Eq && b.eq.is_none() {
            b.eq = Some((i, p.rhs.clone()));
        }
        if let Some(r) = IndexRange::for_filter(index_op(p.op), &p.rhs) {
            b.range = Some(match b.range.take() {
                Some(x) => x.intersect(&r),
                None => r,
            });
            b.covered.push(i);
        }
    }
    let sorted = match (plan.rest.first(), plan.rest.get(1)) {
        (Some(Op::Sort { field, descending }), Some(Op::Limit(n))) if all_safe => {
            Some((field.clone(), *descending, *n))
        }
        _ => None,
    };

    // Candidates: per index, the filter range it can serve, and a sorted read.
    let mut candidates: Vec<(usize, IndexPlan)> = Vec::new();
    for (ri, r) in ready.iter().enumerate() {
        let fields = &r.info.fields;
        let n = fields.len();
        let k = fields.iter().take_while(|f| bounds.get(f.as_str()).is_some_and(|b| b.eq.is_some())).count();
        // Range over the first `j` fields fixed and field `j` bounded (or not).
        let build = |j: usize| -> Option<(IndexRange, Vec<usize>)> {
            let mut equal = Vec::with_capacity(j);
            let mut covered = Vec::new();
            for f in &fields[..j] {
                let (i, v) = bounds[f.as_str()].eq.clone().expect("leading fields are fixed");
                equal.push(v);
                covered.push(i);
            }
            let range = match bounds.get(fields.get(j)?.as_str()).and_then(|b| b.range.as_ref().map(|r| (r, b))) {
                Some((range, b)) => {
                    covered.extend(&b.covered);
                    IndexRange::prefixed(&equal, range, n)?
                }
                None if j > 0 => IndexRange::equal_prefix(&equal, n)?,
                None => IndexRange::all(),
            };
            covered.sort_unstable();
            covered.dedup();
            Some((range, covered))
        };
        let plain = |range, covered, ordered| IndexPlan {
            name: r.info.name.clone(),
            fields: fields.clone(),
            range,
            covered,
            ordered,
            estimate: f64::NAN,
            counted: false,
            cost: f64::NAN,
        };
        let j = k.min(n - 1);
        if let Some((range, covered)) = build(j).filter(|(_, c)| !c.is_empty()) {
            candidates.push((ri, plain(range, covered, None)));
        }
        if let Some((s, descending, m)) = &sorted {
            if let Some(pos) = fields.iter().position(|f| f == s).filter(|&p| p <= k) {
                if let Some((range, covered)) = build(pos) {
                    candidates.push((ri, plain(range, covered, Some(Ordered { pos, descending: *descending, n: *m }))));
                }
            }
        }
    }
    if candidates.is_empty() {
        return Ok(());
    }

    // A remembered index: take it without estimating, if it can still be built.
    if let Some(CachedPath { choice: Some((name, ordered)), .. }) = &remembered {
        if let Some(pos) = candidates.iter().position(|(_, c)| &c.name == name && c.ordered.is_some() == *ordered) {
            let (_, ip) = candidates.swap_remove(pos);
            plan.choice.push(format!("index {}, remembered by the plan cache (estimates not redone)", ip.name));
            plan.access = Access::Index(ip);
            plan.cached = true;
            if let Some((c, _)) = cache {
                c.count(true);
            }
            return Ok(());
        }
    }

    // Estimate each candidate.
    let n_rows = records.map_or(opts.max_scan_rows as f64, |n| n as f64);
    for (ri, c) in &mut candidates {
        let r = &ready[*ri];
        let dive = tx.index_entries(&r.handle, &c.range, None, DIVE + 1, false)?.len();
        if dive <= DIVE {
            c.estimate = dive as f64;
            c.counted = true;
        } else {
            let total = r.stats.counters.as_ref().map_or(n_rows, |x| x.entries as f64);
            let from_analysis = r.stats.analysis.as_ref().and_then(|a| {
                let scale = if a.entries == 0 { 1.0 } else { total / a.entries as f64 };
                a.estimate(&c.range).map(|e| e * scale)
            });
            c.estimate =
                from_analysis.unwrap_or(total * GUESS_RANGE).clamp(DIVE as f64 + 1.0, total.max(DIVE as f64 + 1.0));
        }
    }
    // Every candidate's range holds every match, so the smallest bounds the matches.
    let matches = candidates.iter().map(|(_, c)| c.estimate).fold(n_rows, f64::min).max(1.0);
    let scan_cost = match plan.stop_after {
        Some(m) => n_rows.min(m as f64 * n_rows / matches),
        None => n_rows,
    } * SCAN_COST;
    for (ri, c) in &mut candidates {
        let e = c.estimate.max(0.0);
        let pass = (matches / e.max(1.0)).clamp(1e-9, 1.0); // share of entries that match
        c.cost = if c.counts_entries(plan) {
            e * ENTRY_COST
        } else if let Some(o) = c.ordered {
            let fetched = e.min(o.n as f64 / pass);
            let mut cost = fetched * (ENTRY_COST + FETCH_COST);
            if o.pos + 1 < c.fields.len() {
                // Groups are read whole and their ids sorted.
                let distinct = ready[*ri]
                    .stats
                    .analysis
                    .as_ref()
                    .and_then(|a| a.distinct.get(o.pos).copied())
                    .filter(|&d| d > 0)
                    .map_or(1.0, |d| (e / d as f64).max(1.0));
                cost += distinct * (ENTRY_COST + SORT_COST);
            }
            cost
        } else if c.range.is_single_value() {
            let fetched = plan.stop_after.map_or(e, |m| e.min(m as f64 / pass));
            fetched * (ENTRY_COST + FETCH_COST)
        } else {
            let fetched = plan.stop_after.map_or(e, |m| e.min(m as f64 / pass));
            e * (ENTRY_COST + SORT_COST) + fetched * FETCH_COST
        };
    }

    let size = match records {
        Some(n) => format!("{n} records (counted)"),
        None => format!("unknown size, taken as max_scan_rows = {}", opts.max_scan_rows),
    };
    plan.choice.push(format!("ordered scan by id: {size}, estimated cost {scan_cost:.1}"));
    for (_, c) in &candidates {
        let covered: Vec<String> = c.covered.iter().map(|&i| describe(&plan.pushed[i])).collect();
        let what = match c.ordered {
            Some(o) => format!("sorted read on {}", c.fields[o.pos]),
            None => "filter read".to_string(),
        };
        plan.choice.push(format!(
            "index {} {what}{}: {} {:.0} entries, estimated cost {:.1}",
            c.name,
            if covered.is_empty() { String::new() } else { format!(" for {}", covered.join(", ")) },
            if c.counted { "counted" } else { "estimated" },
            c.estimate,
            c.cost
        ));
    }
    let best = candidates
        .iter()
        .enumerate()
        .min_by(|(ia, (_, a)), (ib, (_, b))| a.cost.total_cmp(&b.cost).then(ia.cmp(ib)))
        .map(|(i, _)| i)
        .expect("not empty");
    let chosen = if candidates[best].1.cost <= scan_cost { Some(candidates.swap_remove(best).1) } else { None };
    let path_choice = chosen.as_ref().map(|c| (c.name.clone(), c.ordered.is_some()));
    match chosen {
        Some(ip) => {
            plan.choice.push(format!("chosen: index {}, the lowest estimated cost", ip.name));
            plan.access = Access::Index(ip);
        }
        None => plan.choice.push("chosen: the ordered scan, the lowest estimated cost".into()),
    }
    if let Some((c, key)) = cache {
        c.count(false);
        c.remember_path(key, CachedPath { indexes: fingerprint, records, choice: path_choice });
    }
    Ok(())
}
