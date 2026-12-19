//! Power loss at every file operation of the Raft log store, of applying commands (new
//! workspace files included), of building a snapshot and of installing one.
//!
//! Each test runs a fixed workload on a simulated disk (`common/simfs.rs`) and cuts the
//! power just before operation n, for EVERY n the workload performs (not a sample).
//! Each cut is tried with six surviving disks: nothing unsynced kept, everything kept,
//! and four random mixes (a prefix of directory changes; each unsynced write kept whole,
//! dropped or torn at 512-byte sectors). The node's files are then reopened, which runs
//! redb's own recovery, and checked:
//!
//! - log store: the log, vote and purge marker equal the state after every acknowledged
//!   step, or after one more (the step in progress), never anything else; no holes.
//! - apply: the reported last-applied position L is at least every acknowledged entry,
//!   and every workspace holds exactly the effect of entries 1..=L (so OpenRaft's replay
//!   from L+1 is correct), and replaying the rest reaches the same final state.
//! - snapshot build: the state is unchanged; the newest snapshot, if any, reads back
//!   whole; an acknowledged build is there.
//! - snapshot install: the group is entirely the old state or entirely the snapshot,
//!   never a mixture; an acknowledged install is the snapshot; the node can apply the
//!   next entry.
//!
//! Run time: the log-store and snapshot-build tests always cut at every operation with all
//! six disks. The apply, install, membership and backup tests do so in their `_full` versions
//! (`#[ignore]`, minutes: `cargo test -p driply-server --test crash -- --ignored`);
//! by default they cut at every third operation with three disks.
//!
//! Scope: the simulated disk is an ideal disk that does not lie about sync. Snapshot
//! copies on the simulated disk are made from the file bytes (`SimFs::backup_db`), not by
//! `Db::backup`, whose own crash safety core tests (`backup_crash.rs`). Directory changes
//! are modelled as a journaling filesystem keeps them (in order); a filesystem that
//! reorders them is not modelled.

mod common;

use common::simfs::{SimFs, Survivors};
use common::{entry, log_id, put, vote, Entry, Vote};
use driply_server::vfs::Vfs;
use driply_server::{Command, GroupStateMachine, LogId};
use openraft::EntryPayload;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const VARIANTS: [Survivors; 6] = [
    Survivors::None,
    Survivors::All,
    Survivors::Random(1),
    Survivors::Random(2),
    Survivors::Random(3),
    Survivors::Random(4),
];

/// How much of the space a run covers. The default test run samples; the `_full` tests,
/// run with `--ignored`, try every cut with all six surviving disks.
#[derive(Clone, Copy)]
struct Scope {
    stride: u64,
    variants: &'static [Survivors],
}

const FULL: Scope = Scope { stride: 1, variants: &VARIANTS };
const QUICK: Scope = Scope { stride: 3, variants: &[Survivors::None, Survivors::All, Survivors::Random(1)] };

fn variant_name(v: Survivors) -> String {
    format!("{v:?}")
}

struct Tally {
    cuts: u64,
    disks: u64,
    violations: Vec<String>,
}

impl Tally {
    fn new() -> Tally {
        Tally { cuts: 0, disks: 0, violations: Vec::new() }
    }
    fn finish(self, what: &str) {
        println!("{what}: {} power cuts, {} surviving disks checked", self.cuts, self.disks);
        let shown: Vec<&String> = self.violations.iter().take(15).collect();
        assert!(self.violations.is_empty(), "{what}: {} violations, first ones:\n{shown:#?}", self.violations.len());
    }
}

// ---------------------------------------------------------------------------
// Log store
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
struct LogModel {
    vote: Option<Vote>,
    /// index -> term
    entries: BTreeMap<u64, u64>,
    purged: Option<u64>,
}

enum Step {
    Vote(u64, u64),
    Append(u64, Vec<u64>),
    Truncate(u64, u64),
    Purge(u64, u64),
}

fn log_workload() -> Vec<Step> {
    vec![
        Step::Vote(1, 1),
        Step::Append(1, vec![1, 2, 3]),
        Step::Append(1, vec![4, 5]),
        Step::Vote(2, 2),
        Step::Truncate(1, 3),
        Step::Append(2, vec![4, 5, 6]),
        Step::Purge(1, 2),
        Step::Append(2, vec![7, 8, 9]),
        Step::Purge(2, 5),
        Step::Truncate(2, 7),
        Step::Append(3, vec![8]),
    ]
}

fn log_entry(term: u64, index: u64) -> Entry {
    // A payload big enough to span several sectors.
    let mut cmd = Command::batch(1, format!("c{term}-{index}"), 0, vec![put("k", &"x".repeat(700), index as i64)]);
    cmd.principal = "p".repeat(300);
    entry(term, index, cmd)
}

fn log_models() -> Vec<LogModel> {
    let mut m = LogModel { vote: None, entries: BTreeMap::new(), purged: None };
    let mut out = vec![m.clone()]; // after "open"
    for step in log_workload() {
        match step {
            Step::Vote(t, n) => m.vote = Some(vote(t, n)),
            Step::Append(t, idx) => {
                for i in idx {
                    m.entries.insert(i, t);
                }
            }
            Step::Truncate(_, i) => m.entries.retain(|k, _| *k <= i),
            Step::Purge(_, i) => {
                m.entries.retain(|k, _| *k > i);
                m.purged = Some(i);
            }
        }
        out.push(m.clone());
    }
    out
}

fn log_path() -> PathBuf {
    PathBuf::from("n1").join("raft.redb")
}

/// Run the workload; return how many steps (open included) were acknowledged.
fn run_log(fs: &SimFs) -> usize {
    let mut acked = 0;
    let store = match (|| {
        fs.create_dir_all(Path::new("n1"))?;
        fs.sync_dir(Path::new(""))?;
        common::open_log(fs, &log_path())
    })() {
        Ok(s) => s,
        Err(_) => return acked,
    };
    acked += 1;
    for step in log_workload() {
        let r = match step {
            Step::Vote(t, n) => store.store_vote(&vote(t, n)),
            Step::Append(t, idx) => store.store_entries(idx.into_iter().map(|i| log_entry(t, i))),
            Step::Truncate(t, i) => store.truncate(Some(log_id(t, 1, i))),
            Step::Purge(t, i) => store.purge_upto(log_id(t, 1, i)),
        };
        if r.is_err() || fs.dead() {
            break;
        }
        acked += 1;
    }
    drop(store);
    acked
}

fn observe_log(fs: &SimFs) -> Result<LogModel, String> {
    let store = common::open_log(fs, &log_path()).map_err(|e| format!("reopen: {e}"))?;
    let vote = store.vote().map_err(|e| format!("vote: {e}"))?;
    let (purged, last) = store.state().map_err(|e| format!("state: {e}"))?;
    let mut entries = BTreeMap::new();
    for e in store.entries(..).map_err(|e| format!("entries: {e}"))? {
        entries.insert(e.log_id.index, e.log_id.leader_id.term);
    }
    // No holes, and the stored log starts right after the purge marker.
    let idx: Vec<u64> = entries.keys().copied().collect();
    if idx.windows(2).any(|w| w[1] != w[0] + 1) {
        return Err(format!("hole in the log: {idx:?}"));
    }
    if let (Some(p), Some(first)) = (purged, idx.first()) {
        if *first != p.index + 1 {
            return Err(format!("log starts at {first} but purge marker is {}", p.index));
        }
    }
    let expected_last = idx.last().copied().or(purged.map(|p| p.index));
    if last.map(|l| l.index) != expected_last {
        return Err(format!("last log id {last:?} does not match the entries"));
    }
    Ok(LogModel { vote, entries, purged: purged.map(|p| p.index) })
}

#[test]
fn the_log_store_keeps_every_acknowledged_vote_append_truncate_and_purge_at_every_power_cut() {
    let models = log_models();
    let full = SimFs::new();
    assert_eq!(run_log(&full), models.len(), "the workload runs whole without a power cut");
    let total = full.ops();
    assert!(total > 50, "the workload performs real file operations ({total})");
    let mut t = Tally::new();
    for n in 0..=total {
        t.cuts += 1;
        let fs = SimFs::new();
        fs.crash_at(n);
        let acked = run_log(&fs);
        for v in VARIANTS {
            t.disks += 1;
            let after = fs.after_power_loss(v);
            match observe_log(&after) {
                Ok(found) => {
                    let ok = models[acked.saturating_sub(1)..(acked + 1).min(models.len())].contains(&found)
                        || (acked == 0 && found == models[0]);
                    if !ok {
                        t.violations
                            .push(format!("cut at op {n}, {}: acked {acked} steps, found {found:?}", variant_name(v)));
                    }
                }
                Err(e) if acked == 0 => {
                    // The log file was never acknowledged as created.
                    let _ = e;
                }
                Err(e) => t.violations.push(format!("cut at op {n}, {}: acked {acked} steps, {e}", variant_name(v))),
            }
        }
    }
    t.finish("log store");
}

// ---------------------------------------------------------------------------
// Apply, with new workspace files appearing
// ---------------------------------------------------------------------------

fn apply_workload() -> Vec<Command> {
    let ws = [1u64, 2, 1, 3, 2, 4, 1, 3];
    ws.iter()
        .enumerate()
        .map(|(i, w)| {
            let i = i as u64 + 1;
            Command::batch(*w, format!("a{i}"), 1000 * i, vec![put("k", &format!("r{}", i % 3), i as i64)])
        })
        .collect()
}

const WORKSPACES: [u64; 4] = [1, 2, 3, 4];

fn dumps(sm: &GroupStateMachine) -> BTreeMap<u64, Vec<String>> {
    WORKSPACES.iter().map(|w| (*w, sm.dump(*w).unwrap())).collect()
}

fn group_dir() -> PathBuf {
    PathBuf::from("n1")
}

fn apply_n(sm: &GroupStateMachine, from: usize, cmds: &[Command]) -> Result<usize, std::io::Error> {
    let mut done = 0;
    for (i, cmd) in cmds.iter().enumerate().skip(from) {
        sm.apply_entry(log_id(1, 1, i as u64 + 1), &EntryPayload::Normal(cmd.clone()))?;
        done += 1;
    }
    Ok(done)
}

#[test]
fn apply_reports_a_last_applied_position_that_every_workspace_file_backs_at_power_cuts() {
    apply_test(QUICK);
}

#[test]
#[ignore = "exhaustive, minutes"]
fn apply_reports_a_last_applied_position_that_every_workspace_file_backs_at_every_power_cut_full() {
    apply_test(FULL);
}

fn apply_test(scope: Scope) {
    let cmds = apply_workload();
    // The state after each prefix of entries, on a disk that never fails.
    let clean = SimFs::new();
    let sm = common::open_sm(Arc::new(clean.clone()), &group_dir()).unwrap();
    let mut model = vec![dumps(&sm)];
    for i in 0..cmds.len() {
        apply_n(&sm, i, &cmds[..i + 1]).unwrap();
        model.push(dumps(&sm));
    }
    drop(sm);

    let base = {
        let fs = SimFs::new();
        drop(common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap());
        fs.ops()
    };
    let total = {
        let fs = SimFs::new();
        let sm = common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap();
        apply_n(&sm, 0, &cmds).unwrap();
        fs.ops()
    };
    let mut t = Tally::new();
    for n in (base..=total).step_by(scope.stride as usize) {
        t.cuts += 1;
        let fs = SimFs::new();
        let sm = common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap();
        fs.crash_at(n);
        let mut acked = 0;
        for i in 0..cmds.len() {
            if apply_n(&sm, i, &cmds[..i + 1]).is_err() || fs.dead() {
                break;
            }
            acked += 1;
        }
        drop(sm);
        for &v in scope.variants {
            t.disks += 1;
            let after = fs.after_power_loss(v);
            let where_ = format!("cut at op {n}, {}, acked {acked}", variant_name(v));
            let sm = match common::open_sm(Arc::new(after.clone()), &group_dir()) {
                Ok(sm) => sm,
                Err(e) => {
                    t.violations.push(format!("{where_}: reopen failed: {e}"));
                    continue;
                }
            };
            let l = sm.last_applied().map_or(0, |id| id.index) as usize;
            if l < acked {
                t.violations.push(format!("{where_}: last applied {l} is below the acknowledged {acked}"));
                continue;
            }
            if dumps(&sm) != model[l] {
                t.violations.push(format!("{where_}: workspaces do not hold exactly entries 1..={l}"));
                continue;
            }
            // OpenRaft would now replay from L+1.
            if let Err(e) = apply_n(&sm, l, &cmds) {
                t.violations.push(format!("{where_}: replay failed: {e}"));
                continue;
            }
            if dumps(&sm) != model[cmds.len()] {
                t.violations.push(format!("{where_}: replay did not reach the final state"));
            }
        }
    }
    t.finish("apply");
}

// ---------------------------------------------------------------------------
// Snapshot build and install
// ---------------------------------------------------------------------------

/// A node with some state: entries 1..=3 on workspaces 1 and 3.
fn target_node(fs: &SimFs) -> GroupStateMachine {
    let sm = common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap();
    let cmds = vec![
        Command::batch(1, "t1", 10, vec![put("k", "a", 1), put("k", "b", 2)]),
        Command::batch(3, "t2", 20, vec![put("k", "z", 9)]),
        Command::batch(1, "t3", 30, vec![put("k", "a", 3)]),
    ];
    apply_n(&sm, 0, &cmds).unwrap();
    sm
}

/// A snapshot from another node that applied entries 1..=6 on workspaces 1 and 2.
fn source_snapshot(
) -> (openraft::alias::SnapshotMetaOf<driply_server::TypeConfig>, Vec<u8>, BTreeMap<u64, Vec<String>>, LogId) {
    let fs = SimFs::new();
    let sm = common::open_sm(Arc::new(fs.clone()), Path::new("n2")).unwrap();
    let mut cmds = Vec::new();
    for i in 1..=6u64 {
        cmds.push(Command::batch(
            1 + i % 2,
            format!("s{i}"),
            100 * i,
            vec![put("k", &format!("s{}", i % 4), i as i64)],
        ));
    }
    for (i, cmd) in cmds.iter().enumerate() {
        sm.apply_entry(log_id(2, 2, i as u64 + 1), &EntryPayload::Normal(cmd.clone())).unwrap();
    }
    let (meta, path) = sm.build_snapshot_now().unwrap();
    let bytes = fs.read_file(&path).unwrap();
    let last = meta.last_log_id.unwrap();
    (meta, bytes, dumps(&sm), last)
}

fn receive(fs: &SimFs, bytes: &[u8]) -> PathBuf {
    use std::io::Write;
    let path = group_dir().join("snapshot").join("incoming-x.part");
    let mut w = fs.create(&path).unwrap();
    w.write_all(bytes).unwrap();
    w.sync_all().unwrap();
    path
}

#[test]
fn a_snapshot_install_is_all_or_nothing_at_power_cuts() {
    install_test(QUICK);
}

#[test]
#[ignore = "exhaustive, minutes"]
fn a_snapshot_install_is_all_or_nothing_at_every_power_cut_full() {
    install_test(FULL);
}

fn install_test(scope: Scope) {
    let (meta, bytes, new_state, new_last) = source_snapshot();
    let (base, total, old_state, old_last) = {
        let fs = SimFs::new();
        let sm = target_node(&fs);
        let old = (dumps(&sm), sm.last_applied().unwrap());
        let path = receive(&fs, &bytes);
        let base = fs.ops();
        sm.install_snapshot_file(&meta, &path).unwrap();
        assert_eq!(dumps(&sm), new_state, "an uninterrupted install gives the snapshot's state");
        (base, fs.ops(), old.0, old.1)
    };
    assert_ne!(old_state, new_state);
    let mut t = Tally::new();
    for n in (base..=total).step_by(scope.stride as usize) {
        t.cuts += 1;
        let fs = SimFs::new();
        let sm = target_node(&fs);
        let path = receive(&fs, &bytes);
        fs.crash_at(n);
        let acked = sm.install_snapshot_file(&meta, &path).is_ok() && !fs.dead();
        drop(sm);
        for &v in scope.variants {
            t.disks += 1;
            let after = fs.after_power_loss(v);
            let where_ =
                format!("cut at op {} of {}, {}, install acked {acked}", n - base, total - base, variant_name(v));
            let sm = match common::open_sm(Arc::new(after.clone()), &group_dir()) {
                Ok(sm) => sm,
                Err(e) => {
                    t.violations.push(format!("{where_}: reopen failed: {e}"));
                    continue;
                }
            };
            let state = dumps(&sm);
            let last = sm.last_applied().unwrap();
            let is_old = state == old_state && last == old_last;
            let is_new = state == new_state && last == new_last;
            if !(is_old || is_new) {
                t.violations.push(format!("{where_}: a mixture of old and new state (last applied {last})"));
                continue;
            }
            if acked && !is_new {
                t.violations.push(format!("{where_}: the install was acknowledged but the old state came back"));
            }
            if let Err(e) = sm.current_snapshot_file() {
                t.violations.push(format!("{where_}: current snapshot unreadable: {e}"));
            }
            let next = Command::batch(1, "after", 10_000, vec![put("k", "after", 1)]);
            if let Err(e) = sm.apply_entry(log_id(3, 1, last.index + 1), &EntryPayload::Normal(next)) {
                t.violations.push(format!("{where_}: cannot apply the next entry: {e}"));
            }
        }
    }
    t.finish("snapshot install");
}

#[test]
fn a_snapshot_build_never_changes_state_and_leaves_a_readable_snapshot_at_every_power_cut() {
    let (base, total, state_before) = {
        let fs = SimFs::new();
        let sm = target_node(&fs);
        let before = dumps(&sm);
        let base = fs.ops();
        sm.build_snapshot_now().unwrap();
        (base, fs.ops(), before)
    };
    let mut t = Tally::new();
    for n in base..=total {
        t.cuts += 1;
        let fs = SimFs::new();
        let sm = target_node(&fs);
        fs.crash_at(n);
        let built = sm.build_snapshot_now();
        let acked = built.is_ok() && !fs.dead();
        drop(sm);
        for v in VARIANTS {
            t.disks += 1;
            let after = fs.after_power_loss(v);
            let where_ =
                format!("cut at op {} of {}, {}, build acked {acked}", n - base, total - base, variant_name(v));
            let sm = match common::open_sm(Arc::new(after.clone()), &group_dir()) {
                Ok(sm) => sm,
                Err(e) => {
                    t.violations.push(format!("{where_}: reopen failed: {e}"));
                    continue;
                }
            };
            if dumps(&sm) != state_before {
                t.violations.push(format!("{where_}: state changed"));
            }
            match sm.current_snapshot_file() {
                Ok(Some((meta, _))) => {
                    if meta.last_log_id != sm.last_applied() {
                        t.violations.push(format!("{where_}: snapshot is at {:?}", meta.last_log_id));
                    }
                }
                Ok(None) if acked => t.violations.push(format!("{where_}: an acknowledged snapshot is gone")),
                Ok(None) => {}
                Err(e) => t.violations.push(format!("{where_}: {e}")),
            }
        }
    }
    t.finish("snapshot build");
}

/// The checks above must be able to fail. A disk that "loses" the CURRENT switch
/// after an acknowledged install must be caught as a violation by the same comparison.
#[test]
fn the_install_check_notices_a_lost_switch() {
    let (meta, bytes, new_state, _) = source_snapshot();
    let fs = SimFs::new();
    let sm = target_node(&fs);
    let old_state = dumps(&sm);
    let path = receive(&fs, &bytes);
    sm.install_snapshot_file(&meta, &path).unwrap();
    drop(sm);
    // Simulate a broken filesystem: write CURRENT back to the old generation.
    use std::io::Write;
    let current = group_dir().join("state").join("CURRENT");
    let mut w = fs.create(&current).unwrap();
    w.write_all(b"0").unwrap();
    w.sync_all().unwrap();
    fs.sync_dir(&group_dir().join("state")).unwrap();
    let after = fs.after_power_loss(Survivors::All);
    let reopened = common::open_sm(Arc::new(after), &group_dir());
    // Generation 0 was removed after the switch, so the node comes back empty or fails:
    // either way it is neither the snapshot nor the old state, which the test above flags.
    if let Ok(sm) = reopened {
        let s = dumps(&sm);
        assert_ne!(s, new_state);
        assert_ne!(s, old_state);
    }
}

// ---------------------------------------------------------------------------
// Membership entries and backups
// ---------------------------------------------------------------------------

type Payload = EntryPayload<Command, openraft::impls::Membership<u64, openraft::BasicNode>>;

fn membership(configs: &[&[u64]]) -> Payload {
    let all: std::collections::BTreeSet<u64> = configs.iter().flat_map(|c| c.iter().copied()).collect();
    let nodes: BTreeMap<u64, openraft::BasicNode> = all.into_iter().map(|id| (id, Default::default())).collect();
    let configs = configs.iter().map(|c| c.iter().copied().collect()).collect();
    EntryPayload::Membership(openraft::impls::Membership::new(configs, nodes).unwrap())
}

/// Add node 4 and remove node 1, each through a joint configuration, between commands.
fn membership_workload() -> Vec<Payload> {
    let cmd = |i: u64, ws: u64| {
        EntryPayload::Normal(Command::batch(ws, format!("m{i}"), 100 * i, vec![put("k", "r", i as i64)]))
    };
    vec![
        cmd(1, 1),
        membership(&[&[1, 2, 3], &[1, 2, 3, 4]]),
        cmd(2, 2),
        membership(&[&[1, 2, 3, 4]]),
        cmd(3, 1),
        membership(&[&[1, 2, 3, 4], &[2, 3, 4]]),
        membership(&[&[2, 3, 4]]),
        cmd(4, 2),
    ]
}

fn voter_sets(sm: &GroupStateMachine) -> (Option<u64>, Vec<Vec<u64>>) {
    let m = sm.membership();
    let configs = m.membership().get_joint_config().iter().map(|c| c.iter().copied().collect()).collect();
    (m.log_id().map(|l| l.index), configs)
}

#[test]
fn membership_entries_are_applied_exactly_once_and_survive_power_cuts() {
    membership_test(QUICK);
}

#[test]
#[ignore = "exhaustive, minutes"]
fn membership_entries_are_applied_exactly_once_and_survive_every_power_cut_full() {
    membership_test(FULL);
}

fn membership_test(scope: Scope) {
    let payloads = membership_workload();
    let apply = |sm: &GroupStateMachine, from: usize| -> std::io::Result<usize> {
        let mut done = 0;
        for (i, p) in payloads.iter().enumerate().skip(from) {
            sm.apply_entry(log_id(1, 1, i as u64 + 1), p)?;
            done += 1;
        }
        Ok(done)
    };
    let clean = SimFs::new();
    let sm = common::open_sm(Arc::new(clean.clone()), &group_dir()).unwrap();
    let mut model = vec![(dumps(&sm), voter_sets(&sm))];
    for (i, payload) in payloads.iter().enumerate() {
        sm.apply_entry(log_id(1, 1, i as u64 + 1), payload).unwrap();
        model.push((dumps(&sm), voter_sets(&sm)));
    }
    assert_eq!(model.last().unwrap().1 .1, vec![vec![2, 3, 4]]);
    drop(sm);
    let base = {
        let fs = SimFs::new();
        drop(common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap());
        fs.ops()
    };
    let total = {
        let fs = SimFs::new();
        let sm = common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap();
        apply(&sm, 0).unwrap();
        fs.ops()
    };
    let mut t = Tally::new();
    for n in (base..=total).step_by(scope.stride as usize) {
        t.cuts += 1;
        let fs = SimFs::new();
        let sm = common::open_sm(Arc::new(fs.clone()), &group_dir()).unwrap();
        fs.crash_at(n);
        let mut acked = 0;
        for (i, payload) in payloads.iter().enumerate() {
            if sm.apply_entry(log_id(1, 1, i as u64 + 1), payload).is_err() || fs.dead() {
                break;
            }
            acked += 1;
        }
        drop(sm);
        for &v in scope.variants {
            t.disks += 1;
            let after = fs.after_power_loss(v);
            let where_ = format!("cut at op {n}, {}, acked {acked}", variant_name(v));
            let sm = match common::open_sm(Arc::new(after.clone()), &group_dir()) {
                Ok(sm) => sm,
                Err(e) => {
                    t.violations.push(format!("{where_}: reopen failed: {e}"));
                    continue;
                }
            };
            let l = sm.last_applied().map_or(0, |id| id.index) as usize;
            if l < acked {
                t.violations.push(format!("{where_}: last applied {l} is below the acknowledged {acked}"));
                continue;
            }
            if (dumps(&sm), voter_sets(&sm)) != model[l] {
                t.violations.push(format!("{where_}: state or membership is not exactly entries 1..={l}"));
                continue;
            }
            if let Err(e) = apply(&sm, l) {
                t.violations.push(format!("{where_}: replay failed: {e}"));
                continue;
            }
            if (dumps(&sm), voter_sets(&sm)) != model[payloads.len()] {
                t.violations.push(format!("{where_}: replay did not reach the final state and membership"));
            }
        }
    }
    t.finish("membership apply");
}

#[test]
fn an_interrupted_backup_leaves_no_file_or_a_whole_one_and_never_touches_the_state() {
    backup_test(QUICK);
}

#[test]
#[ignore = "exhaustive, minutes"]
fn an_interrupted_backup_leaves_no_file_or_a_whole_one_and_never_touches_the_state_full() {
    backup_test(FULL);
}

fn backup_test(scope: Scope) {
    let backups = PathBuf::from("backups");
    let dest = backups.join("b1.backup");
    let prepare = |fs: &SimFs| -> GroupStateMachine {
        let sm = target_node(fs);
        fs.create_dir_all(&backups).unwrap();
        fs.sync_dir(Path::new("")).unwrap();
        sm
    };
    let (base, total, state_before, last) = {
        let fs = SimFs::new();
        let sm = prepare(&fs);
        let before = dumps(&sm);
        let base = fs.ops();
        let meta = sm.backup_to(&dest).unwrap();
        assert_eq!(meta.last_log_id, sm.last_applied());
        (base, fs.ops(), before, sm.last_applied())
    };
    let mut t = Tally::new();
    for n in (base..=total).step_by(scope.stride as usize) {
        t.cuts += 1;
        let fs = SimFs::new();
        let sm = prepare(&fs);
        fs.crash_at(n);
        let acked = sm.backup_to(&dest).is_ok() && !fs.dead();
        drop(sm);
        for &v in scope.variants {
            t.disks += 1;
            let after = fs.after_power_loss(v);
            let where_ =
                format!("cut at op {} of {}, {}, backup acked {acked}", n - base, total - base, variant_name(v));
            match after.exists(&dest) {
                true => match driply_server::state_machine::read_backup(&after, &common::keys(), &dest) {
                    Ok(meta) if meta.last_log_id == last => {}
                    Ok(meta) => t.violations.push(format!("{where_}: backup is at {:?}", meta.last_log_id)),
                    Err(e) => t.violations.push(format!("{where_}: a backup file is there but unreadable: {e}")),
                },
                false if acked => t.violations.push(format!("{where_}: an acknowledged backup is gone")),
                false => {}
            }
            let sm = match common::open_sm(Arc::new(after.clone()), &group_dir()) {
                Ok(sm) => sm,
                Err(e) => {
                    t.violations.push(format!("{where_}: reopen failed: {e}"));
                    continue;
                }
            };
            if dumps(&sm) != state_before {
                t.violations.push(format!("{where_}: state changed"));
            }
            // Trying again after the crash works whatever was left (a `.partial`, a work
            // directory), unless the first attempt already finished.
            if !after.exists(&dest) {
                if let Err(e) = sm.backup_to(&dest) {
                    t.violations.push(format!("{where_}: retry failed: {e}"));
                }
            }
        }
    }
    t.finish("backup");
}
