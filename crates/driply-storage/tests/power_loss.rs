//! Simulated power loss for the default backend, redb (DRIP-003, DRIP-008).
//!
//! redb runs on a simulated disk that keeps two copies of the file: what the operating
//! system would show (`view`) and what is certainly on the platter (`durable`). A write
//! reaches `view` at once and `durable` only at the next `sync_data`. At a chosen step
//! the power fails: nothing more happens, and the file that survives is `durable` plus
//! ANY subset of the writes made since the last sync, each kept whole, dropped, or torn
//! at 512-byte sector boundaries, in any order. That is the standard worst case for a
//! disk that does not lie about sync.
//!
//! Every possible failure point of a fixed workload is tried (not a sample), each with
//! several surviving-file variants, including "nothing unsynced survived" and
//! "everything survived". After each, redb is reopened on the surviving file, which runs
//! its crash recovery, and the contents must be exactly the state after some whole
//! number of commits:
//!   * with durable commits, never fewer than the commits that had been acknowledged;
//!   * never more than the commits that had been started, and never a mixture.
//!
//! A second section cuts the power AGAIN, at every file operation of the reopen that
//! follows (redb's recovery) and of the first commit after it, starting from files the
//! first cut left: see "A second power loss" below.
//!
//! Scope, stated plainly: this covers redb only, with an ideal disk model (SQLite and LMDB
//! have their own files: `power_loss_sqlite.rs`, `power_loss_lmdb.rs`). It does not cover a
//! disk that lies about sync (except as controls), bit rot, or a third power loss.

use driply_storage::{wrap_with_encryption, Backend, BackendOptions, Durability, Encryption, RedbBackend};
use redb::{BackendError, StorageBackend};
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};

const SECTOR: usize = 512;

#[derive(Clone, Debug)]
enum Pending {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

#[derive(Debug, Default)]
struct DiskState {
    /// What reads see: every write so far.
    view: Vec<u8>,
    /// What survives power loss for certain: the file as of the last sync.
    durable: Vec<u8>,
    /// Changes since the last sync, in the order they were made.
    pending: Vec<Pending>,
    /// Mutating operations performed so far (writes, length changes, syncs).
    ops: usize,
    /// Power fails just before the operation with this index.
    crash_at: Option<usize>,
    dead: bool,
    /// A broken disk, for checking that this test can notice one: sync does nothing.
    lies_about_sync: bool,
}

#[derive(Debug, Default)]
struct Disk(Mutex<DiskState>);

impl Disk {
    fn new(initial: Vec<u8>, crash_at: Option<usize>, lies: bool) -> Arc<Disk> {
        Arc::new(Disk(Mutex::new(DiskState {
            view: initial.clone(),
            durable: initial,
            crash_at,
            lies_about_sync: lies,
            ..DiskState::default()
        })))
    }
    fn dead(&self) -> bool {
        self.0.lock().unwrap().dead
    }
    fn ops(&self) -> usize {
        self.0.lock().unwrap().ops
    }
}

/// Counts the operation, or reports that the power is already out (or goes out now).
fn alive(s: &mut DiskState) -> bool {
    if s.dead {
        return false;
    }
    if s.crash_at == Some(s.ops) {
        s.dead = true;
        return false;
    }
    s.ops += 1;
    true
}

#[derive(Debug)]
struct PowerBackend(Arc<Disk>);

impl StorageBackend for PowerBackend {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.0 .0.lock().unwrap().view.len() as u64)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        let s = self.0 .0.lock().unwrap();
        let (start, end) = (offset as usize, offset as usize + out.len());
        if end > s.view.len() {
            return Err(BackendError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)));
        }
        out.copy_from_slice(&s.view[start..end]);
        Ok(())
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        let mut s = self.0 .0.lock().unwrap();
        if alive(&mut s) {
            s.view.resize(len as usize, 0);
            s.pending.push(Pending::SetLen(len));
        }
        Ok(())
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        let mut s = self.0 .0.lock().unwrap();
        if alive(&mut s) && !s.lies_about_sync {
            s.durable = s.view.clone();
            s.pending.clear();
        }
        Ok(())
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let mut s = self.0 .0.lock().unwrap();
        if alive(&mut s) {
            let end = offset as usize + data.len();
            if end > s.view.len() {
                s.view.resize(end, 0);
            }
            s.view[offset as usize..end].copy_from_slice(data);
            s.pending.push(Pending::Write(offset, data.to_vec()));
        }
        Ok(())
    }
}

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
}

#[derive(Clone, Copy, Debug)]
enum Survivors {
    /// Nothing written since the last sync survived.
    None,
    /// Everything written survived.
    All,
    /// A random subset, each write whole, dropped or torn.
    Random(u64),
}

/// The file as it could be found after the power failed.
fn surviving_file(s: &DiskState, survivors: Survivors) -> Vec<u8> {
    let mut img = s.durable.clone();
    let mut rng = Rng(match survivors {
        Survivors::Random(seed) => seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
        _ => 1,
    });
    for p in &s.pending {
        let fate = match survivors {
            Survivors::None => 0,
            Survivors::All => 1,
            Survivors::Random(_) => [0, 0, 1, 1, 1, 2][rng.below(6)], // dropped, whole, torn
        };
        match (p, fate) {
            (_, 0) => {}
            (Pending::SetLen(len), _) => img.resize(*len as usize, 0),
            (Pending::Write(off, data), 1) => apply_write(&mut img, *off as usize, data),
            (Pending::Write(off, data), _) => {
                // Torn: each 512-byte sector (aligned on the file, not on the write) survives or not.
                let (start, end) = (*off as usize, *off as usize + data.len());
                let mut pos = start;
                while pos < end {
                    let next = ((pos / SECTOR) + 1) * SECTOR;
                    let upto = next.min(end);
                    if rng.below(2) == 0 {
                        apply_write(&mut img, pos, &data[pos - start..upto - start]);
                    }
                    pos = upto;
                }
            }
        }
    }
    img
}

fn apply_write(img: &mut Vec<u8>, at: usize, data: &[u8]) {
    if at + data.len() > img.len() {
        img.resize(at + data.len(), 0);
    }
    img[at..at + data.len()].copy_from_slice(data);
}

type State = BTreeMap<Vec<u8>, Vec<u8>>;
/// One commit: keys to set to a value, or delete (`None`).
type Commit = Vec<(Vec<u8>, Option<Vec<u8>>)>;

fn workload() -> Vec<Commit> {
    let mut rng = Rng(0xD15C);
    let mut commits: Vec<Commit> = Vec::new();
    for i in 0..9u8 {
        let mut c: Commit = Vec::new();
        for j in 0..(1 + rng.below(4)) as u8 {
            let key = vec![1, i % 4, j];
            let len = [3usize, 100, 700, 5000, 30_000][rng.below(5)];
            c.push((key, Some((0..len).map(|n| (n as u8) ^ i).collect())));
        }
        if i % 3 == 2 {
            c.push((vec![1, 0, 0], None)); // deletes, and an overwrite of what came before
        }
        commits.push(c);
    }
    commits
}

fn states(commits: &[Commit]) -> Vec<State> {
    let mut all = vec![State::new()];
    let mut now = State::new();
    for c in commits {
        for (k, v) in c {
            match v {
                Some(v) => {
                    now.insert(k.clone(), v.clone());
                }
                None => {
                    now.remove(k);
                }
            }
        }
        all.push(now.clone());
    }
    all
}

fn options(durability: Durability) -> BackendOptions {
    BackendOptions { durability, ..BackendOptions::default() }
}

fn open_on(disk: Arc<Disk>, durability: Durability, enc: Option<&Encryption>) -> Result<Box<dyn Backend>, String> {
    let db = redb::Database::builder().create_with_backend(PowerBackend(disk)).map_err(|e| e.to_string())?;
    let backend =
        RedbBackend::from_database(db, "simulated.drip".into(), options(durability)).map_err(|e| e.to_string())?;
    wrap_with_encryption(Box::new(backend), enc).map_err(|e| e.to_string())
}

#[derive(Debug)]
struct Run {
    acked: usize,
    started: usize,
    /// Operations performed in total, drop included.
    total_ops: usize,
}

/// Run the workload on a disk that loses power at `crash_at` (or never), then return the
/// disk. `acked` counts commits that returned success while the power was still on.
fn run_workload(
    crash_at: Option<usize>,
    lies: bool,
    durability: Durability,
    enc: Option<&Encryption>,
) -> (Arc<Disk>, Run) {
    let disk = Disk::new(Vec::new(), crash_at, lies);
    let (mut acked, mut started) = (0, 0);
    if let Ok(backend) = open_on(disk.clone(), durability, enc) {
        for commit in workload() {
            started += 1;
            let Ok(mut w) = backend.write() else { break };
            let applied = commit.iter().try_for_each(|(k, v)| match v {
                Some(v) => w.put(k, v),
                None => w.delete(k).map(|_| ()),
            });
            let committed = applied.and_then(|()| w.commit());
            if committed.is_ok() && !disk.dead() {
                acked += 1;
            } else {
                break;
            }
        }
        // Closing the database is part of the run: power can fail during it too.
        drop(backend);
    }
    let total_ops = disk.ops();
    (disk, Run { acked, started, total_ops })
}

fn read_all(backend: &dyn Backend) -> Result<State, String> {
    let r = backend.read().map_err(|e| e.to_string())?;
    Ok(r.scan(&[1], &[0xFF], 1_000_000, false).map_err(|e| e.to_string())?.into_iter().collect())
}

/// Check one surviving file against the rules. `Err` describes the violation.
fn check(
    image: Vec<u8>,
    run: &Run,
    allowed: &[State],
    durability: Durability,
    enc: Option<&Encryption>,
) -> Result<&'static str, String> {
    let disk = Disk::new(image, None, false);
    let backend = match open_on(disk, durability, enc) {
        Ok(b) => b,
        Err(e) => {
            // A database that never finished being created may be unreadable, but one
            // that had acknowledged a commit must not be.
            return if run.acked == 0 {
                Ok("unopenable, nothing acknowledged")
            } else {
                Err(format!("cannot reopen: {e}"))
            };
        }
    };
    let state = read_all(&*backend).map_err(|e| format!("cannot read after reopening: {e}"))?;
    let lowest = if durability == Durability::Durable { run.acked } else { 0 };
    let highest = run.started.min(allowed.len() - 1);
    match (lowest..=highest).find(|&k| allowed[k] == state) {
        Some(_) => Ok("a whole number of commits"),
        None => Err(format!(
            "state of {} keys matches no whole number of commits between {lowest} and {highest} (acked {}, started {})",
            state.len(),
            run.acked,
            run.started
        )),
    }
}

/// Every power-failure point x several surviving files. Returns violations and a tally.
fn explore(durability: Durability, enc: Option<&Encryption>, lies: bool, variants: u64) -> (Vec<String>, usize, usize) {
    let allowed = states(&workload());
    let (_, full) = run_workload(None, lies, durability, enc);
    let (mut violations, mut images, mut mid_commit) = (Vec::new(), 0, 0);
    for crash_at in 0..=full.total_ops {
        let (disk, run) = run_workload(Some(crash_at), lies, durability, enc);
        let state = disk.0.lock().unwrap();
        mid_commit += usize::from(run.started > run.acked);
        let mut all: Vec<Survivors> = vec![Survivors::None, Survivors::All];
        all.extend((0..variants).map(|v| Survivors::Random(crash_at as u64 * 1000 + v)));
        for survivors in all {
            images += 1;
            let image = surviving_file(&state, survivors);
            let verdict = catch_unwind(AssertUnwindSafe(|| check(image, &run, &allowed, durability, enc)))
                .unwrap_or_else(|_| Err("PANIC while reopening or reading".to_string()));
            if let Err(why) = verdict {
                violations.push(format!("power lost before operation {crash_at}, survivors {survivors:?}: {why}"));
            }
        }
    }
    (violations, images, mid_commit)
}

fn report(name: &str, violations: &[String], images: usize, mid_commit: usize, at_least: usize) {
    eprintln!("{name}: {images} surviving files checked, {mid_commit} failure points fell inside a commit");
    assert!(
        violations.is_empty(),
        "{name}: {} violations, first: {:#?}",
        violations.len(),
        &violations[..violations.len().min(5)]
    );
    assert!(mid_commit >= at_least, "{name}: too few failure points inside a commit ({mid_commit}) to mean anything");
}

#[test]
fn durable_commits_survive_power_loss_at_every_point() {
    let (v, images, mid) = explore(Durability::Durable, None, false, 4);
    report("plaintext, durable", &v, images, mid, 50);
}

#[test]
fn durable_commits_survive_power_loss_with_encryption() {
    let enc = Encryption::raw_key([4; 32]);
    let (v, images, mid) = explore(Durability::Durable, Some(&enc), false, 3);
    report("encrypted, durable", &v, images, mid, 50);
}

/// Without sync, recent commits may be lost, but what remains must still be a whole
/// number of commits, never torn.
#[test]
fn unsynced_commits_may_be_lost_but_are_never_torn() {
    let (v, images, mid) = explore(Durability::NoSync, None, false, 4);
    report("plaintext, no sync", &v, images, mid, 5);
}

/// The check must be able to fail. On a disk whose sync does nothing, acknowledged
/// commits are lost, and this test has to say so.
#[test]
fn the_test_notices_a_disk_that_lies_about_sync() {
    let (violations, images, _) = explore(Durability::Durable, None, true, 2);
    eprintln!("lying disk: {} violations in {images} files", violations.len());
    assert!(!violations.is_empty(), "a disk that ignores sync went unnoticed: this test cannot detect lost commits");
}

// ---------------------------------------------------------------------------------------
// A second power loss, during recovery (or the first commit after it)
// ---------------------------------------------------------------------------------------
//
// Take a file the first power cut could have left. Reopen it on a fresh simulated disk
// whose durable state IS that file (it is what is on the platter now), let redb run its
// recovery, read everything, make one more commit (key [2, 0]) and close. Cut the power
// again before every file operation of that second run, rebuild the surviving files the
// same way (durable + any subset of later writes, whole, dropped or torn), and reopen.
// The rules:
//   * the first run's rules still hold: a whole number of the first run's commits, never
//     fewer than it acknowledged (durable mode), never more than it started;
//   * recovery never changes what it recovered: if the second run got as far as reading,
//     the state it read is the state found after the second power cut;
//   * the second run's own commit is all or nothing, and present if it was acknowledged
//     (durable mode).

const AFTER: &[u8] = &[2, 0];

#[derive(Debug, Default)]
struct Second {
    /// What the second run read after recovery, if it got that far with power on.
    observed: Option<State>,
    /// Operations recovery performed before the read (writes and syncs of the repair).
    recovery_ops: usize,
    extra_started: bool,
    extra_acked: bool,
    total_ops: usize,
}

fn run_second(
    image: Vec<u8>,
    crash_at: Option<usize>,
    lies: bool,
    durability: Durability,
    enc: Option<&Encryption>,
) -> (Arc<Disk>, Second) {
    let disk = Disk::new(image, crash_at, lies);
    let mut s = Second::default();
    let opened = catch_unwind(AssertUnwindSafe(|| open_on(disk.clone(), durability, enc)));
    if let Ok(Ok(backend)) = opened {
        if let Ok(state) = read_all(&*backend) {
            if !disk.dead() {
                s.observed = Some(state);
                s.recovery_ops = disk.ops();
            }
            s.extra_started = true;
            let committed = backend.write().and_then(|mut w| {
                w.put(AFTER, b"after")?;
                w.commit()
            });
            s.extra_acked = committed.is_ok() && !disk.dead();
        }
        drop(backend);
    }
    s.total_ops = disk.ops();
    (disk, s)
}

fn check_second(
    image: Vec<u8>,
    first: &Run,
    second: &Second,
    allowed: &[State],
    durability: Durability,
    enc: Option<&Encryption>,
) -> Result<(), String> {
    let backend = match open_on(Disk::new(image, None, false), durability, enc) {
        Ok(b) => b,
        Err(e) => {
            return if first.acked == 0 && !second.extra_acked { Ok(()) } else { Err(format!("cannot reopen: {e}")) }
        }
    };
    let mut state = read_all(&*backend).map_err(|e| format!("cannot read after reopening: {e}"))?;
    let extra = state.remove(AFTER);
    match &extra {
        Some(v) if v.as_slice() != b"after" => return Err("the second run's commit is torn".into()),
        Some(_) if !second.extra_started => return Err("a commit that never started is present".into()),
        None if second.extra_acked && durability == Durability::Durable => {
            return Err("the second run's acknowledged commit is lost".into())
        }
        _ => {}
    }
    let lowest = if durability == Durability::Durable { first.acked } else { 0 };
    let highest = first.started.min(allowed.len() - 1);
    if !(lowest..=highest).any(|k| allowed[k] == state) {
        return Err(format!(
            "state of {} keys matches no whole number of the first run's commits between {lowest} and {highest}",
            state.len()
        ));
    }
    if let Some(seen) = &second.observed {
        if *seen != state {
            return Err(format!(
                "recovery read {} keys, but after the second power cut {} keys are found",
                seen.len(),
                state.len()
            ));
        }
    }
    Ok(())
}

#[derive(Default)]
struct SecondTally {
    violations: Vec<String>,
    first_files: usize,
    second_points: usize,
    files: usize,
    /// Second-run failure points that fell inside recovery, after it had written something.
    inside_repair: usize,
    /// Second-run failure points inside the second run's commit.
    inside_extra_commit: usize,
}

/// `first_step`: try every `first_step`-th failure point of the first run.
fn explore_second(
    durability: Durability,
    enc: Option<&Encryption>,
    lies_second: bool,
    first_step: usize,
    variants: u64,
) -> SecondTally {
    let allowed = states(&workload());
    let (_, full) = run_workload(None, false, durability, enc);
    let mut t = SecondTally::default();
    for crash1 in (0..=full.total_ops).step_by(first_step) {
        let (disk1, run1) = run_workload(Some(crash1), false, durability, enc);
        let state1 = disk1.0.lock().unwrap();
        for s1 in [Survivors::None, Survivors::All, Survivors::Random(crash1 as u64 * 7919 + 1)] {
            let image1 = surviving_file(&state1, s1);
            // Only files the first run's rules accept are worth recovering again.
            if check(image1.clone(), &run1, &allowed, durability, enc).is_err() {
                t.violations.push(format!("first cut before operation {crash1}, {s1:?}: already wrong"));
                continue;
            }
            t.first_files += 1;
            let (_, clean) = run_second(image1.clone(), None, lies_second, durability, enc);
            for crash2 in 0..=clean.total_ops {
                let (disk2, run2) = run_second(image1.clone(), Some(crash2), lies_second, durability, enc);
                t.second_points += 1;
                // Recovery's own operations come first: opening redb on a file that was not
                // closed cleanly repairs it, writing and syncing before the read.
                t.inside_repair += usize::from(crash2 > 0 && crash2 < clean.recovery_ops);
                t.inside_extra_commit += usize::from(run2.extra_started && !run2.extra_acked);
                let state2 = disk2.0.lock().unwrap();
                let mut all = vec![Survivors::None, Survivors::All];
                all.extend((0..variants).map(|v| Survivors::Random((crash1 * 1000 + crash2) as u64 * 31 + v)));
                for s2 in all {
                    t.files += 1;
                    let image2 = surviving_file(&state2, s2);
                    let verdict = catch_unwind(AssertUnwindSafe(|| {
                        check_second(image2, &run1, &run2, &allowed, durability, enc)
                    }))
                    .unwrap_or_else(|_| Err("PANIC while reopening or reading".to_string()));
                    if let Err(why) = verdict {
                        t.violations.push(format!(
                            "first cut before operation {crash1} ({s1:?}), second cut before operation {crash2} ({s2:?}): {why}"
                        ));
                    }
                }
            }
        }
    }
    t
}

fn report_second(name: &str, t: &SecondTally) {
    eprintln!(
        "{name}: {} first-cut files recovered again, {} second-cut points ({} inside recovery after it wrote, {} inside the next commit), {} surviving files checked, {} violations",
        t.first_files,
        t.second_points,
        t.inside_repair,
        t.inside_extra_commit,
        t.files,
        t.violations.len()
    );
}

fn assert_second(name: &str, t: &SecondTally) {
    report_second(name, t);
    assert!(
        t.violations.is_empty(),
        "{name}: {} violations, first: {:#?}",
        t.violations.len(),
        &t.violations[..t.violations.len().min(5)]
    );
    // Success guard: the second cuts must land inside recovery's own writes and inside
    // the next commit, or this proves little.
    assert!(t.inside_repair >= 20, "{name}: only {} second cuts fell inside recovery", t.inside_repair);
    assert!(
        t.inside_extra_commit >= 20,
        "{name}: only {} second cuts fell inside the next commit",
        t.inside_extra_commit
    );
}

#[test]
fn a_second_power_loss_during_recovery_keeps_whole_commits() {
    let step = if cfg!(debug_assertions) { 5 } else { 1 };
    let t = explore_second(Durability::Durable, None, false, step, 2);
    assert_second("redb durable, second power loss", &t);
}

#[test]
fn a_second_power_loss_during_recovery_keeps_whole_commits_with_encryption() {
    let enc = Encryption::raw_key([4; 32]);
    let step = if cfg!(debug_assertions) { 9 } else { 2 };
    let t = explore_second(Durability::Durable, Some(&enc), false, step, 1);
    assert_second("redb durable encrypted, second power loss", &t);
}

#[test]
fn a_second_power_loss_during_recovery_without_sync_is_never_torn() {
    let step = if cfg!(debug_assertions) { 6 } else { 1 };
    let t = explore_second(Durability::NoSync, None, false, step, 2);
    report_second("redb no sync, second power loss", &t);
    assert!(
        t.violations.is_empty(),
        "{} violations, first: {:#?}",
        t.violations.len(),
        &t.violations[..t.violations.len().min(5)]
    );
}

/// The second-run check must be able to fail: if the disk ignores sync during the second
/// run, its acknowledged commit is lost, and that has to be seen.
#[test]
fn the_second_power_loss_check_notices_a_disk_that_lies_about_sync() {
    let t = explore_second(Durability::Durable, None, true, 12, 1);
    report_second("redb, lying disk in the second run", &t);
    assert!(!t.violations.is_empty(), "a disk that ignores sync during recovery went unnoticed");
}

fn open_and_read(image: Vec<u8>) -> Result<State, String> {
    let backend = open_on(Disk::new(image, None, false), Durability::Durable, None)?;
    read_all(&*backend)
}

/// Like `open_and_read`, but redb verifies the checksum of every page on open.
fn open_verified_and_read(image: Vec<u8>) -> Result<State, String> {
    let db = redb::Database::builder()
        .set_check_integrity_on_open(true)
        .create_with_backend(PowerBackend(Disk::new(image, None, false)))
        .map_err(|e| e.to_string())?;
    let backend = RedbBackend::from_database(db, "simulated.drip".into(), options(Durability::Durable))
        .map_err(|e| e.to_string())?;
    read_all(&backend)
}

/// Random damage to a valid file, the same cases for every strategy.
fn damage(valid: &[u8], rng: &mut Rng) -> (Vec<u8>, usize) {
    let mut img = valid.to_vec();
    let how = rng.below(4);
    match how {
        0 => (0..1 + rng.below(8)).for_each(|_| {
            let at = rng.below(img.len());
            img[at] ^= 1 << rng.below(8);
        }),
        1 => (0..1 + rng.below(8)).for_each(|_| {
            let at = rng.below(16_384.min(img.len()));
            img[at] ^= 1 << rng.below(8);
        }),
        2 => img.truncate(rng.below(img.len())),
        _ => {
            let at = rng.below(img.len());
            let end = (at + 1 + rng.below(SECTOR * 4)).min(img.len());
            img[at..end].fill(0);
        }
    }
    (img, how)
}

/// The prototype for T28: with verification on open, damage is refused with an error and
/// never panics or aborts. The same 3000 damaged files that crash a plain open are used.
/// A file may still open when the damage fell in unused space or a slack byte; then the
/// contents must be exactly the original, because every used page has a checksum.
#[test]
fn verified_open_refuses_every_damaged_file() {
    let (disk, _) = run_workload(None, false, Durability::Durable, None);
    let valid = disk.0.lock().unwrap().view.clone();
    assert!(open_verified_and_read(valid.clone()).is_ok(), "the undamaged file must pass verification");
    let expected = states(&workload()).pop().unwrap();
    let mut rng = Rng(0xBAD);
    let (mut refused, mut intact, mut wrong, mut panics) = (0, 0, Vec::new(), Vec::new());
    for case in 0..3000 {
        let (img, how) = damage(&valid, &mut rng);
        match catch_unwind(AssertUnwindSafe(|| open_verified_and_read(img))) {
            Err(_) => panics.push(format!("case {case} (kind {how})")),
            Ok(Err(_)) => refused += 1,
            Ok(Ok(state)) if state == expected => intact += 1,
            Ok(Ok(_)) => wrong.push(format!("case {case} (kind {how})")),
        }
    }
    eprintln!(
        "verified open: {refused} refused, {intact} opened with intact contents, {} wrong data, {} panics",
        wrong.len(),
        panics.len()
    );
    assert!(wrong.is_empty(), "verified open returned WRONG DATA for {:?}", &wrong[..wrong.len().min(5)]);
    assert!(panics.is_empty(), "verified open panicked for {:?}", &panics[..panics.len().min(5)]);
    assert!(refused > 1000, "too few refusals ({refused}): the damage may not be reaching used pages");
}

/// A damaged file must be refused with an error, never take the process down. This is
/// not about power loss as such: it is what an application sees if a disk misbehaves.
/// Random single-byte flips (anywhere, and in the header region), truncations and
/// zeroed ranges are applied to a valid file.
#[test]
#[ignore = "FINDING: redb 5.0.1 can panic, and then abort the whole process, on a damaged file (see docs/threat-model.md T28). Aborting kills the test runner, so this is run by hand: POWER_LOSS_TRACE=1 cargo test --release -p driply-storage --test power_loss -- --ignored --nocapture"]
fn damaged_redb_files_are_refused_not_panicked() {
    let (disk, _) = run_workload(None, false, Durability::Durable, None);
    let valid = disk.0.lock().unwrap().view.clone();
    assert!(open_and_read(valid.clone()).is_ok(), "the undamaged file must open");
    let mut rng = Rng(0xBAD);
    let (mut panics, mut refused, mut opened_with_other_data) = (Vec::new(), 0, 0);
    let expected = states(&workload()).pop().unwrap();
    for case in 0..3000 {
        let (img, how) = damage(&valid, &mut rng);
        if std::env::var("POWER_LOSS_TRACE").is_ok() {
            eprintln!("TRACE case {case} kind {how}");
        }
        match catch_unwind(AssertUnwindSafe(|| open_and_read(img))) {
            Err(_) => panics.push(format!("case {case} (damage kind {how})")),
            Ok(Err(_)) => refused += 1,
            Ok(Ok(state)) => opened_with_other_data += usize::from(state != expected),
        }
    }
    eprintln!(
        "damaged files: {refused} refused, {opened_with_other_data} opened with different contents, {} panicked",
        panics.len()
    );
    assert!(
        panics.is_empty(),
        "redb panicked on {} damaged files, first: {:?}",
        panics.len(),
        &panics[..panics.len().min(5)]
    );
}

/// Cost of verification on open, measured on real files. Run by hand:
/// `cargo test --release -p driply-storage --test power_loss -- --ignored --nocapture verify_cost`
#[test]
#[ignore = "timing measurement, run by hand"]
fn verify_cost() {
    use std::time::Instant;
    for mib in [10usize, 100, 500, 1000] {
        let path = std::env::temp_dir().join(format!("driply-verify-cost-{}-{mib}.redb", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let db = redb::Database::create(&path).unwrap();
            let table: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("kv");
            let value = vec![7u8; 1024];
            let per_txn = 4096; // 4 MiB a commit
            for t in 0..(mib * 256 / per_txn).max(1) {
                let mut w = db.begin_write().unwrap();
                w.set_durability(redb::Durability::None).unwrap();
                {
                    let mut tb = w.open_table(table).unwrap();
                    for i in 0..per_txn {
                        tb.insert(((t * per_txn + i) as u64).to_be_bytes().as_slice(), value.as_slice()).unwrap();
                    }
                }
                w.commit().unwrap();
            }
            let w = db.begin_write().unwrap();
            w.commit().unwrap(); // a durable commit ends the run
        }
        let size = std::fs::metadata(&path).unwrap().len() >> 20;
        let time = |verify: bool| {
            let start = Instant::now();
            let db = redb::Database::builder().set_check_integrity_on_open(verify).create(&path).unwrap();
            let t = start.elapsed();
            drop(db);
            t
        };
        let plain = time(false);
        let verified = time(true);
        let verified_again = time(true);
        eprintln!("{size} MiB file: plain open {plain:?}, verified open {verified:?} / {verified_again:?}");
        let _ = std::fs::remove_file(&path);
    }
}
