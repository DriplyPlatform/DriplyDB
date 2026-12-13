//! Power loss while `Db::open_migrating` writes its pre-migration backup and then
//! migrates (ADR 0004, experimental). Windows only.
//!
//! The backup is written through the real filesystem (`Db::backup`: a new database under
//! `<dest>.partial`, flushed, then renamed to `<dest>`), so it cannot be put on the
//! simulated disk of `migration_power_loss.rs`. Instead the whole call runs ONCE on real
//! files while every file operation in the directory is recorded by intercepting the
//! Windows calls the test executable makes (`driply-storage/tests/winfs`: creates,
//! writes, flushes, renames, deletes). Then, for EVERY point of that log, the files a power
//! cut could leave are rebuilt (each file: what was flushed, plus any subset of later
//! writes, whole, dropped or torn at 512-byte sectors; names: a prefix of the creates,
//! renames and deletes) and checked:
//!   * the original opens, at a format version between 1 + steps acknowledged and
//!     1 + steps started, with exactly the contents an uninterrupted run has at that
//!     version: the backup never damages it, and the migration never half-applies;
//!   * `<dest>` is either absent or opens as an exact copy of the pre-migration contents;
//!     anything incomplete exists only under the temporary name `<dest>.partial`;
//!   * with names journaled (any flush forces earlier creates and renames to disk, as on
//!     NTFS and ext4 in ordered mode): once a migration step is on disk, so is `<dest>`.
//!     With the strictest model (a rename may be lost however much is flushed after it,
//!     which a filesystem that needs a directory sync allows) this last rule is not
//!     required, only counted: see docs/threat-model.md T30.
//!
//! Limits: Windows only (the recorder patches the Windows import table); redb only; an
//! ideal disk except for the controls; the journal model for names is an assumption.

#![cfg(windows)]

#[path = "../../driply-storage/tests/winfs/mod.rs"]
mod winfs;

use driply_core::{BackendKind, Db, Durability, MigrationPlan, MigrationPolicy, MigrationStep, Options, Result, Value};
use driply_storage::{open_backend, BackendOptions, KvRead, KvWrite};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use winfs::{Ev, Lies, Names, Recorder, Recording, Snapshot, Survivors};

const DB: &str = "db.drip";
const DEST: &str = "backup.drip";
const PARTIAL: &str = "backup.drip.partial";

// ---- the test-only plan v1 -> v3 --------------------------------------------------------

const REC: u8 = 0xF0;
const IDX: u8 = 0xF1;
const MOVED: u8 = 0xF2;
const COUNTER: &[u8] = &[0xF3, b'n'];
const RECORDS: u16 = 64;

fn range(kv: &dyn KvRead, prefix: u8) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    kv.scan(&[prefix], &[prefix + 1], usize::MAX, false)
}
fn bump(kv: &mut dyn KvWrite) -> Result<()> {
    let n = kv.get(COUNTER)?.map_or(0, |b| u64::from_be_bytes(b.try_into().unwrap()));
    kv.put(COUNTER, &(n + 1).to_be_bytes())
}
/// v1 -> v2: append a byte to every record and add an index entry.
fn s1(kv: &mut dyn KvWrite) -> Result<()> {
    winfs::mark("step");
    for (k, mut v) in range(kv, REC)? {
        v.push(0x02);
        kv.put(&k, &v)?;
        let mut ik = k.clone();
        ik[0] = IDX;
        kv.put(&ik, &(v.len() as u64).to_be_bytes())?;
    }
    bump(kv)
}
/// v2 -> v3: move every record to a new prefix, reversing its value.
fn s2(kv: &mut dyn KvWrite) -> Result<()> {
    winfs::mark("step");
    for (k, mut v) in range(kv, REC)? {
        kv.delete(&k)?;
        let mut nk = k.clone();
        nk[0] = MOVED;
        v.reverse();
        kv.put(&nk, &v)?;
    }
    bump(kv)
}
const STEPS: [fn(&mut dyn KvWrite) -> Result<()>; 2] = [s1, s2];

fn plan(n: usize) -> MigrationPlan {
    let names = ["append+index", "move"];
    MigrationPlan::new(
        1,
        (0..n).map(|i| MigrationStep { from: 1 + i as u64, name: names[i], apply: STEPS[i] }).collect(),
    )
    .unwrap()
}

fn options(durability: Durability) -> Options {
    Options { durability, ..Options::default() }
}

// ---- files ------------------------------------------------------------------------------

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Dir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let d = std::env::temp_dir().join(format!(
            "driply-mbpl-{}-{tag}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type Dump = Vec<(Vec<u8>, Vec<u8>)>;

fn dump_file(path: &Path, durability: Durability) -> std::result::Result<Dump, String> {
    let opts = BackendOptions { create: false, durability, ..BackendOptions::default() };
    let b = std::panic::catch_unwind(|| open_backend(BackendKind::Redb, path, opts))
        .map_err(|_| "PANIC while opening".to_string())?
        .map_err(|e| e.to_string())?;
    let r = b.read().map_err(|e| e.to_string())?;
    r.scan(&[], &[0xFF, 0xFF], usize::MAX, false).map_err(|e| e.to_string())
}

fn version_of(d: &Dump) -> Option<u64> {
    let key = driply_core::meta_key("format_version");
    let v = &d.iter().find(|(k, _)| *k == key)?.1;
    Some(u64::from_be_bytes(v.as_slice().try_into().ok()?))
}

/// A closed format-1 database at `path`: raw records plus ordinary user data.
fn make_v1(path: &Path, durability: Durability) {
    let backend = open_backend(
        BackendKind::Redb,
        path,
        BackendOptions { create: true, durability: Durability::Durable, ..BackendOptions::default() },
    )
    .unwrap();
    {
        let mut w = backend.write().unwrap();
        for i in 0..RECORDS {
            let [hi, lo] = i.to_be_bytes();
            let len = 200 + (i as usize * 37) % 900;
            w.put(&[REC, hi, lo], &(0..len).map(|n| (n as u8) ^ lo).collect::<Vec<_>>()).unwrap();
        }
        w.commit().unwrap();
    }
    let db = Db::with_backend(backend, &options(durability)).unwrap();
    for i in 0..20 {
        db.put("people", &format!("p{i}"), &Value::map([("n", Value::Int(i))])).unwrap();
    }
    db.update(|t| t.put("people", "last", &Value::Int(-1))).unwrap();
    drop(db);
}

/// What the original holds after an uninterrupted run of the first `n` steps.
fn references(durability: Durability) -> Vec<Dump> {
    (0..=STEPS.len())
        .map(|n| {
            let d = Dir::new("ref");
            make_v1(&d.path(DB), durability);
            drop(
                Db::open_migrating(d.path(DB), options(durability), &plan(n), MigrationPolicy::Migrate, None).unwrap(),
            );
            let dump = dump_file(&d.path(DB), durability).unwrap();
            assert_eq!(version_of(&dump), Some(1 + n as u64));
            dump
        })
        .collect()
}

/// The recorded run: `open_migrating` with a backup, then close.
fn record(durability: Durability) -> Recording {
    let dir = Dir::new("record");
    make_v1(&dir.path(DB), durability);
    let rec = Recorder::start(&dir.0, &[]);
    let dest = dir.path(DEST);
    let db = Db::open_migrating(
        dir.path(DB),
        options(durability),
        &plan(STEPS.len()),
        MigrationPolicy::Migrate,
        Some(&dest),
    )
    .unwrap();
    winfs::mark("opened"); // every step's commit has returned
    drop(db);
    let r = rec.finish();
    assert!(dest.exists() && !dir.path(PARTIAL).exists(), "the recorded run did not leave the backup in place");
    r
}

// ---- checks -----------------------------------------------------------------------------

struct Counts {
    started: usize,
    acked: usize,
}

/// Steps whose apply ran, and steps whose commit returned (a step's commit has returned
/// when the next step starts, or when `open_migrating` returned).
fn counts(snap: &Snapshot) -> Counts {
    let steps = snap.marks.iter().filter(|m| **m == "step").count();
    let opened = snap.marks.contains(&"opened");
    Counts { started: steps, acked: if opened { steps } else { steps.saturating_sub(1) } }
}

#[derive(Debug, Default)]
struct Tally {
    violations: Vec<String>,
    points: usize,
    file_sets: usize,
    /// Failure points inside the backup (after the temporary file appeared, before the rename).
    inside_backup: usize,
    /// Failure points inside a migration step's commit.
    inside_step: usize,
    /// File sets with an exact backup under the final name.
    backup_present: usize,
    /// File sets with only the temporary name.
    partial_only: usize,
    /// Strict names: the original had a step on disk but the backup was not under its name.
    migrated_without_backup_strict: usize,
}

#[allow(clippy::too_many_arguments)]
fn check(
    dir: &Dir,
    files: &BTreeMap<String, Vec<u8>>,
    c: &Counts,
    refs: &[Dump],
    durability: Durability,
    names: Names,
    t: &mut Tally,
) -> std::result::Result<(), String> {
    for name in files.keys() {
        if ![DB, DEST, PARTIAL].contains(&name.as_str()) {
            return Err(format!("unexpected file {name}"));
        }
    }
    Snapshot::write_to(&dir.0, files);
    // The original.
    if !files.contains_key(DB) {
        return Err("the original is gone".into());
    }
    let found = dump_file(&dir.path(DB), durability).map_err(|e| format!("the original does not open: {e}"))?;
    let v = version_of(&found).ok_or("the original has no readable format_version")?;
    let lowest = if durability == Durability::Durable { 1 + c.acked as u64 } else { 1 };
    let highest = 1 + c.started.min(STEPS.len()) as u64;
    if v < lowest || v > highest {
        return Err(format!("original at version {v}, outside {lowest}..={highest}"));
    }
    if found != refs[(v - 1) as usize] {
        return Err(format!("original at version {v} does not hold that version's contents"));
    }
    // The backup under its final name.
    if files.contains_key(DEST) {
        let b = dump_file(&dir.path(DEST), durability).map_err(|e| format!("{DEST} exists but does not open: {e}"))?;
        if b != refs[0] {
            return Err(format!(
                "{DEST} opens but is not the pre-migration contents ({} pairs, want {})",
                b.len(),
                refs[0].len()
            ));
        }
        t.backup_present += 1;
    } else if files.contains_key(PARTIAL) {
        t.partial_only += 1;
    }
    if v > 1 && !files.contains_key(DEST) {
        match names {
            Names::Journaled => return Err(format!("original migrated to version {v} but {DEST} is missing")),
            Names::Strict => t.migrated_without_backup_strict += 1,
        }
    }
    Ok(())
}

fn explore(durability: Durability, lies: Lies, variants: u64) -> Tally {
    let rec = record(durability);
    assert!(rec.problems.is_empty(), "file calls the model cannot describe: {:?}", rec.problems);
    let refs = references(durability);
    let dir = Dir::new("replay");
    let mut t = Tally::default();
    let mut partial_exists = false;
    for upto in 0..=rec.log.len() {
        if upto > 0 {
            match &rec.log[upto - 1] {
                Ev::Create { name, .. } if name == PARTIAL => partial_exists = true,
                Ev::Rename { from, .. } if from == PARTIAL => partial_exists = false,
                _ => {}
            }
        }
        let snap = rec.snapshot(upto, lies);
        let c = counts(&snap);
        t.points += 1;
        t.inside_backup += usize::from(partial_exists);
        t.inside_step += usize::from(c.started > c.acked);
        let mut runs: Vec<(Names, Survivors)> = vec![
            (Names::Strict, Survivors::None),
            (Names::Strict, Survivors::All),
            (Names::Journaled, Survivors::None),
        ];
        for v in 0..variants {
            let seed = upto as u64 * 1000 + v;
            runs.push((Names::Strict, Survivors::Random(seed)));
            runs.push((Names::Journaled, Survivors::Random(seed + 500)));
        }
        for (names, s) in runs {
            t.file_sets += 1;
            let files = snap.files_after(names, s);
            if let Err(why) = check(&dir, &files, &c, &refs, durability, names, &mut t) {
                t.violations
                    .push(format!("power lost after event {upto} of {} ({names:?}, {s:?}): {why}", rec.log.len()));
            }
        }
    }
    t
}

fn report(name: &str, t: &Tally) {
    eprintln!(
        "{name}: {} failure points ({} inside the backup, {} inside a step's commit), {} file sets, backup under its name in {}, only the temporary file in {}, migrated without the backup under its name (strict names, counted only) {}, {} violations",
        t.points,
        t.inside_backup,
        t.inside_step,
        t.file_sets,
        t.backup_present,
        t.partial_only,
        t.migrated_without_backup_strict,
        t.violations.len()
    );
}

fn assert_clean(name: &str, t: &Tally) {
    report(name, t);
    assert!(
        t.violations.is_empty(),
        "{name}: {} violations, first: {:#?}",
        t.violations.len(),
        &t.violations[..t.violations.len().min(5)]
    );
    // Success guard: failure points inside the backup and inside the steps, and files
    // with and without the backup, or the checks prove little.
    assert!(t.inside_backup >= 10, "{name}: only {} failure points inside the backup", t.inside_backup);
    assert!(t.inside_step >= 4, "{name}: only {} failure points inside a step", t.inside_step);
    assert!(t.backup_present > 0 && t.partial_only > 0, "{name}: backup outcomes not all seen: {t:?}");
}

/// The recording must contain the backup's file operations.
#[test]
fn the_backup_and_migration_file_calls_are_observed() {
    let hooked = winfs::hooked();
    eprintln!("hooked: {hooked:?}");
    let rec = record(Durability::Durable);
    let n = |f: &dyn Fn(&Ev) -> bool| rec.log.iter().filter(|e| f(e)).count();
    let creates = n(&|e| matches!(e, Ev::Create { name, .. } if name == PARTIAL));
    let renames = n(&|e| matches!(e, Ev::Rename { from, to } if from == PARTIAL && to == DEST));
    let writes = n(&|e| matches!(e, Ev::Write { .. }));
    let flushes = n(&|e| matches!(e, Ev::Flush { .. }));
    let steps = n(&|e| matches!(e, Ev::Mark("step")));
    eprintln!(
        "recording: {} events: {creates} create of the temporary file, {renames} rename to the final name, {writes} writes, {flushes} flushes, {steps} steps; problems {:?}",
        rec.log.len(),
        rec.problems
    );
    assert!(rec.problems.is_empty());
    assert_eq!((creates, renames, steps), (1, 1, STEPS.len()));
    assert!(writes > 10 && flushes > 4, "the redb writes and flushes are not seen");
    // Order: the temporary file is flushed after its last write and before the rename,
    // and no migration step starts before the rename. (The original IS written before
    // that: opening redb commits an empty transaction that creates its table if needed.
    // That commit changes no contents; the exploration below covers power loss in it.)
    let partial_id = rec.log.iter().find_map(|e| match e {
        Ev::Create { name, id } if name == PARTIAL => Some(*id),
        _ => None,
    });
    let rename_at = rec.log.iter().position(|e| matches!(e, Ev::Rename { .. })).unwrap();
    let last_write =
        rec.log.iter().rposition(|e| matches!(e, Ev::Write { id, .. } if Some(*id) == partial_id)).unwrap();
    assert!(
        rec.log[last_write..rename_at].iter().any(|e| matches!(e, Ev::Flush { id } if Some(*id) == partial_id)),
        "the backup is not flushed between its last write and the rename"
    );
    assert!(
        !rec.log[..rename_at].iter().any(|e| matches!(e, Ev::Mark("step"))),
        "a migration step started before the backup was in place"
    );
}

#[test]
fn power_loss_during_the_backup_or_the_migration_after_it() {
    let t = explore(Durability::Durable, Lies::default(), if cfg!(debug_assertions) { 2 } else { 5 });
    assert_clean("backup then migration, durable", &t);
}

#[test]
fn power_loss_during_the_backup_or_the_migration_after_it_without_sync() {
    let t = explore(Durability::NoSync, Lies::default(), if cfg!(debug_assertions) { 2 } else { 5 });
    assert_clean("backup then migration, no sync", &t);
}

/// The check must be able to fail: if flushing did nothing, the rename could reach the
/// disk before the backup's bytes, and a false backup would appear under the final name.
#[test]
fn the_backup_check_notices_a_disk_that_ignores_flush() {
    let t = explore(Durability::Durable, Lies { flush: true, write_through: false }, 2);
    report("backup, flush ignored", &t);
    assert!(!t.violations.is_empty(), "a disk that ignores flush went unnoticed");
}
