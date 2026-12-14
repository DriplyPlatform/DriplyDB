//! Power loss for the LMDB backend (DRIP-003, DRIP-008). Two checks.
//!
//! 1. On Windows, the write ORDER is observed (`observed` at the end of this file): LMDB's
//!    `WriteFile`, `GetOverlappedResult` and `FlushFileBuffers` calls are intercepted by
//!    patching the test executable's import table (`tests/winfs`), recorded during a real
//!    run, and replayed at every event under the same disk model as the redb and SQLite
//!    tests. This is the strong check; it exists on Windows only.
//!
//! 2. On every platform, a WEAKER check that does not observe the order (below). LMDB maps
//!    the file into memory and calls the operating system directly, so outside Windows its
//!    file calls are not intercepted here. What this tests is the other half of its commit
//!    protocol.
//!
//! LMDB never overwrites a page the last committed state uses; a commit writes new pages
//! into free space, syncs, and only then overwrites one of two meta pages (0 and 1) to
//! publish them. If that ordering holds, then after a power failure the file is one of:
//!   * the old file plus ANY subset of the new commit's data pages, with the old meta page:
//!     must open as the previous commit;
//!   * the old file plus all the new data pages and the new meta page: the new commit.
//!
//! The test takes a snapshot of the real file after every commit of a real workload,
//! builds exactly those files from every consecutive pair of snapshots (subsets are random;
//! some pages are torn at 512-byte sector boundaries), reopens each with LMDB, and checks
//! the contents. A NEGATIVE CONTROL builds the file the ordering exists to prevent (new meta
//! page, only some of the data) and requires that it is detected as damaged, which shows the
//! check can fail.
//!
//! Not covered by the weaker check: whether LMDB really syncs data before the meta page
//! (the Windows check covers that); a torn meta page (LMDB assumes a single-sector write
//! is atomic, which is the same assumption the redb and SQLite models make). Not covered
//! by either: the write order on Linux and macOS (`pwrite` and `fdatasync` are not
//! intercepted); a disk that lies about sync, except as a control. `Durability::NoSync` is
//! explored on Windows by hand and is a finding (docs/threat-model.md T32).

#![cfg(feature = "lmdb")]

use driply_storage::{Backend, BackendOptions, Durability, LmdbBackend};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

// LMDB uses the operating system's page size: 16 KiB on Apple silicon, 4 KiB elsewhere we test.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
const PAGE: usize = 16384;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
const PAGE: usize = 4096;
const SECTOR: usize = 512;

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

type State = BTreeMap<Vec<u8>, Vec<u8>>;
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
            c.push((vec![1, 0, 0], None));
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

fn options() -> BackendOptions {
    BackendOptions { durability: Durability::Durable, max_size_bytes: 32 * 1024 * 1024, ..BackendOptions::default() }
}

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Dir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let d = std::env::temp_dir().join(format!(
            "driply-pllmdb-{}-{tag}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
    fn db(&self) -> PathBuf {
        self.0.join("test.drip")
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn read_all(backend: &dyn Backend) -> Result<State, String> {
    let r = backend.read().map_err(|e| e.to_string())?;
    Ok(r.scan(&[1], &[0xFF], 1_000_000, false).map_err(|e| e.to_string())?.into_iter().collect())
}

/// The file after the database was created (index 0) and after each commit.
fn snapshots() -> Vec<Vec<u8>> {
    let dir = Dir::new("record");
    let backend = LmdbBackend::open(dir.db(), options()).unwrap();
    let mut snaps = vec![std::fs::read(dir.db()).unwrap()];
    for commit in workload() {
        let mut w = backend.write().unwrap();
        for (k, v) in &commit {
            match v {
                Some(v) => w.put(k, v).unwrap(),
                None => {
                    w.delete(k).unwrap();
                }
            }
        }
        w.commit().unwrap();
        snaps.push(std::fs::read(dir.db()).unwrap());
    }
    snaps
}

fn page(img: &[u8], n: usize) -> Option<&[u8]> {
    img.get(n * PAGE..(n + 1) * PAGE)
}

/// Pages that differ between two snapshots, split into meta pages (0 and 1) and the rest.
fn changed(a: &[u8], b: &[u8]) -> (Vec<usize>, Vec<usize>) {
    let n = a.len().max(b.len()).div_ceil(PAGE);
    let (mut meta, mut data) = (Vec::new(), Vec::new());
    for p in 0..n {
        if page(a, p) != page(b, p) {
            if p < 2 {
                meta.push(p);
            } else {
                data.push(p);
            }
        }
    }
    (meta, data)
}

fn put_page(img: &mut Vec<u8>, from: &[u8], p: usize, rng: &mut Rng, torn: bool) {
    let Some(src) = page(from, p) else { return };
    if img.len() < (p + 1) * PAGE {
        img.resize((p + 1) * PAGE, 0);
    }
    if !torn {
        img[p * PAGE..(p + 1) * PAGE].copy_from_slice(src);
        return;
    }
    for s in 0..PAGE / SECTOR {
        if rng.below(2) == 0 {
            let (lo, hi) = (p * PAGE + s * SECTOR, p * PAGE + (s + 1) * SECTOR);
            img[lo..hi].copy_from_slice(&src[s * SECTOR..(s + 1) * SECTOR]);
        }
    }
}

/// Open an image with LMDB and return its contents, then prove it still takes a write.
fn open_image(dir: &Dir, img: &[u8]) -> Result<State, String> {
    open_image_then(dir, img, true)
}

fn open_image_then(dir: &Dir, img: &[u8], write_after: bool) -> Result<State, String> {
    let _ = std::fs::remove_file(dir.db());
    let _ = std::fs::remove_file(format!("{}-lock", dir.db().display()));
    std::fs::write(dir.db(), img).unwrap();
    let opened =
        std::panic::catch_unwind(|| LmdbBackend::open(dir.db(), BackendOptions { create: false, ..options() }));
    let backend = match opened {
        Ok(Ok(b)) => b,
        Ok(Err(e)) => return Err(format!("cannot open: {e}")),
        Err(_) => return Err("PANIC while opening".into()),
    };
    let state = read_all(&backend).map_err(|e| format!("cannot read: {e}"))?;
    if !write_after {
        return Ok(state);
    }
    let mut w = backend.write().map_err(|e| format!("not writable: {e}"))?;
    w.put(&[2, 0], b"after").map_err(|e| e.to_string())?;
    w.commit().map_err(|e| format!("commit after recovery: {e}"))?;
    Ok(state)
}

#[test]
fn lmdb_recovers_from_any_subset_of_a_commits_pages() {
    let snaps = snapshots();
    assert!(snaps.iter().all(|s| s.len() % PAGE == 0), "the file is not a whole number of pages");
    let allowed = states(&workload());
    assert_eq!(snaps.len(), allowed.len());
    let dir = Dir::new("replay");
    let mut rng = Rng(0x10AD);
    let (mut images, mut violations, mut with_data_pages) = (0usize, Vec::<String>::new(), 0usize);
    let (mut control_total, mut control_detected) = (0usize, 0usize);

    for i in 1..snaps.len() {
        let (a, b) = (&snaps[i - 1], &snaps[i]);
        let (meta, data) = changed(a, b);
        assert!(
            !meta.is_empty() && !data.is_empty(),
            "commit {i} changed no meta or data page: the diff is not seeing the commit"
        );
        with_data_pages += data.len();

        // The new commit fully on disk: must be the new state.
        images += 1;
        match open_image(&dir, b) {
            Ok(s) if s == allowed[i] => {}
            other => violations.push(format!("commit {i} complete: {:?}", other.map(|s| s.len()))),
        }

        // Old meta page(s), any subset of the new data pages (whole, torn, or missing): old state.
        let variants: Vec<Option<usize>> = std::iter::once(Some(0)) // none arrived
            .chain(std::iter::once(None)) // all arrived
            .chain((0..8).map(|v| Some(1 + v)))
            .collect();
        for v in variants {
            let mut img = a.clone();
            for &p in &data {
                let arrived = match v {
                    Some(0) => false,
                    None => true,
                    Some(_) => rng.below(3) != 0,
                };
                if arrived {
                    let torn = v.is_some() && v != Some(0) && rng.below(4) == 0;
                    put_page(&mut img, b, p, &mut rng, torn);
                }
            }
            // A longer file than the old one is also what a power loss after extending leaves.
            images += 1;
            match open_image(&dir, &img) {
                Ok(s) if s == allowed[i - 1] => {}
                other => {
                    violations.push(format!("commit {i}, old meta, data variant {v:?}: {:?}", other.map(|s| s.len())))
                }
            }
        }

        // Negative control: the new meta page with only part of the data behind it.
        let mut img = a.clone();
        for &p in &meta {
            put_page(&mut img, b, p, &mut rng, false);
        }
        for &p in data.iter().step_by(2) {
            put_page(&mut img, b, p, &mut rng, false);
        }
        control_total += 1;
        match open_image(&dir, &img) {
            Ok(s) if s == allowed[i] || s == allowed[i - 1] => {}
            _ => control_detected += 1,
        }
    }
    eprintln!(
        "lmdb: {} commits, {images} file images checked ({with_data_pages} changed data pages in total); negative control: {control_detected} of {control_total} broken files detected",
        snaps.len() - 1
    );
    assert!(
        violations.is_empty(),
        "{} violations, first: {:#?}",
        violations.len(),
        &violations[..violations.len().min(5)]
    );
    assert!(
        control_detected >= control_total / 2,
        "the negative control (new meta page without its data) was detected in only {control_detected} of {control_total} cases, so this test may not be able to see a broken commit"
    );
}

// ---------------------------------------------------------------------------------------
// The write ORDER, observed (Windows only)
// ---------------------------------------------------------------------------------------
//
// On Windows, LMDB's file calls can be seen after all: lmdb-master-sys is compiled into
// this test executable, so its `WriteFile`, `GetOverlappedResult` and `FlushFileBuffers`
// calls go through the executable's import table, which `winfs` patches (see that
// module). Driply opens LMDB without `MDB_WRITEMAP`, so every page reaches the file through
// `WriteFile`, never through a writable map. In durable mode LMDB writes the data pages
// through an overlapped write-through handle, waits for all of them, and only then writes
// the meta page through a second write-through handle; Driply then calls
// `FlushFileBuffers`. The recording is replayed under the `winfs` disk model at EVERY
// event (synced bytes plus any subset of unsynced writes, whole, dropped or torn at
// sectors), and LMDB must open each file as a whole number of commits, never fewer than
// acknowledged, and still take a write.
//
// Names use the journaled model (the creation of the file is on disk once any file was
// flushed, as on NTFS); the other backends' models treat creation as durable at once.

#[cfg(windows)]
mod winfs;

#[cfg(windows)]
mod observed {
    use super::*;
    use crate::winfs::{Ev, Lies, Names, Recorder, Recording, Snapshot, Survivors};

    pub fn record(durability: Durability) -> Recording {
        let dir = Dir::new("observed");
        let rec = Recorder::start(&dir.0, &["-lock"]);
        let opts = BackendOptions { durability, ..options() };
        let backend = LmdbBackend::open(dir.db(), opts).unwrap();
        for commit in workload() {
            rec.mark("begin");
            let mut w = backend.write().unwrap();
            for (k, v) in &commit {
                match v {
                    Some(v) => w.put(k, v).unwrap(),
                    None => {
                        w.delete(k).unwrap();
                    }
                }
            }
            w.commit().unwrap();
            rec.mark("acked");
        }
        drop(backend);
        rec.finish()
    }

    #[derive(Default)]
    pub struct Outcome {
        pub violations: Vec<String>,
        pub files: usize,
        pub points: usize,
        pub mid_commit: usize,
        /// Unopenable files from a power cut while the database was being created.
        pub unopenable_while_creating: usize,
        /// Unopenable files from a power cut after creation returned, before the first
        /// commit was acknowledged.
        pub unopenable_before_first_ack: usize,
    }

    fn count(snap: &Snapshot, what: &str) -> usize {
        snap.marks.iter().filter(|m| **m == what).count()
    }

    /// `Ok(true)`: a whole number of commits; `Ok(false)`: unopenable, nothing acknowledged.
    /// `write_after`: also require that the file takes a new commit.
    fn check(
        dir: &Dir,
        img: Option<&Vec<u8>>,
        snap: &Snapshot,
        allowed: &[State],
        durable: bool,
        write_after: bool,
    ) -> Result<bool, String> {
        let (begun, acked) = (count(snap, "begin"), count(snap, "acked"));
        let lowest = if durable { acked } else { 0 };
        let opened = match img {
            Some(img) => open_image_then(dir, img, write_after),
            // No file is the empty database; only acceptable if no commit had to survive.
            None if lowest == 0 => return Ok(true),
            None => return Err("the database file is gone".into()),
        };
        match opened {
            Ok(state) => {
                let highest = begun.min(allowed.len() - 1);
                if (lowest..=highest).any(|k| allowed[k] == state) {
                    Ok(true)
                } else {
                    Err(format!(
                        "state of {} keys matches no whole number of commits between {lowest} and {highest}",
                        state.len()
                    ))
                }
            }
            Err(_) if acked == 0 => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub fn explore(durability: Durability, lies: Lies, variants: u64, write_after: bool) -> Outcome {
        let rec = record(durability);
        assert!(rec.problems.is_empty(), "calls the model cannot describe: {:?}", rec.problems);
        let allowed = states(&workload());
        let dir = Dir::new("observed-replay");
        let durable = durability == Durability::Durable;
        let mut o = Outcome::default();
        for upto in 0..=rec.log.len() {
            let snap = rec.snapshot(upto, lies);
            let begun = count(&snap, "begin");
            o.points += 1;
            o.mid_commit += usize::from(begun > count(&snap, "acked"));
            let mut all = vec![Survivors::None, Survivors::All];
            all.extend((0..variants).map(|v| Survivors::Random(upto as u64 * 1000 + v)));
            for s in all {
                o.files += 1;
                let files = snap.files_after(Names::Journaled, s);
                match check(&dir, files.get("test.drip"), &snap, &allowed, durable, write_after) {
                    Ok(true) => {}
                    Ok(false) if begun == 0 => o.unopenable_while_creating += 1,
                    Ok(false) => o.unopenable_before_first_ack += 1,
                    Err(why) => {
                        o.violations.push(format!("power lost after event {upto} of {}, {s:?}: {why}", rec.log.len()))
                    }
                }
            }
        }
        o
    }

    pub fn summary(name: &str, o: &Outcome) {
        eprintln!(
            "{name}: {} failure points, {} file sets, {} inside a commit, unopenable while creating {} / after creation but before the first acknowledged commit {}, {} violations",
            o.points,
            o.files,
            o.mid_commit,
            o.unopenable_while_creating,
            o.unopenable_before_first_ack,
            o.violations.len()
        );
    }

    /// The recording must contain what the model depends on, or the exploration proves little.
    #[test]
    fn lmdb_file_calls_are_observed() {
        let hooked = winfs::hooked();
        for f in ["CreateFileW", "WriteFile", "GetOverlappedResult", "FlushFileBuffers", "CloseHandle"] {
            assert!(hooked.contains(&f), "{f} is not imported by the test executable; hooked: {hooked:?}");
        }
        let rec = record(Durability::Durable);
        let n = |f: &dyn Fn(&Ev) -> bool| rec.log.iter().filter(|e| f(e)).count();
        let writes = n(&|e| matches!(e, Ev::Write { .. }));
        let overlapped = n(&|e| matches!(e, Ev::Write { key: Some(_), synced: false, .. }));
        let through = n(&|e| matches!(e, Ev::Write { synced: true, .. }));
        let completes = n(&|e| matches!(e, Ev::Complete { .. }));
        let flushes = n(&|e| matches!(e, Ev::Flush { .. }));
        eprintln!(
            "lmdb recording: {} events, {writes} writes ({overlapped} overlapped, {through} written through at once), {completes} completions, {flushes} flushes",
            rec.log.len()
        );
        assert!(rec.problems.is_empty(), "{:?}", rec.problems);
        // Every overlapped write but the first (the initial meta pages, written through
        // the ordinary handle when the file is created) is waited for.
        assert!(overlapped >= 9 && completes + 1 >= overlapped, "the overlapped data writes are not seen");
        assert!(through >= 9, "the write-through meta page writes are not seen");
        assert!(flushes >= 9, "Driply's FlushFileBuffers after each durable commit is not seen");
        // The ordering itself, read straight off the log: no meta page write (pages 0
        // and 1) while a data write of the same commit is still outstanding.
        let mut outstanding = 0usize;
        for e in &rec.log {
            match e {
                Ev::Write { off, key: Some(_), synced: false, .. } if *off >= 2 * PAGE as u64 => outstanding += 1,
                Ev::Complete { .. } => outstanding = outstanding.saturating_sub(1),
                Ev::Write { off, synced: true, .. } if *off < 2 * PAGE as u64 => {
                    assert_eq!(outstanding, 0, "a meta page was written while data writes were outstanding")
                }
                _ => {}
            }
        }
    }

    #[test]
    fn lmdb_durable_commits_survive_power_loss_at_every_observed_point() {
        let o = explore(Durability::Durable, Lies::default(), if cfg!(debug_assertions) { 3 } else { 8 }, true);
        summary("lmdb durable, observed order", &o);
        assert!(
            o.violations.is_empty(),
            "{} violations, first: {:#?}",
            o.violations.len(),
            &o.violations[..o.violations.len().min(5)]
        );
        assert!(o.mid_commit >= 50, "too few failure points inside a commit ({})", o.mid_commit);
    }

    /// The check must be able to fail: if write-through were not honoured, the meta page
    /// could reach the disk before the data it points to.
    #[test]
    fn lmdb_observed_check_notices_a_disk_that_ignores_write_through() {
        let o = explore(Durability::Durable, Lies { write_through: true, flush: false }, 3, false);
        summary("lmdb, write-through ignored", &o);
        assert!(!o.violations.is_empty(), "a disk that ignores write-through went unnoticed");
    }

    /// FINDING (docs/threat-model.md T32): with `Durability::NoSync` LMDB writes data and
    /// meta pages through the ordinary handle and nothing is ever flushed, so after a power
    /// loss the meta page can survive without its data. Files with wrong contents and
    /// files LMDB rejects result, and one such file made LMDB fail an internal assertion
    /// (`mdb_page_dirty`, `rc == 0`) on the next write, which aborts the whole process. The
    /// check here is read-only for that reason. Run by hand:
    /// `cargo test -p driply-storage --features lmdb --test power_loss_lmdb -- --ignored --nocapture lmdb_nosync`
    #[test]
    #[ignore = "FINDING T32: LMDB NoSync can leave a corrupt file after power loss; run by hand"]
    fn lmdb_nosync_after_power_loss() {
        let o = explore(Durability::NoSync, Lies::default(), 3, false);
        summary("lmdb no sync, observed order (read-only check)", &o);
        for v in o.violations.iter().take(8) {
            eprintln!("  {v}");
        }
        assert!(o.violations.is_empty(), "{} file sets are not a whole number of commits", o.violations.len());
    }
}
