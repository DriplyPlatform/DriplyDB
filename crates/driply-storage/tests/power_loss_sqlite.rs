//! Simulated power loss for the SQLite backend (DRIP-003, DRIP-008).
//!
//! SQLite lets a program supply its own file layer (a "VFS"). This test registers one that
//! passes everything to the real one and records every write, truncate, sync and delete of
//! the database file and its `-wal` file, in order, plus a marker when each commit starts
//! and when it is acknowledged. The workload is run ONCE on real files.
//!
//! Then, for every point in that log, the files a power failure at that point could have
//! left are rebuilt: for each file, what was last synced, plus ANY subset of the writes
//! made since (each kept whole, dropped, or torn at 512-byte sector boundaries). SQLite is
//! reopened on those files with its normal file layer, which runs its recovery, and the
//! contents must be exactly the state after some whole number of commits:
//!   * with `synchronous=FULL`, never fewer than the commits that had been acknowledged;
//!   * never more than the commits that had been started, and never a mixture.
//!
//! Scope, stated plainly: this is the same disk model as the redb test, with the same
//! simplification (creating and deleting files is treated as durable at once, as if the
//! directory were always synced). It checks SQLite's WAL protocol as Driply uses it, not
//! SQLite's other journal modes, a disk that lies about sync, bit rot, or a second power
//! loss during recovery. The `-shm` file is not kept: SQLite rebuilds it from the WAL.

#![cfg(feature = "sqlite")]
#![allow(clippy::missing_safety_doc)]

use driply_storage::{Backend, BackendOptions, Durability, SqliteBackend};
use rusqlite::ffi;
use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const SECTOR: usize = 512;

// ------------------------------ the recording VFS ------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Db,
    Wal,
}

#[derive(Clone, Debug)]
enum Event {
    Write(Kind, u64, Vec<u8>),
    Truncate(Kind, u64),
    Sync(Kind),
    Delete(Kind),
    CommitBegins,
    CommitAcknowledged,
}

type Log = Arc<Mutex<Vec<Event>>>;

struct VfsState {
    default: *mut ffi::sqlite3_vfs,
    log: Log,
}

#[repr(C)]
struct RecFile {
    base: ffi::sqlite3_file,
    real: *mut ffi::sqlite3_file,
    kind: Option<Kind>,
    log: *const Mutex<Vec<Event>>,
}

fn kind_of(name: &str) -> Option<Kind> {
    if name.ends_with("-wal") {
        Some(Kind::Wal)
    } else if name.ends_with("-journal") || name.ends_with("-shm") {
        None
    } else {
        Some(Kind::Db)
    }
}

fn round_up(n: usize) -> usize {
    (n + 15) & !15
}

unsafe fn state(vfs: *mut ffi::sqlite3_vfs) -> &'static VfsState {
    &*((*vfs).pAppData as *const VfsState)
}

unsafe fn real_methods(f: *mut ffi::sqlite3_file) -> &'static ffi::sqlite3_io_methods {
    &*(*(*(f as *mut RecFile)).real).pMethods
}

unsafe fn real_file(f: *mut ffi::sqlite3_file) -> *mut ffi::sqlite3_file {
    (*(f as *mut RecFile)).real
}

unsafe fn record(f: *mut ffi::sqlite3_file, event: impl FnOnce(Kind) -> Event) {
    let rf = &*(f as *mut RecFile);
    if let Some(kind) = rf.kind {
        (*rf.log).lock().unwrap().push(event(kind));
    }
}

unsafe extern "C" fn rec_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let st = state(vfs);
    let rf = file as *mut RecFile;
    let real = (file as *mut u8).add(round_up(std::mem::size_of::<RecFile>())) as *mut ffi::sqlite3_file;
    (*rf).base.pMethods = std::ptr::null();
    (*rf).real = real;
    (*rf).kind = if name.is_null() { None } else { kind_of(&CStr::from_ptr(name).to_string_lossy()) };
    (*rf).log = Arc::as_ptr(&st.log);
    let rc = ((*st.default).xOpen.unwrap())(st.default, name, real, flags, out_flags);
    if rc == ffi::SQLITE_OK {
        (*rf).base.pMethods = &IO_METHODS;
    }
    rc
}

unsafe extern "C" fn rec_delete(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, sync_dir: c_int) -> c_int {
    let st = state(vfs);
    let rc = ((*st.default).xDelete.unwrap())(st.default, name, sync_dir);
    if rc == ffi::SQLITE_OK {
        if let Some(kind) = kind_of(&CStr::from_ptr(name).to_string_lossy()) {
            st.log.lock().unwrap().push(Event::Delete(kind));
        }
    }
    rc
}

unsafe extern "C" fn rec_access(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    let st = state(vfs);
    ((*st.default).xAccess.unwrap())(st.default, name, flags, out)
}

unsafe extern "C" fn rec_fullpath(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    n: c_int,
    out: *mut c_char,
) -> c_int {
    let st = state(vfs);
    ((*st.default).xFullPathname.unwrap())(st.default, name, n, out)
}

unsafe extern "C" fn rec_random(vfs: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    let st = state(vfs);
    ((*st.default).xRandomness.unwrap())(st.default, n, out)
}

unsafe extern "C" fn rec_sleep(vfs: *mut ffi::sqlite3_vfs, micro: c_int) -> c_int {
    let st = state(vfs);
    ((*st.default).xSleep.unwrap())(st.default, micro)
}

unsafe extern "C" fn rec_time(vfs: *mut ffi::sqlite3_vfs, out: *mut f64) -> c_int {
    let st = state(vfs);
    ((*st.default).xCurrentTime.unwrap())(st.default, out)
}

unsafe extern "C" fn rec_lasterr(vfs: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    let st = state(vfs);
    ((*st.default).xGetLastError.unwrap())(st.default, n, out)
}

unsafe extern "C" fn io_close(f: *mut ffi::sqlite3_file) -> c_int {
    let rc = (real_methods(f).xClose.unwrap())(real_file(f));
    (*(f as *mut RecFile)).base.pMethods = std::ptr::null();
    rc
}
unsafe extern "C" fn io_read(f: *mut ffi::sqlite3_file, buf: *mut c_void, amt: c_int, ofst: i64) -> c_int {
    (real_methods(f).xRead.unwrap())(real_file(f), buf, amt, ofst)
}
unsafe extern "C" fn io_write(f: *mut ffi::sqlite3_file, buf: *const c_void, amt: c_int, ofst: i64) -> c_int {
    let rc = (real_methods(f).xWrite.unwrap())(real_file(f), buf, amt, ofst);
    if rc == ffi::SQLITE_OK {
        let data = std::slice::from_raw_parts(buf as *const u8, amt as usize).to_vec();
        record(f, |k| Event::Write(k, ofst as u64, data));
    }
    rc
}
unsafe extern "C" fn io_truncate(f: *mut ffi::sqlite3_file, size: i64) -> c_int {
    let rc = (real_methods(f).xTruncate.unwrap())(real_file(f), size);
    if rc == ffi::SQLITE_OK {
        record(f, |k| Event::Truncate(k, size as u64));
    }
    rc
}
unsafe extern "C" fn io_sync(f: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    let rc = (real_methods(f).xSync.unwrap())(real_file(f), flags);
    if rc == ffi::SQLITE_OK {
        record(f, Event::Sync);
    }
    rc
}
unsafe extern "C" fn io_size(f: *mut ffi::sqlite3_file, out: *mut i64) -> c_int {
    (real_methods(f).xFileSize.unwrap())(real_file(f), out)
}
unsafe extern "C" fn io_lock(f: *mut ffi::sqlite3_file, l: c_int) -> c_int {
    (real_methods(f).xLock.unwrap())(real_file(f), l)
}
unsafe extern "C" fn io_unlock(f: *mut ffi::sqlite3_file, l: c_int) -> c_int {
    (real_methods(f).xUnlock.unwrap())(real_file(f), l)
}
unsafe extern "C" fn io_reserved(f: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    (real_methods(f).xCheckReservedLock.unwrap())(real_file(f), out)
}
unsafe extern "C" fn io_control(f: *mut ffi::sqlite3_file, op: c_int, arg: *mut c_void) -> c_int {
    (real_methods(f).xFileControl.unwrap())(real_file(f), op, arg)
}
unsafe extern "C" fn io_sector(f: *mut ffi::sqlite3_file) -> c_int {
    (real_methods(f).xSectorSize.unwrap())(real_file(f))
}
unsafe extern "C" fn io_chars(f: *mut ffi::sqlite3_file) -> c_int {
    (real_methods(f).xDeviceCharacteristics.unwrap())(real_file(f))
}
unsafe extern "C" fn io_shm_map(
    f: *mut ffi::sqlite3_file,
    pg: c_int,
    sz: c_int,
    ext: c_int,
    out: *mut *mut c_void,
) -> c_int {
    (real_methods(f).xShmMap.unwrap())(real_file(f), pg, sz, ext, out)
}
unsafe extern "C" fn io_shm_lock(f: *mut ffi::sqlite3_file, off: c_int, n: c_int, flags: c_int) -> c_int {
    (real_methods(f).xShmLock.unwrap())(real_file(f), off, n, flags)
}
unsafe extern "C" fn io_shm_barrier(f: *mut ffi::sqlite3_file) {
    (real_methods(f).xShmBarrier.unwrap())(real_file(f))
}
unsafe extern "C" fn io_shm_unmap(f: *mut ffi::sqlite3_file, del: c_int) -> c_int {
    (real_methods(f).xShmUnmap.unwrap())(real_file(f), del)
}

static IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 2,
    xClose: Some(io_close),
    xRead: Some(io_read),
    xWrite: Some(io_write),
    xTruncate: Some(io_truncate),
    xSync: Some(io_sync),
    xFileSize: Some(io_size),
    xLock: Some(io_lock),
    xUnlock: Some(io_unlock),
    xCheckReservedLock: Some(io_reserved),
    xFileControl: Some(io_control),
    xSectorSize: Some(io_sector),
    xDeviceCharacteristics: Some(io_chars),
    xShmMap: Some(io_shm_map),
    xShmLock: Some(io_shm_lock),
    xShmBarrier: Some(io_shm_barrier),
    xShmUnmap: Some(io_shm_unmap),
    xFetch: None,
    xUnfetch: None,
};

/// Register a recording VFS under a fresh name; returns the name and the shared log.
fn register_vfs() -> (String, Log) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let name = format!("driply-recorder-{}-{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst));
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    unsafe {
        let default = ffi::sqlite3_vfs_find(std::ptr::null());
        assert!(!default.is_null(), "no default SQLite VFS");
        let state = Box::leak(Box::new(VfsState { default, log: log.clone() }));
        let cname = Box::leak(CString::new(name.clone()).unwrap().into_boxed_c_str());
        let vfs = Box::leak(Box::new(ffi::sqlite3_vfs {
            iVersion: 1,
            szOsFile: (round_up(std::mem::size_of::<RecFile>()) + (*default).szOsFile as usize) as c_int,
            mxPathname: (*default).mxPathname,
            pNext: std::ptr::null_mut(),
            zName: cname.as_ptr(),
            pAppData: state as *mut VfsState as *mut c_void,
            xOpen: Some(rec_open),
            xDelete: Some(rec_delete),
            xAccess: Some(rec_access),
            xFullPathname: Some(rec_fullpath),
            xDlOpen: None,
            xDlError: None,
            xDlSym: None,
            xDlClose: None,
            xRandomness: Some(rec_random),
            xSleep: Some(rec_sleep),
            xCurrentTime: Some(rec_time),
            xGetLastError: Some(rec_lasterr),
            xCurrentTimeInt64: None,
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        }));
        assert_eq!(ffi::sqlite3_vfs_register(vfs, 0), ffi::SQLITE_OK);
    }
    (name, log)
}

// ------------------------------ the simulated disk ------------------------------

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

#[derive(Clone, Debug)]
enum Pending {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

#[derive(Default, Clone)]
struct FileState {
    exists: bool,
    durable: Vec<u8>,
    pending: Vec<Pending>,
}

#[derive(Clone, Copy, Debug)]
enum Survivors {
    None,
    All,
    Random(u64),
}

fn apply_write(img: &mut Vec<u8>, at: usize, data: &[u8]) {
    if at + data.len() > img.len() {
        img.resize(at + data.len(), 0);
    }
    img[at..at + data.len()].copy_from_slice(data);
}

fn surviving(durable: &[u8], pending: &[Pending], survivors: Survivors, salt: u64) -> Vec<u8> {
    let mut img = durable.to_vec();
    let mut rng = Rng(match survivors {
        Survivors::Random(seed) => seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt | 1,
        _ => 1,
    });
    for p in pending {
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
                let (start, end) = (*off as usize, *off as usize + data.len());
                let mut pos = start;
                while pos < end {
                    let upto = (((pos / SECTOR) + 1) * SECTOR).min(end);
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

/// The state of both files after the first `upto` events, as a disk that may lie about sync.
fn replay(events: &[Event], upto: usize, lies: bool) -> (BTreeMap<u8, FileState>, usize, usize) {
    let key = |k: Kind| k as u8;
    let mut files: BTreeMap<u8, FileState> = BTreeMap::new();
    let (mut begun, mut acked) = (0, 0);
    for e in &events[..upto] {
        match e {
            Event::Write(k, off, data) => {
                let f = files.entry(key(*k)).or_default();
                f.exists = true;
                f.pending.push(Pending::Write(*off, data.clone()));
            }
            Event::Truncate(k, len) => {
                let f = files.entry(key(*k)).or_default();
                f.exists = true;
                f.pending.push(Pending::SetLen(*len));
            }
            Event::Sync(k) => {
                if !lies {
                    let f = files.entry(key(*k)).or_default();
                    f.durable = surviving(&f.durable, &f.pending, Survivors::All, 0);
                    f.pending.clear();
                }
            }
            Event::Delete(k) => {
                files.insert(key(*k), FileState::default());
            }
            Event::CommitBegins => begun += 1,
            Event::CommitAcknowledged => acked += 1,
        }
    }
    (files, begun, acked)
}

// ------------------------------ the workload ------------------------------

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

fn options(durability: Durability) -> BackendOptions {
    BackendOptions { durability, ..BackendOptions::default() }
}

struct Dir(PathBuf);
impl Dir {
    fn new(tag: &str) -> Dir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let d = std::env::temp_dir().join(format!(
            "driply-plsqlite-{}-{tag}-{}",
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
    fn wipe(&self) {
        for entry in std::fs::read_dir(&self.0).unwrap().flatten() {
            let _ = std::fs::remove_file(entry.path());
        }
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

/// Run the workload once through the recording VFS and return the log.
fn record_workload(durability: Durability) -> Vec<Event> {
    let (vfs, log) = register_vfs();
    let dir = Dir::new("record");
    let backend = SqliteBackend::open_with_vfs(dir.db(), options(durability), Some(&vfs)).unwrap();
    for commit in workload() {
        log.lock().unwrap().push(Event::CommitBegins);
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
        log.lock().unwrap().push(Event::CommitAcknowledged);
    }
    drop(backend); // closing checkpoints the WAL: power can fail during that too
    let events = log.lock().unwrap().clone();
    events
}

fn write_files(dir: &Dir, files: &BTreeMap<u8, FileState>, survivors: Survivors) {
    dir.wipe();
    for (k, f) in files {
        if !f.exists {
            continue;
        }
        let img = surviving(&f.durable, &f.pending, survivors, *k as u64);
        let path = if *k == Kind::Db as u8 { dir.db() } else { PathBuf::from(format!("{}-wal", dir.db().display())) };
        std::fs::write(path, img).unwrap();
    }
}

/// One surviving set of files against the rules.
fn check(dir: &Dir, allowed: &[State], begun: usize, acked: usize, durability: Durability) -> Result<(), String> {
    let backend = match std::panic::catch_unwind(|| SqliteBackend::open(dir.db(), options(durability))) {
        Ok(Ok(b)) => b,
        Ok(Err(e)) => return if acked == 0 { Ok(()) } else { Err(format!("cannot reopen: {e}")) },
        Err(_) => return Err("PANIC while reopening".into()),
    };
    let state = read_all(&backend).map_err(|e| format!("cannot read after reopening: {e}"))?;
    let lowest = if durability == Durability::Durable { acked } else { 0 };
    let highest = begun.min(allowed.len() - 1);
    if !(lowest..=highest).any(|k| allowed[k] == state) {
        return Err(format!(
            "state of {} keys matches no whole number of commits between {lowest} and {highest} (acked {acked}, started {begun})",
            state.len()
        ));
    }
    // Recovery must leave a database that still accepts writes.
    let mut w = backend.write().map_err(|e| format!("not writable after recovery: {e}"))?;
    w.put(&[2, 0], b"after").map_err(|e| e.to_string())?;
    w.commit().map_err(|e| format!("commit after recovery: {e}"))?;
    Ok(())
}

struct Outcome {
    violations: Vec<String>,
    images: usize,
    mid_commit: usize,
    points: usize,
}

fn explore(durability: Durability, lies: bool, variants: u64, step: usize) -> Outcome {
    let events = record_workload(durability);
    let allowed = states(&workload());
    let dir = Dir::new("replay");
    let mut out = Outcome { violations: Vec::new(), images: 0, mid_commit: 0, points: 0 };
    // Replay incrementally would be faster; this is clearer, and the log is a few thousand events.
    for upto in (0..=events.len()).step_by(step).chain([events.len()]) {
        let (files, begun, acked) = replay(&events, upto, lies);
        out.points += 1;
        out.mid_commit += usize::from(begun > acked);
        let mut all = vec![Survivors::None, Survivors::All];
        all.extend((0..variants).map(|v| Survivors::Random(upto as u64 * 1000 + v)));
        for survivors in all {
            out.images += 1;
            write_files(&dir, &files, survivors);
            if let Err(why) = check(&dir, &allowed, begun, acked, durability) {
                out.violations
                    .push(format!("power lost after event {upto} of {}, survivors {survivors:?}: {why}", events.len()));
            }
        }
    }
    out
}

fn report(name: &str, o: &Outcome, at_least: usize) {
    eprintln!(
        "{name}: {} failure points, {} surviving file sets checked, {} inside a commit",
        o.points, o.images, o.mid_commit
    );
    assert!(
        o.violations.is_empty(),
        "{name}: {} violations, first: {:#?}",
        o.violations.len(),
        &o.violations[..o.violations.len().min(5)]
    );
    assert!(
        o.mid_commit >= at_least,
        "{name}: too few failure points inside a commit ({}) to mean anything",
        o.mid_commit
    );
}

#[test]
fn the_recording_sees_wal_writes_and_syncs() {
    let events = record_workload(Durability::Durable);
    let count = |f: &dyn Fn(&Event) -> bool| events.iter().filter(|e| f(e)).count();
    let wal_writes = count(&|e| matches!(e, Event::Write(Kind::Wal, ..)));
    let wal_syncs = count(&|e| matches!(e, Event::Sync(Kind::Wal)));
    let db_writes = count(&|e| matches!(e, Event::Write(Kind::Db, ..)));
    eprintln!("{} events: {wal_writes} WAL writes, {wal_syncs} WAL syncs, {db_writes} database writes", events.len());
    assert!(
        wal_writes > 20 && wal_syncs >= 9 && db_writes > 0,
        "the recording is missing the writes this test depends on"
    );
    assert_eq!(count(&|e| matches!(e, Event::CommitAcknowledged)), 9);
}

#[test]
fn durable_commits_survive_power_loss_at_every_point() {
    let o = explore(Durability::Durable, false, 3, 1);
    report("sqlite, durable", &o, 50);
}

/// FINDING (docs/threat-model.md T29). With `Durability::NoSync` (SQLite `synchronous=OFF`),
/// commits are lost on power loss, which is expected, and while commits are being made the
/// file is never torn: every surviving file set up to the end of the last commit is a whole
/// number of commits. But when the WAL is checkpointed into the main file (here, when the
/// database is closed), SQLite writes the main file without syncing it and then deletes the
/// WAL, so a power loss in that window can leave a MALFORMED database, not just an old one.
/// redb's no-sync mode does not do this (see power_loss.rs). This test pins both halves.
#[test]
fn unsynced_commits_are_never_torn_but_a_checkpoint_can_corrupt() {
    let events = record_workload(Durability::NoSync);
    let last_ack = events.iter().rposition(|e| matches!(e, Event::CommitAcknowledged)).unwrap();
    let checkpoint_starts =
        last_ack + 1 + events[last_ack + 1..].iter().position(|e| matches!(e, Event::Write(Kind::Db, ..))).unwrap();
    let o = explore(Durability::NoSync, false, 3, 1);
    let points: Vec<usize> =
        o.violations.iter().filter_map(|v| v.split("after event ").nth(1)?.split(' ').next()?.parse().ok()).collect();
    eprintln!(
        "sqlite, no sync: {} failure points, {} file sets, {} inside a commit; {} violations, all at or after event {checkpoint_starts} (checkpoint)",
        o.points,
        o.images,
        o.mid_commit,
        points.len()
    );
    assert_eq!(points.len(), o.violations.len(), "every violation must name its failure point");
    let early: Vec<_> = o.violations.iter().zip(&points).filter(|(_, p)| **p <= checkpoint_starts).collect();
    assert!(early.is_empty(), "torn or lost data BEFORE the checkpoint: {:#?}", &early[..early.len().min(3)]);
    assert!(o.mid_commit >= 5, "too few failure points inside a commit to mean anything");
    assert!(
        !points.is_empty(),
        "no corruption found during the checkpoint: SQLite's behaviour may have changed, update T29"
    );
}

/// The check must be able to fail: on a disk whose sync does nothing, acknowledged
/// commits are lost, and this test has to say so.
#[test]
fn the_test_notices_a_disk_that_lies_about_sync() {
    let o = explore(Durability::Durable, true, 2, 3);
    eprintln!("lying disk: {} violations in {} file sets", o.violations.len(), o.images);
    assert!(!o.violations.is_empty(), "a disk that ignores sync went unnoticed");
}

#[allow(dead_code)]
fn _unused(_: &Path) {}
