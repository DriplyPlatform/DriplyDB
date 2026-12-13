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
//! SQLite's other journal modes, a disk that lies about sync, or bit rot. The `-shm` file
//! is not kept: SQLite rebuilds it from the WAL. A second power loss, during the session
//! that recovers the files a first one left, is covered below ("a second power loss").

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
    replay_from(&BTreeMap::new(), events, upto, lies)
}

/// `replay`, starting from files that are already fully on disk.
fn replay_from(
    initial: &BTreeMap<u8, Vec<u8>>,
    events: &[Event],
    upto: usize,
    lies: bool,
) -> (BTreeMap<u8, FileState>, usize, usize) {
    let key = |k: Kind| k as u8;
    let mut files: BTreeMap<u8, FileState> = initial
        .iter()
        .map(|(k, d)| (*k, FileState { exists: true, durable: d.clone(), pending: Vec::new() }))
        .collect();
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

// ------------------------------ a second power loss ------------------------------
//
// Take a set of files the first power cut could have left, write them to disk, and run a
// second session on them through the recording file layer: SQLite opens them (its
// recovery rebuilds the WAL index from the surviving WAL), everything is read, one more
// commit is made (key [2, 0]) and the database is closed (closing checkpoints the WAL into
// the main file and deletes it). Then, for every point of the SECOND log, the files a power
// cut could leave are rebuilt from the first set (now fully on the platter) plus any subset
// of the second session's unsynced writes, and SQLite reopens them. The rules: the first
// run's rules still hold; the state the second session read is the state found (recovery
// never changes what it recovered); the second session's commit is all or nothing, and
// present once acknowledged (durable mode).

const AFTER: &[u8] = &[2, 0];

/// The surviving files of the first cut, as bytes (only files that exist).
fn first_cut_files(files: &BTreeMap<u8, FileState>, survivors: Survivors) -> BTreeMap<u8, Vec<u8>> {
    files
        .iter()
        .filter(|(_, f)| f.exists)
        .map(|(k, f)| (*k, surviving(&f.durable, &f.pending, survivors, *k as u64)))
        .collect()
}

fn put_files(dir: &Dir, files: &BTreeMap<u8, Vec<u8>>) {
    let as_state =
        files.iter().map(|(k, d)| (*k, FileState { exists: true, durable: d.clone(), pending: Vec::new() })).collect();
    write_files(dir, &as_state, Survivors::None);
}

struct SecondSession {
    events: Vec<Event>,
    /// What the second session read after recovery.
    observed: State,
}

/// Run the second session on `files` through the recording VFS `vfs`.
fn record_second(
    vfs: &str,
    log: &Log,
    dir: &Dir,
    files: &BTreeMap<u8, Vec<u8>>,
    durability: Durability,
) -> Option<SecondSession> {
    put_files(dir, files);
    log.lock().unwrap().clear();
    let backend = SqliteBackend::open_with_vfs(dir.db(), options(durability), Some(vfs)).ok()?;
    let observed = read_all(&backend).ok()?;
    log.lock().unwrap().push(Event::CommitBegins);
    let mut w = backend.write().ok()?;
    w.put(AFTER, b"after").ok()?;
    w.commit().ok()?;
    log.lock().unwrap().push(Event::CommitAcknowledged);
    drop(backend);
    let events = std::mem::take(&mut *log.lock().unwrap());
    Some(SecondSession { events, observed })
}

fn check_second(
    dir: &Dir,
    allowed: &[State],
    first: (usize, usize),
    second: (usize, usize),
    observed: &State,
    durability: Durability,
) -> Result<(), String> {
    let (begun1, acked1) = first;
    let (begun2, acked2) = second;
    let backend = match std::panic::catch_unwind(|| SqliteBackend::open(dir.db(), options(durability))) {
        Ok(Ok(b)) => b,
        Ok(Err(e)) => return if acked1 == 0 && acked2 == 0 { Ok(()) } else { Err(format!("cannot reopen: {e}")) },
        Err(_) => return Err("PANIC while reopening".into()),
    };
    let mut state = read_all(&backend).map_err(|e| format!("cannot read after reopening: {e}"))?;
    match state.remove(AFTER) {
        Some(v) if v.as_slice() != b"after" => return Err("the second session's commit is torn".into()),
        Some(_) if begun2 == 0 => return Err("a commit that never started is present".into()),
        None if acked2 > 0 && durability == Durability::Durable => {
            return Err("the second session's acknowledged commit is lost".into())
        }
        _ => {}
    }
    let lowest = if durability == Durability::Durable { acked1 } else { 0 };
    let highest = begun1.min(allowed.len() - 1);
    if !(lowest..=highest).any(|k| allowed[k] == state) {
        return Err(format!(
            "state of {} keys matches no whole number of the first run's commits between {lowest} and {highest}",
            state.len()
        ));
    }
    if state != *observed {
        return Err(format!("recovery read {} keys, after the second cut {} are found", observed.len(), state.len()));
    }
    Ok(())
}

#[derive(Default)]
struct SecondOutcome {
    violations: Vec<String>,
    first_sets: usize,
    second_points: usize,
    files: usize,
    /// Second-cut points inside the second session's commit.
    inside_commit: usize,
    /// Second-cut points after the commit was acknowledged (inside the closing checkpoint).
    inside_close: usize,
    /// Second sessions whose recovery found WAL frames to replay (a WAL file was present).
    with_wal: usize,
}

fn explore_second(durability: Durability, lies_second: bool, first_step: usize, variants: u64) -> SecondOutcome {
    let events = record_workload(durability);
    let allowed = states(&workload());
    let (vfs, log) = register_vfs();
    let rec_dir = Dir::new("second-record");
    let dir = Dir::new("second-replay");
    let mut o = SecondOutcome::default();
    for upto in (0..=events.len()).step_by(first_step).chain([events.len()]) {
        let (files1, begun1, acked1) = replay(&events, upto, false);
        for s1 in [Survivors::None, Survivors::All, Survivors::Random(upto as u64 * 7919 + 1)] {
            let first = first_cut_files(&files1, s1);
            if !first.contains_key(&(Kind::Db as u8)) {
                continue; // nothing was ever created
            }
            let Some(second) = record_second(&vfs, &log, &rec_dir, &first, durability) else {
                if acked1 > 0 {
                    o.violations
                        .push(format!("first cut after event {upto} ({s1:?}): the second session could not run"));
                }
                continue;
            };
            o.first_sets += 1;
            o.with_wal += usize::from(first.get(&(Kind::Wal as u8)).is_some_and(|w| w.len() > 32));
            for upto2 in 0..=second.events.len() {
                let (files2, begun2, acked2) = replay_from(&first, &second.events, upto2, lies_second);
                o.second_points += 1;
                o.inside_commit += usize::from(begun2 > acked2);
                o.inside_close += usize::from(acked2 > 0 && upto2 < second.events.len());
                let mut all = vec![Survivors::None, Survivors::All];
                all.extend((0..variants).map(|v| Survivors::Random((upto * 1000 + upto2) as u64 * 31 + v)));
                for s2 in all {
                    o.files += 1;
                    write_files(&dir, &files2, s2);
                    if let Err(why) =
                        check_second(&dir, &allowed, (begun1, acked1), (begun2, acked2), &second.observed, durability)
                    {
                        o.violations.push(format!(
                            "first cut after event {upto} ({s1:?}), second cut after event {upto2} of {} ({s2:?}): {why}",
                            second.events.len()
                        ));
                    }
                }
            }
        }
    }
    o
}

fn report_second(name: &str, o: &SecondOutcome) {
    eprintln!(
        "{name}: {} first-cut file sets reopened ({} with a WAL to recover), {} second-cut points ({} inside the next commit, {} inside the closing checkpoint), {} file sets checked, {} violations",
        o.first_sets,
        o.with_wal,
        o.second_points,
        o.inside_commit,
        o.inside_close,
        o.files,
        o.violations.len()
    );
}

fn assert_second(name: &str, o: &SecondOutcome) {
    report_second(name, o);
    assert!(
        o.violations.is_empty(),
        "{name}: {} violations, first: {:#?}",
        o.violations.len(),
        &o.violations[..o.violations.len().min(5)]
    );
    assert!(o.with_wal >= 10, "{name}: only {} second sessions had a WAL to recover", o.with_wal);
    assert!(
        o.inside_commit >= 20 && o.inside_close >= 20,
        "{name}: too few second cuts inside the commit or the checkpoint"
    );
}

#[test]
fn a_second_power_loss_after_recovery_keeps_whole_commits() {
    let (step, variants) = if cfg!(debug_assertions) { (12, 1) } else { (1, 2) };
    let o = explore_second(Durability::Durable, false, step, variants);
    assert_second("sqlite durable, second power loss", &o);
}

#[test]
fn a_second_power_loss_after_recovery_without_sync_is_never_corrupt() {
    let (step, variants) = if cfg!(debug_assertions) { (12, 1) } else { (1, 2) };
    let o = explore_second(Durability::NoSync, false, step, variants);
    assert_second("sqlite no sync, second power loss", &o);
}

/// The second-session check must be able to fail: on a disk that ignores sync during the
/// second session, its acknowledged commit is lost.
#[test]
fn the_second_power_loss_check_notices_a_disk_that_lies_about_sync() {
    let o = explore_second(Durability::Durable, true, if cfg!(debug_assertions) { 30 } else { 9 }, 1);
    report_second("sqlite, lying disk in the second session", &o);
    assert!(!o.violations.is_empty(), "a disk that ignores sync in the second session went unnoticed");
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

/// `Durability::NoSync` is SQLite `synchronous=NORMAL`: recent commits may be lost on power
/// loss, but every surviving file set, including those from a power loss in the middle of
/// the checkpoint that closing the database performs, is a whole number of commits.
/// (With `synchronous=OFF` this test found 32 malformed databases in 705 file sets, because
/// the checkpoint then writes the main file without syncing it: docs/threat-model.md T29.)
#[test]
fn unsynced_commits_may_be_lost_but_never_corrupt() {
    let o = explore(Durability::NoSync, false, 3, 1);
    report("sqlite, no sync", &o, 5);
}

/// The old setting, kept as a control: with `synchronous=OFF` the same exploration must
/// find the corruption, which shows the test above is able to see it.
#[test]
fn synchronous_off_is_still_seen_to_corrupt() {
    let o = explore(Durability::NoSync, true, 3, 1); // every sync ignored = what OFF does
    eprintln!("synchronous=OFF control: {} violations in {} file sets", o.violations.len(), o.images);
    assert!(!o.violations.is_empty(), "the corruption with synchronous=OFF went unnoticed: this test cannot see it");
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
