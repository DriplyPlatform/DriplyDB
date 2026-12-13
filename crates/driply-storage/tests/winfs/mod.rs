//! A recorder of real Windows file operations, for power-loss tests of code whose file
//! calls cannot be routed through a simulated disk (LMDB's C code; the filesystem calls
//! `Db::backup` and `Db::open_migrating` make with `std::fs`).
//!
//! How: the test executable's import address table (IAT) is patched so that its calls to
//! `CreateFileW`, `WriteFile`, `NtWriteFile`, `GetOverlappedResult`, `FlushFileBuffers`,
//! `SetFileInformationByHandle`, `SetEndOfFile`, `MoveFileExW`, `DeleteFileW` and
//! `CloseHandle` go through a hook first. Each hook calls the real function, and only if
//! the handle or path belongs to a directory registered with [`Recorder::start`] does it
//! log what happened. Everything else passes through untouched. LMDB is compiled into
//! the test executable (lmdb-master-sys), so its calls use the same table; so does the
//! Rust standard library.
//!
//! The log is then replayed by [`Recorder::files_after`] under a disk model:
//!   * Data: a write reaches the platter only when it is synced. A write is synced by
//!     `FlushFileBuffers` on any handle of the file, or at once if it went through a
//!     handle opened with `FILE_FLAG_WRITE_THROUGH` and has completed (`WriteFile`
//!     returned TRUE, or `GetOverlappedResult` reported the overlapped write done). After
//!     a power cut a file holds its synced bytes plus ANY subset of later writes, each
//!     whole, dropped or torn at 512-byte sectors, applied in order. A synced write
//!     supersedes the bytes of earlier unsynced writes to the same range (the cache holds
//!     only the newest bytes, so an older version can no longer reach the disk).
//!   * Names: creating, renaming and deleting files are metadata operations, journaled in
//!     order. After a power cut ANY prefix of them survives ([`Names::Strict`]), or, as on
//!     NTFS and ext4 in ordered mode, a prefix that includes at least everything before
//!     the last `FlushFileBuffers` of any file ([`Names::Journaled`]), because flushing a
//!     file forces the metadata journal up to that point.
//!
//! The data of a file follows the file, not its name: a rename moves the bytes with it.
//!
//! Limits, stated plainly: Windows only; only the calls listed above are seen (a write by
//! some other path, such as a writable memory map, would be missed: the guard tests check
//! that the expected writes are seen); the disk is ideal (sync is honoured unless the test
//! asks for a lying disk); the journal model for names is an assumption about the
//! filesystem, not something observed.

#![allow(dead_code, clippy::missing_safety_doc)]

use std::collections::BTreeMap;
use std::ffi::c_void;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

type Handle = isize;
type Bool = i32;

const SECTOR: usize = 512;
const FILE_FLAG_WRITE_THROUGH: u32 = 0x8000_0000;
const CREATE_NEW: u32 = 1;
const CREATE_ALWAYS: u32 = 2;
const OPEN_ALWAYS: u32 = 4;
const TRUNCATE_EXISTING: u32 = 5;
const ERROR_ALREADY_EXISTS: u32 = 183;
const INVALID_HANDLE: Handle = -1;

// ---------------------------------------------------------------------------------------
// The log
// ---------------------------------------------------------------------------------------

/// One recorded operation. File ids are stable across renames; names are relative to the
/// recorded directory, lower case.
#[derive(Clone, Debug)]
pub enum Ev {
    /// A new, empty file appeared under `name`.
    Create {
        name: String,
        id: usize,
    },
    Rename {
        from: String,
        to: String,
    },
    Delete {
        name: String,
    },
    /// `synced`: written through and already complete.
    Write {
        id: usize,
        off: u64,
        data: Vec<u8>,
        key: Option<(Handle, usize)>,
        synced: bool,
    },
    /// The overlapped write keyed by (handle, OVERLAPPED*) completed on a write-through handle.
    Complete {
        key: (Handle, usize),
    },
    SetLen {
        id: usize,
        len: u64,
    },
    Flush {
        id: usize,
    },
    /// A label the test adds (commit started, acknowledged, ...).
    Mark(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Names {
    Strict,
    Journaled,
}

struct HandleInfo {
    id: usize,
    write_through: bool,
    /// Byte position for writes without an explicit offset.
    pos: u64,
    /// Name as opened (for handle-based rename and delete-on-close).
    name: String,
    delete_on_close: bool,
}

#[derive(Default)]
struct Rec {
    /// Directory marker: the recorded directory's own name, lower case, e.g. `driply-x-12-3`.
    dir: Option<String>,
    /// Files whose name ends with one of these are ignored (lock files).
    ignore_suffixes: Vec<String>,
    names: BTreeMap<String, usize>,
    next_id: usize,
    handles: BTreeMap<Handle, HandleInfo>,
    log: Vec<Ev>,
    /// The initial contents of files present when recording started.
    initial: BTreeMap<usize, Vec<u8>>,
    initial_names: BTreeMap<String, usize>,
    /// Calls on recorded files the model cannot describe (offset-less overlapped write, ...).
    problems: Vec<String>,
    /// The thread that started the recording (for `mark`).
    thread: Option<std::thread::ThreadId>,
}

fn rec() -> &'static Mutex<Rec> {
    static R: OnceLock<Mutex<Rec>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(Rec::default()))
}

/// Only one recording at a time in a process.
fn recording_slot() -> &'static Mutex<()> {
    static S: OnceLock<Mutex<()>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(()))
}

/// The part of `path` after the recorded directory, lower case, if it lies inside it.
fn relative(r: &Rec, path: &str) -> Option<String> {
    let dir = r.dir.as_ref()?;
    let p = path.replace('/', "\\").to_lowercase();
    let at = p.find(&format!("\\{dir}\\"))?;
    let rel = p[at + dir.len() + 2..].to_string();
    if rel.is_empty() || rel.contains('\\') || r.ignore_suffixes.iter().any(|s| rel.ends_with(s.as_str())) {
        return None;
    }
    Some(rel)
}

unsafe fn wide(p: *const u16) -> String {
    if p.is_null() {
        return String::new();
    }
    let mut n = 0;
    while *p.add(n) != 0 {
        n += 1;
    }
    String::from_utf16_lossy(std::slice::from_raw_parts(p, n))
}

// ---------------------------------------------------------------------------------------
// Hooks
// ---------------------------------------------------------------------------------------

#[link(name = "kernel32")]
extern "system" {
    fn GetModuleHandleW(name: *const u16) -> *mut c_void;
    fn VirtualProtect(addr: *mut c_void, size: usize, new: u32, old: *mut u32) -> Bool;
    fn GetLastError() -> u32;
    fn SetLastError(e: u32);
}

type CreateFileWFn = unsafe extern "system" fn(*const u16, u32, u32, *mut c_void, u32, u32, Handle) -> Handle;
type WriteFileFn = unsafe extern "system" fn(Handle, *const u8, u32, *mut u32, *mut c_void) -> Bool;
type NtWriteFileFn = unsafe extern "system" fn(
    Handle,
    Handle,
    *mut c_void,
    *mut c_void,
    *mut c_void,
    *const u8,
    u32,
    *const i64,
    *const u32,
) -> i32;
type GetOverlappedResultFn = unsafe extern "system" fn(Handle, *mut c_void, *mut u32, Bool) -> Bool;
type HandleFn = unsafe extern "system" fn(Handle) -> Bool;
type SetInfoFn = unsafe extern "system" fn(Handle, i32, *mut c_void, u32) -> Bool;
type MoveFileExWFn = unsafe extern "system" fn(*const u16, *const u16, u32) -> Bool;
type DeleteFileWFn = unsafe extern "system" fn(*const u16) -> Bool;

/// The functions hooked, in the order of `ORIGINALS`.
const NAMES: [&str; 10] = [
    "CreateFileW",
    "WriteFile",
    "NtWriteFile",
    "GetOverlappedResult",
    "FlushFileBuffers",
    "SetEndOfFile",
    "CloseHandle",
    "SetFileInformationByHandle",
    "MoveFileExW",
    "DeleteFileW",
];
const CREATE_FILE_W: usize = 0;
const WRITE_FILE: usize = 1;
const NT_WRITE_FILE: usize = 2;
const GET_OVERLAPPED_RESULT: usize = 3;
const FLUSH_FILE_BUFFERS: usize = 4;
const SET_END_OF_FILE: usize = 5;
const CLOSE_HANDLE: usize = 6;
const SET_FILE_INFORMATION_BY_HANDLE: usize = 7;
const MOVE_FILE_EX_W: usize = 8;
const DELETE_FILE_W: usize = 9;

/// The real functions. Each is stored BEFORE its import slot is pointed at the hook, so a
/// hook never runs without its original (another thread may call through the table while
/// the hooks are being installed).
static ORIGINALS: [AtomicUsize; 10] = [const { AtomicUsize::new(0) }; 10];

/// The original of hook `i`, as a function pointer of type `F`.
///
/// SAFETY: `F` must be the function pointer type of `NAMES[i]`, and the hook must be
/// installed (it is, if this is called from the hook).
unsafe fn real<F: Copy>(i: usize) -> F {
    let p = ORIGINALS[i].load(Ordering::Acquire);
    assert!(p != 0);
    std::mem::transmute_copy::<usize, F>(&p)
}

fn with_rec<T>(f: impl FnOnce(&mut Rec) -> T) -> T {
    // A poisoned lock (a panicking test) must not take the hooks down with it.
    let mut g = rec().lock().unwrap_or_else(|e| e.into_inner());
    f(&mut g)
}

unsafe extern "system" fn hook_create_file_w(
    name: *const u16,
    access: u32,
    share: u32,
    sa: *mut c_void,
    disp: u32,
    flags: u32,
    template: Handle,
) -> Handle {
    let path = wide(name);
    // Does the file exist before the call? Only needed for recorded paths.
    let h = real::<CreateFileWFn>(CREATE_FILE_W)(name, access, share, sa, disp, flags, template);
    let err = GetLastError();
    if h != INVALID_HANDLE {
        with_rec(|r| {
            let Some(rel) = relative(r, &path) else { return };
            let existed = match disp {
                CREATE_NEW => false,
                OPEN_ALWAYS | CREATE_ALWAYS => err == ERROR_ALREADY_EXISTS,
                _ => true,
            };
            let id = match r.names.get(&rel) {
                Some(&id) if existed => id,
                _ => {
                    let id = r.next_id;
                    r.next_id += 1;
                    r.names.insert(rel.clone(), id);
                    r.log.push(Ev::Create { name: rel.clone(), id });
                    id
                }
            };
            if existed && (disp == CREATE_ALWAYS || disp == TRUNCATE_EXISTING) {
                r.log.push(Ev::SetLen { id, len: 0 });
            }
            r.handles.insert(
                h,
                HandleInfo {
                    id,
                    write_through: flags & FILE_FLAG_WRITE_THROUGH != 0,
                    pos: 0,
                    name: rel,
                    delete_on_close: false,
                },
            );
        });
    }
    SetLastError(err);
    h
}

unsafe fn record_write(h: Handle, buf: *const u8, len: usize, off: Option<u64>, ov: usize, done: bool) {
    with_rec(|r| {
        let Some(info) = r.handles.get_mut(&h) else { return };
        let off = match off {
            Some(o) => o,
            None => info.pos,
        };
        info.pos = off + len as u64;
        let (id, wt) = (info.id, info.write_through);
        let data = std::slice::from_raw_parts(buf, len).to_vec();
        let key = (ov != 0).then_some((h, ov));
        r.log.push(Ev::Write { id, off, data, key, synced: wt && done });
    });
}

unsafe extern "system" fn hook_write_file(
    h: Handle,
    buf: *const u8,
    len: u32,
    written: *mut u32,
    ov: *mut c_void,
) -> Bool {
    let ok = real::<WriteFileFn>(WRITE_FILE)(h, buf, len, written, ov);
    let err = GetLastError();
    const ERROR_IO_PENDING: u32 = 997;
    if ok != 0 || err == ERROR_IO_PENDING {
        let off = if ov.is_null() {
            None
        } else {
            // OVERLAPPED: Internal, InternalHigh (8 bytes each), then Offset, OffsetHigh.
            let p = ov as *const u32;
            Some(u64::from(*p.add(4)) | (u64::from(*p.add(5)) << 32))
        };
        record_write(h, buf, len as usize, off, ov as usize, ok != 0);
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_nt_write_file(
    h: Handle,
    event: Handle,
    apc: *mut c_void,
    apc_ctx: *mut c_void,
    iosb: *mut c_void,
    buf: *const u8,
    len: u32,
    offset: *const i64,
    key: *const u32,
) -> i32 {
    let status = real::<NtWriteFileFn>(NT_WRITE_FILE)(h, event, apc, apc_ctx, iosb, buf, len, offset, key);
    // STATUS_SUCCESS (0) or STATUS_PENDING (0x103); the standard library waits for the
    // latter itself, on synchronous handles it never happens.
    if status == 0 || status == 0x103 {
        let off = if offset.is_null() || *offset < 0 { None } else { Some(*offset as u64) };
        record_write(h, buf, len as usize, off, 0, status == 0);
    }
    status
}

unsafe extern "system" fn hook_get_overlapped_result(h: Handle, ov: *mut c_void, n: *mut u32, wait: Bool) -> Bool {
    let ok = real::<GetOverlappedResultFn>(GET_OVERLAPPED_RESULT)(h, ov, n, wait);
    let err = GetLastError();
    if ok != 0 {
        with_rec(|r| {
            if r.handles.get(&h).is_some_and(|i| i.write_through) {
                r.log.push(Ev::Complete { key: (h, ov as usize) });
            }
        });
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_flush_file_buffers(h: Handle) -> Bool {
    let ok = real::<HandleFn>(FLUSH_FILE_BUFFERS)(h);
    let err = GetLastError();
    if ok != 0 {
        with_rec(|r| {
            if let Some(id) = r.handles.get(&h).map(|i| i.id) {
                r.log.push(Ev::Flush { id });
            }
        });
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_set_end_of_file(h: Handle) -> Bool {
    let ok = real::<HandleFn>(SET_END_OF_FILE)(h);
    let err = GetLastError();
    if ok != 0 {
        with_rec(|r| {
            if r.handles.contains_key(&h) {
                r.problems.push("SetEndOfFile on a recorded file (file position not tracked)".into());
            }
        });
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_close_handle(h: Handle) -> Bool {
    // Look first: once closed, the handle value may be reused by another thread.
    let info = with_rec(|r| r.handles.remove(&h));
    let ok = real::<HandleFn>(CLOSE_HANDLE)(h);
    let err = GetLastError();
    if let Some(info) = info {
        if info.delete_on_close && ok != 0 {
            with_rec(|r| {
                if r.names.get(&info.name) == Some(&info.id) {
                    r.names.remove(&info.name);
                    r.log.push(Ev::Delete { name: info.name.clone() });
                }
            });
        }
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_set_file_information_by_handle(
    h: Handle,
    class: i32,
    info: *mut c_void,
    size: u32,
) -> Bool {
    let ok = real::<SetInfoFn>(SET_FILE_INFORMATION_BY_HANDLE)(h, class, info, size);
    let err = GetLastError();
    if ok != 0 {
        with_rec(|r| {
            let Some(hi) = r.handles.get(&h) else { return };
            let (id, name) = (hi.id, hi.name.clone());
            match class {
                // FileEndOfFileInfo
                6 => {
                    let len = *(info as *const i64) as u64;
                    r.log.push(Ev::SetLen { id, len });
                }
                // FileRenameInfo, FileRenameInfoEx: { flags/replace: u32, root: HANDLE, len: u32, name }
                3 | 22 => {
                    let p = info as *const u8;
                    let len = *(p.add(16) as *const u32) as usize / 2;
                    let to = String::from_utf16_lossy(std::slice::from_raw_parts(p.add(20) as *const u16, len));
                    match relative(r, &to) {
                        Some(to) => {
                            r.names.remove(&name);
                            r.names.insert(to.clone(), id);
                            r.log.push(Ev::Rename { from: name, to: to.clone() });
                            if let Some(hi) = r.handles.get_mut(&h) {
                                hi.name = to;
                            }
                        }
                        None => r.problems.push(format!("rename of {name} out of the recorded directory: {to}")),
                    }
                }
                // FileDispositionInfo { DeleteFile: BOOLEAN }
                4 => {
                    let del = *(info as *const u8) != 0;
                    if let Some(hi) = r.handles.get_mut(&h) {
                        hi.delete_on_close = del;
                    }
                }
                // FileDispositionInfoEx { Flags: u32 }: DELETE = 1, POSIX_SEMANTICS = 2
                21 => {
                    let flags = *(info as *const u32);
                    if flags & 1 != 0 && flags & 2 != 0 {
                        // POSIX semantics: the name goes away at once.
                        if r.names.get(&name) == Some(&id) {
                            r.names.remove(&name);
                            r.log.push(Ev::Delete { name });
                        }
                    } else if let Some(hi) = r.handles.get_mut(&h) {
                        hi.delete_on_close = flags & 1 != 0;
                    }
                }
                _ => {}
            }
        });
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_move_file_ex_w(from: *const u16, to: *const u16, flags: u32) -> Bool {
    let (f, t) = (wide(from), wide(to));
    let ok = real::<MoveFileExWFn>(MOVE_FILE_EX_W)(from, to, flags);
    let err = GetLastError();
    if ok != 0 {
        with_rec(|r| match (relative(r, &f), relative(r, &t)) {
            (Some(f), Some(t)) => {
                if let Some(id) = r.names.remove(&f) {
                    r.names.insert(t.clone(), id);
                    r.log.push(Ev::Rename { from: f, to: t });
                }
            }
            (None, None) => {}
            _ => r.problems.push(format!("move across the recorded directory: {f} -> {t}")),
        });
    }
    SetLastError(err);
    ok
}

unsafe extern "system" fn hook_delete_file_w(name: *const u16) -> Bool {
    let n = wide(name);
    let ok = real::<DeleteFileWFn>(DELETE_FILE_W)(name);
    let err = GetLastError();
    if ok != 0 {
        with_rec(|r| {
            if let Some(rel) = relative(r, &n) {
                if r.names.remove(&rel).is_some() {
                    r.log.push(Ev::Delete { name: rel });
                }
            }
        });
    }
    SetLastError(err);
    ok
}

/// Replace the IAT entries of the main executable that import `name` (from any DLL) by
/// `hook`, after storing the address that was there in `original`. Returns whether the
/// executable imports `name` at all.
///
/// SAFETY: the caller passes a `hook` with exactly the signature of `name`. The table is
/// in the executable's own image; it is written with the page made writable and the
/// protection restored. Other threads may be calling through the table meanwhile: a
/// pointer-sized aligned store is atomic on x86-64, so they see either the old or the new
/// function, both valid.
unsafe fn patch_iat(name: &str, hook: usize, original: &AtomicUsize) -> bool {
    let base = GetModuleHandleW(std::ptr::null()) as *mut u8;
    let rd32 = |off: usize| std::ptr::read_unaligned(base.add(off) as *const u32) as usize;
    let nt = rd32(0x3C);
    assert_eq!(rd32(nt), 0x4550, "not a PE image");
    let opt = nt + 24;
    assert_eq!(std::ptr::read_unaligned(base.add(opt) as *const u16), 0x20B, "not PE32+");
    let import_rva = rd32(opt + 120);
    let mut found = false;
    let mut desc = import_rva;
    loop {
        let (oft, ft) = (rd32(desc), rd32(desc + 16));
        if oft == 0 && ft == 0 {
            break;
        }
        if oft != 0 {
            let mut i = 0;
            loop {
                let entry = std::ptr::read_unaligned(base.add(oft + i * 8) as *const u64);
                if entry == 0 {
                    break;
                }
                if entry >> 63 == 0 {
                    let fname = base.add(entry as usize + 2);
                    let fname = std::ffi::CStr::from_ptr(fname as *const std::ffi::c_char);
                    if fname.to_bytes() == name.as_bytes() {
                        let slot = base.add(ft + i * 8) as *mut usize;
                        let prev = std::ptr::read_volatile(slot);
                        if prev != hook {
                            // All slots of one function hold the same address.
                            if original.load(Ordering::Acquire) == 0 {
                                original.store(prev, Ordering::Release);
                            }
                            let mut old = 0u32;
                            assert!(VirtualProtect(slot as *mut c_void, 8, 0x04, &mut old) != 0);
                            std::ptr::write_volatile(slot, hook);
                            let mut tmp = 0u32;
                            VirtualProtect(slot as *mut c_void, 8, old, &mut tmp);
                        }
                        found = true;
                    }
                }
                i += 1;
            }
        }
        desc += 20;
    }
    found
}

fn install() {
    static DONE: OnceLock<()> = OnceLock::new();
    DONE.get_or_init(|| {
        let hooks: [usize; 10] = [
            hook_create_file_w as CreateFileWFn as usize,
            hook_write_file as WriteFileFn as usize,
            hook_nt_write_file as NtWriteFileFn as usize,
            hook_get_overlapped_result as GetOverlappedResultFn as usize,
            hook_flush_file_buffers as HandleFn as usize,
            hook_set_end_of_file as HandleFn as usize,
            hook_close_handle as HandleFn as usize,
            hook_set_file_information_by_handle as SetInfoFn as usize,
            hook_move_file_ex_w as MoveFileExWFn as usize,
            hook_delete_file_w as DeleteFileWFn as usize,
        ];
        for (i, name) in NAMES.iter().enumerate() {
            // SAFETY: `hooks[i]` has exactly the signature of `NAMES[i]` (the type aliases
            // above follow the Windows SDK declarations) and calls `real(i)`, which
            // `patch_iat` fills before redirecting any slot.
            unsafe {
                patch_iat(name, hooks[i], &ORIGINALS[i]);
            }
        }
    });
}

/// Which functions are hooked (were imported by the executable).
pub fn hooked() -> Vec<&'static str> {
    install();
    NAMES.iter().enumerate().filter(|(i, _)| ORIGINALS[*i].load(Ordering::Acquire) != 0).map(|(_, n)| *n).collect()
}

// ---------------------------------------------------------------------------------------
// Recording
// ---------------------------------------------------------------------------------------

/// Add a label to the log of the recording in progress (from code that cannot reach the
/// `Recorder`, such as a migration step). Does nothing when nothing is being recorded.
pub fn mark(what: &'static str) {
    let me = std::thread::current().id();
    with_rec(|r| {
        // Only from the thread that started the recording: other tests in the same
        // process may run the same code at the same time.
        if r.dir.is_some() && r.thread == Some(me) {
            r.log.push(Ev::Mark(what));
        }
    });
}

/// An active recording of one directory. Dropping it stops recording.
pub struct Recorder {
    _slot: std::sync::MutexGuard<'static, ()>,
}

/// What was recorded.
#[derive(Clone, Debug)]
pub struct Recording {
    pub log: Vec<Ev>,
    pub initial: BTreeMap<usize, Vec<u8>>,
    pub initial_names: BTreeMap<String, usize>,
    pub problems: Vec<String>,
}

impl Recorder {
    /// Start recording the files directly inside `dir` (which must exist), except those
    /// whose name ends with one of `ignore` (e.g. `-lock`). Files already present are the
    /// starting state, taken as fully synced.
    pub fn start(dir: &Path, ignore: &[&str]) -> Recorder {
        install();
        let slot = recording_slot().lock().unwrap_or_else(|e| e.into_inner());
        let marker = dir.file_name().unwrap().to_string_lossy().to_lowercase();
        let mut initial = BTreeMap::new();
        let mut names = BTreeMap::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let n = e.file_name().to_string_lossy().to_lowercase();
            if ignore.iter().any(|s| n.ends_with(s)) || !e.path().is_file() {
                continue;
            }
            let id = names.len();
            initial.insert(id, std::fs::read(e.path()).unwrap());
            names.insert(n, id);
        }
        with_rec(|r| {
            *r = Rec {
                dir: Some(marker),
                ignore_suffixes: ignore.iter().map(|s| s.to_lowercase()).collect(),
                next_id: names.len(),
                names: names.clone(),
                initial_names: names,
                initial,
                thread: Some(std::thread::current().id()),
                ..Rec::default()
            };
        });
        Recorder { _slot: slot }
    }

    pub fn mark(&self, what: &'static str) {
        mark(what);
    }

    /// Events so far.
    pub fn len(&self) -> usize {
        with_rec(|r| r.log.len())
    }

    /// Stop and return the recording.
    pub fn finish(self) -> Recording {
        with_rec(|r| {
            let out = Recording {
                log: std::mem::take(&mut r.log),
                initial: std::mem::take(&mut r.initial),
                initial_names: std::mem::take(&mut r.initial_names),
                problems: std::mem::take(&mut r.problems),
            };
            *r = Rec::default();
            out
        })
    }
}

// ---------------------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------------------

pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Survivors {
    /// Nothing unsynced survived, and only the names the model must keep.
    None,
    /// Everything survived.
    All,
    /// A random subset of writes (whole, dropped, torn) and a random prefix of names.
    Random(u64),
}

#[derive(Clone, Debug)]
enum Pending {
    Write { off: u64, data: Vec<u8>, key: Option<(Handle, usize)> },
    SetLen(u64),
}

#[derive(Clone, Debug, Default)]
struct FileModel {
    durable: Vec<u8>,
    pending: Vec<Pending>,
}

fn apply_write(img: &mut Vec<u8>, at: usize, data: &[u8]) {
    if at + data.len() > img.len() {
        img.resize(at + data.len(), 0);
    }
    img[at..at + data.len()].copy_from_slice(data);
}

/// Remove the bytes `[lo, hi)` from earlier pending writes (a synced write superseded them).
fn supersede(pending: &mut Vec<Pending>, lo: u64, hi: u64) {
    let mut out = Vec::with_capacity(pending.len());
    for p in pending.drain(..) {
        match p {
            Pending::Write { off, data, key } => {
                let end = off + data.len() as u64;
                if end <= lo || off >= hi {
                    out.push(Pending::Write { off, data, key });
                    continue;
                }
                if off < lo {
                    out.push(Pending::Write { off, data: data[..(lo - off) as usize].to_vec(), key });
                }
                if end > hi {
                    out.push(Pending::Write { off: hi, data: data[(hi - off) as usize..].to_vec(), key });
                }
            }
            other => out.push(other),
        }
    }
    *pending = out;
}

fn sync_one(f: &mut FileModel, w: Pending) {
    if let Pending::Write { off, data, .. } = &w {
        supersede(&mut f.pending, *off, *off + data.len() as u64);
        apply_write(&mut f.durable, *off as usize, data);
    }
}

/// Options for the disk model, for controls that break it on purpose.
#[derive(Clone, Copy, Debug, Default)]
pub struct Lies {
    /// `FlushFileBuffers` does nothing.
    pub flush: bool,
    /// `FILE_FLAG_WRITE_THROUGH` does nothing.
    pub write_through: bool,
}

/// The model state after the first `upto` events.
pub struct Snapshot {
    files: BTreeMap<usize, FileModel>,
    initial_names: BTreeMap<String, usize>,
    metas: Vec<Ev>,
    /// Name operations certainly on disk in the journaled model.
    forced: usize,
    pub marks: Vec<&'static str>,
}

impl Recording {
    pub fn snapshot(&self, upto: usize, lies: Lies) -> Snapshot {
        let mut files: BTreeMap<usize, FileModel> =
            self.initial.iter().map(|(id, d)| (*id, FileModel { durable: d.clone(), pending: Vec::new() })).collect();
        let mut s = Snapshot {
            files: BTreeMap::new(),
            initial_names: self.initial_names.clone(),
            metas: Vec::new(),
            forced: 0,
            marks: Vec::new(),
        };
        for e in &self.log[..upto] {
            match e {
                Ev::Create { id, .. } => {
                    files.insert(*id, FileModel::default());
                    s.metas.push(e.clone());
                }
                Ev::Rename { .. } | Ev::Delete { .. } => s.metas.push(e.clone()),
                Ev::Write { id, off, data, key, synced } => {
                    let f = files.entry(*id).or_default();
                    let w = Pending::Write { off: *off, data: data.clone(), key: *key };
                    if *synced && !lies.write_through {
                        sync_one(f, w);
                    } else {
                        f.pending.push(w);
                    }
                }
                Ev::Complete { key } => {
                    if !lies.write_through {
                        for f in files.values_mut() {
                            // The most recent outstanding write with this key.
                            let at = f
                                .pending
                                .iter()
                                .rposition(|p| matches!(p, Pending::Write { key: Some(k), .. } if k == key));
                            if let Some(at) = at {
                                let mut w = f.pending.remove(at);
                                if let Pending::Write { key, .. } = &mut w {
                                    *key = None;
                                }
                                // Writes before it to the same bytes are older: superseded.
                                let mut before: Vec<Pending> = f.pending.drain(..at).collect();
                                if let Pending::Write { off, data, .. } = &w {
                                    supersede(&mut before, *off, *off + data.len() as u64);
                                }
                                before.append(&mut f.pending);
                                f.pending = before;
                                if let Pending::Write { off, data, .. } = &w {
                                    apply_write(&mut f.durable, *off as usize, data);
                                }
                                // Later pending writes overlapping it stay pending and, being
                                // newer, may still land on top.
                            }
                        }
                    }
                }
                Ev::SetLen { id, len } => files.entry(*id).or_default().pending.push(Pending::SetLen(*len)),
                Ev::Flush { id } => {
                    if !lies.flush {
                        let f = files.entry(*id).or_default();
                        f.durable = surviving(&f.durable, &f.pending, Survivors::All, 0);
                        f.pending.clear();
                    }
                    s.forced = s.metas.len();
                }
                Ev::Mark(m) => s.marks.push(m),
            }
        }
        s.files = files;
        s
    }
}

fn surviving(durable: &[u8], pending: &[Pending], survivors: Survivors, salt: u64) -> Vec<u8> {
    let mut img = durable.to_vec();
    let mut rng = Rng(match survivors {
        Survivors::Random(seed) => {
            seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ salt.wrapping_mul(0x1234_5678_9ABC_DEF1) | 1
        }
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
            (Pending::Write { off, data, .. }, 1) => apply_write(&mut img, *off as usize, data),
            (Pending::Write { off, data, .. }, _) => {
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

impl Snapshot {
    /// Name operations not yet certainly on disk under `names`.
    pub fn uncertain_names(&self, names: Names) -> usize {
        match names {
            Names::Strict => self.metas.len(),
            Names::Journaled => self.metas.len() - self.forced,
        }
    }

    /// The files (name -> contents) a power cut at this point could leave.
    pub fn files_after(&self, names: Names, survivors: Survivors) -> BTreeMap<String, Vec<u8>> {
        let lowest = match names {
            Names::Strict => 0,
            Names::Journaled => self.forced,
        };
        let total = self.metas.len();
        let keep = match survivors {
            Survivors::None => lowest,
            Survivors::All => total,
            Survivors::Random(seed) => {
                let mut rng = Rng(seed.wrapping_mul(0xA24B_AED4_963E_E407) | 1);
                lowest + rng.below(total - lowest + 1)
            }
        };
        let mut dir = self.initial_names.clone();
        for m in &self.metas[..keep] {
            match m {
                Ev::Create { name, id } => {
                    dir.insert(name.clone(), *id);
                }
                Ev::Rename { from, to } => {
                    if let Some(id) = dir.remove(from) {
                        dir.insert(to.clone(), id);
                    }
                }
                Ev::Delete { name } => {
                    dir.remove(name);
                }
                _ => {}
            }
        }
        dir.into_iter()
            .map(|(name, id)| {
                let f = self.files.get(&id).cloned().unwrap_or_default();
                (name, surviving(&f.durable, &f.pending, survivors, id as u64))
            })
            .collect()
    }

    /// Write `files` into `dir`, which is emptied first.
    pub fn write_to(dir: &Path, files: &BTreeMap<String, Vec<u8>>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let _ = std::fs::remove_file(e.path());
        }
        for (name, data) in files {
            std::fs::write(dir.join(name), data).unwrap();
        }
    }
}
